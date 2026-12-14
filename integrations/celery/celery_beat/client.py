"""Shared BEAT access layer for the Celery result backend + Kombu transport.

Built only on the BEAT Python SDK v2 primitives (vendored ``_beat_v2``,
copied from beat-erlang lab 03d36b8 ``sdk/python/beat_v2.py``):

    GET SET DEL INCR/INCRBY ADDSET DELSET HASSET CARD MEMBERS
    EXPIRE TTL SETEX ADDSETEX PUBLISH SUBSCRIBE/PSUBSCRIBE
    HSET HGET HDEL HGETALL HLEN HINCRBY SCAN MGET MSET

BEAT has no lists, sorted sets, blocking pop, CAS or SET NX.  The atomic
primitives this integration relies on are INCR (sequence / chord counter),
ADDSET returning 1 only for the caller that added the member (atomic
claim), DEL/DELSET returning 1 only for the caller that removed it, and
SETEX/EXPIRE leases.  Everything else (queue order, visibility, fanout
bindings) is emulated on those, the same way Kombu's Redis transport
emulates AMQP on Redis lists/sets/hashes/sorted-sets.

Values larger than the negotiated BEAT value cap (1 MiB) are chunked:
chunk keys ``<key>\\x00c<i>`` plus a small manifest at ``<key>``.  The
manifest magic cannot collide with Celery result meta (JSON/pickle) or
with the JSON message envelope this package writes for the broker.
"""
from __future__ import annotations

import os
import threading
from urllib.parse import urlparse, parse_qs

from ._beat_v2 import ClientV2, PoolV2, BeatV2Error

__all__ = ["BeatStore", "BeatV2Error", "parse_beat_url", "CHUNK_SIZE",
           "DURABILITY_L1", "DURABILITY_L2"]

# WAL durability levels (server f9b314e split): L1 acks without
# waiting for the kernel write (sync tick ~2 ms flushes); L2
# barriers to WAL-written before ack. Policy for this
# integration: L1 where loss only causes redelivery or a
# lingering key (lease/claim/ack/requeue/result delete), L2
# where loss would lose work (enqueue seq+msg+ready, result
# set, chord incr, bindings). L1 is not "no durability": the
# record is in the WAL buffer and normally lands within ~2 ms;
# only an immediate SIGKILL/power loss in that window drops it,
# which the queue semantics above already tolerate.
DURABILITY_L1 = 1
DURABILITY_L2 = 2
_WRITE_OPS = {"set", "setex", "del", "incr", "incrby", "addset",
              "delset", "addsetex", "expire", "hset", "hdel",
              "hincrby", "mset"}

#: Stay safely under the 1 MiB BEAT value cap (frame overhead included).
CHUNK_SIZE = 700_000
_MANIFEST = b"\x00celery-beat-chunked\x00"


def parse_beat_url(url):
    """``beat://host:port[/db]`` -> dict(host, port, db, prefix)."""
    if not url:
        return {"host": "127.0.0.1", "port": 5555, "db": 0, "prefix": b""}
    if "://" not in url:
        url = "beat://" + url
    u = urlparse(url)
    host = u.hostname or "127.0.0.1"
    port = u.port or 5555
    db = 0
    path = (u.path or "").strip("/")
    if path:
        try:
            db = int(path)
        except ValueError:
            db = 0
    qs = parse_qs(u.query or "")
    prefix = b""
    if "prefix" in qs:
        prefix = qs["prefix"][0].encode()
    elif db:
        prefix = b"db%d:" % db
    return {"host": host, "port": port, "db": db, "prefix": prefix}


def _b(v):
    if isinstance(v, bytes):
        return v
    return str(v).encode()


class _DurabilityGuard:
    """Proxy over an SDK client that clamps durability opts to the
    server's HELLO ``max_durability``.

    A ``--no-wal`` (ephemeral) server advertises max_durability=0 and
    rejects any explicit durability opt with DURABILITY_UNSUPPORTED,
    so the L1/L2 policy above must degrade to "no opt" there instead
    of failing every write.  With WAL on, max is 3 and opts pass
    through untouched.  Covers both ``durability=`` kwargs on direct
    ops and per-op ``opts`` dicts inside pipelines.
    """

    def __init__(self, client):
        object.__setattr__(self, "_client", client)
        hello = getattr(client, "hello", None) or {}
        object.__setattr__(self, "_max", hello.get("max_durability"))

    def _clamp(self, level):
        if level is None or self._max is None or level <= self._max:
            return level
        return self._max or None  # 0 -> omit the opt entirely

    def __getattr__(self, name):
        attr = getattr(self._client, name)
        if not callable(attr) or self._max is None or self._max >= 3:
            return attr
        clamp = self._clamp

        def wrapped(*args, **kwargs):
            if "durability" in kwargs:
                level = clamp(kwargs["durability"])
                if level is None:
                    del kwargs["durability"]
                else:
                    kwargs["durability"] = level
            if name == "pipeline" and args:
                ops = []
                for op in args[0]:
                    opts = op.get("opts") or {}
                    if "durability" in opts:
                        level = clamp(opts["durability"])
                        opts = {k: v for k, v in opts.items()
                                if k != "durability"}
                        if level is not None:
                            opts["durability"] = level
                        op = {**op, "opts": opts}
                    ops.append(op)
                args = (ops,) + args[1:]
            return attr(*args, **kwargs)

        return wrapped


class BeatStore:
    """Thread-safe, fork-safe pooled access to one BEAT server.

    One store per (host, port, prefix) per process is shared through
    :meth:`for_url`; Celery workers fork, so the pool is rebuilt when
    the pid changes (sockets must never be shared across fork).
    """

    _registry = {}
    _registry_lock = threading.Lock()

    def __init__(self, host="127.0.0.1", port=5555, prefix=b"",
                 pool_size=32, timeout=10.0):
        self.host = host
        self.port = int(port)
        self.prefix = _b(prefix)
        self.pool_size = pool_size
        self.timeout = timeout
        self._pool = None
        self._pid = None
        self._lock = threading.Lock()

    @classmethod
    def for_url(cls, url, pool_size=32, timeout=10.0):
        p = parse_beat_url(url)
        key = (p["host"], p["port"], p["prefix"])
        with cls._registry_lock:
            store = cls._registry.get(key)
            if store is None:
                store = cls(p["host"], p["port"], p["prefix"],
                            pool_size=pool_size, timeout=timeout)
                cls._registry[key] = store
            return store

    # -- connection management -------------------------------------------
    def _get_pool(self):
        pid = os.getpid()
        pool = self._pool
        if pool is not None and self._pid == pid:
            return pool
        with self._lock:
            if self._pool is None or self._pid != pid:
                # Do not close the parent's pool after fork: its sockets
                # belong to the parent.  Just drop the reference.
                self._pool = PoolV2(size=self.pool_size, host=self.host,
                                    port=self.port, timeout=self.timeout,
                                    auto_reconnect=True)
                self._pid = pid
            return self._pool

    def client(self):
        """A fresh dedicated connection (subscriptions, blocking poll)."""
        return ClientV2.connect(host=self.host, port=self.port,
                                timeout=self.timeout,
                                auto_reconnect=True)

    def close(self):
        with self._lock:
            if self._pool is not None and self._pid == os.getpid():
                self._pool.close()
            self._pool = None
            self._pid = None

    def ping(self):
        return self._get_pool().do(lambda c: c.ping())

    def key(self, k):
        return self.prefix + _b(k)

    # -- raw ops (keys already prefixed by caller via self.key) ----------
    def pipeline(self, ops, durability=None):
        """Run op dicts in one write; returns materialised values.

        The SDK pipeline yields (ok, value|error) tuples; unwrap them
        and raise the first error (ops before it may have applied --
        a pipeline is not a transaction). ``durability`` sets the
        WAL level on every write op that does not carry its own
        opts; the server barriers the batch to the highest level
        present, so an all-L1 pipeline acks without the kernel
        write and a pipeline containing any L2 op barriers to L2.
        """
        if durability is not None:
            ops = [{**op, "opts": {**op.get("opts", {}),
                                   "durability": durability}}
                   if op.get("name") in _WRITE_OPS
                   and "durability" not in op.get("opts", {})
                   else op for op in ops]
        results = self._do_retry(lambda c: list(c.pipeline(ops)))
        out = []
        for ok, value in results:
            if not ok:
                raise value
            out.append(value)
        return out

    def do(self, fn):
        return self._do_retry(fn)

    def _do_retry(self, fn):
        """Retry once on a connection error that provably did not
        execute (execution_state NOT_EXECUTED), e.g. a pooled socket
        to a restarted broker.  MAYBE_COMMITTED writes are never
        retried here; the caller's retry policy decides."""
        guarded = lambda c: fn(_DurabilityGuard(c))  # noqa: E731
        try:
            return self._get_pool().do(guarded)
        except BeatV2Error as exc:
            if exc.maybe_committed or exc.kind not in (
                    'io', 'closed', 'timeout'):
                raise
            return self._get_pool().do(guarded)

    # -- blob values with chunking ---------------------------------------
    def put_blob(self, key, value, expire_seconds=None,
                 durability=DURABILITY_L2):
        key = self.key(key)
        value = _b(value)
        ttl_ms = None
        if expire_seconds:
            ttl_ms = max(1, int(float(expire_seconds) * 1000))
        if len(value) <= CHUNK_SIZE:
            if ttl_ms:
                self.do(lambda c: c.setex(key, ttl_ms, value,
                                          durability=durability))
            else:
                self.do(lambda c: c.set(key, value,
                                        durability=durability))
            return
        chunks = [value[i:i + CHUNK_SIZE]
                  for i in range(0, len(value), CHUNK_SIZE)]
        ops = []
        for i, chunk in enumerate(chunks):
            ck = key + b":cbchunk:" + str(i).encode()
            if ttl_ms:
                ops.append({"name": "setex", "key": ck,
                            "ttl_ms": ttl_ms, "value": chunk})
            else:
                ops.append({"name": "set", "key": ck, "value": chunk})
        manifest = _MANIFEST + str(len(chunks)).encode() + b":" + \
            str(len(value)).encode()
        if ttl_ms:
            ops.append({"name": "setex", "key": key,
                        "ttl_ms": ttl_ms, "value": manifest})
        else:
            ops.append({"name": "set", "key": key, "value": manifest})
        self.pipeline(ops, durability=durability)

    def get_blob(self, key):
        key = self.key(key)
        value = self.do(lambda c: c.get(key))
        if value is None or not value.startswith(_MANIFEST):
            return value
        rest = value[len(_MANIFEST):]
        n = int(rest.split(b":", 1)[0])
        keys = [key + b":cbchunk:" + str(i).encode() for i in range(n)]
        parts = self.do(lambda c: c.mget(keys))
        if any(p is None for p in parts):
            return None  # expired mid-read / partial delete
        return b"".join(parts)

    def mget_blobs(self, keys):
        """mget with chunk-manifest resolution (extra RTT only if chunked)."""
        prefixed = [self.key(k) for k in keys]
        values = self.do(lambda c: c.mget(prefixed)) if prefixed else []
        out = []
        for k, v in zip(keys, values):
            if v is not None and v.startswith(_MANIFEST):
                out.append(self.get_blob(k))
            else:
                out.append(v)
        return out

    def delete_blob(self, key):
        key = self.key(key)
        value = self.do(lambda c: c.get(key))
        ops = [{"name": "del", "key": key}]
        if value is not None and value.startswith(_MANIFEST):
            n = int(value[len(_MANIFEST):].split(b":", 1)[0])
            for i in range(n):
                ops.append({"name": "del",
                            "key": key + b":cbchunk:" + str(i).encode()})
        return self.pipeline(ops, durability=DURABILITY_L1)[0]

    def expire_blob(self, key, seconds):
        if not seconds:
            return False
        key = self.key(key)
        ttl_ms = max(1, int(float(seconds) * 1000))
        value = self.do(lambda c: c.get(key))
        ops = [{"name": "expire", "key": key, "ttl_ms": ttl_ms}]
        if value is not None and value.startswith(_MANIFEST):
            n = int(value[len(_MANIFEST):].split(b":", 1)[0])
            for i in range(n):
                ops.append({"name": "expire",
                            "key": key + b":cbchunk:" + str(i).encode(),
                            "ttl_ms": ttl_ms})
        return bool(self.pipeline(ops, durability=DURABILITY_L1)[0])


    def delete_chunks(self, key):
        """Delete chunk keys for a blob whose manifest is already gone."""
        prefix = self.key(key) + b":cbchunk:"
        try:
            keys = self.do(lambda c: c.scan(prefix))
        except Exception:
            return 0
        if not keys:
            return 0
        ops = [{"name": "del", "key": k} for k in keys]
        self.pipeline(ops, durability=DURABILITY_L1)
        return len(keys)
