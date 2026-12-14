"""Celery result backend on BEAT.

Usage::

    app.conf.result_backend = 'beat://127.0.0.1:5555/0'
    # (entry point registered in pyproject) or without installing:
    app.conf.result_backend = \
        'celery_beat.backend:BeatBackend+beat://127.0.0.1:5555/0'

Mapping to BEAT primitives (mirrors celery.backends.redis command set
GET/MGET/DEL/INCR/EXPIRE/SETEX/PUBLISH/SUBSCRIBE):

* task meta      -> SETEX ``celery-task-meta-<id>`` + PUBLISH same channel
* group meta     -> SETEX ``celery-taskset-meta-<id>``
* chord counter  -> INCR ``chord-unlock-<gid>`` (atomic; base-class
  ``implements_incr`` chord path, callback fired by the last part)
* result expiry  -> SETEX / EXPIRE (``supports_autoexpire``)
* native join    -> SUBSCRIBE per task channel (``supports_native_join``),
  no 0.5 s polling tail
* values > 700 KB are chunked (BEAT value cap is 1 MiB; Redis allows
  512 MB strings, so this is the honest BEAT-side cost)
"""
from __future__ import annotations

import socket
import threading
import time
from collections import deque

from celery import states
from celery.backends.asynchronous import AsyncBackendMixin, BaseResultConsumer
from celery.backends.base import BaseKeyValueStoreBackend
from celery.exceptions import ImproperlyConfigured
from celery.utils.log import get_logger
from kombu.utils.encoding import bytes_to_str

from .client import BeatStore, BeatV2Error, DURABILITY_L2

logger = get_logger(__name__)

#: BEAT push payload cap is 256 KiB; publish the meta inline below this,
#: otherwise publish a fetch marker and let the consumer GET the value.
PUBLISH_INLINE_MAX = 200_000
_FETCH = b"\x00celery-beat-fetch\x00"


class ResultConsumer(BaseResultConsumer):
    """Push consumer: one pattern subscription for all task metas.

    ``PSUBSCRIBE <prefix>celery-task-meta-*`` once, instead of a
    SUBSCRIBE round-trip per task on the producer path (Redis backend
    subscribes per task; BEAT pattern subscriptions make that
    unnecessary).  Pushes for tasks nobody waits on are decoded and
    buffered by the base class, then dropped by BufferMap bounds.
    """

    _connection_errors = (BeatV2Error, OSError)

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._lock = threading.RLock()
        self._client = None
        self._sub = None

    def _pattern(self):
        return self.backend.store.key(
            self.backend.task_keyprefix + b'*')

    def _ensure_client(self):
        if self._client is None or self._client.closed:
            self._client = self.backend.store.client()
            self._sub = self._client.psubscribe(self._pattern())
        return self._client

    def start(self, initial_task_id, **kwargs):
        with self._lock:
            self._ensure_client()

    def stop(self):
        with self._lock:
            if self._client is not None:
                try:
                    self._client.close()
                except Exception:
                    pass
                self._client = None
                self._sub = None

    def on_after_fork(self):
        self._lock = threading.RLock()
        self._client = None
        self._sub = None
        super().on_after_fork()

    def _reconnect(self):
        with self._lock:
            self.stop()
            self._ensure_client()
            # State may have changed while disconnected: re-read metas
            # for pending results.
            pending = []
            for mapping in self._pending_results:
                pending.extend(mapping.keys())
            if pending:
                keys = [self.backend.get_key_for_task(t) for t in pending]
                for meta in self.backend.mget(keys):
                    if meta:
                        self.on_state_change(
                            self.backend.decode_result(meta), None)

    def consume_from(self, task_id):
        with self._lock:
            self._ensure_client()

    def cancel_for(self, task_id):
        pass  # pattern subscription stays; see class docstring

    def on_wait_for_pending(self, result, **kwargs):
        for meta in result._iter_meta(**kwargs):
            if meta is not None:
                self.on_state_change(meta, None)

    def drain_events(self, timeout=None):
        with self._lock:
            self._ensure_client()
            sub = self._sub
        try:
            # poll() returns on first push; poll_many(timeout=...) would
            # wait to fill max_n.  Drain the rest non-blocking.
            first = sub.poll(timeout=timeout)
            msgs = [first] if first is not None else []
            if msgs:
                msgs += sub.poll_many(max_n=99, timeout=0)
        except (BeatV2Error, OSError):
            with self._lock:
                self._reconnect()
            raise socket.timeout()
        if not msgs:
            raise socket.timeout()
        for msg in msgs:
            self._handle(msg)

    def _handle(self, msg):
        data = msg.get('message') if isinstance(msg, dict) else None
        if data is None:
            return
        if isinstance(data, str):
            data = data.encode()
        if data == _FETCH:
            channel = msg.get('channel')
            if isinstance(channel, str):
                channel = channel.encode()
            prefix = self.backend.store.prefix
            key = channel[len(prefix):] if prefix and \
                channel.startswith(prefix) else channel
            data = self.backend.get(key)
            if not data:
                return
        try:
            meta = self.backend.decode_result(data)
        except Exception:
            logger.exception('celery-beat: undecodable result push')
            return
        self.on_state_change(meta, msg)


class BeatBackend(BaseKeyValueStoreBackend, AsyncBackendMixin):
    """BEAT task result store.  See module docstring for the mapping."""

    ResultConsumer = ResultConsumer

    supports_autoexpire = True
    supports_native_join = True
    supports_result_compression = True
    supports_failure_expires = True
    implements_incr = True

    def __init__(self, url=None, **kwargs):
        super().__init__(expires_type=int, url=url, **kwargs)
        failure_expires = self.app.conf.get('result_failure_expires')
        self.failure_expires = (
            self.expires if failure_expires is None
            else self.prepare_expires(failure_expires, type=int))
        opts = self.app.conf.get('result_backend_transport_options') or {}
        self.store = BeatStore.for_url(
            url or opts.get('beat_url') or 'beat://127.0.0.1:5555/0',
            pool_size=int(opts.get('pool_size', 32)),
            timeout=float(opts.get('socket_timeout', 10.0)))
        self.result_consumer = self.ResultConsumer(
            self, self.app, self.accept,
            self._pending_results, self._pending_messages)

    # -- key/value contract -------------------------------------------------
    def get(self, key):
        return self.store.get_blob(key)

    def mget(self, keys):
        return self.store.mget_blobs(list(keys))

    def _set_with_state(self, key, value, state):
        if state == states.FAILURE:
            return self.set(key, value, expires=self.failure_expires)
        return self.set(key, value)

    def set(self, key, value, expires=None):
        if expires is None:
            expires = self.expires
        value = value if isinstance(value, bytes) else str(value).encode()
        channel = self.store.key(key)
        inline = value if len(value) <= PUBLISH_INLINE_MAX else _FETCH
        if len(value) <= 700_000:
            # SETEX + PUBLISH in one pipelined write (Redis backend does
            # the same pair in a pipeline).
            if expires:
                ops = [{"name": "setex", "key": channel,
                        "ttl_ms": max(1, int(expires) * 1000),
                        "value": value}]
            else:
                ops = [{"name": "set", "key": channel, "value": value}]
            ops.append({"name": "publish", "channel": channel,
                        "message": inline})
            # L2: a lost result hangs the waiter; barrier first.
            self.store.pipeline(ops, durability=DURABILITY_L2)
        else:
            self.store.put_blob(key, value, expire_seconds=expires,
                                durability=DURABILITY_L2)
            self.store.do(lambda c: c.publish(channel, inline))

    def delete(self, key):
        self.store.delete_blob(key)

    def incr(self, key):
        # Chord counter: L2, loss would strand the chord.
        return self.store.do(lambda c: c.incr(
            self.store.key(key), durability=DURABILITY_L2))

    def expire(self, key, value):
        if value:
            return self.store.expire_blob(key, value)
        return False

    def forget(self, task_id):
        super().forget(task_id)
        self.result_consumer.cancel_for(task_id)

    def on_task_call(self, producer, task_id):
        from celery._state import task_join_will_block
        if not task_join_will_block():
            self.result_consumer.consume_from(task_id)

    def as_uri(self, include_password=True):
        return self.url or 'beat://%s:%s' % (self.store.host,
                                              self.store.port)
