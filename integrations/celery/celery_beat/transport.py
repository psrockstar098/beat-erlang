"""Kombu transport (Celery broker) on BEAT.

Usage::

    import celery_beat  # registers the ``beat`` transport alias
    app.conf.broker_url = 'beat://127.0.0.1:5555/0'
    app.conf.broker_transport_options = {'visibility_timeout': 3600}

BEAT has no lists / sorted sets / blocking pop / CAS / SET NX, so AMQP
queue semantics are emulated on its atomic primitives, the same way
Kombu's Redis transport emulates them on Redis data structures:

===================  =====================================================
AMQP concept         BEAT emulation
===================  =====================================================
enqueue (FIFO)       ``INCR cb:q:<q>:seq`` then pipelined
                     ``SET msg`` + ``ADDSET ready:<pri> <seq>`` +
                     ``PUBLISH wake``
blocking consume     ``SUBSCRIBE wake:<q>`` + claim loop (no polling
                     sleep on the hot path; 0.5 s safety recheck)
atomic claim         ``ADDSET claimed <pri>:<seq>`` returns 1 only for
                     the winner; losers try the next candidate.
                     Claim pipeline is one RTT:
                     ``SETEX lease`` + ``ADDSET claimed`` + ``GET msg``
ack                  pipelined ``DELSET claimed/ready`` + ``DEL lease/msg``
reject(requeue)      ``ADDSET ready`` + ``DELSET claimed`` + ``DEL lease``
                     + ``PUBLISH wake`` (ready first: crash-safe, the
                     claimed set still prevents double delivery)
visibility timeout   lease key with ``SETEX``; a throttled reaper
                     (``restore_visible``) requeues claimed entries
                     whose lease expired.  ``DELSET claimed`` is the
                     atomic gate so exactly one reaper requeues.
priority             ready sets per priority step [0, 3, 6, 9],
                     highest first (same steps as Kombu Redis)
direct/topic/fanout  bindings persisted in BEAT sets
                     (``cb:bind:<exchange>``) so routing works across
                     processes; fanout = one queue copy per bound
                     queue with a TTL (Redis fanout is pub/sub and
                     drops for offline workers; copies here survive
                     up to ``fanout_ttl`` seconds, default 30)
ETA / countdown      worker-side in Celery (same as Redis broker);
                     the broker only needs the visibility lease to
                     outlive the ETA or the task is redelivered,
                     exactly like Redis ``visibility_timeout``
===================  =====================================================

WAL durability: enqueue (seq INCR + msg + ready) and bindings are
L2 (barrier to WAL-written before ack: loss would lose work);
lease/claim/ack/requeue/reaper are L1 (ack without the kernel
write, ~2 ms sync tick flushes): losing any of them in an
immediate crash only causes redelivery, which at-least-once
already allows. See client.DURABILITY_L1.

Honest limits: exactly-once is impossible (same as Redis/RabbitMQ
acks-late): a worker killed after executing but before ack causes
redelivery and a duplicate execution.  FIFO is approximate within a
small claim window (consumers spread over the first candidates to
avoid claim contention on one head sequence).  Payloads over the
700 KB chunk threshold are stored chunked (BEAT value cap 1 MiB).
"""
from __future__ import annotations

import json
import os
import random
import threading
import time
import uuid
from bisect import bisect
from queue import Empty

from kombu.transport import virtual
from kombu.utils.encoding import bytes_to_str
import logging as _logging
def get_logger(name=None):
    return _logging.getLogger(name)

from .client import BeatStore, BeatV2Error, DURABILITY_L1, DURABILITY_L2

logger = get_logger(__name__)

PRIORITY_STEPS = [0, 3, 6, 9]
_CLAIM_WINDOW = 8       # candidates spread to avoid head contention
_READY_PAGE = 256       # seqs fetched per MEMBERS refill
_RECHECK_CAP = 0.5      # s, safety recheck if a wake push is missed


def _dumps(obj):
    return json.dumps(obj, separators=(',', ':')).encode()


def _loads(data):
    return json.loads(bytes_to_str(data))


class QoS(virtual.QoS):
    """Ack emulation on claimed-set + lease (see module docstring)."""

    restore_at_shutdown = True

    def append(self, message, delivery_tag):
        super().append(message, delivery_tag)

    def ack(self, delivery_tag):
        self.channel._ack(delivery_tag)
        super().ack(delivery_tag)

    def reject(self, delivery_tag, requeue=False):
        if requeue:
            self.channel._requeue(delivery_tag)
        else:
            self.channel._ack(delivery_tag)
        # virtual.QoS.ack only marks the tag dirty; do not call
        # virtual reject (it would _put a duplicate copy).
        virtual.QoS.ack(self, delivery_tag)

    def restore_unacked(self):
        self._flush()
        errors = []
        for tag in list(self._delivered):
            try:
                self.channel._requeue(tag)
            except BaseException as exc:  # noqa: BLE001
                errors.append((exc, self._delivered.get(tag)))
        self._delivered.clear()
        return errors

    def restore_visible(self, *args, **kwargs):
        self.channel._restore_visible()


class Channel(virtual.Channel):
    QoS = QoS
    supports_fanout = True
    visibility_timeout = 3600
    priority_steps = PRIORITY_STEPS
    fanout_ttl = 30
    visibility_check_interval = 1.0
    seq_mode = 'incr'          # 'incr' (strict seq) | 'time' (1 RTT less)
    max_connections = 32

    from_transport_options = (
        virtual.Channel.from_transport_options +
        ('visibility_timeout', 'priority_steps', 'fanout_ttl',
         'visibility_check_interval', 'seq_mode', 'max_connections',
         'global_keyprefix'))

    def __init__(self, connection, **kwargs):
        super().__init__(connection, **kwargs)
        client = connection.client
        host = client.hostname or '127.0.0.1'
        port = client.port or 5555
        vhost = client.virtual_host or '/0'
        prefix = b''
        opts = client.transport_options or {}
        if opts.get('global_keyprefix'):
            prefix = str(opts['global_keyprefix']).encode()
        else:
            v = str(vhost).strip('/')
            if v and v != '0':
                prefix = ('db%s:' % v).encode() if v.isdigit() \
                    else (v + ':').encode()
        self.store = BeatStore.for_url(
            'beat://%s:%s/?prefix=%s' % (host, port, prefix.decode()),
            pool_size=int(self.max_connections),
            timeout=float(opts.get('socket_timeout', 10.0)))
        self._inflight = {}        # delivery_tag -> (queue, pri, seq)
        self._inflight_lock = threading.Lock()
        self._ready_cache = {}     # (queue, pri) -> [seq, ...] sorted
        self._wake_client = None
        self._wake_subs = {}       # queue -> Subscription
        self._wake_lock = threading.Lock()
        self._last_reaper = 0.0
        self._owner = '%s:%s' % (os.getpid(), uuid.uuid4().hex[:8])
        self._rand = random.Random()

    # -- key helpers --------------------------------------------------------
    def _k(self, key):
        return self.store.key(key)

    @staticmethod
    def _q(queue):
        return queue if isinstance(queue, str) else bytes_to_str(queue)

    def _seq_key(self, q):
        return self._k('cb:q:%s:seq' % q)

    def _ready_key(self, q, pri):
        return self._k('cb:q:%s:ready:%s' % (q, pri))

    def _claimed_key(self, q):
        return self._k('cb:q:%s:claimed' % q)

    def _msg_key(self, q, pri, seq):
        return 'cb:q:%s:msg:%s:%s' % (q, pri, seq)

    def _lease_key(self, q, pri, seq):
        return self._k('cb:q:%s:lease:%s:%s' % (q, pri, seq))

    def _wake_channel(self, q):
        return self._k('cb:q:%s:wake' % q)

    def priority(self, n):
        steps = self.priority_steps
        return steps[bisect(steps, n) - 1]

    # -- exchange / binding persistence --------------------------------------
    def exchange_declare(self, exchange=None, type='direct', **kwargs):
        super().exchange_declare(exchange=exchange, type=type, **kwargs)
        name = exchange or 'amq.%s' % (type or 'direct')
        try:
            self.store.do(lambda c: c.set(
                self._k('cb:exch:%s' % name), (type or 'direct').encode(),
                durability=DURABILITY_L2))
        except BeatV2Error:
            logger.exception('celery-beat: exchange_declare persist')

    def typeof(self, exchange, default='direct'):
        if exchange and exchange not in self.state.exchanges:
            try:
                raw = self.store.do(
                    lambda c: c.get(self._k('cb:exch:%s' % exchange)))
            except BeatV2Error:
                raw = None
            if raw:
                self.state.exchanges[exchange] = {
                    'type': bytes_to_str(raw), 'durable': True,
                    'auto_delete': False, 'arguments': {}, 'table': []}
        return super().typeof(exchange, default)

    def _queue_bind(self, exchange, routing_key, pattern, queue):
        member = _dumps([routing_key or '', queue or ''])
        ops = [
            {"name": "addset", "key": self._k('cb:bind:%s' % exchange),
             "member": member},
            {"name": "addset", "key": self._k('cb:queues'),
             "member": self._q(queue).encode()},
        ]
        self.store.pipeline(ops, durability=DURABILITY_L2)

    def get_table(self, exchange):
        table = []
        seen = set()
        try:
            members = self.store.do(
                lambda c: c.members(self._k('cb:bind:%s' % exchange)))
        except BeatV2Error:
            members = []
        for m in members or []:
            try:
                routing_key, queue = _loads(m)
            except Exception:
                continue
            if (routing_key, queue) in seen:
                continue
            seen.add((routing_key, queue))
            meta = self.typeof(exchange).prepare_bind(
                queue, exchange, routing_key, None)
            table.append(meta)
        # Merge any local-only bindings (e.g. bind raced the persist).
        try:
            for meta in super().get_table(exchange):
                if (meta[0], meta[2]) not in seen:
                    table.append(meta)
        except KeyError:
            pass
        return table

    def _delete(self, queue, exchange, routing_key, pattern,
                *args, **kwargs):
        q = self._q(queue)
        member = _dumps([routing_key or '', q])
        try:
            self.store.do(lambda c: c.delset(
                self._k('cb:bind:%s' % exchange), member,
                durability=DURABILITY_L2))
        except BeatV2Error:
            pass
        self._purge(q)

    def _new_queue(self, queue, **kwargs):
        q = self._q(queue)
        try:
            self.store.do(lambda c: c.addset(
                self._k('cb:queues'), q.encode(),
                durability=DURABILITY_L2))
        except BeatV2Error:
            pass

    def _has_queue(self, queue, **kwargs):
        q = self._q(queue)
        try:
            return bool(self.store.do(lambda c: c.hasset(
                self._k('cb:queues'), q.encode())))
        except BeatV2Error:
            return True

    # -- publish --------------------------------------------------------------
    def _put(self, queue, message, **kwargs):
        q = self._q(queue)
        pri = self.priority(self._get_message_priority(message))
        expire = kwargs.get('expire') or kwargs.get('_expire')
        if self.seq_mode == 'time':
            seq = '%020d-%s' % (time.time_ns(), uuid.uuid4().hex[:12])
        else:
            seq = str(self.store.do(
                lambda c: c.incr(self._seq_key(q),
                                 durability=DURABILITY_L2)))
        envelope = dict(message)
        envelope['_beat'] = {'queue': q, 'pri': pri, 'seq': seq}
        payload = _dumps(envelope)
        msg_key = self._msg_key(q, pri, seq)
        if len(payload) <= 700_000:
            ops = []
            if expire:
                ops.append({"name": "setex", "key": self._k(msg_key),
                            "ttl_ms": max(1, int(expire * 1000)),
                            "value": payload})
            else:
                ops.append({"name": "set", "key": self._k(msg_key),
                            "value": payload})
            ops.append({"name": "addset", "key": self._ready_key(q, pri),
                        "member": seq.encode()})
            ops.append({"name": "publish",
                        "channel": self._wake_channel(q),
                        "message": seq.encode()})
            self.store.pipeline(ops, durability=DURABILITY_L2)
        else:
            self.store.put_blob(msg_key, payload, expire_seconds=expire,
                                durability=DURABILITY_L2)
            self.store.pipeline([
                {"name": "addset", "key": self._ready_key(q, pri),
                 "member": seq.encode()},
                {"name": "publish", "channel": self._wake_channel(q),
                 "message": seq.encode()},
            ], durability=DURABILITY_L2)

    def _put_fanout(self, exchange, message, routing_key, **kwargs):
        queues = {queue for _, _, queue in self.get_table(exchange)}
        for q in queues:
            self._put(q, message, expire=self.fanout_ttl or None)

    # -- claim / consume --------------------------------------------------------
    def _refill_cache(self, q, pri):
        # Ready page + claimed set in one pipelined RTT.  Filtering
        # claimed seqs here is load-bearing: a failed claim attempt
        # SETEXes the lease key, so idle pollers repeatedly attempting
        # an in-flight seq would keep refreshing a dead worker's lease
        # and block visibility redelivery.  After filtering, a lease
        # overwrite can only happen in the small race where two
        # consumers refill simultaneously.
        page, claimed = self.store.pipeline([
            {"name": "members", "key": self._ready_key(q, pri),
             "cursor": 0, "count": _READY_PAGE},
            {"name": "members", "key": self._claimed_key(q),
             "cursor": 0, "count": 10000},
        ])
        items = page['items'] if isinstance(page, dict) else page
        claimed_items = claimed['items'] if isinstance(claimed, dict) \
            else claimed
        claimed_seqs = set()
        for m in claimed_items or []:
            cpri, _, cseq = bytes_to_str(m).partition(':')
            if cpri == str(pri):
                claimed_seqs.add(cseq)
        seqs = [bytes_to_str(i) for i in items
                if bytes_to_str(i) not in claimed_seqs]
        # Numeric seqs sort by value, not lexically, across magnitudes.
        if seqs and seqs[0].isdigit():
            seqs.sort(key=lambda s: (len(s), s))
        else:
            seqs.sort()
        self._ready_cache[(q, pri)] = seqs
        return seqs

    def _claim_one(self, q, pri, seq):
        """One-RTT claim pipeline.  Returns raw envelope dict or None."""
        lease_ms = max(1, int(self.visibility_timeout * 1000))
        ops = [
            {"name": "setex", "key": self._lease_key(q, pri, seq),
             "ttl_ms": lease_ms, "value": self._owner.encode()},
            {"name": "addset", "key": self._claimed_key(q),
             "member": ('%s:%s' % (pri, seq)).encode()},
            {"name": "get", "key": self._k(self._msg_key(q, pri, seq))},
        ]
        # L1: losing lease/claim in a crash only redelivers
        # (msg+ready are L2-durable from enqueue).
        _, added, payload = self.store.pipeline(
            ops, durability=DURABILITY_L1)
        if not added:
            return None
        if payload is None or payload.startswith(
                b'\x00celery-beat-chunked'):
            # Chunked payload or expired/acked corpse: resolve via blob.
            payload = self.store.get_blob(self._msg_key(q, pri, seq))
        if payload is None:
            # Dead entry (fanout TTL expired, or ack raced): clean up.
            self.store.pipeline([
                {"name": "delset", "key": self._claimed_key(q),
                 "member": ('%s:%s' % (pri, seq)).encode()},
                {"name": "delset", "key": self._ready_key(q, pri),
                 "member": seq.encode()},
                {"name": "del", "key": self._lease_key(q, pri, seq)},
            ], durability=DURABILITY_L1)
            return None
        envelope = _loads(payload)
        envelope['properties']['delivery_tag'] = uuid.uuid4().hex
        envelope['_beat'] = {'queue': q, 'pri': pri, 'seq': seq}
        chunked = payload.startswith(b'\x00celery-beat-chunked')
        with self._inflight_lock:
            self._inflight[envelope['properties']['delivery_tag']] = \
                (q, pri, seq, chunked)
        return envelope

    def _get(self, queue, timeout=None):
        q = self._q(queue)
        for pri in reversed(self.priority_steps):
            cache = self._ready_cache.get((q, pri))
            if not cache:
                cache = self._refill_cache(q, pri)
            attempts = 0
            while cache and attempts < _READY_PAGE:
                attempts += 1
                window = min(_CLAIM_WINDOW, len(cache))
                idx = self._rand.randrange(window) if window > 1 else 0
                seq = cache.pop(idx)
                envelope = self._claim_one(q, pri, seq)
                if envelope is not None:
                    return envelope
            if not cache:
                # Cache drained by failed claims: one refill to check
                # for arrivals that landed after the first page.
                cache = self._refill_cache(q, pri)
                while cache:
                    seq = cache.pop(0)
                    envelope = self._claim_one(q, pri, seq)
                    if envelope is not None:
                        return envelope
        raise Empty()

    def _size(self, queue):
        q = self._q(queue)
        total = 0
        claimed = set()
        try:
            members = self.store.do(
                lambda c: c.members(self._claimed_key(q)))
            claimed = {bytes_to_str(m) for m in members or []}
        except BeatV2Error:
            pass
        for pri in self.priority_steps:
            try:
                members = self.store.do(lambda c: c.members(
                    self._ready_key(q, pri)))
            except BeatV2Error:
                members = []
            for m in members or []:
                if '%s:%s' % (pri, bytes_to_str(m)) not in claimed:
                    total += 1
        return total

    def _purge(self, queue):
        q = self._q(queue)
        removed = 0
        claimed = self._claimed_set(q)
        for pri in self.priority_steps:
            try:
                members = self.store.do(lambda c: c.members(
                    self._ready_key(q, pri)))
            except BeatV2Error:
                members = []
            ops = []
            for m in members or []:
                seq = bytes_to_str(m)
                if '%s:%s' % (pri, seq) in claimed:
                    continue
                removed += 1
                ops.append({"name": "delset",
                            "key": self._ready_key(q, pri), "member": m})
                ops.append({"name": "del",
                            "key": self._k(self._msg_key(q, pri, seq))})
            if ops:
                self.store.pipeline(ops, durability=DURABILITY_L2)
            self._ready_cache.pop((q, pri), None)
        return removed

    def _claimed_set(self, q):
        try:
            members = self.store.do(
                lambda c: c.members(self._claimed_key(q)))
            return {bytes_to_str(m) for m in members or []}
        except BeatV2Error:
            return set()

    # -- ack / requeue / reaper -------------------------------------------------
    def _ack(self, delivery_tag):
        with self._inflight_lock:
            info = self._inflight.pop(delivery_tag, None)
        if info is None:
            return
        q, pri, seq, chunked = info
        msg_key = self._msg_key(q, pri, seq)
        ops = [
            {"name": "delset", "key": self._claimed_key(q),
             "member": ('%s:%s' % (pri, seq)).encode()},
            {"name": "delset", "key": self._ready_key(q, pri),
             "member": seq.encode()},
            {"name": "del", "key": self._lease_key(q, pri, seq)},
            {"name": "del", "key": self._k(msg_key)},
        ]
        # L1: a lost ack redelivers; that is at-least-once.
        self.store.pipeline(ops, durability=DURABILITY_L1)
        if chunked:
            # Manifest already deleted above; remove chunk keys.
            self.store.delete_chunks(msg_key)

    def _requeue(self, delivery_tag):
        with self._inflight_lock:
            info = self._inflight.pop(delivery_tag, None)
        if info is None:
            return
        q, pri, seq = info[:3]
        self._requeue_seq(q, pri, seq)

    def _requeue_seq(self, q, pri, seq):
        # Ready first (crash-safe), then release the claim + lease.
        self.store.pipeline([
            {"name": "addset", "key": self._ready_key(q, pri),
             "member": seq.encode()},
            {"name": "delset", "key": self._claimed_key(q),
             "member": ('%s:%s' % (pri, seq)).encode()},
            {"name": "del", "key": self._lease_key(q, pri, seq)},
            {"name": "publish", "channel": self._wake_channel(q),
             "message": seq.encode()},
        ], durability=DURABILITY_L1)
        self._ready_cache.pop((q, pri), None)

    def _restore(self, message):
        beat = (message.get('_beat') if isinstance(message, dict)
                else None)
        if beat:
            self._requeue_seq(beat['queue'], beat['pri'], beat['seq'])
            return
        super()._restore(message)

    def _restore_visible(self):
        now = time.monotonic()
        if now - self._last_reaper < self.visibility_check_interval:
            return
        self._last_reaper = now
        try:
            queues = self.store.do(
                lambda c: c.members(self._k('cb:queues')))
        except BeatV2Error:
            return
        for raw_q in queues or []:
            q = bytes_to_str(raw_q)
            claimed = self._claimed_set(q)
            if not claimed:
                continue
            entries = []
            for entry in claimed:
                pri, _, seq = entry.partition(':')
                entries.append((pri, seq))
            lease_keys = [self._lease_key(q, pri, seq)
                          for pri, seq in entries]
            try:
                leases = self.store.do(lambda c: c.mget(lease_keys))
            except BeatV2Error:
                continue
            for (pri, seq), lease in zip(entries, leases):
                if lease is not None:
                    continue
                # Lease expired: atomic gate on DELSET claimed so
                # exactly one reaper requeues this message.
                removed = self.store.do(lambda c: c.delset(
                    self._claimed_key(q),
                    ('%s:%s' % (pri, seq)).encode(),
                    durability=DURABILITY_L1))
                if removed:
                    logger.info(
                        'celery-beat: visibility timeout, requeue '
                        '%s pri=%s seq=%s', q, pri, seq)
                    self.store.pipeline([
                        {"name": "addset",
                         "key": self._ready_key(q, pri),
                         "member": seq.encode()},
                        {"name": "publish",
                         "channel": self._wake_channel(q),
                         "message": seq.encode()},
                    ], durability=DURABILITY_L1)
                    self._ready_cache.pop((q, pri), None)

    # -- blocking poll ------------------------------------------------------------
    def _ensure_wake(self, queues):
        return self.connection._ensure_wake(self, queues)

    def _try_deliver(self, callback):
        """Non-blocking delivery attempt from this channel's queues."""
        if self._consumers and self.qos.can_consume():
            return self.cycle.get(callback)
        raise Empty()

    def _poll(self, cycle, callback, timeout=None):
        # Direct channel drain (Transport.drain_events is the normal
        # path and tries every channel before waiting).
        deadline = None if timeout is None else time.monotonic() + timeout
        queues = [self._q(q) for q in self._active_queues]
        self._ensure_wake(queues)
        while True:
            try:
                return cycle.get(callback)
            except Empty:
                pass
            self._restore_visible()
            remain = None if deadline is None \
                else deadline - time.monotonic()
            if remain is not None and remain <= 0:
                raise Empty()
            wait = _RECHECK_CAP if remain is None \
                else min(remain, _RECHECK_CAP)
            self._ready_cache.clear()
            self.connection._wake_wait(wait)

    def basic_cancel(self, consumer_tag):
        super().basic_cancel(consumer_tag)

    def close(self):
        super().close()   # cancels consumers, restores unacked


class Transport(virtual.Transport):
    Channel = Channel
    default_port = 5555
    driver_type = 'beat'
    driver_name = 'beat'
    # _poll blocks on the wake subscription; only a small sleep is
    # needed when prefetch is full (drain_events raises Empty).
    polling_interval = 0.01

    implements = virtual.Transport.implements.extend(
        asynchronous=False,
        exchange_type=frozenset(['direct', 'topic', 'fanout']),
        heartbeats=False,
    )

    connection_errors = (BeatV2Error, OSError)
    channel_errors = (BeatV2Error, OSError)

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        # One wake subscription connection shared by all channels:
        # Celery workers run several channels (task consumer, pidbox,
        # gossip) on one connection, and virtual.Transport's FairCycle
        # would block on the first channel's poll for the full drain
        # timeout before trying the next.  drain_events below tries
        # every channel first, then waits on the shared wake socket.
        self._wake_client = None
        self._wake_subs = {}
        self._wake_lock = threading.Lock()
        self._wake_store = None

    def _ensure_wake(self, channel, queues):
        with self._wake_lock:
            if self._wake_client is None or self._wake_client.closed:
                self._wake_store = channel.store
                self._wake_client = channel.store.client()
                self._wake_subs = {}
            for q in queues:
                if q not in self._wake_subs:
                    self._wake_subs[q] = self._wake_client.subscribe(
                        channel._wake_channel(q))
            return self._wake_subs

    def _wake_wait(self, wait):
        """Block until any wake push arrives or ``wait`` elapses."""
        with self._wake_lock:
            client = self._wake_client
        if client is None or client.closed:
            time.sleep(min(wait, 0.05))
            return
        try:
            # Vendored SDK pump: one receive, routes every push.
            client._pump_guarded(wait)
        except (BeatV2Error, OSError):
            with self._wake_lock:
                if self._wake_client is client:
                    self._wake_client = None
                    self._wake_subs = {}
            time.sleep(min(wait, 0.05))

    def drain_events(self, connection, timeout=None):
        deadline = None if timeout is None \
            else time.monotonic() + timeout
        while True:
            can_consume = False
            for channel in list(self.channels):
                if not channel._consumers:
                    continue
                if channel.qos.can_consume():
                    can_consume = True
                try:
                    return channel._try_deliver(self._deliver)
                except Empty:
                    pass
            for channel in list(self.channels):
                if channel._consumers:
                    channel._restore_visible()
                    channel._ready_cache.clear()
                    try:
                        channel._ensure_wake(
                            [channel._q(q)
                             for q in channel._active_queues])
                    except (BeatV2Error, OSError):
                        pass
            remain = None if deadline is None \
                else deadline - time.monotonic()
            if remain is not None and remain <= 0:
                raise TimeoutError()
            if can_consume:
                wait = _RECHECK_CAP if remain is None \
                    else min(remain, _RECHECK_CAP)
                self._wake_wait(wait)
            else:
                # Prefetch full: acks free slots from worker threads;
                # recheck soon instead of sleeping the whole timeout.
                time.sleep(0.01 if remain is None
                           else min(remain, 0.01))

    def establish_connection(self):
        # Verify BEAT is reachable before declaring the connection up.
        channel = self.create_channel(self)
        channel.store.ping()
        self._avail_channels.append(channel)
        return self

    def driver_version(self):
        return '0.1.0'
