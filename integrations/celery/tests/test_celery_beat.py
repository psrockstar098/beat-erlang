"""Correctness tests.  Needs a live BEAT server:

    BEAT_TEST_ADDR=127.0.0.1:15555 python -m unittest discover tests -v
"""
import os
import threading
import time
import unittest
import uuid

import celery_beat  # noqa: F401  (registers beat transport)
from celery import Celery
from kombu import Connection, Exchange, Queue

ADDR = os.environ.get('BEAT_TEST_ADDR', '127.0.0.1:15555')
BROKER = 'beat://%s/9' % ADDR
BACKEND = 'celery_beat.backend:BeatBackend+beat://%s/9' % ADDR


def uniq(name):
    return '%s-%s' % (name, uuid.uuid4().hex[:8])


class BackendTest(unittest.TestCase):
    def setUp(self):
        self.app = Celery(uniq('app'), broker=BROKER, backend=BACKEND)
        self.backend = self.app.backend

    def test_store_get_forget(self):
        tid = uuid.uuid4().hex
        self.backend.store_result(tid, 42, 'SUCCESS')
        meta = self.backend.get_task_meta(tid)
        self.assertEqual(meta['status'], 'SUCCESS')
        self.assertEqual(meta['result'], 42)
        self.backend.forget(tid)
        self.assertEqual(self.backend.get_task_meta(tid)['status'],
                         'PENDING')

    def test_mget_and_group(self):
        ids = [uuid.uuid4().hex for _ in range(5)]
        for i, tid in enumerate(ids):
            self.backend.store_result(tid, i, 'SUCCESS')
        got = dict(self.backend.get_many(ids, timeout=5))
        self.assertEqual(len(got), 5)
        group = self.app.GroupResult(uuid.uuid4().hex,
                                     [self.app.AsyncResult(t)
                                      for t in ids])
        group.save(backend=self.backend)
        restored = self.app.GroupResult.restore(group.id,
                                                backend=self.backend)
        self.assertIsNotNone(restored)
        self.assertEqual(len(restored.results), 5)
        restored.delete(backend=self.backend)

    def test_incr_chord_counter_atomic(self):
        key = self.backend.get_key_for_chord(uuid.uuid4().hex)
        vals = []
        lock = threading.Lock()

        def bump():
            for _ in range(25):
                with lock:
                    vals.append(self.backend.incr(key))
        threads = [threading.Thread(target=bump) for _ in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(sorted(vals), list(range(1, 101)))

    def test_chunked_result(self):
        tid = uuid.uuid4().hex
        big = 'x' * 1_500_000
        self.backend.store_result(tid, big, 'SUCCESS')
        meta = self.backend.get_task_meta(tid)
        self.assertEqual(meta['result'], big)
        self.backend.forget(tid)
        self.assertEqual(self.backend.get_task_meta(tid)['status'],
                         'PENDING')

    def test_expire(self):
        key = ('test-expire-' + uuid.uuid4().hex).encode()
        self.backend.set(key, b'v', expires=1)
        self.assertEqual(self.backend.get(key), b'v')
        time.sleep(1.3)
        self.assertIsNone(self.backend.get(key))

    def test_native_join_push(self):
        tid = uuid.uuid4().hex
        result = self.app.AsyncResult(tid)
        self.backend.add_pending_result(result)

        def store():
            time.sleep(0.2)
            other = Celery(uniq('app2'), broker=BROKER, backend=BACKEND)
            other.backend.store_result(tid, 'pushed', 'SUCCESS')
        threading.Thread(target=store).start()
        start = time.monotonic()
        value = result.get(timeout=5)
        elapsed = time.monotonic() - start
        self.assertEqual(value, 'pushed')
        # Push, not 0.5s polling: store at 0.2s, get returns soon after.
        self.assertLess(elapsed, 0.45)


class TransportTest(unittest.TestCase):
    def conn(self, **opts):
        opts.setdefault('visibility_timeout', 30)
        return Connection(BROKER, transport_options=opts)

    def test_put_get_ack(self):
        qname = uniq('q')
        with self.conn() as conn:
            q = Queue(qname, Exchange(qname, type='direct'),
                      routing_key=qname)
            q(conn.default_channel).declare()
            producer = conn.Producer()
            for i in range(10):
                producer.publish({'n': i}, exchange=q.exchange,
                                 routing_key=qname, declare=[q])
            chan = conn.default_channel
            self.assertEqual(chan._size(qname), 10)
            seen = []
            for _ in range(10):
                msg = chan.basic_get(qname)
                self.assertIsNotNone(msg)
                seen.append(msg.payload['n'])
                msg.ack()
            self.assertEqual(sorted(seen), list(range(10)))
            self.assertEqual(chan._size(qname), 0)
            self.assertIsNone(chan.basic_get(qname))

    def test_reject_requeue_and_drop(self):
        qname = uniq('q')
        with self.conn() as conn:
            q = Queue(qname, Exchange(qname, type='direct'),
                      routing_key=qname)
            q(conn.default_channel).declare()
            conn.Producer().publish({'n': 1}, exchange=q.exchange,
                                    routing_key=qname, declare=[q])
            chan = conn.default_channel
            msg = chan.basic_get(qname)
            msg.reject(requeue=True)
            msg2 = chan.basic_get(qname)
            self.assertIsNotNone(msg2)
            self.assertEqual(msg2.payload['n'], 1)
            msg2.reject(requeue=False)
            self.assertIsNone(chan.basic_get(qname))
            self.assertEqual(chan._size(qname), 0)

    def test_priority_order(self):
        qname = uniq('q')
        with self.conn() as conn:
            q = Queue(qname, Exchange(qname, type='direct'),
                      routing_key=qname)
            q(conn.default_channel).declare()
            producer = conn.Producer()
            producer.publish({'n': 'low'}, exchange=q.exchange,
                             routing_key=qname, declare=[q], priority=0)
            producer.publish({'n': 'high'}, exchange=q.exchange,
                             routing_key=qname, declare=[q], priority=9)
            producer.publish({'n': 'mid'}, exchange=q.exchange,
                             routing_key=qname, declare=[q], priority=5)
            chan = conn.default_channel
            order = []
            for _ in range(3):
                msg = chan.basic_get(qname)
                order.append(msg.payload['n'])
                msg.ack()
            self.assertEqual(order, ['high', 'mid', 'low'])

    def test_fanout_two_queues(self):
        exname = uniq('fan')
        q1, q2 = uniq('fq1'), uniq('fq2')
        with self.conn() as conn:
            exchange = Exchange(exname, type='fanout')
            qa = Queue(q1, exchange, routing_key='')
            qb = Queue(q2, exchange, routing_key='')
            qa(conn.default_channel).declare()
            qb(conn.default_channel).declare()
            conn.Producer().publish({'n': 'bcast'}, exchange=exchange,
                                    routing_key='', declare=[qa, qb])
            chan = conn.default_channel
            for qname in (q1, q2):
                msg = chan.basic_get(qname)
                self.assertIsNotNone(msg, qname)
                self.assertEqual(msg.payload['n'], 'bcast')
                msg.ack()

    def test_topic_routing(self):
        exname = uniq('topic')
        qname = uniq('tq')
        with self.conn() as conn:
            exchange = Exchange(exname, type='topic')
            q = Queue(qname, exchange, routing_key='stock.#')
            q(conn.default_channel).declare()
            producer = conn.Producer()
            producer.publish({'n': 1}, exchange=exchange,
                             routing_key='stock.ibm', declare=[q])
            producer.publish({'n': 2}, exchange=exchange,
                             routing_key='weather.nyc', declare=[q])
            chan = conn.default_channel
            msg = chan.basic_get(qname)
            self.assertIsNotNone(msg)
            self.assertEqual(msg.payload['n'], 1)
            msg.ack()
            self.assertIsNone(chan.basic_get(qname))

    def test_visibility_redelivery(self):
        qname = uniq('q')
        with self.conn(visibility_timeout=1,
                       visibility_check_interval=0.2) as conn:
            q = Queue(qname, Exchange(qname, type='direct'),
                      routing_key=qname)
            q(conn.default_channel).declare()
            conn.Producer().publish({'n': 7}, exchange=q.exchange,
                                    routing_key=qname, declare=[q])
            chan = conn.default_channel
            msg = chan.basic_get(qname)   # never acked
            self.assertEqual(msg.payload['n'], 7)
            self.assertIsNone(chan.basic_get(qname))
            time.sleep(1.4)
            chan.qos.restore_visible()
            msg2 = chan.basic_get(qname)
            self.assertIsNotNone(msg2, 'lease expiry must redeliver')
            self.assertEqual(msg2.payload['n'], 7)
            msg2.ack()
            self.assertEqual(chan._size(qname), 0)

    def test_concurrent_claim_no_duplicates(self):
        qname = uniq('q')
        total = 200
        with self.conn() as conn:
            q = Queue(qname, Exchange(qname, type='direct'),
                      routing_key=qname)
            q(conn.default_channel).declare()
            producer = conn.Producer()
            for i in range(total):
                producer.publish({'n': i}, exchange=q.exchange,
                                 routing_key=qname, declare=[q])
        seen = []
        lock = threading.Lock()

        def consumer():
            with self.conn() as conn:
                chan = conn.default_channel
                while True:
                    with lock:
                        if len(seen) >= total:
                            return
                    msg = chan.basic_get(qname)
                    if msg is None:
                        time.sleep(0.01)
                        continue
                    with lock:
                        seen.append(msg.payload['n'])
                    msg.ack()
        threads = [threading.Thread(target=consumer) for _ in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=30)
        self.assertEqual(sorted(seen), list(range(total)),
                         'duplicates or loss under concurrent claim')

    def test_large_payload_chunked(self):
        qname = uniq('q')
        big = 'y' * 1_200_000
        with self.conn() as conn:
            q = Queue(qname, Exchange(qname, type='direct'),
                      routing_key=qname)
            q(conn.default_channel).declare()
            conn.Producer().publish({'data': big}, exchange=q.exchange,
                                    routing_key=qname, declare=[q])
            chan = conn.default_channel
            msg = chan.basic_get(qname)
            self.assertEqual(msg.payload['data'], big)
            msg.ack()
            self.assertEqual(chan._size(qname), 0)

    def test_purge(self):
        qname = uniq('q')
        with self.conn() as conn:
            q = Queue(qname, Exchange(qname, type='direct'),
                      routing_key=qname)
            q(conn.default_channel).declare()
            producer = conn.Producer()
            for i in range(5):
                producer.publish({'n': i}, exchange=q.exchange,
                                 routing_key=qname, declare=[q])
            chan = conn.default_channel
            self.assertEqual(chan.queue_purge(qname), 5)
            self.assertEqual(chan._size(qname), 0)


if __name__ == '__main__':
    unittest.main()
