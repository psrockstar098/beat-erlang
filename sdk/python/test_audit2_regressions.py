"""Audit-2 regression tests (2026-12-14): second full-SDK pass.

Run: python3 -m unittest test_audit2_regressions -v
Uses the in-process mock servers; no real server needed.
"""
import asyncio
import os
import socket
import struct
import sys
import threading
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)),
                                "bench"))
import beat  # noqa: E402
import beat_protocol as beat_v2  # noqa: E402
from beat_protocol import (BatchV2, BeatV2Error, ClientV2, PoolV2,  # noqa: E402
                     AsyncClientV2, AsyncPoolV2)
from mock_protocol_server import start_mock  # noqa: E402


class V2Unit(unittest.TestCase):
    def test_batch_add_normalizes_and_validates(self):
        b = BatchV2().add({"name": "SET", "key": "k", "value": "v"})
        self.assertTrue(b._mutation)
        self.assertEqual(list(b._expect), [1])  # ok, not any
        self.assertEqual(b.ops[0]["name"], "set")
        for bad in ({"key": "k"}, {"name": 3}, "get", None):
            with self.assertRaises(BeatV2Error, msg=repr(bad)):
                BatchV2().add(bad)

    def test_batch_incrby_overflow_is_sdk_error(self):
        for delta in (2 ** 63, -(2 ** 63) - 1):
            with self.assertRaises(BeatV2Error):
                BatchV2().incrby("k", delta)
            with self.assertRaises(BeatV2Error):
                BatchV2().decrby("k", delta)

    def test_pair_shapes_validated(self):
        # "ab" used to unpack silently as key="a", value="b".
        with self.assertRaises(BeatV2Error):
            BatchV2().sets(["ab"])
        lim = {"max_key": 1024, "max_value_to_server": 1048576,
               "max_frame_body_to_server": 16777216,
               "max_push_payload": 262144}
        with self.assertRaises(BeatV2Error):
            beat_v2.encode_op({"name": "mset", "pairs": ["ab"]}, lim)
        with self.assertRaises(BeatV2Error):
            beat_v2.feature_gate({}, 0x3FF)
        with self.assertRaises(BeatV2Error):
            beat_v2.feature_gate({"name": 1}, 0x3FF)

    def test_hello_encode_validation(self):
        with self.assertRaises(BeatV2Error):
            beat_v2.encode_hello_request(max_frame_body_recv=-1)
        with self.assertRaises(BeatV2Error):
            beat_v2.encode_hello_request(features_supported=1,
                                         features_required=2)

    def test_lazy_fail_all_include_quiet(self):
        r = beat_v2.LazyResults(2, bytes([1, 1]), bytes([1, 1]), False,
                                borrow=False)
        err = BeatV2Error("io", "boom")
        r._fail_all(err, include_quiet=True)
        self.assertEqual(r[0], (False, err))
        with self.assertRaises(BeatV2Error):
            r.values()


class V2Mock(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.srv, cls.port = start_mock("v2")

    @classmethod
    def tearDownClass(cls):
        cls.srv.close()

    def client(self, **kw):
        return ClientV2.connect(port=self.port, timeout=5, **kw)

    def test_bad_timeout_and_unknown_opt_send_nothing(self):
        c = self.client()
        c.set("t-k", "v")
        for call in (lambda: c.get("t-k", timeout="x"),
                     lambda: c.get("t-k", timeout=float("nan")),
                     lambda: c.get("t-k", bogus_opt=1),
                     lambda: c.pipeline(BatchV2().get("t-k"),
                                        timeout=-1),
                     lambda: c.batch(BatchV2().get("t-k"), timeout="x")):
            with self.assertRaises(BeatV2Error):
                call()
            # Stream stayed aligned: nothing was sent for the bad op.
            self.assertEqual(c.get("t-k"), b"v")
        with self.assertRaises(BeatV2Error):
            PoolV2(size=1, port=self.port).acquire(timeout=float("nan"))
        c.close()

    def test_subscribe_bytes_channel_and_max_queue(self):
        c = self.client()
        sub = c.subscribe(b"audit2-chan", max_queue=2)
        for i in range(4):
            c.publish("audit2-chan", f"m{i}")
        msgs = sub.poll_many(10, timeout=2)
        self.assertEqual([m["message"] for m in msgs], [b"m2", b"m3"])
        self.assertEqual(sub.dropped, 2)
        sub.close()  # used to crash on bytes channel key
        c.unsubscribe(b"audit2-chan")
        c.close()

    def test_handler_exception_keeps_stream_aligned(self):
        c = self.client()
        seen = []

        def on_msg(msg):
            seen.append(msg["message"])
            if msg["message"] == b"boom":
                raise RuntimeError("handler bug")

        sub = c.subscribe("audit2-h", on_message=on_msg)
        pub = self.client()
        pub.publish("audit2-h", "boom")
        pub.publish("audit2-h", "after")
        pub.close()
        with self.assertRaises(RuntimeError):
            sub.poll(timeout=2)
        # Queued messages still drain, in order, no re-delivery.
        self.assertEqual(sub.poll(timeout=2)["message"], b"boom")
        self.assertEqual(sub.poll(timeout=2)["message"], b"after")
        self.assertEqual(seen, [b"boom", b"after"])
        c.set("audit2-hk", "v")
        self.assertEqual(c.get("audit2-hk"), b"v")
        sub.close()
        c.close()

    def test_barrier_failure_raises_not_quiet_success(self):
        c = self.client()
        c._sock.shutdown(socket.SHUT_RDWR)
        c._sock.close()
        with self.assertRaises(BeatV2Error):
            c.write_pipeline(BatchV2().sets([("bk", "v")], quiet=True))

    def test_hello_renegotiation_clears_prepared_caches(self):
        c = self.client()
        c.set("longkey", "v")
        self.assertEqual(c.get("longkey"), b"v")
        self.assertEqual(c.get_many(["longkey"]), [b"v"])
        # Simulate a reconnect HELLO with max_key=2.
        fixed = struct.pack("<HIIIIIIII", 2, 0x3FF, 2, 1048576,
                            16777216, 10000, 1024, 16777216, 262144)
        fixed += bytes([1, 3, 0, 0]) + struct.pack("<QI", 43, 1000)
        frame = beat_v2.Frame(0, 0, None, None, fixed, 8 + len(fixed))
        c._check_hello(frame)
        with self.assertRaises(BeatV2Error):
            c.get("longkey")  # prepared frame must not ride past
        with self.assertRaises(BeatV2Error):
            c.get_many(["longkey"])
        c.close()

    def test_mget_mset_prepared_cache_correctness(self):
        c = self.client()
        keys = ["mc-a", "mc-b"]
        c.set_many([("mc-a", "1"), ("mc-b", "2")])
        self.assertEqual(c.get_many(keys), [b"1", b"2"])
        keys[0] = "mc-b"  # mutated list must miss the snapshot
        self.assertEqual(c.get_many(keys), [b"2", b"2"])
        pairs = [("mc-a", "9")]
        self.assertEqual(c.set_many(pairs), 1)
        pairs[0] = ("mc-a", "10")
        self.assertEqual(c.set_many(pairs), 1)
        self.assertEqual(c.get("mc-a"), b"10")
        ba = bytearray(b"mc-a")
        self.assertEqual(c.get_many([ba]), [b"10"])
        ba[:] = b"mc-b"
        self.assertEqual(c.get_many([ba]), [b"2"])
        c.close()

    def test_async_handler_exception_tears_down(self):
        async def run():
            ac = await AsyncClientV2.connect(port=self.port, timeout=5)
            pub = self.client()

            def bad(msg):
                raise RuntimeError("async handler bug")

            await ac.subscribe("audit2-ah", on_message=bad)
            pub.publish("audit2-ah", "x")
            await asyncio.sleep(0.3)
            self.assertTrue(ac.closed)
            with self.assertRaises(BeatV2Error):
                await ac.get("k")
            pub.close()
        asyncio.run(run())

    def test_async_barrier_failure_raises(self):
        async def run():
            ac = await AsyncClientV2.connect(port=self.port, timeout=5)
            ac._sock.shutdown(socket.SHUT_RDWR)
            ac._sock.close()
            await asyncio.sleep(0.1)
            with self.assertRaises(BeatV2Error):
                await asyncio.wait_for(
                    ac.write_pipeline(
                        BatchV2().sets([("abk", "v")], quiet=True)), 2)
        asyncio.run(run())

    def test_async_max_pending_and_max_queue(self):
        async def run():
            ac = await AsyncClientV2.connect(port=self.port, timeout=5,
                                             max_pending=2)
            await ac.set("mp-k", "v")
            f1 = ac.get("mp-k")
            f2 = ac.get("mp-k")
            f3 = ac.get("mp-k")
            with self.assertRaises(BeatV2Error) as cm:
                await f3
            self.assertEqual(cm.exception.kind, "overloaded")
            self.assertEqual(await f1, b"v")
            self.assertEqual(await f2, b"v")
            sub = await ac.subscribe("audit2-mq", max_queue=1)
            pub = self.client()
            for i in range(3):
                pub.publish("audit2-mq", f"m{i}")
            await asyncio.sleep(0.3)
            msgs = await sub.recv_many(10, timeout=2)
            self.assertEqual([m["message"] for m in msgs], [b"m2"])
            self.assertEqual(sub.dropped, 2)
            pub.close()
            await ac.close()
        asyncio.run(run())

    def test_async_pool_concurrent_do_never_exceeds_size(self):
        async def run():
            pool = AsyncPoolV2(size=2, port=self.port, timeout=5)
            out = await asyncio.gather(
                *[pool.do(lambda c: c.get("mp-k")) for _ in range(8)])
            self.assertEqual(len(out), 8)
            self.assertLessEqual(len(pool._clients), 2)
            await pool.close()
        asyncio.run(run())

    def test_async_auto_reconnect_concurrent_ops_share_dial(self):
        async def run():
            ac = await AsyncClientV2.connect(port=self.port, timeout=5,
                                             auto_reconnect=True)
            await ac.set("rc-k", "v")
            ac._sock.shutdown(socket.SHUT_RDWR)  # reader sees EOF
            await asyncio.sleep(0.2)
            self.assertTrue(ac.closed)
            out = await asyncio.gather(*[ac.get("rc-k")
                                         for _ in range(4)])
            self.assertEqual(out, [b"v"] * 4)
            await ac.close()
        asyncio.run(run())

    def test_async_many_large_parts_no_iovec_death(self):
        async def run():
            ac = await AsyncClientV2.connect(port=self.port, timeout=10)
            big = b"x" * 9000
            # 513 borrowed-part frames in one flush: sendmsg would
            # exceed IOV_MAX; the join fallback must carry them.
            out = await asyncio.gather(
                *[ac.set(f"big-{i}", big) for i in range(513)])
            self.assertEqual(len(out), 513)
            self.assertEqual(await ac.get("big-512"), big)
            await ac.close()
        asyncio.run(run())


class V1Unit(unittest.TestCase):
    def _fake_client(self, buf):
        c = object.__new__(beat.Client)
        c._buf = bytearray(buf)
        c._decode = False
        c._sock, peer = socket.socketpair()
        peer.close()
        return c

    def test_pipeline_fast_bulk_validation(self):
        c = self._fake_client(b"$-2\n")
        with self.assertRaises(beat.PipelineError):
            c._pipeline_fast(1, [beat._BULK])
        c = self._fake_client(b"+OK\n")
        # +OK for a bulk op keeps the payload, not True.
        self.assertEqual(c._pipeline_fast(1, [beat._BULK]), [b"OK"])
        c = self._fake_client(b"+OK\n$-1\n$v\n")
        self.assertEqual(
            c._pipeline_fast(3, [beat._OK, beat._BULK, beat._BULK]),
            [True, None, b"v"])


class V1Mock(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.srv, cls.port = start_mock("v1")

    @classmethod
    def tearDownClass(cls):
        cls.srv.close()

    def test_subscription_recv_zero_timeout_polls(self):
        sub = beat.subscribe(b"audit2-v1", "127.0.0.1", self.port,
                             timeout=5)
        with self.assertRaises(beat.BeatTimeout):
            sub.recv(timeout=0)
        with self.assertRaises(beat.InvalidToken):
            sub.recv(timeout=float("nan"))
        sub.close()

    def test_reply_line_cap(self):
        srv = socket.socket()
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind(("127.0.0.1", 0))
        srv.listen(1)
        port = srv.getsockname()[1]

        def serve():
            conn, _ = srv.accept()
            conn.recv(4096)
            try:
                conn.sendall(b"$" + b"x" * (2 << 20))  # no newline
            except OSError:
                pass
            conn.close()
            srv.close()

        threading.Thread(target=serve, daemon=True).start()
        c = beat.connect("127.0.0.1", port, timeout=5)
        with self.assertRaises(beat.ProtocolError):
            c.get(b"k")
        c.close()


if __name__ == "__main__":
    unittest.main()
