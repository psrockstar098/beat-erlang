"""BEAT v2.2.1 Python SDK tests: golden vectors + mock integration.
Run: python3 -m unittest test_beat_protocol -v   (real server: test_real_protocol.py)
"""
import asyncio
import os
import struct
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)),
                                "bench"))
from beat_protocol import (  # noqa: E402
    OP, FEATURE, encode_frame, decode_frame, build_ext, encode_hello_request,
    decode_hello_reply, parse_error_body, parse_push_body, parse_array_body,
    ClientV2, PoolV2, BatchV2, AsyncClientV2, AsyncPoolV2, connect_auto,
    BeatV2Error, idempotency_key, maybe_install_uvloop)
import beat_protocol as _bv2  # noqa: E402
from mock_protocol_server import start_mock  # noqa: E402


class Golden(unittest.TestCase):
    def test_get_frame(self):
        self.assertEqual(encode_frame(OP["GET"], b"k").hex(),
                         "02000100010000006b")

    def test_set_frame(self):
        self.assertEqual(encode_frame(OP["SET"], b"k", b"v").hex(),
                         "03000100020000006b76")

    def test_incrby_frame(self):
        self.assertEqual(
            encode_frame(OP["INCRBY"], b"k", struct.pack("<q", -2)).hex(),
            "06000100090000006bfeffffffffffffff")

    def test_has_id_frame(self):
        self.assertEqual(
            encode_frame(OP["GET"], b"k", corr_id=0x01020304).hex(),
            "0202010001000000040302016b")

    def test_quiet_set(self):
        self.assertEqual(encode_frame(OP["SET"], b"k", b"v", quiet=True).hex(),
                         "03010100020000006b76")

    def test_durability_ext(self):
        ext = build_ext(durability=3)
        self.assertEqual(ext.hex(), "060001010003")
        self.assertEqual(encode_frame(OP["SET"], b"k", b"v", ext=ext).hex(),
                         "03100100080000000600010100036b76")

    def test_deadline_idempotency_ext(self):
        ext = build_ext(deadline_ms=250,
                        idempotency_key=bytes([0xAB] * 16))
        self.assertEqual(ext.hex(), "1c00" + "020400fa000000" + "031000" +
                         "ab" * 16)

    def test_hello_request(self):
        f = encode_hello_request()
        self.assertEqual(f.hex(),
                         "000000003a000000" + "02000200" + "ff030000" +
                         "00000000" + "00000001" + "00001000" + "00000400" +
                         "00" * 16 + "020700" + b"beat-py".hex() +
                         "030500" + b"0.2.0".hex())

    def test_hello_reply(self):
        body = bytes.fromhex(
            "0200" + "ff030000" + "00040000" + "00001000" + "00000001" +
            "10270000" + "00040000" + "00000001" + "00000400" +
            "01" + "03" + "00" + "00" + "2a00000000000000" + "005c2605")
        self.assertEqual(len(body), 50)
        h = decode_hello_reply(body)
        self.assertEqual((h["proto"], h["features"], h["max_key"],
                          h["max_value"], h["max_frame_body"],
                          h["max_batch_ops"], h["default_durability"],
                          h["max_durability"], h["auth_required"],
                          h["server_epoch"], h["idempotency_window_ms"]),
                         (2, 0x3FF, 1024, 1048576, 16777216, 10000, 1, 3,
                          False, 42, 86400000))

    def test_int_reply(self):
        f = decode_frame(bytes.fromhex("02000000080000002a00000000000000"))
        self.assertEqual(struct.unpack("<q", f.body)[0], 42)
        self.assertEqual(f.consumed, 16)

    def test_error_reply(self):
        frame = bytes.fromhex("070000000f000000" + "0500" + "00" + "00" +
                              "0700" + "02" + "0400" + "04000000" + "6e6f")
        e = parse_error_body(decode_frame(frame).body)
        self.assertEqual((e.code, e.code_name, e.execution_state,
                          e.maybe_committed, e.details["missing_features"],
                          e.server_message),
                         (5, "FEATURE", "NOT_EXECUTED", False, 4, "no"))

    def test_push_body(self):
        body = bytes.fromhex("0400" + "6e657773" + "0000" +
                             "0100000000000000" + "2a00000000000000" + "6869")
        m = parse_push_body(body, decode=True)
        self.assertEqual((m["channel"], m["pattern"], m["seq"], m["epoch"],
                          m["message"]), ("news", None, 1, 42, "hi"))

    def test_array_body(self):
        body = bytes.fromhex("03000000" + "01" + "01000000" + "61" +
                             "00" + "00000000" + "02" + "08000000" +
                             "0300000000000000")
        self.assertEqual(parse_array_body(body, decode=True), ["a", None, 3])

    def test_batch_envelope(self):
        sub = encode_frame(OP["GET"], b"a") + encode_frame(OP["INCR"], b"b")
        f = encode_frame(OP["BATCH"], None, sub, batch=True)
        self.assertEqual(f.hex(), "1704000012000000" +
                         "020001000100000061" + "050001000100000062")

    def test_codec_rejects(self):
        self.assertIsNone(decode_frame(bytes.fromhex("02000100")))
        with self.assertRaises(BeatV2Error):
            decode_frame(bytes.fromhex("0280000000000000"))  # reserved flag
        with self.assertRaises(BeatV2Error):
            decode_frame(bytes.fromhex("0204000000000000"))  # MORE on INT


class Integration(unittest.TestCase):
    def setUp(self):
        self.srv, self.port = start_mock()

    def tearDown(self):
        self.srv.close()

    def client(self, **kw):
        return ClientV2.connect(port=self.port, **kw)

    def test_basic_binary_namespaces(self):
        c = self.client()
        self.assertEqual(c.hello["proto"], 2)
        self.assertTrue(c.hello["features"] & FEATURE["BATCH"])
        self.assertIsNone(c.get("missing"))
        binv = bytes([0, 1, 2, 250, 10, 32, 255])
        c.set("bin", binv)
        self.assertEqual(c.get("bin"), binv)
        c.set("empty", b"")
        self.assertEqual(c.get("empty"), b"")  # VALUE len0 != NULL
        self.assertEqual(c.incr("n"), 1)
        self.assertEqual(c.incrby("n", 41), 42)
        self.assertEqual(c.decrby("n", 2), 40)
        self.assertEqual((c.delete("n"), c.delete("n")), (1, 0))
        self.assertEqual(c.ping(b"echo"), b"echo")
        c.close()

    def test_sets_members_expire(self):
        c = self.client(decode="utf8")
        self.assertEqual((c.addset("s", "b"), c.addset("s", "b")), (1, 0))
        c.addset("s", "a")
        c.addset("s", "c")
        self.assertEqual(c.card("s"), 3)
        self.assertTrue(c.hasset("s", "a"))
        page = c.members_page("s", 0, 2)
        self.assertEqual((page["items"], page["next_cursor"]), (["a", "b"], 2))
        self.assertEqual(c.members("s"), ["a", "b", "c"])
        self.assertEqual(c.delset("s", "b"), 1)
        c.setex("temp", 60000, "v")
        self.assertEqual(c.get("temp"), "v")
        self.assertTrue(0 < c.ttl("temp") <= 60000)
        self.assertEqual(c.ttl("nope"), -2)
        self.assertTrue(c.expire("temp", 60000))
        self.assertFalse(c.expire("nope", 60000))
        with self.assertRaises(BeatV2Error):
            c.expire("temp", 0)
        c.close()

    def test_hash_mget_mset_scan_stats(self):
        c = self.client(decode="utf8")
        c.hset("h", "f1", "v1")
        c.hset("h", "f2", "v2")
        self.assertEqual(c.hget("h", "f1"), "v1")
        self.assertIsNone(c.hget("h", "zz"))
        self.assertEqual(c.hlen("h"), 2)
        self.assertEqual(c.hgetall("h"), {"f1": "v1", "f2": "v2"})
        self.assertEqual(c.hincrby("h", "count", 5), 5)
        self.assertEqual(c.hdel("h", "f2"), 1)
        self.assertEqual(c.mset([("a", "1"), ("b", "2")]), 2)
        self.assertEqual(c.mget(["a", "missing", "b"]), ["1", None, "2"])
        self.assertIn("a", c.scan_page("", 0, 100)["items"])
        self.assertGreaterEqual(c.stats()["keys"], 2)
        c.close()

    def test_pipeline_batch_quiet(self):
        c = self.client(decode="utf8")
        r = c.pipeline(BatchV2().set("k", "v").get("k").incr("n").get("missing"))
        self.assertEqual(r, [(True, None), (True, "v"), (True, 1),
                             (True, None)])
        b = c.batch(BatchV2().set("k2", "v2").get("k2")
                    .set("quiet-key", "q", quiet=True).incr("n"))
        self.assertEqual(b, [(True, None), (True, "v2"), (True, None),
                             (True, 2)])
        self.assertEqual(c.get("quiet-key"), "q")
        with self.assertRaises(BeatV2Error):
            c.batch([{"name": "subscribe", "channel": "x"}])
        c.close()

    def test_batch_more_splitting(self):
        srv, port = start_mock(max_frame_body=64)
        try:
            c = ClientV2.connect(port=port, decode="utf8")
            c.set("big", "x" * 40)
            b = c.batch(BatchV2().get("big").get("big").get("big"))
            self.assertEqual(len(b), 3)
            self.assertTrue(all(ok and len(v) == 40 for ok, v in b))
            c.close()
        finally:
            srv.close()

    def test_quiet_durability_idempotency(self):
        c = self.client(decode="utf8")
        c.set("q", "1", quiet=True)
        self.assertEqual(c.get("q"), "1")
        meta = c.set("d", "v", durability=3, meta=True)
        self.assertEqual(meta["ext"]["durability_achieved"], 3)
        key = idempotency_key()
        self.assertEqual(c.incrby("ctr", 5, idempotency_key=key), 5)
        self.assertEqual(c.incrby("ctr", 5, idempotency_key=key), 5)
        with self.assertRaises(BeatV2Error) as cm:
            c.incrby("ctr", 7, idempotency_key=key)
        self.assertEqual(cm.exception.code_name, "IDEMPOTENCY_CONFLICT")
        self.assertEqual(cm.exception.execution_state, "NOT_EXECUTED")
        with self.assertRaises(BeatV2Error):
            c.get("q", quiet=True)
        with self.assertRaises(BeatV2Error):
            c.mset([("a", "1")], idempotency_key=key)
        c.close()

    def test_feature_gating(self):
        srv, port = start_mock(features=FEATURE["PUSH_SAME_CONN"])
        try:
            c = ClientV2.connect(port=port)
            c.set("k", "v")
            with self.assertRaises(BeatV2Error) as cm:
                c.set("k", "v", quiet=True)
            self.assertEqual(cm.exception.code_name, "FEATURE")
            self.assertEqual(cm.exception.execution_state, "NOT_EXECUTED")
            with self.assertRaises(BeatV2Error):
                c.batch(BatchV2().get("k"))
            with self.assertRaises(BeatV2Error):
                c.hset("h", "f", "v")
            c.close()
        finally:
            srv.close()

    def test_pubsub(self):
        c = self.client(decode="utf8")
        sub = c.subscribe("news")
        self.assertEqual(c.publish("news", "hello"), 1)
        msg = sub.poll(timeout=2)
        self.assertEqual((msg["channel"], msg["message"], msg["seq"],
                          msg["gap"]), ("news", "hello", 1, False))
        self.assertIsNone(c.get("x"))  # replies still demuxed
        psub = c.psubscribe("ev*")
        c.publish("events", "e1")
        pmsg = psub.poll(timeout=2)
        self.assertEqual(pmsg["pattern"], "ev*")
        self.assertEqual(c.channels("n*"), ["news"])
        sub.close()
        psub.close()
        self.assertEqual(c.publish("news", "after"), 0)
        c.close()

    def test_pool_pipeline100(self):
        pool = PoolV2.create(size=4, port=self.port, decode="utf8")
        for i in range(64):
            pool.set(f"k{i}", f"v{i}")
        self.assertEqual([pool.get(f"k{i}") for i in range(64)],
                         [f"v{i}" for i in range(64)])
        b = BatchV2()
        for _ in range(100):
            b.incr("pipe-ctr")
        r = pool.pipeline(b)
        self.assertEqual(r[99], (True, 100))
        pool.close()

    def test_limits(self):
        c = self.client()
        with self.assertRaises(BeatV2Error):
            c.set("k", b"x" * (1024 * 1024 + 1))
        with self.assertRaises(BeatV2Error):
            c.set("x" * 1025, "v")
        with self.assertRaises(BeatV2Error):
            c.publish("ch", b"x" * (256 * 1024 + 1))
        c.set("max", b"\x07" * (1024 * 1024))
        self.assertEqual(len(c.get("max")), 1024 * 1024)
        c.close()

    def test_auth(self):
        srv, port = start_mock(auth_token="s3cret")
        try:
            with self.assertRaises(BeatV2Error):
                ClientV2.connect(port=port, auth_token="s3cret")
            c = ClientV2.connect(port=port, auth_token="s3cret",
                                 allow_insecure_auth=True)
            c.set("k", "v")
            self.assertEqual(c.get("k"), b"v")
            c.close()
            with self.assertRaises(BeatV2Error) as cm:
                ClientV2.connect(port=port, auth_token="wrong",
                                 allow_insecure_auth=True)
            self.assertEqual(cm.exception.code_name, "UNAUTHENTICATED")
        finally:
            srv.close()

    def test_v1_fallback(self):
        srv, port = start_mock(mode="v1")
        try:
            with self.assertRaises(BeatV2Error):
                ClientV2.connect(port=port, hello_timeout=0.3)
            c = connect_auto(port=port, hello_timeout=0.3,
                             allow_v1_fallback=True)
            import beat as beat_v1
            self.assertIsInstance(c, beat_v1.Client)
            c.set("k", "v")
            self.assertEqual(c.get("k"), b"v")
            c.close()
            with self.assertRaises(BeatV2Error):
                connect_auto(port=port, hello_timeout=0.3)
        finally:
            srv.close()

    def test_reconnect_resubscribes(self):
        c = self.client(decode="utf8")
        sub = c.subscribe("news")
        c.reconnect()
        self.assertEqual(c.publish("news", "after-reconnect"), 1)
        msg = sub.poll(timeout=2)
        self.assertEqual(msg["message"], "after-reconnect")
        c.close()

    def test_correlation_id(self):
        c = self.client(decode="utf8")
        c.set("k", "v")
        r = c.get("k", id=777, meta=True)
        self.assertEqual((r["value"], r["id"]), ("v", 777))
        c.close()

    def test_async_client_pool_pubsub(self):
        async def run():
            c = await AsyncClientV2.connect(port=self.port, decode="utf8")
            await c.set("k", "v")
            self.assertEqual(await c.get("k"), "v")
            self.assertEqual(await asyncio.gather(
                *[c.incr("ac") for _ in range(50)]),
                list(range(1, 51)))
            r = await c.pipeline(BatchV2().set("a", "1").get("a").incr("ac"))
            self.assertEqual(r, [(True, None), (True, "1"), (True, 51)])
            b = await c.batch(BatchV2().get("a").incr("ac"))
            self.assertEqual(b, [(True, "1"), (True, 52)])
            sub = await c.subscribe("news")
            self.assertEqual(await c.publish("news", "hi"), 1)
            msg = await asyncio.wait_for(sub.__anext__(), 2)
            self.assertEqual(msg["message"], "hi")
            await sub.close()
            pool = await AsyncPoolV2.create(size=4, port=self.port,
                                            decode="utf8")
            vals = await asyncio.gather(
                *[pool.set(f"pk{i}", f"pv{i}") for i in range(32)])
            self.assertEqual(vals, [None] * 32)
            got = await asyncio.gather(
                *[pool.get(f"pk{i}") for i in range(32)])
            self.assertEqual(got, [f"pv{i}" for i in range(32)])
            await pool.close()
            await c.close()

        asyncio.run(run())


class LazyResultsTest(unittest.TestCase):
    def test_lazy_pipeline_batch(self):
        srv, port = start_mock()
        try:
            c = ClientV2.connect(port=port, decode="utf8")
            c.set("k", "v")
            r = c.pipeline(BatchV2().get("k").incr("n").get("missing"))
            self.assertIsInstance(r, list)
            self.assertEqual(len(r), 3)
            for _ in range(50):
                c.get("k")  # later traffic must not disturb borrowed bytes
            self.assertEqual(r, [(True, "v"), (True, 1), (True, None)])
            self.assertEqual([x[1] for x in r], ["v", 1, None])
            self.assertEqual(r[-1], (True, None))
            self.assertEqual(r[:2], [(True, "v"), (True, 1)])
            r[0] = (False, None)
            self.assertEqual(r[0], (False, None))
            b = c.batch(BatchV2().get("k").get("k"))
            self.assertEqual([x[1] for x in b], ["v", "v"])
            c.setctr("max", 9223372036854775807)
            e = c.pipeline(BatchV2().incr("max"))  # OVERFLOW per-op error
            self.assertFalse(e[0][0])
            self.assertIsInstance(e[0][1], BeatV2Error)
            c.close()
        finally:
            srv.close()


class Focus4Test(unittest.TestCase):
    """Auto-batch / bulk / quiet-barrier / sendmsg-parts architecture."""

    def test_bulk_quiet_barrier_sync(self):
        srv, port = start_mock()
        try:
            c = ClientV2.connect(port=port, decode="utf8")
            pairs = [(f"k{i}", f"v{i}") for i in range(50)]
            self.assertEqual(c.set_many(pairs), 50)
            self.assertEqual(c.get_many([k for k, _ in pairs]),
                             [v for _, v in pairs])
            self.assertEqual(c.get_many(["k0", "missing"]), ["v0", None])
            # fresh bulk-built batch, values() bulk materialization
            r = c.pipeline(BatchV2().gets([k for k, _ in pairs]))
            self.assertEqual(r.values(), [v for _, v in pairs])
            # quiet writes + barrier ack proves they landed
            c.write_pipeline(BatchV2().sets(
                [(f"q{i}", f"w{i}") for i in range(20)], quiet=True))
            self.assertEqual(c.get_many([f"q{i}" for i in range(20)]),
                             [f"w{i}" for i in range(20)])
            c.set_quiet("qk", "qv")
            c.ping()
            self.assertEqual(c.get("qk"), "qv")
            # large value rides sendmsg parts, round-trips intact
            big = b"x" * 100000
            c.write_pipeline(BatchV2().set("big", big, quiet=True))
            self.assertEqual(c.get("big"), big.decode())
            c.set_many([("big2", big)])
            self.assertEqual(len(c.get("big2")), 100000)
            # incrs bulk builder + quiet
            c.write_pipeline(BatchV2().incrs(["ctr"] * 10, quiet=True))
            self.assertEqual(c.incr("ctr"), 11)
            # poll_many drains a burst in one call
            sub = c.subscribe("burst")
            pub = BatchV2()
            for i in range(30):
                pub.publish("burst", f"m{i}", quiet=True)
            c.write_pipeline(pub)
            got = []
            while len(got) < 30:
                got.extend(sub.poll_many(30, timeout=5))
            self.assertEqual([m["message"] for m in got],
                             [f"m{i}" for i in range(30)])
            sub.close()
            c.close()
        finally:
            srv.close()

    def test_bulk_quiet_barrier_async(self):
        srv, port = start_mock()
        try:
            async def run():
                c = await AsyncClientV2.connect(port=port, decode="utf8")
                pairs = [(f"ak{i}", f"av{i}") for i in range(50)]
                self.assertEqual(await c.set_many(pairs), 50)
                self.assertEqual(await c.get_many([k for k, _ in pairs]),
                                 [v for _, v in pairs])
                await c.write_pipeline(BatchV2().sets(
                    [(f"aq{i}", "w") for i in range(20)], quiet=True))
                self.assertEqual(
                    await c.get_many([f"aq{i}" for i in range(20)]),
                    ["w"] * 20)
                await c.set_quiet("aqk", "aqv")
                await c.ping()
                self.assertEqual(await c.get("aqk"), "aqv")
                # mixed quiet + acked pipeline with barrier
                r = await c.pipeline(
                    BatchV2().set("m1", "1", quiet=True).get("m1"),
                    barrier=True)
                self.assertEqual(r.values(), [None, "1"])
                sub = await c.subscribe("aburst")
                pub = BatchV2()
                for i in range(20):
                    pub.publish("aburst", f"m{i}", quiet=True)
                await c.write_pipeline(pub)
                got = []
                while len(got) < 20:
                    got.extend(await sub.recv_many(20, timeout=5))
                self.assertEqual(len(got), 20)
                await sub.close()
                pool = await AsyncPoolV2.create(size=4, port=port,
                                                decode="utf8")
                self.assertEqual(await pool.set_many(pairs), 50)
                self.assertEqual(
                    await pool.get_many([k for k, _ in pairs]),
                    [v for _, v in pairs])
                await pool.close()
                await c.close()

            asyncio.run(run())
        finally:
            srv.close()


class OptTest(unittest.TestCase):
    """Cursor RX/TX, coalescing, deque pubsub, pool borrow paths."""

    def test_batch_reuse_reset(self):
        srv, port = start_mock()
        try:
            c = ClientV2.connect(port=port, decode="utf8")
            b = BatchV2().sets([("a", "1"), ("b", "2")])
            self.assertEqual(c.pipeline(b).values(), [None, None])
            b.reset().gets(["a", "b", "missing"])
            self.assertEqual(c.pipeline(b).values(), ["1", "2", None])
            with self.assertRaises(BeatV2Error):
                b.reset().gets(["a", ""])
            # Failed bulk build leaves the builder usable (no partial ops).
            b.reset().get("a")
            self.assertEqual(c.pipeline(b).values(), ["1"])
            big = "x" * 50000
            b.reset().set("big", big, quiet=True)
            c.write_pipeline(b)
            self.assertEqual(c.get("big"), big)
            b.reset().get("a")  # parts mode -> buffer mode after reset
            self.assertEqual(c.pipeline(b).values(), ["1"])
            c.close()
        finally:
            srv.close()

    def test_sync_pool_exhausted_and_threads(self):
        import threading
        srv, port = start_mock()
        try:
            pool = PoolV2.create(size=2, port=port, decode="utf8")
            pool.set("k", "v")
            a, b = pool.acquire(), pool.acquire()
            with self.assertRaises(BeatV2Error) as cm:
                pool.acquire(timeout=0)
            self.assertEqual(cm.exception.kind, "pool_exhausted")
            pool.release(a)
            pool.release(b)
            out, errors = [], []

            def work():
                try:
                    for _ in range(50):
                        out.append(pool.get("k"))
                except Exception as e:  # noqa: BLE001
                    errors.append(e)
            threads = [threading.Thread(target=work) for _ in range(4)]
            for t in threads:
                t.start()
            for t in threads:
                t.join()
            self.assertEqual(errors, [])
            self.assertEqual(out, ["v"] * 200)
            pool.close()
            self.assertEqual(pool.get("k"), "v")  # recreates after close
            pool.close()
        finally:
            srv.close()

    def test_sync_pubsub_large_split_and_quiet_validation(self):
        srv, port = start_mock()
        try:
            c = ClientV2.connect(port=port, decode="utf8")
            sub = c.subscribe("big-chan")
            payload = "y" * 200000  # splits across receives
            self.assertEqual(c.publish("big-chan", payload), 1)
            got = []
            while not got:
                got = sub.poll_many(1, timeout=5)
            self.assertEqual(got[0]["message"], payload)
            with self.assertRaises(BeatV2Error):
                c.set_quiet("", "v")
            with self.assertRaises(BeatV2Error):
                c.publish_quiet("ch", "z" * (256 * 1024 + 1))
            sub.close()
            c.close()
        finally:
            srv.close()

    def test_async_pubsub_drain_timeout_close_cancel(self):
        srv, port = start_mock()
        try:
            async def run():
                c = await AsyncClientV2.connect(port=port, decode="utf8")
                seen = []
                sub = await c.subscribe("burst", on_message=seen.append)
                pub = BatchV2()
                for i in range(30):
                    pub.publish("burst", f"m{i}", quiet=True)
                await c.write_pipeline(pub)
                got = []
                while len(got) < 30:
                    got.extend(await sub.recv_many(30, timeout=5))
                self.assertEqual([m["message"] for m in got],
                                 [f"m{i}" for i in range(30)])
                self.assertEqual(len(seen), 30)
                with self.assertRaises(asyncio.TimeoutError):
                    await sub.recv_many(1, timeout=0.05)
                # Cancelled waiter does not eat the next message.
                task = asyncio.ensure_future(sub.recv_many(1, timeout=5))
                await asyncio.sleep(0.05)
                task.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await task
                await c.publish("burst", "after-cancel")
                got = await sub.recv_many(1, timeout=5)
                self.assertEqual(got[0]["message"], "after-cancel")
                await sub.close()
                with self.assertRaises(StopAsyncIteration):
                    await sub.__anext__()
                # Coalesced gather + one cancelled future: FIFO aligned.
                futs = [c.incr("ctr") for _ in range(50)]
                futs[10].cancel()
                vals = await asyncio.gather(*futs, return_exceptions=True)
                self.assertIsInstance(vals[10], asyncio.CancelledError)
                self.assertEqual(
                    [v for i, v in enumerate(vals) if i != 10],
                    [i + 1 for i in range(50) if i != 10])
                self.assertEqual(await c.incr("ctr"), 51)
                await c.close()

            asyncio.run(run())
        finally:
            srv.close()

    def test_uvloop_optional(self):
        try:
            import uvloop  # noqa: F401
        except ImportError:
            self.assertFalse(maybe_install_uvloop())
        else:
            self.skipTest("uvloop installed; not installing policy in tests")


class UltraTest(unittest.TestCase):
    """Ultra pass: join builders, borrowed TX, deferred lazy storage,
    small pinned buffers, slots. Behavior must not change."""

    def test_fast_frame_arg_types(self):
        self.assertEqual(_bv2._fast_frame(2, b"k"),
                         encode_frame(OP["GET"], b"k"))
        self.assertEqual(_bv2._fast_frame(3, b"k", bytearray(b"v")),
                         encode_frame(OP["SET"], b"k", b"v"))
        self.assertEqual(_bv2._fast_frame(3, b"k", memoryview(b"v")),
                         encode_frame(OP["SET"], b"k", b"v"))
        self.assertEqual(_bv2._fast_frame(3, b"k", b"v", quiet=True),
                         encode_frame(OP["SET"], b"k", b"v", quiet=True))

    def test_lazy_results_no_borrow(self):
        r = _bv2.LazyResults(3, bytes([1, 1, 1]), bytes([1, 1, 1]),
                             False, borrow=False)
        self.assertIsNone(r._slots)
        self.assertEqual(r.values(), [None, None, None])
        self.assertEqual(r[0], (True, None))
        self.assertEqual(list(r), [(True, None)] * 3)
        r[1] = (True, "x")
        self.assertEqual(r[1], (True, "x"))
        self.assertEqual(r.values(), [None, "x", None])

    def test_shared_op_records_and_slots(self):
        b = BatchV2().get("a").get("b").set("k", "v")
        self.assertIs(b.ops[0], b.ops[1])
        c = ClientV2(port=1)
        self.assertFalse(hasattr(c, "__dict__"))
        self.assertLessEqual(len(c._rbuf), 65536)
        self.assertLessEqual(len(c._rx), 16384)
        a = AsyncClientV2(port=1)
        self.assertFalse(hasattr(a, "__dict__"))
        self.assertLessEqual(len(a._rx), 16384)

    def test_large_value_and_mset_parts_roundtrip(self):
        srv, port = start_mock()
        try:
            c = ClientV2.connect(port=port)
            big = b"y" * 300000          # > _rbuf: grow-in-place lane
            c.set("big", big)
            self.assertEqual(c.get("big"), big)
            self.assertLessEqual(len(c._rbuf), 65536)  # shrunk back
            # MSET with a large value among small ones (parts join)
            pairs = [("a", b"1"), ("big2", big), ("z", b"2")]
            self.assertEqual(c.set_many(pairs), 3)
            self.assertEqual(c.get_many(["a", "big2", "z"]),
                             [b"1", big, b"2"])
            # borrowed-TX sync pipeline/batch/write_pipeline
            r = c.pipeline(BatchV2().gets(["a", "z"]))
            self.assertEqual(r.values(), [b"1", b"2"])
            r = c.batch(BatchV2().gets(["a", "z"]))
            self.assertEqual(r.values(), [b"1", b"2"])
            c.write_pipeline(BatchV2().sets(
                [("q", b"w")], quiet=True))
            self.assertEqual(c.get("q"), b"w")
            c.close()
        finally:
            srv.close()



if __name__ == "__main__":
    unittest.main()
