"""Audit regression tests (2026-12-14): bugs found reading the full
Python SDK, each pinned so it cannot come back.

Run: python3 -m unittest test_audit_regressions -v
Uses the in-process mock servers; no real server needed.
"""
import asyncio
import os
import struct
import sys
import threading
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)),
                                "bench"))
import beat_protocol as beat_v2  # noqa: E402
from beat_protocol import (BatchV2, BeatV2Error, ClientV2, PoolV2,  # noqa: E402
                     AsyncClientV2, AsyncPoolV2)
from mock_protocol_server import start_mock  # noqa: E402




class V2Unit(unittest.TestCase):
    LIM = {"max_key": 1024, "max_value_to_server": 1048576,
           "max_frame_body_to_server": 16777216,
           "max_push_payload": 262144}

    def test_bool_rejected(self):
        with self.assertRaises(BeatV2Error):
            beat_v2.to_bytes(True)
        with self.assertRaises(BeatV2Error):
            beat_v2.build_ext(durability=True)
        with self.assertRaises(BeatV2Error):
            beat_v2.encode_op({"name": "expire", "key": "k",
                               "ttl_ms": True}, self.LIM)

    def test_encode_validation_is_sdk_error(self):
        cases = [
            lambda: beat_v2.encode_frame(2, b"k" * 70000),
            lambda: beat_v2.encode_frame(300),
            lambda: beat_v2.encode_frame(2, b"k", corr_id=-1),
            lambda: beat_v2.encode_op({"name": "get"}, self.LIM),
            lambda: beat_v2.encode_op(
                {"name": "members", "key": "k", "cursor": -1}, self.LIM),
            lambda: beat_v2.encode_op(
                {"name": "mget", "keys": "abc"}, self.LIM),
            lambda: BatchV2().addset("k", b"m" * 70000),
            lambda: BatchV2().get(b"k" * 70000),
            lambda: BatchV2().gets("abc"),
        ]
        for fn in cases:
            with self.assertRaises(BeatV2Error):
                fn()

    def test_encode_op_uppercase_name(self):
        frame = beat_v2.encode_op({"name": "GET", "key": "k"}, self.LIM)
        self.assertEqual(frame, beat_v2.encode_frame(beat_v2.OP["GET"],
                                                     b"k"))

    def test_convert_any_length_checks(self):
        for typ, body in ((2, b"\x01\x02"), (3, b""), (3, b"\x02")):
            frame = beat_v2.Frame(typ, 0, None, None, body, 8 + len(body))
            with self.assertRaises(BeatV2Error):
                beat_v2.convert("any", frame, False)

    def test_bad_utf8_is_protocol_error(self):
        body = struct.pack("<IHB", 1, 1, 0xFF) + struct.pack("<BI", 1, 1) \
            + b"v"
        with self.assertRaises(BeatV2Error):
            beat_v2.parse_map_body(body)

    def test_lazy_results_indexing_and_mutation(self):
        lr = beat_v2.LazyResults(3, bytes([2, 2, 2]), None, False)
        for i, v in enumerate((b"a", b"b", b"c")):
            lr._put(i, v, 0, 1, 1)
        self.assertEqual(lr[-1], (True, b"c"))
        with self.assertRaises(IndexError):
            lr[-4]
        with self.assertRaises(IndexError):
            lr[3]
        lr[0] = (True, b"z")
        self.assertEqual(lr.values(), [b"z", b"b", b"c"])
        lr.append((True, b"d"))
        self.assertEqual([v for _ok, v in lr], [b"z", b"b", b"c", b"d"])
        lr[0:1] = [(True, b"q")]
        self.assertEqual(lr.values(), [b"q", b"b", b"c", b"d"])

    def test_batch_atomic_on_bad_key(self):
        b = BatchV2().set("k", b"x" * 9000)  # parts mode
        before = len(b)
        with self.assertRaises(BeatV2Error):
            b.gets(["a", ""])
        self.assertEqual(len(b), before)
        b2 = BatchV2()
        with self.assertRaises(BeatV2Error):
            b2.sets([("a", "1"), ("", "2")])
        self.assertEqual(len(b2), 0)

    def test_batch_op_dict_copied(self):
        b = BatchV2()
        d = {"name": "subscribe", "channel": "c"}
        b.add(d)
        d["name"] = "get"  # must not rename past BATCH legality
        self.assertEqual(b.ops[0]["name"], "subscribe")

    def test_hello_no_silent_truncation(self):
        with self.assertRaises(BeatV2Error):
            beat_v2.encode_hello_request(client_id=b"x" * 17)


class V2Mock(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.srv, cls.port = start_mock("v2")

    @classmethod
    def tearDownClass(cls):
        cls.srv.close()

    def client(self, **kw):
        return ClientV2.connect(port=self.port, timeout=5, **kw)

    def test_empty_batch_and_pipeline(self):
        # Empty BATCH used to spin at 100% CPU in the sendmsg loop.
        c = self.client()
        self.assertEqual(c.batch(BatchV2()).values(), [])
        self.assertEqual(c.pipeline(BatchV2(), barrier=True).values(), [])
        self.assertEqual(c.get_many([]), [])
        self.assertEqual(c.set_many([]), 0)
        c.close()

    def test_hot_cache_type_and_mutation(self):
        c = self.client()
        c.set(1, "x")
        with self.assertRaises(BeatV2Error):
            c.set(True, "x")
        ba = bytearray(b"hello")
        c.set("bak", ba)
        ba[:] = b"world"
        c.set("bak", ba)
        self.assertEqual(c.get("bak"), b"world")
        c.close()

    def test_mget_string_keys_rejected(self):
        c = self.client()
        with self.assertRaises(BeatV2Error):
            c.mget("ab")
        with self.assertRaises(BeatV2Error):
            c.get_many("ab")
        c.close()

    def test_get_string_decode_client(self):
        c = self.client(decode="utf8")
        c.set("gs", "v")
        self.assertEqual(c.get_string("gs"), "v")
        c.close()

    def test_members_meta_rejected_and_scan(self):
        c = self.client()
        with self.assertRaises(BeatV2Error):
            c.members("s", meta=True)
        c.set("scan-a", "1")
        c.set("scan-b", "2")
        keys = c.scan("scan-")
        self.assertTrue({b"scan-a", b"scan-b"} <= set(keys))
        c.close()

    def test_two_subs_same_channel_close_one(self):
        c = self.client()
        s1 = c.subscribe("audit-chan")
        s2 = c.subscribe("audit-chan")
        c.publish("audit-chan", "m1")
        self.assertEqual(s1.poll(timeout=2)["message"], b"m1")
        self.assertEqual(s2.poll(timeout=2)["message"], b"m1")
        s1.close()
        c.publish("audit-chan", "m2")
        msg = s2.poll(timeout=2)
        self.assertIsNotNone(msg)
        self.assertEqual(msg["message"], b"m2")
        s2.close()
        c.close()

    def test_direct_and_pattern_no_duplicates(self):
        c = self.client()
        sp = c.psubscribe("audit-pat-*")
        sd = c.subscribe("audit-pat-x")
        c.publish("audit-pat-x", "hello")
        mp = sp.poll(timeout=2)
        md = sd.poll(timeout=2)
        self.assertEqual(mp["message"], b"hello")
        self.assertEqual(md["message"], b"hello")
        self.assertFalse(mp["gap"])
        self.assertFalse(md["gap"])
        # No second copies queued for either.
        self.assertIsNone(sp.poll(timeout=0.2))
        self.assertIsNone(sd.poll(timeout=0.2))
        sp.close()
        c.publish("audit-pat-x", "hello2")
        md2 = sd.poll(timeout=2)
        self.assertIsNotNone(md2)
        self.assertEqual(md2["message"], b"hello2")
        sd.close()
        c.close()

    def test_pool_double_release_and_size(self):
        with self.assertRaises(BeatV2Error):
            PoolV2(size=0, port=self.port)
        pool = PoolV2.create(size=1, port=self.port, timeout=5)
        c = pool.acquire()
        pool.release(c)
        with self.assertRaises(BeatV2Error):
            pool.release(c)
        pool.close()

    def test_async_pool_close_and_quiet_failure(self):
        async def run():
            pool = await AsyncPoolV2.create(size=1, port=self.port,
                                            timeout=5)
            await pool.close()
            with self.assertRaises(BeatV2Error):
                await pool.get("k")

            ac = await AsyncClientV2.connect(port=self.port, timeout=5)
            await ac.set("qk", "v")
            # Server-side death: close the raw socket underneath and
            # let the reader notice, then a quiet write must fail,
            # not report success.
            ac._sock.shutdown(2)
            ac._sock.close()
            await asyncio.sleep(0.1)
            with self.assertRaises(BeatV2Error):
                await asyncio.wait_for(ac.set_quiet("qk", "v2"), 2)
        asyncio.run(run())

    def test_async_plan_cache_revalidates_limits(self):
        async def run():
            ac = await AsyncClientV2.connect(port=self.port, timeout=5)
            b = BatchV2().set("plan-k", "v" * 100)
            self.assertEqual((await ac.pipeline(b)).values(), [None])
            ac.hello = dict(ac.hello)
            ac.hello["max_value_to_server"] = 10
            ac._lim_cache = None
            ac._plan_fp = None  # as _check_hello does on reconnect
            with self.assertRaises(BeatV2Error):
                await ac.pipeline(b)
            await ac.close()
        asyncio.run(run())

    def test_pipeline_generator_ops(self):
        c = self.client()
        c.set("gen-k", "v")
        res = c.pipeline(iter([{"name": "get", "key": "gen-k"}]))
        self.assertEqual(res.values(), [b"v"])
        c.close()


if __name__ == "__main__":
    unittest.main()
