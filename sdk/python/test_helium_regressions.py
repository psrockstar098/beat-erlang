"""Helium-wave regression tests (2026-12-21): bounded queues by
default, pipeline/batch slot accounting, pending cleanup.

Run: python3 -m unittest test_helium_regressions -v
Uses the in-process mock server; no real server needed.
"""
import asyncio
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)),
                                "bench"))
from beat_protocol import (BatchV2, BeatV2Error, ClientV2,  # noqa: E402
                           AsyncClientV2)
from mock_protocol_server import start_mock  # noqa: E402


class HeliumMock(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.srv, cls.port = start_mock("v2")

    @classmethod
    def tearDownClass(cls):
        cls.srv.close()

    def test_defaults_bounded_none_opts_out(self):
        c = AsyncClientV2(port=self.port)
        self.assertEqual(c.max_pending, 16384)
        self.assertEqual(c.max_write_buffer, 64 * 1024 * 1024)
        c = AsyncClientV2(port=self.port, max_pending=None,
                          max_write_buffer=None)
        self.assertIsNone(c.max_pending)
        self.assertIsNone(c.max_write_buffer)

    def test_pipeline_and_batch_count_subop_slots(self):
        async def run():
            ac = await AsyncClientV2.connect(port=self.port, timeout=5,
                                             max_pending=4)
            await ac.set("h-k", "v")
            # 5 sub-ops > cap 4: rejected whole, nothing sent;
            # pipeline/batch surface it as per-op results.
            out = await ac.pipeline(
                BatchV2().get("h-k").get("h-k").get("h-k")
                .get("h-k").get("h-k"))
            self.assertTrue(all(not ok and err.kind == "overloaded"
                                for ok, err in out))
            out = await ac.batch(
                BatchV2().get("h-k").get("h-k").get("h-k")
                .get("h-k").get("h-k"))
            self.assertTrue(all(not ok and err.kind == "overloaded"
                                for ok, err in out))
            self.assertEqual(ac.pending_count, 0)
            # At the cap it runs, and slots return to 0 after.
            out = await ac.pipeline(BatchV2().get("h-k").get("h-k").get("h-k").get("h-k"))
            self.assertEqual(out.values(), [b"v"] * 4)
            self.assertEqual(ac.pending_count, 0)
            out = await ac.batch(BatchV2().get("h-k").get("h-k").get("h-k").get("h-k"))
            self.assertEqual(out.values(), [b"v"] * 4)
            self.assertEqual(ac.pending_count, 0)
            await ac.close()
        asyncio.run(run())

    def test_pending_cleanup_after_burst(self):
        async def run():
            ac = await AsyncClientV2.connect(port=self.port, timeout=5)
            await ac.set("h-b", "v")
            out = await asyncio.gather(
                *[ac.get("h-b") for _ in range(600)])
            self.assertEqual(out, [b"v"] * 600)
            self.assertEqual(ac.pending_count, 0)
            # Consumed entries dropped their refs; no settled
            # frame/future is retained in the pending list.
            self.assertTrue(all(en is None
                                for en in ac._pending[:ac._head]))
            await ac.close()
        asyncio.run(run())

    def test_subscription_default_queue_bounded(self):
        c = ClientV2.connect(port=self.port, timeout=5)
        sub = c.subscribe("helium-chan")
        self.assertEqual(sub._max_queue, 1024)
        sub.close()
        c.close()


if __name__ == "__main__":
    unittest.main()
