"""Wave-1219 regression tests: async GAP push routing + flush lanes.

Run: python3 -m unittest test_wave1219_regressions -v
Uses the in-process mock server; no real server needed.
"""
import asyncio
import os
import struct
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)),
                                "bench"))
from beat_protocol import AsyncClientV2, BeatV2Error  # noqa: E402
from mock_protocol_server import start_mock  # noqa: E402


def push_frame(seq, payload, channel=b"news", epoch=42):
    body = (struct.pack("<H", len(channel)) + channel
            + struct.pack("<H", 0) + struct.pack("<QQ", seq, epoch)
            + payload)
    return struct.pack("<BBHI", 8, 0, 0, len(body)) + body


class AsyncGapPush(unittest.TestCase):
    def test_gap_marker_not_delivered_to_handlers(self):
        # The async _on_data push fast lane skipped the GAP-marker
        # check its _route_push_at/_pump twins have: a server
        # slow-consumer GAP push reached handlers as a normal
        # message and on_gap never fired.
        c = AsyncClientV2(decode="utf8")
        c.hello = {"max_frame_body": 1 << 20}
        got, gaps = [], []
        c.on_gap = gaps.append
        c._push_cache = [b"news", 42, 5, "news", (got.append,)]
        buf = bytearray(push_frame(6, b"hello")
                        + push_frame(7, b"\x00beat-gap\x00dropped")
                        + push_frame(8, b"world"))
        off, _ = c._on_data(buf, 0, len(buf))
        self.assertEqual(off, len(buf))
        self.assertEqual([m["message"] for m in got], ["hello", "world"])
        self.assertEqual([(g["seq"], g["gap"]) for g in gaps], [(7, True)])


class FlushLanes(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.srv, cls.port = start_mock()

    @classmethod
    def tearDownClass(cls):
        cls.srv.close()

    def run_async(self, coro_fn):
        asyncio.run(coro_fn(self.port))

    def test_gather_recycles_entries_past_64(self):
        async def main(port):
            ac = await AsyncClientV2.connect(host="127.0.0.1", port=port,
                                             decode="utf8")
            await ac.set("k", "v")
            for _ in range(2):
                out = await asyncio.gather(
                    *[ac.get("k") for _ in range(300)])
                self.assertEqual(out, ["v"] * 300)
            # Free-list cap is 1024 now: a 300-wide gather leaves
            # ~300 recycled entries, not 64 + 236 fresh allocs/round.
            self.assertGreater(len(ac._entry_free), 64)
            await ac.close()
        self.run_async(main)

    def test_quiet_and_parts_frames_share_flush(self):
        async def main(port):
            ac = await AsyncClientV2.connect(host="127.0.0.1", port=port,
                                             decode="utf8")
            big = "x" * 9000  # >= _LARGE: tuple (parts) frame
            futs = [ac.set("big", big), ac.set_quiet("q", "1"),
                    ac.get("big"), ac.publish_quiet("chan", "m"),
                    ac.incr("ctr")]
            out = await asyncio.gather(*futs)
            self.assertEqual(out[0], None)
            self.assertEqual(out[1], None)   # quiet resolves on flush
            self.assertEqual(out[2], big)
            self.assertEqual(out[3], None)
            self.assertEqual(out[4], 1)
            self.assertEqual(await ac.get("q"), "1")
            await ac.close()
        self.run_async(main)

    def test_max_pending_still_enforced(self):
        async def main(port):
            ac = await AsyncClientV2.connect(host="127.0.0.1", port=port,
                                             decode="utf8", max_pending=4)
            await ac.set("k", "v")
            futs = [ac.get("k") for _ in range(10)]
            out = await asyncio.gather(*futs, return_exceptions=True)
            overloaded = [o for o in out if isinstance(o, BeatV2Error)
                          and o.kind == "overloaded"]
            self.assertTrue(overloaded)
            await ac.close()
        self.run_async(main)

    def test_pending_mutation_teardown_maybe_committed(self):
        # _flush no longer stamps written=True per entry; pending
        # entries must still fail as MAYBE_COMMITTED on teardown.
        async def main(port):
            ac = await AsyncClientV2.connect(host="127.0.0.1", port=port,
                                             decode="utf8")
            futs = [ac.set("k", "v") for _ in range(50)]
            ac._flush()  # all 50 now pending/written, none answered yet
            ac._teardown(BeatV2Error("io", "beat v2: boom"))
            out = await asyncio.gather(*futs, return_exceptions=True)
            states = {o.execution_state for o in out
                      if isinstance(o, BeatV2Error)}
            self.assertEqual(states, {"MAYBE_COMMITTED"})
        self.run_async(main)


if __name__ == "__main__":
    unittest.main()
