"""Real-server v2.2.1 check. BEAT_ADDR=127.0.0.1:5555 python3 test_real_protocol.py
Exit 0 PASS, 2 server does not speak spec v2.2.1 HELLO, 1 other failure.
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from beat_protocol import ClientV2, BatchV2, BeatV2Error  # noqa: E402

addr = os.environ.get("BEAT_ADDR", "127.0.0.1:5555")
try:
    c = ClientV2.connect(addr=addr, hello_timeout=2.0, decode="utf8")
    print("HELLO ok:", c.hello)
    c.set("real-v2-k", "v")
    print("get:", c.get("real-v2-k"))
    added = c.addsetex("real-v2-sx", 60000, "m")
    assert added in (0, 1), added  # ADDSETEX replies INT, like ADDSET
    stats = c.stats()
    assert "ops_total" in stats, stats
    print("addsetex:", added, "stats ops_total:", stats["ops_total"])
    print("incr:", c.incr("real-v2-ctr"))
    print("batch:", c.batch(BatchV2().get("real-v2-k").incr("real-v2-ctr")))
    sub = c.subscribe("real-v2-news")
    print("publish:", c.publish("real-v2-news", "hi"))
    print("push:", sub.poll(timeout=2))
    sub.close()
    c.close()
    print("PASS real-server v2.2.1")
except BeatV2Error as e:
    print(f"FAIL real-server v2.2.1 @ {addr}: [{e.code_name or e.kind}] {e}",
          file=sys.stderr)
    sys.exit(2 if e.code == 4 or e.kind in ("version", "timeout") else 1)
