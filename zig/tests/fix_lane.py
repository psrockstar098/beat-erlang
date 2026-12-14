#!/usr/bin/env python3
"""Regression tests: large-reply stall, burst push loss, WAL levels.

- Large GET (256 KiB) must not pace in ~40 ms delayed-ACK quanta
  (was 164 ms median with 32 KiB effective SO_SNDBUF + 64 KiB
  send cap; now sub-ms on loopback, assert < 20 ms).
- Burst PUBLISH (50k pipelined) to a fast v1 subscriber:
  delivered == queued, no silent loss.
- Slow v1 subscriber: error line flushed, then disconnect
  instead of silently dropping; PUBLISH count falls to 0.
- Slow v2 subscriber (small --push-queue-bytes): GAP push
  reaches on_gap before close, loss countable, stats count
  the overflow/gap. Default cap is 16 MiB/conn + 256 MiB
  global, so the 50k burst fits without pacing.
- Kill-9 per durability level: L2/L3 acked writes survive an
  immediate SIGKILL; L0/L1 survive after the ~2 ms WAL sync
  tick (300 ms wait here). L0/L1 immediate-kill loss is allowed
  by spec and not asserted either way.

Usage: fix_lane.py [path-to-beat-zig]
Exit 1 on failure.
"""
import os
import signal
import socket
import statistics
import subprocess
import sys
import tempfile
import threading
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "sdk", "python"))
import beat_v2  # noqa: E402

BIN = sys.argv[1] if len(sys.argv) > 1 else "zig-out/bin/beat-zig"
BASE_PORT = 17701


def start(port, data, extra=("--workers", "2", "--epoll", "--snapshot-secs", "0")):
    proc = subprocess.Popen(
        [BIN, "--port", str(port), "--data-dir", data, *extra],
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    for _ in range(200):
        try:
            sock = socket.create_connection(("127.0.0.1", port), timeout=0.2)
            sock.close()
            return proc
        except OSError:
            if proc.poll() is not None:
                print(proc.stdout.read())
                raise SystemExit("server died")
            time.sleep(0.05)
    raise SystemExit("server did not listen")


def check_large_and_burst(port):
    data = tempfile.mkdtemp(prefix="beat-fixlane-")
    proc = start(port, data)
    try:
        c = beat_v2.connect_v2("127.0.0.1", port, timeout=10)
        value = b"x" * (256 * 1024)
        c.set(b"big", value)
        times = []
        for _ in range(7):
            t = time.perf_counter()
            got = c.get(b"big")
            times.append((time.perf_counter() - t) * 1000)
            assert len(got) == len(value)
        median = statistics.median(times)
        print(f"large GET 256KiB median={median:.2f}ms")
        assert median < 20, f"large-reply stall: {median:.1f}ms"
        for level in (0, 1, 2, 3):
            meta = c.set(b"dur", b"v", durability=level, meta=True)
            achieved = meta["ext"]["durability_achieved"]
            print(f"durability L{level} achieved={achieved}")
            assert achieved == level, "achieved must equal requested"
        c.close()

        # Burst to a fast subscriber.
        sub = socket.create_connection(("127.0.0.1", port), timeout=10)
        sf = sub.makefile("rb")
        sub.sendall(b"SUBSCRIBE burst\n")
        assert sf.readline().strip() == b"+OK 1"
        got = [0]
        stop = [False]

        def reader():
            # Raw recv counting: readline per message is slower
            # than the server and makes this reader the slow
            # subscriber it is not testing. Count the full
            # delivery line (the first one has no preceding \n
            # in this stream: readline ate the +OK line), with a
            # carry tail so a line split across recvs counts once.
            pat = b"! burst hello-burst-message\n"
            carry = b""
            while not stop[0]:
                try:
                    chunk = sub.recv(262144)
                except OSError:
                    break
                if not chunk:
                    break
                data = carry + chunk
                got[0] += data.count(pat) - carry.count(pat)
                carry = data[-(len(pat) - 1):]

        threading.Thread(target=reader, daemon=True).start()
        pub = socket.create_connection(("127.0.0.1", port), timeout=30)
        n = 50000
        pub.sendall(b"PUBLISH burst hello-burst-message\n" * n)
        pf = pub.makefile("rb")
        queued = 0
        for _ in range(n):
            line = pf.readline()
            assert line, "publisher connection closed"
            queued += int(line[1:])
        deadline = time.time() + 15
        while got[0] < queued and time.time() < deadline:
            time.sleep(0.05)
        print(f"burst pub={n} queued={queued} delivered={got[0]}")
        assert queued == n and got[0] == n, "burst silent loss"
        stop[0] = True
        sub.close()
        pub.close()

        # Slow subscriber: never reads; server must disconnect it.
        slow = socket.create_connection(("127.0.0.1", port), timeout=10)
        slow.sendall(b"SUBSCRIBE slow\n")
        time.sleep(0.3)  # let subscription land; do not read
        pub = socket.create_connection(("127.0.0.1", port), timeout=30)
        pf = pub.makefile("rb")
        msg = b"PUBLISH slow " + b"y" * 4000 + b"\n"
        last = None
        # 16 MiB per-connection cap / ~4 KiB lines: overflow
        # after ~4.2k queued; allow headroom for kernel drain.
        for _ in range(9000):
            pub.sendall(msg)
            last = int(pf.readline()[1:])
            if last == 0:
                break
        print(f"slow subscriber: final PUBLISH count={last}")
        assert last == 0, "slow subscriber never disconnected"
        slow.settimeout(10)
        closed = False
        saw_error = False
        try:
            while True:
                chunk = slow.recv(262144)
                if not chunk:
                    closed = True
                    break
                if b"-ERR slow consumer" in chunk:
                    saw_error = True
        except (ConnectionResetError, socket.timeout):
            closed = True
        print(f"slow v1: error_line={saw_error} closed={closed}")
        assert saw_error, "slow v1 subscriber got no error line before close"
        assert closed, "slow subscriber socket not closed by server"
        slow.close()
        pub.close()
    finally:
        proc.kill()
        proc.wait()


def check_v2_gap(port):
    """Overflow past a small configured cap: GAP push must reach
    on_gap (flushed before close), with seq past the first drop,
    and STATS must count overflow+gap. No silent loss."""
    data = tempfile.mkdtemp(prefix="beat-fixlane-gap-")
    proc = start(port, data, extra=(
        "--workers", "2", "--epoll", "--snapshot-secs", "0",
        "--push-queue-bytes", "300000",
        "--push-total-bytes", "300000"))
    try:
        gaps = []
        sub = beat_v2.connect_v2("127.0.0.1", port, timeout=10,
                                 on_gap=lambda m: gaps.append(m))
        subscription = sub.subscribe("gapchan")
        pub = beat_v2.connect_v2("127.0.0.1", port, timeout=30)
        payload = b"z" * 4000
        queued = 0
        for _ in range(2000):  # ~8 MB vs 300 KB cap: must overflow
            queued += pub.publish("gapchan", payload)
        print(f"gap test: publish queued sum={queued}/2000")
        assert queued < 2000, "overflow never signalled to publisher"
        got = 0
        last_seq = 0
        deadline = time.time() + 20
        while time.time() < deadline and not gaps:
            msg = subscription.poll(timeout=2)
            if msg is None:
                if sub.closed:
                    break
                continue
            got += 1
            last_seq = msg["seq"]
        print(f"gap test: delivered={got} last_seq={last_seq} "
              f"gaps={[(g['seq'], g['gap']) for g in gaps]} "
              f"closed={sub.closed}")
        assert gaps, "on_gap never fired before close"
        assert gaps[0]["gap"] is True
        assert gaps[0]["seq"] > last_seq + 1, "gap seq must skip dropped"
        stats = pub.stats()
        print(f"gap stats: overflows={stats.get('push_overflows_total')} "
              f"gaps={stats.get('push_gaps_total')} "
              f"cap={stats.get('push_queue_bytes')} "
              f"inflight={stats.get('push_inflight_bytes')}")
        assert stats["push_overflows_total"] >= 1
        assert stats["push_gaps_total"] >= 1
        assert stats["push_queue_bytes"] == 300000
        sub.close()
        pub.close()
    finally:
        proc.kill()
        proc.wait()


def check_kill9(port, level, wait_ms):
    data = tempfile.mkdtemp(prefix="beat-fixlane-kill9-")
    proc = start(port, data)
    c = beat_v2.connect_v2("127.0.0.1", port, timeout=10)
    for i in range(50):
        c.set(b"k%d" % i, b"v%d" % i, durability=level)
    c.close()
    if wait_ms:
        time.sleep(wait_ms / 1000)
    proc.send_signal(signal.SIGKILL)
    proc.wait()
    proc = start(port, data)
    try:
        c = beat_v2.connect_v2("127.0.0.1", port, timeout=10)
        survived = sum(1 for i in range(50) if c.get(b"k%d" % i) == b"v%d" % i)
        c.close()
    finally:
        proc.kill()
        proc.wait()
    print(f"kill9 L{level} wait={wait_ms}ms survived={survived}/50")
    assert survived == 50, f"L{level} acked writes lost"


if __name__ == "__main__":
    check_large_and_burst(BASE_PORT)
    check_v2_gap(BASE_PORT + 5)
    check_kill9(BASE_PORT + 1, 2, 0)
    check_kill9(BASE_PORT + 2, 3, 0)
    check_kill9(BASE_PORT + 3, 1, 300)
    check_kill9(BASE_PORT + 4, 0, 300)
    print("fix_lane: all ok")
