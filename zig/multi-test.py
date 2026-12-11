#!/usr/bin/env python3
"""Multi-core specific checks for beat-zig --workers N (run from zig/
after `zig build -j2`). The general suite is smoke-test.py, run with
BEAT_WORKERS=1 and BEAT_WORKERS=4; this file covers what only
multi-core can break:

  - many keys spread across shards, read back exact
  - pipelined FIFO: 600 mixed commands on one connection reply in
    exact order even though they execute on different reactors
  - QUIT behind pipelined cross-core work: +BYE last, then close
  - concurrent INCR on one key from 8 connections: exact total
  - CRASH with cross-core work in flight kills only that connection
  - snapshot + SIGKILL + restart (different worker count), and
    snapshot-only recovery with the WAL removed (counter/set state
    is not in the LSM, so only the snapshot can restore it)
  - two-node gossip replication with both nodes multi-core
  - SIGKILL durability of acknowledged cross-core writes

Exits non-zero on the first failure; prints PASS lines as it goes.
"""
import os
import shutil
import signal
import socket
import subprocess
import threading
import time

BIN = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                   "zig-out", "bin", "beat-zig")
BASE = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".multi-data")
SERVERS = []
WORKERS = os.environ.get("BEAT_WORKERS", "4")


def check(cond, label):
    if not cond:
        print(f"FAIL: {label}")
        raise SystemExit(1)
    print(f"PASS: {label}")


class Client:
    def __init__(self, port):
        self.s = socket.create_connection(("127.0.0.1", port), timeout=15)
        self.f = self.s.makefile("rwb", buffering=0)

    def cmd(self, line):
        self.f.write((line + "\n").encode())
        return self.f.readline().decode().strip()

    def pipeline(self, lines):
        self.f.write(("\n".join(lines) + "\n").encode())
        return [self.f.readline().decode().strip() for _ in lines]

    def close(self):
        try:
            self.s.close()
        except OSError:
            pass


def start_server(port, data_dir, extra=None, logname="server", wipe=True,
                 workers=None):
    if wipe:
        shutil.rmtree(data_dir, ignore_errors=True)
        os.makedirs(data_dir, exist_ok=True)
    log = open(os.path.join(BASE, logname + ".log"), "wb")
    args = [BIN, "--port", str(port), "--data-dir", data_dir,
            "--node", "node-" + str(port),
            "--workers", workers or WORKERS]
    if extra:
        args += extra
    p = subprocess.Popen(args, stdout=log, stderr=subprocess.STDOUT)
    SERVERS.append(p)
    deadline = time.time() + 15
    while time.time() < deadline:
        try:
            c = Client(port)
            ok = c.cmd("PING") == "+PONG"
            c.close()
            if ok:
                return p
        except OSError:
            time.sleep(0.2)
    raise RuntimeError(f"server on {port} did not come up")


def stop_server(p, sig=signal.SIGTERM):
    if p.poll() is None:
        p.send_signal(sig)
        try:
            p.wait(timeout=10)
        except subprocess.TimeoutExpired:
            p.kill()
            p.wait()


def main():
    os.makedirs(BASE, exist_ok=True)
    # Kill stale servers on our ports from an earlier run.
    out = subprocess.run(["ss", "-ltnp"], capture_output=True, text=True)
    for line in out.stdout.splitlines():
        if ":5561 " in line or ":5562 " in line:
            for pid in __import__("re").findall(r"pid=(\d+)", line):
                subprocess.run(["kill", "-9", pid], capture_output=True)
    time.sleep(1)

    srv = start_server(5561, BASE + "/a", ["--snapshot-secs", "1"],
                       logname="a")
    c = Client(5561)

    # --- Cross-shard keys: 300 keys, exact readback ---
    lines = [f"SET key{i} val{i}" for i in range(300)]
    replies = c.pipeline(lines)
    check(all(r == "+OK" for r in replies), "300 cross-shard SETs -> +OK")
    replies = c.pipeline([f"GET key{i}" for i in range(300)])
    check(replies == [f"$val{i}" for i in range(300)],
          "300 cross-shard GETs exact, in order")

    # --- Pipelined FIFO across shards: expected replies computed
    # client-side; any reordering fails the exact comparison. ---
    cmds, expected = [], []
    ctr = 0
    for i in range(200):
        cmds.append(f"SET fifo{i % 50} v{i}")
        expected.append("+OK")
        cmds.append(f"GET fifo{i % 50}")
        expected.append(f"$v{i}")
        ctr += 1
        cmds.append("INCR fifo-ctr")
        expected.append(f":{ctr}")
        if i % 10 == 0:
            cmds.append("PING")
            expected.append("+PONG")
    replies = c.pipeline(cmds)
    check(replies == expected,
          f"pipelined FIFO exact order ({len(cmds)} commands, one conn)")

    # --- QUIT behind pipelined work ---
    c2 = Client(5561)
    lines = [f"SET q{i} x" for i in range(100)] + ["QUIT"]
    replies = c2.pipeline(lines)
    check(replies[:-1] == ["+OK"] * 100 and replies[-1] == "+BYE",
          "QUIT behind 100 pipelined SETs -> +BYE last")
    check(c2.f.readline() == b"", "connection closed after +BYE")
    c2.close()

    # --- Concurrent INCR exact total ---
    def incr_worker(n):
        cc = Client(5561)
        for _ in range(n // 100):
            cc.pipeline(["INCR shared-ctr"] * 100)
        cc.close()

    threads = [threading.Thread(target=incr_worker, args=(2000,))
               for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    check(c.cmd("GET shared-ctr") == "$16000",
          "8 conns x 2000 INCR same key -> exact 16000")

    # --- CRASH with cross-core work in flight ---
    c3 = Client(5561)
    c3.f.write(("\n".join([f"SET crash{i} x" for i in range(50)] +
                           ["CRASH"]) + "\n").encode())
    try:
        while c3.f.readline():
            pass
    except OSError:
        pass
    c3.close()
    check(c.cmd("PING") == "+PONG",
          "CRASH with work in flight: server + other conns unaffected")

    # --- Snapshot + SIGKILL + restart with a different worker count ---
    check(c.cmd("SET snap-key snap-val") == "+OK", "SET snap-key")
    for _ in range(7):
        c.cmd("INCR snap-ctr")
    check(c.cmd("ADDSET snap-set m1") == "+OK", "ADDSET snap-set")
    snap = BASE + "/a/snapshot.txt"
    deadline = time.time() + 10
    while time.time() < deadline:
        if os.path.exists(snap) and os.path.getsize(snap) > 0:
            # Wait one more snapshot cycle so the writes above are in.
            time.sleep(1.5)
            break
        time.sleep(0.2)
    check(os.path.exists(snap), "snapshot file written (multi-core)")
    c.close()
    srv.send_signal(signal.SIGKILL)
    srv.wait()

    srv = start_server(5561, BASE + "/a", logname="a2", wipe=False,
                       workers="2")
    c = Client(5561)
    check(c.cmd("GET snap-key") == "$snap-val",
          "snapshot+WAL restart workers=2: GET snap-key")
    check(c.cmd("GET snap-ctr") == "$7",
          "snapshot+WAL restart workers=2: counter = 7")
    check(c.cmd("HASSET snap-set m1") == ":1",
          "snapshot+WAL restart workers=2: set member present")
    check(c.cmd("GET shared-ctr") == "$16000",
          "SIGKILL durability multi-core: shared-ctr = 16000")
    c.close()
    stop_server(srv, signal.SIGKILL)

    # Snapshot-only recovery: remove the WAL. Counter/set state is
    # not in the LSM, so only the snapshot can bring it back.
    os.remove(BASE + "/a/wal.log")
    srv = start_server(5561, BASE + "/a", logname="a3", wipe=False)
    c = Client(5561)
    check(c.cmd("GET snap-ctr") == "$7",
          "snapshot-only recovery (WAL removed): counter = 7")
    check(c.cmd("HASSET snap-set m1") == ":1",
          "snapshot-only recovery (WAL removed): set member present")
    c.close()
    stop_server(srv)

    # --- Two-node gossip, both multi-core ---
    sa = start_server(5561, BASE + "/ga", ["--peers", "127.0.0.1:5562"],
                      logname="ga")
    sb = start_server(5562, BASE + "/gb", ["--peers", "127.0.0.1:5561"],
                      logname="gb")
    ca, cb = Client(5561), Client(5562)
    # Write many keys so replication covers every shard on B.
    ca.pipeline([f"SET gkey{i} gval{i}" for i in range(100)])
    ca.cmd("INCR g-ctr")
    ca.cmd("ADDSET g-set m1")
    got = []
    deadline = time.time() + 10
    while time.time() < deadline:
        got = cb.pipeline([f"GET gkey{i}" for i in range(100)])
        if got == [f"$gval{i}" for i in range(100)]:
            break
        time.sleep(0.3)
    check(got == [f"$gval{i}" for i in range(100)],
          "gossip multi-core: 100 keys replicated A -> B")
    check(cb.cmd("GET g-ctr") == "$1", "gossip multi-core: counter on B")
    check(cb.cmd("HASSET g-set m1") == ":1", "gossip multi-core: set on B")
    ca.close()
    cb.close()
    stop_server(sa)
    stop_server(sb)

    print("ALL MULTI-CORE TESTS PASSED")


if __name__ == "__main__":
    try:
        main()
    finally:
        for p in SERVERS:
            if p.poll() is None:
                p.kill()
            try:
                p.wait(timeout=5)
            except subprocess.TimeoutExpired:
                pass
