#!/usr/bin/env python3
"""WAL kill-9 durability: every ACKed write survives SIGKILL.

AI Studio Top10 Phase 2. v1 replies barrier to WAL-written
(L2) before sending, so an acked SET must replay after the
process is SIGKILLed (no shutdown flush, no snapshot). This
proves process-kill durability only; power-loss durability is
the L3 fdatasync barrier (wal.zig flushAndSync unit test).

Usage: wal_kill9.py [path-to-beat-zig] [writes]
Runs epoll, io_uring single, io_uring multi. Exit 1 on loss.
"""
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time

BIN = sys.argv[1] if len(sys.argv) > 1 else "zig-out/bin/beat-zig"
WRITES = int(sys.argv[2]) if len(sys.argv) > 2 else 200


def start(port, data, extra):
    proc = subprocess.Popen(
        [BIN, "--port", str(port), "--data-dir", data] + extra,
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    for _ in range(100):
        try:
            sock = socket.create_connection(("127.0.0.1", port), timeout=0.2)
            sock.close()
            return proc
        except OSError:
            if proc.poll() is not None:
                print(proc.stdout.read())
                raise SystemExit(f"server died: {extra}")
            time.sleep(0.1)
    raise SystemExit("server did not listen")


def check(name, port, extra):
    data = tempfile.mkdtemp(prefix="beat-kill9-")
    proc = start(port, data, extra)
    sock = socket.create_connection(("127.0.0.1", port), timeout=5)
    lines = sock.makefile("rb")
    for i in range(WRITES):
        sock.sendall(b"SET ack%d val%d\n" % (i, i))
        assert lines.readline().strip() == b"+OK", f"no ack for write {i}"
    sock.close()
    proc.send_signal(signal.SIGKILL)
    proc.wait()

    proc = start(port, data, extra)
    try:
        sock = socket.create_connection(("127.0.0.1", port), timeout=5)
        lines = sock.makefile("rb")
        survived = 0
        for i in range(WRITES):
            sock.sendall(b"GET ack%d\n" % i)
            if lines.readline().strip() == b"$val%d" % i:
                survived += 1
        sock.close()
    finally:
        proc.kill()
        proc.wait()
        shutil.rmtree(data, ignore_errors=True)
    print(f"kill9 {name}: acked_survived={survived}/{WRITES}")
    return survived == WRITES


if __name__ == "__main__":
    ok = check("epoll-w1", 17501, ["--workers", "1", "--epoll"])
    ok = check("uring-w1", 17502, ["--workers", "1", "--uring"]) and ok
    ok = check("uring-w4", 17503, ["--workers", "4", "--uring"]) and ok
    sys.exit(0 if ok else 1)
