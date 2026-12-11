#!/usr/bin/env python3
"""VM Zig smoke test: protocol, trap isolation, fuel fairness,
hot-swap, spawn/send, SIGKILL durability — all through the real
server binary in --vm mode.

Usage: python3 vm-test.py [path-to-beat-zig]
Exit 0 = all checks passed.
"""
import os
import shutil
import signal
import socket
import subprocess
import sys
import time

BIN = sys.argv[1] if len(sys.argv) > 1 else "./zig-out/bin/beat-zig"
PORT = 5577
DATA = "/tmp/vm-smoke-data"

failures = []


def check(name, got, want):
    ok = got == want
    print(f"{'PASS' if ok else 'FAIL'}: {name} -> {got!r}" + ("" if ok else f" (want {want!r})"))
    if not ok:
        failures.append(name)


class Conn:
    def __init__(self):
        self.sock = socket.create_connection(("127.0.0.1", PORT), timeout=10)
        self.file = self.sock.makefile("rb")

    def cmd(self, line):
        self.sock.sendall(line.encode() + b"\n")
        return self.file.readline().decode().strip()


def start_server():
    proc = subprocess.Popen(
        [BIN, "--vm", "--port", str(PORT), "--data-dir", DATA,
         "--vm-actors", "8", "--vm-fuel", "200000"],
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
    )
    for _ in range(100):
        try:
            c = Conn()
            if c.cmd("PING") == "+PONG":
                return proc, c
        except OSError:
            time.sleep(0.1)
    out = proc.stdout.read() if proc.stdout else ""
    raise RuntimeError(f"server did not come up:\n{out}")


def main():
    shutil.rmtree(DATA, ignore_errors=True)
    proc, c = start_server()
    try:
        check("PING", c.cmd("PING"), "+PONG")
        check("SET", c.cmd("SET k1 hello"), "+OK")
        check("GET", c.cmd("GET k1"), "$hello")
        check("GET missing", c.cmd("GET missing"), "$-1")
        check("INCR", c.cmd("INCR ctr"), ":1")
        check("INCR again", c.cmd("INCR ctr"), ":2")
        check("ADDSET", c.cmd("ADDSET s m1"), "+OK")
        check("HASSET hit", c.cmd("HASSET s m1"), ":1")
        check("HASSET miss", c.cmd("HASSET s m2"), ":0")
        check("VERSION v1", c.cmd("VERSION"), "+VM1")
        check("unknown", c.cmd("BOGUS x"), "-ERR unknown command 'BOGUS'")
        # H-prefixed non-HOTSWAP lines still reach the guest.
        check("HOTSWAPX unknown", c.cmd("HOTSWAPX"),
              "-ERR unknown command 'HOTSWAPX'")
        # Token validation edges (guest SWAR validToken): boundary
        # bytes 0x21/0x7e valid at word-crossing lengths, 0x7f and
        # control bytes and >256-byte tokens rejected, same replies.
        check("SET boundary token", c.cmd("SET !~!~!~!~ v"), "+OK")
        check("GET boundary token", c.cmd("GET !~!~!~!~"), "$v")
        check("SET 9-char token", c.cmd("SET 123456789 abcdefghi"), "+OK")
        check("GET 9-char token", c.cmd("GET 123456789"), "$abcdefghi")
        check("SET DEL byte in key", c.cmd("SET bad\x7fkey v"), "-ERR key/value must be printable ASCII, max 256 bytes, no spaces")
        check("SET ctrl byte in value", c.cmd("SET k bad\x01value"), "-ERR key/value must be printable ASCII, max 256 bytes, no spaces")
        check("SET 257-char key", c.cmd("SET " + "a" * 257 + " v"), "-ERR key/value must be printable ASCII, max 256 bytes, no spaces")
        check("GET bad key", c.cmd("GET bad\x7fkey"), "-ERR bad key")

        # Spawn + send between actors.
        spawned = c.cmd("SPAWN")
        check("SPAWN returns new actor id", spawned, ":8")
        check("SEND to spawned actor", c.cmd("SEND 8 PING"), ":0")

        # Fuel fairness: SPIN traps OutOfFuel, actor restarts,
        # connection and other connections keep serving.
        check("SPIN out of fuel", c.cmd("SPIN"),
              "-ERR actor out of fuel (restarted)")
        other = Conn()
        check("other conn after SPIN", other.cmd("PING"), "+PONG")
        check("same conn after SPIN", c.cmd("PING"), "+PONG")

        # Hot-swap v1 -> v2 without dropping host or store.
        check("HOTSWAP", c.cmd("HOTSWAP"), "+OK hot-swapped generation 2")
        check("VERSION v2", c.cmd("VERSION"), "+VM2")
        check("store survives swap", c.cmd("GET k1"), "$hello")
        # Whitespace-padded HOTSWAP still host-intercepted (trim
        # semantics preserved by the short-circuit).
        check("padded HOTSWAP", c.cmd("  HOTSWAP  "),
              "+OK hot-swapped generation 3")
        check("VERSION back to v1", c.cmd("VERSION"), "+VM1")

        # Trap isolation: CRASH closes only this connection.
        c.sock.sendall(b"CRASH\n")
        c.sock.settimeout(5)
        try:
            got = c.sock.recv(100)
        except socket.timeout:
            got = b"<timeout>"
        check("CRASH closes connection", got, b"")
        check("other conn after CRASH", other.cmd("PING"), "+PONG")
        check("QUIT", other.cmd("QUIT"), "+BYE")

        # SIGKILL durability: acknowledged write survives.
        c2 = Conn()
        check("SET before kill", c2.cmd("SET durable yes"), "+OK")
        proc.send_signal(signal.SIGKILL)
        proc.wait()
        proc, c3 = start_server()
        check("GET after SIGKILL+restart", c3.cmd("GET durable"), "$yes")
        check("counter value after restart", c3.cmd("GET ctr"), "$2")
        check("INCR continues", c3.cmd("INCR ctr"), ":3")
    finally:
        proc.kill()
        proc.wait()

    if failures:
        print(f"\n{len(failures)} FAILURES: {failures}")
        return 1
    print("\nALL VM SMOKE TESTS PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
