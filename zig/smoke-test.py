#!/usr/bin/env python3
"""Live smoke test for beat-zig (run from zig/ after `zig build -j2`).

Covers: full wire protocol, CRASH isolation, SIGKILL durability (WAL +
RocksDB), two-node replication, --no-uring fallback, and mTLS.
Exits non-zero on the first failure; prints PASS lines as it goes.
Set BEAT_WORKERS=1 or BEAT_WORKERS=4 to run the whole suite in
single-core or multi-core mode (unset = server default, auto).
"""
import os
import shutil
import signal
import socket
import subprocess
import sys
import time

BIN = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                   "zig-out", "bin", "beat-zig")
BASE = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".smoke-data")
SERVERS = []


def preflight():
    """Kill any stale beat-zig left on the test ports by an earlier run."""
    out = subprocess.run(["ss", "-ltnp"], capture_output=True, text=True)
    for line in out.stdout.splitlines():
        if ":5555 " in line or ":5556 " in line or ":5559 " in line:
            for pid in __import__("re").findall(r"pid=(\d+)", line):
                subprocess.run(["kill", "-9", pid],
                               capture_output=True)
    time.sleep(1)


def check(cond, label):
    if not cond:
        print(f"FAIL: {label}")
        raise SystemExit(1)
    print(f"PASS: {label}")


class Client:
    def __init__(self, port):
        self.s = socket.create_connection(("127.0.0.1", port), timeout=10)
        self.f = self.s.makefile("rwb", buffering=0)

    def cmd(self, line):
        self.f.write((line + "\n").encode())
        return self.f.readline().decode().strip()

    def close(self):
        try:
            self.s.close()
        except OSError:
            pass


def start_server(port, data_dir, extra=None, logname="server", wipe=True):
    if wipe:
        shutil.rmtree(data_dir, ignore_errors=True)
        os.makedirs(data_dir, exist_ok=True)
    log = open(os.path.join(BASE, logname + ".log"), "wb")
    args = [BIN, "--port", str(port), "--data-dir", data_dir,
            "--node", "node-" + str(port)]
    workers = os.environ.get("BEAT_WORKERS")
    if workers:
        args += ["--workers", workers]
    if extra:
        args += extra
    p = subprocess.Popen(args, stdout=log, stderr=subprocess.STDOUT)
    SERVERS.append(p)
    deadline = time.time() + 15
    while time.time() < deadline:
        try:
            c = Client(port)
            c.cmd("PING")
            c.close()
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
    preflight()

    # --- 1. Protocol on the default (threaded, io_uring EPERM) path ---
    srv = start_server(5555, BASE + "/a", logname="a")
    c = Client(5555)
    check(c.cmd("PING") == "+PONG", "PING -> +PONG")
    check(c.cmd("SET k1 hello") == "+OK", "SET k1 hello -> +OK")
    check(c.cmd("GET k1") == "$hello", "GET k1 -> $hello")
    check(c.cmd("GET missing") == "$-1", "GET missing -> $-1")
    check(c.cmd("INCR ctr") == ":1", "INCR ctr -> :1")
    check(c.cmd("INCR ctr") == ":2", "INCR ctr -> :2")
    check(c.cmd("ADDSET s m1") == "+OK", "ADDSET s m1 -> +OK")
    check(c.cmd("HASSET s m1") == ":1", "HASSET s m1 -> :1")
    check(c.cmd("HASSET s m2") == ":0", "HASSET s m2 -> :0")
    check(c.cmd("DEL k1") == ":1", "DEL k1 -> :1")
    check(c.cmd("GET k1") == "$-1", "GET k1 after DEL -> $-1")
    check(c.cmd("BOGUS x").startswith("-ERR"), "BOGUS x -> -ERR")
    check(c.cmd("SET onlyone").startswith("-ERR"), "SET onlyone -> -ERR")

    # --- 2. CRASH kills only that connection ---
    c2 = Client(5555)
    check(c2.cmd("PING") == "+PONG", "second connection PING -> +PONG")
    c2.f.write(b"CRASH\n")
    try:
        got = c2.f.readline()
    except OSError:
        got = b""
    check(got == b"", "CRASH closes only its own connection")
    c2.close()
    check(c.cmd("PING") == "+PONG",
          "server still serves the first connection after CRASH")
    c.cmd("SET durable yes")
    c.cmd("INCR durable-ctr")
    c.close()

    # --- 3. SIGKILL durability: restart, values must survive ---
    srv.send_signal(signal.SIGKILL)
    srv.wait()
    srv2 = start_server(5555, BASE + "/a", logname="a2", wipe=False)
    c = Client(5555)
    check(c.cmd("GET durable") == "$yes",
          "GET durable after SIGKILL restart -> $yes")
    check(c.cmd("GET durable-ctr") == "$1",
          "GET durable-ctr after SIGKILL restart -> $1")
    check(c.cmd("PING") == "+PONG", "PING after restart -> +PONG")
    c.close()
    stop_server(srv2)

    # --- 4. Two-node replication (A:5555 <-> B:5556) ---
    sa = start_server(5555, BASE + "/ra", ["--peers", "127.0.0.1:5556"],
                      logname="ra")
    sb = start_server(5556, BASE + "/rb", ["--peers", "127.0.0.1:5555"],
                      logname="rb")
    ca, cb = Client(5555), Client(5556)
    check(ca.cmd("SET repl-key repl-val") == "+OK",
          "write SET repl-key on node A -> +OK")
    check(ca.cmd("INCR repl-ctr") == ":1", "INCR repl-ctr on A -> :1")
    check(ca.cmd("ADDSET repl-set m1") == "+OK", "ADDSET on A -> +OK")
    got = None
    for _ in range(50):
        got = cb.cmd("GET repl-key")
        if got == "$repl-val":
            break
        time.sleep(0.1)
    check(got == "$repl-val", "read repl-key on node B within 5s -> $repl-val")
    check(cb.cmd("GET repl-ctr") == "$1", "read repl-ctr on B -> $1")
    check(cb.cmd("HASSET repl-set m1") == ":1", "HASSET repl-set on B -> :1")
    ca.close()
    cb.close()
    stop_server(sa)
    stop_server(sb)

    # --- 5. Explicit --no-uring fallback path ---
    srv = start_server(5555, BASE + "/c", ["--no-uring"], logname="c")
    c = Client(5555)
    check(c.cmd("PING") == "+PONG", "--no-uring PING -> +PONG")
    check(c.cmd("SET n u") == "+OK", "--no-uring SET -> +OK")
    check(c.cmd("GET n") == "$u", "--no-uring GET -> $u")
    c.close()
    stop_server(srv)

    # --- 6. mTLS: cert client works, no-cert client cannot use it ---
    certs = BASE + "/certs"
    shutil.rmtree(certs, ignore_errors=True)
    os.makedirs(certs)
    def openssl(*args):
        subprocess.run(["openssl"] + list(args), cwd=certs,
                       check=True, capture_output=True)
    openssl("req", "-x509", "-newkey", "rsa:2048", "-keyout", "ca.key",
            "-out", "ca.crt", "-days", "1", "-nodes", "-subj", "/CN=test-ca")
    openssl("req", "-newkey", "rsa:2048", "-keyout", "srv.key",
            "-out", "srv.csr", "-nodes", "-subj", "/CN=localhost")
    openssl("x509", "-req", "-in", "srv.csr", "-CA", "ca.crt",
            "-CAkey", "ca.key", "-CAcreateserial", "-out", "srv.crt",
            "-days", "1")
    openssl("req", "-newkey", "rsa:2048", "-keyout", "cli.key",
            "-out", "cli.csr", "-nodes", "-subj", "/CN=test-client")
    openssl("x509", "-req", "-in", "cli.csr", "-CA", "ca.crt",
            "-CAkey", "ca.key", "-CAcreateserial", "-out", "cli.crt",
            "-days", "1")
    srv = start_server(5555, BASE + "/t", [
        "--tls-cert", certs + "/srv.crt",
        "--tls-key", certs + "/srv.key",
        "--tls-ca", certs + "/ca.crt",
    ], logname="t")
    # openssl s_client as the TLS client (cert + no-cert).
    # openssl s_client stays open until the server closes, so send QUIT
    # after PING; the server replies +PONG then +BYE and closes.
    out = subprocess.run(
        ["openssl", "s_client", "-connect", "127.0.0.1:5555",
         "-CAfile", certs + "/ca.crt",
         "-cert", certs + "/cli.crt", "-key", certs + "/cli.key",
         "-quiet"], input=b"PING\nQUIT\n",
        capture_output=True, timeout=15)
    check(b"+PONG" in out.stdout, "mTLS with client cert: PING -> +PONG")
    out = subprocess.run(
        ["openssl", "s_client", "-connect", "127.0.0.1:5555",
         "-CAfile", certs + "/ca.crt", "-quiet"], input=b"PING\nQUIT\n",
        capture_output=True, timeout=15)
    check(b"+PONG" not in out.stdout,
          "mTLS without client cert: no +PONG (handshake rejected)")
    stop_server(srv)

    print("ALL SMOKE TESTS PASSED")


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
