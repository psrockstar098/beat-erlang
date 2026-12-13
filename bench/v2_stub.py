#!/usr/bin/env python3
"""Minimal BEAT v2 stub for harness self-test ONLY.

Mirrors the landed v2 in docs/protocol.md: text "HELLO 2" upgrade
(+HELLO 2 line), then u32be argc/argv request frames and typed
reply frames. Implements PING/GET/SET/INCR/ADDSET/HASSET/PUBLISH/
SUBSCRIBE enough to prove the bench worker's v2 client path.
Numbers against this stub prove the harness works; they are never
server results and the coordinator labels external runs as such.

Usage: v2_stub.py --port 5560
"""
import argparse
import selectors
import socket
import struct
import sys

store = {}
counters = {}
sets = {}
subs = {}


def reply(typ, body=b""):
    payload = typ + body
    return struct.pack(">I", len(payload)) + payload


def execute(argv, conn):
    cmd = argv[0]
    if cmd == b"PING":
        return reply(b"+", b"PONG")
    if cmd == b"GET":
        v = store.get(argv[1])
        if v is None:
            return reply(b"$", struct.pack(">I", 0xFFFFFFFF))
        return reply(b"$", struct.pack(">I", len(v)) + v)
    if cmd == b"SET":
        store[argv[1]] = argv[2]
        return reply(b"+", b"OK")
    if cmd == b"INCR":
        counters[argv[1]] = counters.get(argv[1], 0) + 1
        return reply(b":", struct.pack(">q", counters[argv[1]]))
    if cmd == b"ADDSET":
        sets.setdefault(argv[1], set()).add(argv[2])
        return reply(b"+", b"OK")
    if cmd == b"HASSET":
        return reply(b":", struct.pack(
            ">q", 1 if argv[2] in sets.get(argv[1], set()) else 0))
    if cmd == b"PUBLISH":
        chan, msg = argv[1], argv[2]
        push = reply(b"!", struct.pack(">I", len(chan)) + chan
                     + struct.pack(">I", len(msg)) + msg)
        n = 0
        for sub in list(subs.get(chan, ())):
            sub.out += push
            n += 1
        return reply(b":", struct.pack(">q", n))
    if cmd == b"SUBSCRIBE":
        subs.setdefault(argv[1], set()).add(conn)
        conn.channels.add(argv[1])
        return reply(b"+", b"OK 1")
    return reply(b"-", b"ERR unknown command")


class Conn:
    def __init__(self, sock):
        self.sock = sock
        self.buf = b""
        self.out = b""
        self.negotiated = False
        self.channels = set()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=5560)
    a = ap.parse_args()
    srv = socket.socket()
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("127.0.0.1", a.port))
    srv.listen(4096)
    srv.setblocking(False)
    sel = selectors.DefaultSelector()
    sel.register(srv, selectors.EVENT_READ, None)
    print(f"v2 stub listening on {a.port}", flush=True)
    while True:
        for key, _ in sel.select(timeout=1):
            if key.data is None:
                try:
                    cs, _ = srv.accept()
                except BlockingIOError:
                    continue
                cs.setblocking(False)
                c = Conn(cs)
                sel.register(cs, selectors.EVENT_READ, c)
                continue
            c = key.data
            try:
                data = c.sock.recv(65536)
            except (BlockingIOError, ConnectionResetError):
                data = b""
            if not data:
                for ch in c.channels:
                    subs.get(ch, set()).discard(c)
                sel.unregister(c.sock)
                c.sock.close()
                continue
            c.buf += data
            if not c.negotiated:
                nl = c.buf.find(b"\n")
                if nl >= 0:
                    line = c.buf[:nl].strip()
                    c.buf = c.buf[nl + 1:]
                    if line == b"HELLO 2":
                        c.negotiated = True
                        c.out += b"+HELLO 2\n"
                    elif line == b"PING":
                        c.out += b"+PONG\n"
                    else:
                        c.out += b"-ERR unknown command\n"
            while c.negotiated and len(c.buf) >= 4:
                plen = struct.unpack(">I", c.buf[:4])[0]
                if len(c.buf) < 4 + plen:
                    break
                payload = c.buf[4:4 + plen]
                c.buf = c.buf[4 + plen:]
                argc = payload[0]
                off = 1
                argv = []
                for _ in range(argc):
                    alen = struct.unpack(">I", payload[off:off + 4])[0]
                    off += 4
                    argv.append(payload[off:off + alen])
                    off += alen
                c.out += execute(argv, c)
            for other in [c] + [s for ch in subs.values() for s in ch]:
                if other.out:
                    try:
                        sent = other.sock.send(other.out)
                        other.out = other.out[sent:]
                    except (BlockingIOError, ConnectionResetError):
                        pass


if __name__ == "__main__":
    sys.exit(main())
