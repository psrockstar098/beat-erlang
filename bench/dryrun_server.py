#!/usr/bin/env python3
"""Tiny reference implementation of the beat-erlang wire protocol.

Used ONLY to prove the benchmark harness measures correctly (dry run).
NOT a benchmark result and NOT a contender. asyncio + stdlib only.

Protocol (TCP, line-delimited, one-line replies):
  PING -> +PONG
  SET <key> <value> -> +OK
  GET <key> -> $<value> or $-1
  DEL <key> -> :1 / :0
  INCR <key> -> :<int>
  ADDSET <key> <member> -> +OK, HASSET <key> <member> -> :1 / :0
  CRASH -> close only this connection
  QUIT -> close
Errors: -ERR <message>

State is persisted as JSON in --data-dir on every mutation so the
--kill-test (key survives a SIGKILL + restart) can be exercised.
"""
import argparse
import asyncio
import json
import os
import socket
import sys


class Store:
    def __init__(self, data_dir):
        self.data_dir = data_dir
        self.path = os.path.join(data_dir, "dryrun.json")
        self.kv = {}
        self.sets = {}
        self._load()

    def _load(self):
        try:
            with open(self.path) as f:
                data = json.load(f)
            self.kv = data.get("kv", {})
            self.sets = {k: set(v) for k, v in data.get("sets", {}).items()}
        except (OSError, ValueError):
            self.kv, self.sets = {}, {}

    def save(self):
        os.makedirs(self.data_dir, exist_ok=True)
        tmp = self.path + ".tmp"
        with open(tmp, "w") as f:
            json.dump({"kv": self.kv,
                       "sets": {k: sorted(v) for k, v in self.sets.items()}}, f)
        os.replace(tmp, self.path)


def handle(store, line):
    parts = line.split(" ")
    cmd = parts[0].upper() if parts else ""
    try:
        if cmd == "PING":
            return "+PONG"
        if cmd == "SET" and len(parts) == 3:
            store.kv[parts[1]] = parts[2]
            store.save()
            return "+OK"
        if cmd == "GET" and len(parts) == 2:
            v = store.kv.get(parts[1])
            return f"${v}" if v is not None else "$-1"
        if cmd == "DEL" and len(parts) == 2:
            return ":1" if store.kv.pop(parts[1], None) is not None else ":0"
        if cmd == "INCR" and len(parts) == 2:
            v = int(store.kv.get(parts[1], "0")) + 1
            store.kv[parts[1]] = str(v)
            store.save()
            return f":{v}"
        if cmd == "ADDSET" and len(parts) == 3:
            store.sets.setdefault(parts[1], set()).add(parts[2])
            store.save()
            return "+OK"
        if cmd == "HASSET" and len(parts) == 3:
            return ":1" if parts[2] in store.sets.get(parts[1], set()) else ":0"
        if cmd == "QUIT":
            return None  # close connection, no reply
        if cmd == "CRASH":
            return None  # close only this connection
    except (ValueError, TypeError):
        return "-ERR bad value"
    return "-ERR unknown command"


async def serve_client(reader, writer, store):
    sock = writer.get_extra_info("socket")
    if sock is not None:
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    try:
        while True:
            data = await reader.readline()
            if not data:
                break
            reply = handle(store, data.decode(errors="replace").strip())
            if reply is None:
                break
            writer.write((reply + "\n").encode())
            await writer.drain()
    except (ConnectionResetError, BrokenPipeError):
        pass
    finally:
        try:
            writer.close()
        except Exception:
            pass


async def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, required=True)
    ap.add_argument("--data-dir", required=True)
    ap.add_argument("--peers", default="")  # accepted, ignored: single node
    args = ap.parse_args()
    store = Store(args.data_dir)
    server = await asyncio.start_server(
        lambda r, w: serve_client(r, w, store), "0.0.0.0", args.port)
    print(f"listening on 0.0.0.0:{args.port}", flush=True)
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    asyncio.run(main())
