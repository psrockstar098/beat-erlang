"""BEAT Python SDK bench vs two competent raw baselines.

Baselines (both hand-written protocol clients, TCP_NODELAY + HELLO):
  raw     per-op shape: build frame with struct.pack, send, parse
          reply; asyncio raw serializes pairing with a lock per
          connection (the straightforward correct shape).
  batched same-shape architecture by hand: prebuilt/joined pipeline
          writes, FIFO multiplexing with tick-coalesced writes,
          MGET/MSET/BATCH-envelope frames, QUIET+barrier, bulk push
          parse. This is "a hand-rolled SDK" -- the honest ceiling
          comparison. SDK ratios vs raw show the architecture win;
          ratios vs batched show implementation overhead.

Method: identical op counts per side, sides interleaved in small
chunks inside each repetition (order rotates, scheduler drift
cancels), median of >=5 reps. Reports ops/s, ratios, chunk p50/p99
in us/op, client-process CPU% (process_time/wall; server is a
separate process and not counted), RSS delta per shape, errors.

  BEAT_ADDR=127.0.0.1:16661 python3 bench/bench_opt.py
  python3 bench/bench_opt.py            # mock server (labeled)
BEAT_BENCH_SCALE / BEAT_BENCH_REPS shrink/grow the run.
"""
import asyncio
from collections import deque
import os
import resource
import socket
import statistics
import struct
import subprocess
import sys
import threading
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from beat_v2 import (ClientV2, AsyncClientV2, AsyncPoolV2, BatchV2,  # noqa: E402
                     PoolV2, encode_frame, encode_hello_request, OP)

SCALE = float(os.environ.get("BEAT_BENCH_SCALE", "1"))
REPS = max(5, int(os.environ.get("BEAT_BENCH_REPS", "5")))


def sc(n):
    return max(4, round(n * SCALE))


real = os.environ.get("BEAT_ADDR")
host, children = "127.0.0.1", []
if real:
    host, _, p = real.rpartition(":")
    port = int(p)
else:
    here = os.path.dirname(os.path.abspath(__file__))
    child = subprocess.Popen(
        [sys.executable, os.path.join(here, "mock_v2_server.py"),
         "--mode", "v2"], stdout=subprocess.PIPE, text=True)
    port = int(child.stdout.readline().split()[1])
    children.append(child)
print(f"target: {'real server ' + real if real else 'MOCK v2 (client overhead only)'}"
      f" scale={SCALE} reps={REPS}")
print(f"load: {os.getloadavg()}  python: {sys.version.split()[0]}")


def rss_kb():
    with open("/proc/self/status") as f:
        for line in f:
            if line.startswith("VmRSS:"):
                return int(line.split()[1])
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss


def pct(samples, q):
    if not samples:
        return 0.0
    s = sorted(samples)
    return s[min(len(s) - 1, int(q * len(s)))]


# --------------------------------------------------------------- harness
def compare(label, chunk_ops, chunks, fns):
    """fns: name -> callable doing chunk_ops ops. Interleaved reps."""
    keys = list(fns)
    errors = {k: 0 for k in keys}
    for k in keys:  # warmup + correctness spot check inside runners
        try:
            fns[k]()
        except Exception:  # noqa: BLE001
            errors[k] += 1
            raise
    rss0 = rss_kb()
    per_rep = {k: [] for k in keys}
    lat = {k: [] for k in keys}       # us/op per chunk
    cpu = {k: 0.0 for k in keys}
    wall = {k: 0.0 for k in keys}
    for rep in range(REPS):
        acc = {k: 0.0 for k in keys}
        for c in range(chunks):
            order = keys[c % len(keys):] + keys[:c % len(keys)]
            if rep % 2:
                order = order[::-1]
            for k in order:
                t0, c0 = time.perf_counter(), time.process_time()
                try:
                    fns[k]()
                except Exception:  # noqa: BLE001
                    errors[k] += 1
                    raise
                dt = time.perf_counter() - t0
                acc[k] += dt
                wall[k] += dt
                cpu[k] += time.process_time() - c0
                lat[k].append(dt / chunk_ops * 1e6)
        for k in keys:
            per_rep[k].append(chunk_ops * chunks / acc[k])
    med = {k: statistics.median(v) for k, v in per_rep.items()}
    rss1 = rss_kb()
    print(f"\n{label} ({chunk_ops * chunks} ops/side/rep, median of {REPS})")
    for k in keys:
        ratio = ""
        if k == "sdk":
            ratio = f"  {med[k] / med['raw']:6.2f}x raw  " \
                    f"{med[k] / med['batched']:5.2f}x batched"
        print(f"  {k:<8} {med[k]:>10,.0f} ops/s{ratio}"
              f"  p50 {pct(lat[k], 0.5):8.2f}us/op"
              f"  p99 {pct(lat[k], 0.99):8.2f}us/op"
              f"  cpu {100 * cpu[k] / max(wall[k], 1e-9):5.1f}%"
              f"  err {errors[k]}")
    print(f"  rss {rss0 / 1024:.1f} -> {rss1 / 1024:.1f} MiB "
          f"({(rss1 - rss0) / 1024:+.1f})")
    return med


def async_compare(label, chunk_ops, chunks, setups):
    async def main():
        runners, closers = {}, []
        for k, setup in setups.items():
            runners[k], closer = await setup()
            if closer:
                closers.append(closer)
        keys = list(runners)
        errors = {k: 0 for k in keys}
        for k in keys:
            await runners[k]()
        rss0 = rss_kb()
        per_rep = {k: [] for k in keys}
        lat = {k: [] for k in keys}
        cpu = {k: 0.0 for k in keys}
        wall = {k: 0.0 for k in keys}
        for rep in range(REPS):
            acc = {k: 0.0 for k in keys}
            for c in range(chunks):
                order = keys[c % len(keys):] + keys[:c % len(keys)]
                if rep % 2:
                    order = order[::-1]
                for k in order:
                    t0, c0 = time.perf_counter(), time.process_time()
                    try:
                        await runners[k]()
                    except Exception:  # noqa: BLE001
                        errors[k] += 1
                        raise
                    dt = time.perf_counter() - t0
                    acc[k] += dt
                    wall[k] += dt
                    cpu[k] += time.process_time() - c0
                    lat[k].append(dt / chunk_ops * 1e6)
            for k in keys:
                per_rep[k].append(chunk_ops * chunks / acc[k])
        med = {k: statistics.median(v) for k, v in per_rep.items()}
        rss1 = rss_kb()
        print(f"\n{label} ({chunk_ops * chunks} ops/side/rep, "
              f"median of {REPS})")
        for k in keys:
            ratio = ""
            if k == "sdk":
                ratio = f"  {med[k] / med['raw']:6.2f}x raw  " \
                        f"{med[k] / med['batched']:5.2f}x batched"
            print(f"  {k:<8} {med[k]:>10,.0f} ops/s{ratio}"
                  f"  p50 {pct(lat[k], 0.5):8.2f}us/op"
                  f"  p99 {pct(lat[k], 0.99):8.2f}us/op"
                  f"  cpu {100 * cpu[k] / max(wall[k], 1e-9):5.1f}%"
                  f"  err {errors[k]}")
        print(f"  rss {rss0 / 1024:.1f} -> {rss1 / 1024:.1f} MiB "
              f"({(rss1 - rss0) / 1024:+.1f})")
        for closer in closers:
            await closer()
        return med
    return asyncio.run(main())


# ------------------------------------------------------------ raw sync
class Raw:
    """Competent per-op sync client."""

    def __init__(self):
        self.sock = socket.create_connection((host, port))
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.buf = b""
        self.sock.sendall(encode_hello_request())
        self._read()

    def _read(self):
        while True:
            if len(self.buf) >= 8:
                body_len = struct.unpack_from("<I", self.buf, 4)[0]
                total = 8 + (4 if self.buf[1] & 2 else 0) + body_len
                if len(self.buf) >= total:
                    typ = self.buf[0]
                    p = 8 + (4 if self.buf[1] & 2 else 0)
                    if self.buf[1] & 0x10:
                        p += self.buf[p] | (self.buf[p + 1] << 8)
                    body = self.buf[p:total]
                    self.buf = self.buf[total:]
                    if typ == 1:
                        return body.decode()
                    if typ == 2:
                        return struct.unpack("<q", body)[0]
                    if typ == 5:
                        return self._array(body)
                    if typ == 7:
                        raise RuntimeError(f"server error {body!r}")
                    return None
            chunk = self.sock.recv(65536)
            if not chunk:
                raise ConnectionError("closed")
            self.buf += chunk

    @staticmethod
    def _array(body):
        count = struct.unpack_from("<I", body, 0)[0]
        out, p = [], 4
        for _ in range(count):
            tag = body[p]
            ln = struct.unpack_from("<I", body, p + 1)[0]
            p += 5
            out.append(body[p:p + ln].decode() if tag == 1 else None)
            p += ln
        return out

    def op(self, opcode, key=b"", args=b"", quiet=False):
        self.sock.sendall(struct.pack(
            "<BBHI", opcode, 1 if quiet else 0, len(key),
            len(key) + len(args)) + key + args)
        return None if quiet else self._read()

    def get(self, k):
        return self.op(OP["GET"], k.encode())

    def set(self, k, v):
        return self.op(OP["SET"], k.encode(), v.encode())

    def incr(self, k):
        return self.op(OP["INCR"], k.encode())

    def close(self):
        self.sock.close()


class Batched:
    """Same-shape hand-rolled sync client: prebuilt/joined writes,
    recv_into cursor buffer, in-place reply parse."""

    def __init__(self):
        self.sock = socket.create_connection((host, port))
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.buf = bytearray(262144)
        self.mv = memoryview(self.buf)
        self.start = self.end = 0
        self.sock.sendall(encode_hello_request())
        self._read_one()

    def _fill(self):
        if self.end == len(self.buf):
            if self.start:
                self.buf[:self.end - self.start] = \
                    self.buf[self.start:self.end]
                self.end -= self.start
                self.start = 0
            else:
                new = bytearray(len(self.buf) * 2)
                new[:self.end] = self.buf[:self.end]
                self.buf, self.mv = new, memoryview(new)
        n = self.sock.recv_into(self.mv[self.end:])
        if not n:
            raise ConnectionError("closed")
        self.end += n

    def _frame(self):
        while True:
            buf, off = self.buf, self.start
            if self.end - off >= 8:
                body_len = struct.unpack_from("<I", buf, off + 4)[0]
                total = 8 + (4 if buf[off + 1] & 2 else 0) + body_len
                if self.end - off >= total:
                    typ, flags = buf[off], buf[off + 1]
                    p = off + 8 + (4 if flags & 2 else 0)
                    if flags & 0x10:
                        p += buf[p] | (buf[p + 1] << 8)
                    self.start = off + total
                    if self.start == self.end:
                        self.start = self.end = 0
                    return typ, p, off + total
            self._fill()

    def _value(self, typ, p, end):
        if typ == 1:
            return self.buf[p:end].decode()
        if typ == 2:
            return struct.unpack_from("<q", self.buf, p)[0]
        if typ == 5:
            return Raw._array(bytes(self.buf[p:end]))
        if typ == 7:
            raise RuntimeError("server error")
        return None

    def _read_one(self):
        return self._value(*self._frame())

    def seq(self, frame):
        self.sock.send(frame)
        return self._read_one()

    def pipeline(self, payload, n):
        self.sock.sendall(payload)
        return [self._read_one() for _ in range(n)]

    def batch_envelope(self, payload, n):
        self.sock.sendall(payload)
        out = []
        while len(out) < n:
            typ, p, end = self._frame()
            if typ == 7:
                raise RuntimeError("batch error")
            # BATCH_REPLY body: sub-frames tiled by offset.
            while p < end:
                styp = self.buf[p]
                slen = struct.unpack_from("<I", self.buf, p + 4)[0]
                sp = p + 8 + (4 if self.buf[p + 1] & 2 else 0)
                if self.buf[p + 1] & 0x10:
                    sp += self.buf[sp] | (self.buf[sp + 1] << 8)
                out.append(self._value(styp, sp, p + 8 + slen)
                           if not (self.buf[p + 1] & 2) else
                           self._value(styp, sp, p + 12 + slen))
                p += 8 + (4 if self.buf[p + 1] & 2 else 0) + slen
        return out

    def close(self):
        self.sock.close()


# ----------------------------------------------------------- raw async
async def _hello_async(reader, writer):
    writer.write(encode_hello_request())
    buf = b""
    while True:
        if len(buf) >= 8:
            total = 8 + struct.unpack_from("<I", buf, 4)[0]
            if len(buf) >= total:
                return buf[total:]
        chunk = await reader.read(65536)
        if not chunk:
            raise ConnectionError("closed during HELLO")
        buf += chunk


class RawAsync:
    """Competent per-op asyncio: streams + lock per connection."""

    def __init__(self, reader, writer, buf):
        self.reader, self.writer, self.buf = reader, writer, buf
        self.lock = asyncio.Lock()

    @classmethod
    async def open(cls):
        reader, writer = await asyncio.open_connection(host, port)
        sock = writer.get_extra_info("socket")
        if sock:
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        return cls(reader, writer, await _hello_async(reader, writer))

    async def op(self, opcode, key=b"", args=b""):
        async with self.lock:
            self.writer.write(struct.pack(
                "<BBHI", opcode, 0, len(key), len(key) + len(args))
                + key + args)
            while True:
                if len(self.buf) >= 8:
                    body_len = struct.unpack_from("<I", self.buf, 4)[0]
                    total = 8 + body_len
                    if len(self.buf) >= total:
                        typ = self.buf[0]
                        p = 8
                        if self.buf[1] & 0x10:
                            p += self.buf[p] | (self.buf[p + 1] << 8)
                        body = self.buf[p:total]
                        self.buf = self.buf[total:]
                        if typ == 1:
                            return body.decode()
                        if typ == 2:
                            return struct.unpack("<q", body)[0]
                        return None
                chunk = await self.reader.read(65536)
                if not chunk:
                    raise ConnectionError("closed")
                self.buf += chunk

    def get(self, k):
        return self.op(OP["GET"], k.encode())

    def set(self, k, v):
        return self.op(OP["SET"], k.encode(), v.encode())

    def incr(self, k):
        return self.op(OP["INCR"], k.encode())

    def close(self):
        self.writer.close()


class BatchedAsync:
    """Same-shape hand-rolled asyncio: raw socket, FIFO futures,
    tick-coalesced joined writes, recv_into cursor parse."""

    def __init__(self, sock, loop):
        self.sock, self.loop = sock, loop
        self.buf = bytearray(262144)
        self.mv = memoryview(self.buf)
        self.start = self.end = 0
        self.waiters = deque()
        self.outbox = []
        self.flush_queued = False
        self.pushes = deque()
        self.push_waiter = None

    @classmethod
    async def open(cls):
        loop = asyncio.get_running_loop()
        infos = await loop.getaddrinfo(host, port, type=socket.SOCK_STREAM)
        family, _, _, _, sockaddr = infos[0]
        sock = socket.socket(family, socket.SOCK_STREAM)
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        sock.setblocking(False)
        await loop.sock_connect(sock, sockaddr)
        self = cls(sock, loop)
        await loop.sock_sendall(sock, encode_hello_request())
        # Read HELLO reply directly, keep any leftover.
        while True:
            n = await loop.sock_recv_into(sock, self.mv[self.end:])
            if not n:
                raise ConnectionError("closed during HELLO")
            self.end += n
            if self.end >= 8:
                total = 8 + struct.unpack_from("<I", self.buf, 4)[0]
                if self.end >= total:
                    self.start = total
                    if self.start == self.end:
                        self.start = self.end = 0
                    break
        loop.add_reader(sock.fileno(), self._readable)
        if self.end > self.start:
            loop.call_soon(self._parse)
        return self

    def _readable(self):
        if self.end == len(self.buf):
            if self.start:
                self.buf[:self.end - self.start] = \
                    self.buf[self.start:self.end]
                self.end -= self.start
                self.start = 0
            else:
                new = bytearray(len(self.buf) * 2)
                new[:self.end] = self.buf[:self.end]
                self.buf, self.mv = new, memoryview(new)
        try:
            n = self.sock.recv_into(self.mv[self.end:])
        except (BlockingIOError, InterruptedError):
            return
        if not n:
            self.loop.remove_reader(self.sock.fileno())
            return
        self.end += n
        self._parse()

    def _parse(self):
        buf, off, end = self.buf, self.start, self.end
        while end - off >= 8:
            typ, flags = buf[off], buf[off + 1]
            body_len = struct.unpack_from("<I", buf, off + 4)[0]
            total = 8 + (4 if flags & 2 else 0) + body_len
            if end - off < total:
                break
            p = off + 8 + (4 if flags & 2 else 0)
            if flags & 0x10:
                p += buf[p] | (buf[p + 1] << 8)
            off += total
            if typ == 8:  # PUSH: channel/pattern/seq/epoch/message
                clen = buf[p] | (buf[p + 1] << 8)
                q = p + 2 + clen
                plen = buf[q] | (buf[q + 1] << 8)
                q += 2 + plen + 16
                self.pushes.append(buf[q:off].decode())
                if self.push_waiter is not None \
                        and not self.push_waiter.done():
                    self.push_waiter.set_result(None)
                continue
            fut = self.waiters.popleft()
            if fut.done():
                continue
            if typ == 1:
                fut.set_result(buf[p:off].decode())
            elif typ == 2:
                fut.set_result(struct.unpack_from("<q", buf, p)[0])
            elif typ == 7:
                fut.set_exception(RuntimeError("server error"))
            else:
                fut.set_result(None)
        self.start = off
        if off >= end:
            self.start = self.end = 0

    def op(self, frame):
        fut = self.loop.create_future()
        self.waiters.append(fut)
        self.outbox.append(frame)
        if len(self.waiters) == 1 and len(self.outbox) == 1:
            self._flush()
        elif not self.flush_queued:
            self.flush_queued = True
            self.loop.call_soon(self._flush_soon)
        return fut

    def _flush_soon(self):
        self.flush_queued = False
        self._flush()

    def _flush(self):
        if not self.outbox:
            return
        data = self.outbox[0] if len(self.outbox) == 1 \
            else b"".join(self.outbox)
        self.outbox = []
        self.sock.sendall(data)

    async def recv_pushes(self, n):
        while len(self.pushes) < n:
            self.push_waiter = self.loop.create_future()
            await self.push_waiter
        out = [self.pushes.popleft() for _ in range(n)]
        return out

    def close(self):
        try:
            self.loop.remove_reader(self.sock.fileno())
        except Exception:
            pass
        self.sock.close()


# ---------------------------------------------------------------- setup
sdk = ClientV2.connect(host=host, port=port, decode="utf8")
raw = Raw()
bat = Batched()
sdk.set("bench-k", "bench-v")
for i in range(1000):
    sdk.set(f"k{i}", f"v{i}")
assert sdk.get("bench-k") == "bench-v" == raw.get("bench-k")
assert bat.seq(encode_frame(OP["GET"], b"bench-k")) == "bench-v"
KEYS = [f"k{i}" for i in range(100)]
PAIRS = [(f"k{i}", f"v{i}") for i in range(100)]
GET_F = encode_frame(OP["GET"], b"bench-k")
SET_F = encode_frame(OP["SET"], b"bench-k", b"bench-v")
INCR_F = encode_frame(OP["INCR"], b"bench-ctr")

# ------------------------------------------------------------- sequential
SEQ = sc(1000)
compare("seq GET", SEQ, 6, {
    "sdk": lambda: [sdk.get("bench-k") for _ in range(SEQ)],
    "raw": lambda: [raw.get("bench-k") for _ in range(SEQ)],
    "batched": lambda: [bat.seq(GET_F) for _ in range(SEQ)],
})
compare("seq SET", SEQ, 6, {
    "sdk": lambda: [sdk.set("bench-k", "bench-v") for _ in range(SEQ)],
    "raw": lambda: [raw.set("bench-k", "bench-v") for _ in range(SEQ)],
    "batched": lambda: [bat.seq(SET_F) for _ in range(SEQ)],
})
compare("seq INCR", SEQ, 6, {
    "sdk": lambda: [sdk.incr("bench-ctr") for _ in range(SEQ)],
    "raw": lambda: [raw.incr("bench-ctr") for _ in range(SEQ)],
    "batched": lambda: [bat.seq(INCR_F) for _ in range(SEQ)],
})


def mixed_sdk():
    for _ in range(SEQ // 4):
        sdk.get("bench-k"); sdk.set("bench-k", "bench-v")
        sdk.incr("bench-ctr"); sdk.get("bench-k")


def mixed_raw():
    for _ in range(SEQ // 4):
        raw.get("bench-k"); raw.set("bench-k", "bench-v")
        raw.incr("bench-ctr"); raw.get("bench-k")


def mixed_bat():
    for _ in range(SEQ // 4):
        bat.seq(GET_F); bat.seq(SET_F); bat.seq(INCR_F); bat.seq(GET_F)


compare("seq mixed GET/SET/INCR/GET", SEQ, 6,
        {"sdk": mixed_sdk, "raw": mixed_raw, "batched": mixed_bat})

# --------------------------------------------------------------- pipeline
for depth in (10, 100, 1000):
    b = BatchV2().gets(["bench-k"] * depth)
    payload = GET_F * depth
    compare(f"pipeline-{depth} GET", depth, sc(max(6, 6000 // depth)), {
        "sdk": lambda b=b: sdk.pipeline(b).values(),
        "raw": lambda depth=depth: [raw.get("bench-k")
                                     for _ in range(depth)],
        "batched": lambda payload=payload, depth=depth:
            bat.pipeline(payload, depth),
    })

b100 = BatchV2().gets(["bench-k"] * 100)
batch_payload = encode_frame(OP["BATCH"], None, GET_F * 100, batch=True)
compare("batch-100 envelope GET", 100, sc(60), {
    "sdk": lambda: sdk.batch(b100).values(),
    "raw": lambda: [raw.get("bench-k") for _ in range(100)],
    "batched": lambda: bat.batch_envelope(batch_payload, 100),
})
compare("fresh pipeline-100 varying keys (build+send)", 100, sc(60), {
    "sdk": lambda: sdk.pipeline(BatchV2().gets(KEYS)).values(),
    "raw": lambda: [raw.get(k) for k in KEYS],
    "batched": lambda: bat.pipeline(
        b"".join(encode_frame(OP["GET"], k.encode()) for k in KEYS), 100),
})


def mget_frame(keys):
    body = struct.pack("<I", len(keys)) + b"".join(
        struct.pack("<H", len(k)) + k.encode() for k in keys)
    return struct.pack("<BBHI", OP["MGET"], 0, 0, len(body)) + body


def mset_frame(pairs):
    parts = [struct.pack("<I", len(pairs))]
    for k, v in pairs:
        parts.append(struct.pack("<H", len(k)) + k.encode()
                     + struct.pack("<I", len(v)) + v.encode())
    body = b"".join(parts)
    return struct.pack("<BBHI", OP["MSET"], 0, 0, len(body)) + body


compare("get_many-100 (MGET)", 100, sc(60), {
    "sdk": lambda: sdk.get_many(KEYS),
    "raw": lambda: [raw.get(k) for k in KEYS],
    "batched": lambda: bat.seq(mget_frame(KEYS)),
})
compare("set_many-100 (MSET)", 100, sc(60), {
    "sdk": lambda: sdk.set_many(PAIRS),
    "raw": lambda: [raw.set(k, v) for k, v in PAIRS],
    "batched": lambda: bat.seq(mset_frame(PAIRS)),
})
qb = BatchV2().sets(PAIRS, quiet=True)
quiet_payload = b"".join(
    encode_frame(OP["SET"], k.encode(), v.encode(), quiet=True)
    for k, v in PAIRS) + encode_frame(OP["PING"], b"")
compare("write_pipeline-100 SET quiet+barrier", 100, sc(60), {
    "sdk": lambda: sdk.write_pipeline(qb),
    "raw": lambda: [raw.set(k, v) for k, v in PAIRS],
    "batched": lambda: bat.pipeline(quiet_payload, 1),
})

# ------------------------------------------------------------- concurrent
for conc in (64, 256, 1024):
    async def setup_sdk(conc=conc):
        ac = await AsyncClientV2.connect(host=host, port=port,
                                         decode="utf8")

        async def run():
            await asyncio.gather(*[ac.get("bench-k")
                                   for _ in range(conc)])
        return run, ac.close

    async def setup_raw(conc=conc):
        rc = await RawAsync.open()

        async def run():
            await asyncio.gather(*[rc.get("bench-k")
                                   for _ in range(conc)])
        return run, lambda: asyncio.sleep(0, result=rc.close())

    async def setup_bat(conc=conc):
        bc = await BatchedAsync.open()

        async def run():
            await asyncio.gather(*[bc.op(GET_F) for _ in range(conc)])
        return run, lambda: asyncio.sleep(0, result=bc.close())

    async_compare(f"concurrent gather-{conc} GET, 1 conn", conc,
                  sc(max(4, 4096 // conc)),
                  {"sdk": setup_sdk, "raw": setup_raw,
                   "batched": setup_bat})


async def setup_mixed_sdk():
    ac = await AsyncClientV2.connect(host=host, port=port, decode="utf8")

    async def run():
        await asyncio.gather(*[
            ac.get("bench-k") if i % 3 == 0 else
            ac.set("bench-k", "bench-v") if i % 3 == 1 else
            ac.incr("bench-ctr") for i in range(256)])
    return run, ac.close


async def setup_mixed_raw():
    rc = await RawAsync.open()

    async def run():
        await asyncio.gather(*[
            rc.get("bench-k") if i % 3 == 0 else
            rc.set("bench-k", "bench-v") if i % 3 == 1 else
            rc.incr("bench-ctr") for i in range(256)])
    return run, lambda: asyncio.sleep(0, result=rc.close())


async def setup_mixed_bat():
    bc = await BatchedAsync.open()
    frames = [GET_F, SET_F, INCR_F]

    async def run():
        await asyncio.gather(*[bc.op(frames[i % 3]) for i in range(256)])
    return run, lambda: asyncio.sleep(0, result=bc.close())


async_compare("concurrent gather-256 mixed GET/SET/INCR", 256, sc(16),
              {"sdk": setup_mixed_sdk, "raw": setup_mixed_raw,
               "batched": setup_mixed_bat})

# ------------------------------------------------------------------- pool
async def setup_pool_sdk():
    pool = await AsyncPoolV2.create(size=8, host=host, port=port,
                                    decode="utf8")

    async def run():
        await asyncio.gather(*[pool.get("bench-k") for _ in range(1024)])
    return run, pool.close


async def setup_pool_raw():
    conns = [await RawAsync.open() for _ in range(8)]

    async def run():
        await asyncio.gather(*[conns[i % 8].get("bench-k")
                               for i in range(1024)])

    async def closer():
        for c in conns:
            c.close()
    return run, closer


async def setup_pool_bat():
    conns = [await BatchedAsync.open() for _ in range(8)]

    async def run():
        await asyncio.gather(*[conns[i % 8].op(GET_F)
                               for i in range(1024)])

    async def closer():
        for c in conns:
            c.close()
    return run, closer


async_compare("async pool-8 gather-1024 GET", 1024, sc(8),
              {"sdk": setup_pool_sdk, "raw": setup_pool_raw,
               "batched": setup_pool_bat})

# Sync threaded pool: 8 threads x 128 gets per chunk.
pool_sync = PoolV2.create(size=8, host=host, port=port, decode="utf8")
raw_conns = [Raw() for _ in range(8)]
bat_conns = [Batched() for _ in range(8)]


def threaded(fn):
    def run():
        threads = [threading.Thread(target=fn, args=(i,))
                   for i in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
    return run


compare("sync pool-8 threads GET (8x128)", 1024, sc(8), {
    "sdk": threaded(lambda i: [pool_sync.get("bench-k")
                               for _ in range(128)]),
    "raw": threaded(lambda i: [raw_conns[i].get("bench-k")
                               for _ in range(128)]),
    "batched": threaded(lambda i: [bat_conns[i].seq(GET_F)
                                   for _ in range(128)]),
})
pool_sync.close()
for c in raw_conns + bat_conns:
    c.close()

# ----------------------------------------------------------------- pubsub
sdk_sub_c = ClientV2.connect(host=host, port=port, decode="utf8")
sub = sdk_sub_c.subscribe("bench-chan-sdk")
pub_b = BatchV2()
for _ in range(100):
    pub_b.publish("bench-chan-sdk", "hello", quiet=True)
raw_sub = Raw()
raw_sub.op(OP["SUBSCRIBE"], b"bench-chan-raw")
raw_buf = [b""]
bat_sub = Batched()
bat_sub.seq(encode_frame(OP["SUBSCRIBE"], b"bench-chan-bat"))
bat_pub_payload = b"".join(
    encode_frame(OP["PUBLISH"], b"bench-chan-bat", b"hello", quiet=True)
    for _ in range(100)) + encode_frame(OP["PING"], b"")


def sdk_pubsub():
    sdk.write_pipeline(pub_b)
    got = 0
    while got < 100:
        got += len(sub.poll_many(100, timeout=5))


def raw_pubsub():
    for _ in range(100):
        raw.op(OP["PUBLISH"], b"bench-chan-raw", b"hello")
    got, buf = 0, raw_buf[0]
    while got < 100:
        chunk = raw_sub.sock.recv(65536)
        if not chunk:
            raise ConnectionError("closed")
        buf += chunk
        off = 0
        while len(buf) - off >= 8:
            body_len = struct.unpack_from("<I", buf, off + 4)[0]
            total = 8 + body_len
            if len(buf) - off < total:
                break
            if buf[off] == 8:
                p = off + 8
                clen = buf[p] | (buf[p + 1] << 8)
                p += 2 + clen
                plen = buf[p] | (buf[p + 1] << 8)
                p += 2 + plen + 16
                _msg = buf[p:off + total].decode()
                got += 1
            off += total
        buf = buf[off:]
    raw_buf[0] = buf


def bat_pubsub():
    bat.pipeline(bat_pub_payload, 1)  # quiet publishes + barrier ack
    got = 0
    while got < 100:
        typ, p, end = bat_sub._frame()
        if typ == 8:
            clen = bat_sub.buf[p] | (bat_sub.buf[p + 1] << 8)
            q = p + 2 + clen
            plen = bat_sub.buf[q] | (bat_sub.buf[q + 1] << 8)
            q += 2 + plen + 16
            _msg = bat_sub.buf[q:end].decode()
            got += 1


compare("pubsub sync publish-100 -> 1 sub (deliveries)", 100, sc(30),
        {"sdk": sdk_pubsub, "raw": raw_pubsub, "batched": bat_pubsub})
sub.close()
sdk_sub_c.close()
raw_sub.close()
bat_sub.close()


async def setup_pubsub_sdk():
    ac = await AsyncClientV2.connect(host=host, port=port, decode="utf8")
    asub = await ac.subscribe("bench-chan-async-sdk")
    pub = BatchV2()
    for _ in range(100):
        pub.publish("bench-chan-async-sdk", "hello", quiet=True)

    async def run():
        await ac.write_pipeline(pub)
        got = 0
        while got < 100:
            got += len(await asub.recv_many(100, timeout=5))
    return run, ac.close


async def setup_pubsub_raw():
    pub_c = await RawAsync.open()
    sub_c = await BatchedAsync.open()
    await sub_c.op(encode_frame(OP["SUBSCRIBE"], b"bench-chan-async-raw"))

    async def run():
        for _ in range(100):
            await pub_c.op(OP["PUBLISH"], b"bench-chan-async-raw",
                           b"hello")
        await sub_c.recv_pushes(100)

    async def closer():
        pub_c.close()
        sub_c.close()
    return run, closer


async def setup_pubsub_bat():
    bc = await BatchedAsync.open()
    await bc.op(encode_frame(OP["SUBSCRIBE"], b"bench-chan-async-bat"))
    payload = b"".join(
        encode_frame(OP["PUBLISH"], b"bench-chan-async-bat", b"hello",
                     quiet=True) for _ in range(100))

    async def run():
        # One joined quiet-publish write + barrier ping on same conn.
        bc.sock.sendall(payload)
        await bc.op(encode_frame(OP["PING"], b""))
        await bc.recv_pushes(100)
    return run, lambda: asyncio.sleep(0, result=bc.close())


async_compare("pubsub async publish-100 -> 1 sub (deliveries)", 100,
              sc(30), {"sdk": setup_pubsub_sdk, "raw": setup_pubsub_raw,
                       "batched": setup_pubsub_bat})

raw.close()
bat.close()
sdk.close()
for c in children:
    c.kill()
print("\ndone.")
