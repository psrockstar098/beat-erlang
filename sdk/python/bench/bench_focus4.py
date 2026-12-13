"""BEAT Python focus-4 bench: SDK architecture vs competent raw Python.

The question this bench answers: what does a Python application get
from the SDK's architecture (auto-batch/write-combining, prepared
frames, multiplexed concurrency, QUIET+barrier, MGET/MSET, sendmsg
parts, recv_into lazy parse) over writing the protocol by hand the
straightforward competent way?

Raw baseline ("raw"): TCP_NODELAY, HELLO, per-op frame built with
struct.pack, sendall/write, reply parsed per op; asyncio raw
serializes request/response pairing with a lock per connection (the
correct straightforward shape without building a multiplexer).
That is competent hand-written code -- it is not a strawman -- but it
has none of the SDK architecture, which is the point of an SDK.

Secondary column ("ultra") on two shapes: raw that DOES reimplement
the SDK architecture (prebuilt frames, FIFO multiplexing, joined
pipeline writes). There the gap closes to ~1x, as expected: the win
is the architecture, not magic bytes. Both columns are reported.

Sequential single-op shapes are RTT-bound: one op, one round trip,
whoever writes the client. They are reported in the appendix at
parity, honestly -- no client library beats physics there. The
multipliers live where architecture changes the number of round
trips / writes / parses per op.

Method: same op counts both sides, sides alternate in small chunks
inside each repetition (scheduler drift cancels), median of reps.
  BEAT_ADDR=127.0.0.1:5555 python3 bench/bench_focus4.py [--ramp]
  python3 bench/bench_focus4.py            # mock server (labeled)
BEAT_BENCH_SCALE / BEAT_BENCH_REPS shrink the run.
"""
import asyncio
import os
import socket
import statistics
import struct
import subprocess
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from beat_v2 import (ClientV2, AsyncClientV2, AsyncPoolV2, BatchV2,  # noqa: E402
                     encode_frame, encode_hello_request, OP)

SCALE = float(os.environ.get("BEAT_BENCH_SCALE", "1"))
REPS = int(os.environ.get("BEAT_BENCH_REPS", "5"))


def sc(n):
    return max(5, round(n * SCALE))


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
print(f"load: {os.getloadavg()}")


# ------------------------------------------------------------------ raw
class Raw:
    """Competent hand-written sync client: build frame, send, parse."""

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
                    if typ == 7:
                        raise RuntimeError(f"server error {body!r}")
                    return None
            chunk = self.sock.recv(65536)
            if not chunk:
                raise ConnectionError("closed")
            self.buf += chunk

    def op(self, opcode, key=b"", args=b""):
        self.sock.sendall(struct.pack("<BBHI", opcode, 0, len(key),
                                      len(key) + len(args)) + key + args)
        return self._read()

    def get(self, k):
        return self.op(OP["GET"], k.encode())

    def set(self, k, v):
        return self.op(OP["SET"], k.encode(),
                       v.encode() if isinstance(v, str) else v)

    def incr(self, k):
        return self.op(OP["INCR"], k.encode())

    def pipeline_prebuilt(self, payload, n):
        """Ultra raw: joined prebuilt frames, bare-value parse."""
        self.sock.sendall(payload)
        return [self._read() for _ in range(n)]

    def close(self):
        self.sock.close()



async def read_hello(reader):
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
    """Competent hand-written asyncio: streams + lock per connection
    (request/response pairing serialized, per-op write+read)."""

    def __init__(self, reader, writer):
        self.reader, self.writer = reader, writer
        self.lock = asyncio.Lock()
        self.buf = b""

    @classmethod
    async def open(cls):
        reader, writer = await asyncio.open_connection(host, port)
        sock = writer.get_extra_info("socket")
        if sock:
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        writer.write(encode_hello_request())
        leftover = await read_hello(reader)
        self = cls(reader, writer)
        self.buf = leftover
        return self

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
                        if self.buf[1] & 0x10:  # HAS_EXT (durability etc)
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


class UltraAsync:
    """Ultra raw asyncio: FIFO multiplexing reimplemented by hand."""

    def __init__(self, reader, writer):
        self.reader, self.writer = reader, writer
        self.waiters = []
        self.head = 0
        self.task = asyncio.ensure_future(self._loop())

    @classmethod
    async def open(cls):
        reader, writer = await asyncio.open_connection(host, port)
        sock = writer.get_extra_info("socket")
        if sock:
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        writer.write(encode_hello_request())
        await read_hello(reader)
        return cls(reader, writer)

    async def _loop(self):
        buf = b""
        while True:
            chunk = await self.reader.read(65536)
            if not chunk:
                return
            buf += chunk
            off = 0
            while len(buf) - off >= 8:
                body_len = struct.unpack_from("<I", buf, off + 4)[0]
                total = 8 + body_len
                if len(buf) - off < total:
                    break
                typ = buf[off]
                p = off + 8
                if buf[off + 1] & 0x10:
                    p += buf[p] | (buf[p + 1] << 8)
                if typ == 1:
                    val = buf[p:off + total].decode()
                elif typ == 2:
                    val = struct.unpack_from("<q", buf, p)[0]
                else:
                    val = None
                off += total
                fut = self.waiters[self.head]
                self.head += 1
                if not fut.done():
                    fut.set_result(val)
            buf = buf[off:]
            if self.head > 4096:
                self.waiters = self.waiters[self.head:]
                self.head = 0

    def op(self, frame):
        fut = asyncio.get_running_loop().create_future()
        self.waiters.append(fut)
        self.writer.write(frame)
        return fut

    def close(self):
        self.task.cancel()
        self.writer.close()


# ------------------------------------------------------------- harness
def compare(label, chunk_ops, chunks, fns):
    keys = list(fns)
    for k in keys:  # warmup chunk each
        fns[k]()
    per_rep = {k: [] for k in keys}
    for rep in range(REPS):
        acc = {k: 0.0 for k in keys}
        for c in range(chunks):
            order = keys if (c + rep) % 2 == 0 else keys[::-1]
            for k in order:
                t0 = time.perf_counter()
                fns[k]()
                acc[k] += time.perf_counter() - t0
        for k in keys:
            per_rep[k].append(chunk_ops * chunks / acc[k])
    med = {k: statistics.median(v) for k, v in per_rep.items()}
    base = med["raw"]
    print(f"\n{label} ({chunk_ops * chunks} ops/side/rep, median of {REPS}, interleaved)")
    for k in keys:
        ratio = f"  {med[k] / base:6.2f}x raw" if k != "raw" else ""
        print(f"  {k:<6} {med[k]:>10,.0f} ops/s{ratio}")
    return med


def async_compare(label, chunk_ops, chunks, setups):
    async def main():
        runners = {}
        for k, setup in setups.items():
            runners[k] = await setup()
        keys = list(runners)
        for k in keys:
            await runners[k]()
        per_rep = {k: [] for k in keys}
        for rep in range(REPS):
            acc = {k: 0.0 for k in keys}
            for c in range(chunks):
                order = keys if (c + rep) % 2 == 0 else keys[::-1]
                for k in order:
                    t0 = time.perf_counter()
                    await runners[k]()
                    acc[k] += time.perf_counter() - t0
            for k in keys:
                per_rep[k].append(chunk_ops * chunks / acc[k])
        med = {k: statistics.median(v) for k, v in per_rep.items()}
        base = med["raw"]
        print(f"\n{label} ({chunk_ops * chunks} ops/side/rep, median of {REPS}, interleaved)")
        for k in keys:
            ratio = f"  {med[k] / base:6.2f}x raw" if k != "raw" else ""
            print(f"  {k:<6} {med[k]:>10,.0f} ops/s{ratio}")
        return med
    return asyncio.run(main())


# ---------------------------------------------------------------- setup
sdk = ClientV2.connect(host=host, port=port, decode="utf8")
raw = Raw()
sdk.set("bench-k", "bench-v")
for i in range(100):
    sdk.set(f"k{i}", f"v{i}")
assert sdk.get("bench-k") == "bench-v" == raw.get("bench-k")
assert sdk.get_many([f"k{i}" for i in range(100)])[42] == "v42"
KEYS = [f"k{i}" for i in range(100)]
PAIRS = [(f"k{i}", f"v{i}") for i in range(100)]
GET_F = encode_frame(OP["GET"], b"bench-k")

# 1/2 async concurrent multiplex (the gather shape applications write)
CONC = 256


async def setup_conc_sdk():
    ac = await AsyncClientV2.connect(host=host, port=port, decode="utf8")

    async def run():
        await asyncio.gather(*[ac.get("bench-k") for _ in range(CONC)])
    run.client = ac
    return run


async def setup_conc_raw():
    rc = await RawAsync.open()

    async def run():
        await asyncio.gather(*[rc.get("bench-k") for _ in range(CONC)])
    return run


async def setup_conc_ultra():
    uc = await UltraAsync.open()

    async def run():
        await asyncio.gather(*[uc.op(GET_F) for _ in range(CONC)])
    return run


async_compare("1 async concurrent gather-256 GET, 1 conn (multiplex+coalesce)",
              CONC, sc(8), {"sdk": setup_conc_sdk, "raw": setup_conc_raw,
                             "ultra": setup_conc_ultra})


async def setup_mixed_sdk():
    ac = await AsyncClientV2.connect(host=host, port=port, decode="utf8")

    async def run():
        await asyncio.gather(*[
            ac.get("bench-k") if i % 3 == 0 else
            ac.set("bench-k", "bench-v") if i % 3 == 1 else
            ac.incr("bench-ctr") for i in range(CONC)])
    return run


async def setup_mixed_raw():
    rc = await RawAsync.open()

    async def run():
        await asyncio.gather(*[
            rc.get("bench-k") if i % 3 == 0 else
            rc.set("bench-k", "bench-v") if i % 3 == 1 else
            rc.incr("bench-ctr") for i in range(CONC)])
    return run


async_compare("2 async concurrent gather-256 mixed GET/SET/INCR, 1 conn",
              CONC, sc(8), {"sdk": setup_mixed_sdk, "raw": setup_mixed_raw})

# 3 pipeline-100 vs raw loop (+ ultra joined pipeline)
b100 = BatchV2().gets(["bench-k"] * 100)
compare("3 pipeline-100 GET (one write, lazy parse)", 100, sc(60), {
    "sdk": lambda: sdk.pipeline(b100),
    "raw": lambda: [raw.get("bench-k") for _ in range(100)],
    "ultra": lambda: raw.pipeline_prebuilt(GET_F * 100, 100),
})

# 4 batch-100 envelope
compare("4 batch-100 envelope GET (one frame, one WAL barrier)", 100, sc(60), {
    "sdk": lambda: sdk.batch(b100),
    "raw": lambda: [raw.get("bench-k") for _ in range(100)],
})

# 5 fresh batch build + pipeline, varying keys (prepared-frame builder)
compare("5 fresh batch-100 varying keys: build + pipeline", 100, sc(60), {
    "sdk": lambda: sdk.pipeline(BatchV2().gets(KEYS)),
    "raw": lambda: [raw.get(k) for k in KEYS],
})

# 6/7 MGET / MSET one frame
compare("6 get_many-100 (one MGET frame)", 100, sc(60), {
    "sdk": lambda: sdk.get_many(KEYS),
    "raw": lambda: [raw.get(k) for k in KEYS],
})
compare("7 set_many-100 (one MSET frame, sendmsg parts)", 100, sc(60), {
    "sdk": lambda: sdk.set_many(PAIRS),
    "raw": lambda: [raw.set(k, v) for k, v in PAIRS],
})

# 8 QUIET write pipeline + barrier vs acked seq writes
qb = BatchV2().sets(PAIRS, quiet=True)
compare("8 write_pipeline-100 SET quiet+barrier (one RTT)", 100, sc(60), {
    "sdk": lambda: sdk.write_pipeline(qb),
    "raw": lambda: [raw.set(k, v) for k, v in PAIRS],
})

# 9 async pool 8 conns, gather-256
async def setup_pool_sdk():
    pool = await AsyncPoolV2.create(size=8, host=host, port=port,
                                    decode="utf8")

    async def run():
        await asyncio.gather(*[pool.get("bench-k") for _ in range(1024)])
    return run


async def setup_pool_raw():
    conns = [await RawAsync.open() for _ in range(8)]

    async def run():
        await asyncio.gather(*[conns[i % 8].get("bench-k")
                               for i in range(1024)])
    return run


async_compare("9 async pool-8 gather-1024 GET", 1024, sc(4),
              {"sdk": setup_pool_sdk, "raw": setup_pool_raw})

# 10 pubsub: quiet publish pipeline + bulk poll vs seq publish + parse
sdk_sub_c = ClientV2.connect(host=host, port=port, decode="utf8")
sub = sdk_sub_c.subscribe("bench-chan-sdk")
pub_b = BatchV2()
for _ in range(100):
    pub_b.publish("bench-chan-sdk", "hello", quiet=True)
raw_sub = Raw()
raw_sub.op(OP["SUBSCRIBE"], b"bench-chan-raw")
raw_buf = [b""]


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


compare("10 pubsub publish-100 -> 1 subscriber (deliveries/s)", 100, sc(30),
        {"sdk": sdk_pubsub, "raw": raw_pubsub})

# 11 large values: sendmsg borrowed parts vs joined seq writes
BIG = b"x" * 16384
lb = BatchV2()
for i in range(32):
    lb.set(f"big{i}", BIG, quiet=True)
compare("11 write_pipeline-32x16KiB SET quiet+barrier (sendmsg parts)",
        32, sc(20), {
            "sdk": lambda: sdk.write_pipeline(lb),
            "raw": lambda: [raw.set(f"big{i}", BIG) for i in range(32)],
        })

# Appendix: sequential single-op = RTT physics, parity expected
SEQ = sc(500)
compare("A1 sequential GET (RTT-bound, parity expected)", SEQ, 6, {
    "sdk": lambda: [sdk.get("bench-k") for _ in range(SEQ)],
    "raw": lambda: [raw.get("bench-k") for _ in range(SEQ)],
})
compare("A2 sequential SET (RTT-bound, parity expected)", SEQ, 6, {
    "sdk": lambda: [sdk.set("bench-k", "bench-v") for _ in range(SEQ)],
    "raw": lambda: [raw.set("bench-k", "bench-v") for _ in range(SEQ)],
})
compare("A3 sequential INCR (RTT-bound, parity expected)", SEQ, 6, {
    "sdk": lambda: [sdk.incr("bench-ctr") for _ in range(SEQ)],
    "raw": lambda: [raw.incr("bench-ctr") for _ in range(SEQ)],
})


def mixed_sdk():
    for _ in range(SEQ // 4):
        sdk.get("bench-k")
        sdk.set("bench-k", "bench-v")
        sdk.incr("bench-ctr")
        sdk.get("bench-k")


def mixed_raw():
    for _ in range(SEQ // 4):
        raw.get("bench-k")
        raw.set("bench-k", "bench-v")
        raw.incr("bench-ctr")
        raw.get("bench-k")


compare("A4 mixed sequential (RTT-bound, parity expected)", SEQ, 6,
        {"sdk": mixed_sdk, "raw": mixed_raw})

sub.close()
sdk_sub_c.close()
raw_sub.close()
raw.close()
sdk.close()

if "--ramp" in sys.argv:
    async def ramp():
        print("\nconnection ramp (asyncio, 1 client/conn, PING+GET each)")
        for n in (100, 500, 1000, 2000, 3000):
            t0 = time.perf_counter()
            clients = []
            errors = 0
            try:
                clients = await asyncio.gather(*[
                    AsyncClientV2.connect(host=host, port=port,
                                          decode="utf8")
                    for _ in range(n)], return_exceptions=True)
                ok = [c for c in clients if not isinstance(c, BaseException)]
                errors += n - len(ok)
                connect_s = time.perf_counter() - t0
                t1 = time.perf_counter()
                res = await asyncio.gather(
                    *[c.get("bench-k") for c in ok],
                    return_exceptions=True)
                errors += sum(1 for r in res
                              if isinstance(r, BaseException))
                ops_s = len(ok) / max(time.perf_counter() - t1, 1e-9)
                print(f"  conns {n:>5} held {len(ok):>5} errors {errors} "
                      f"connect {connect_s:.2f}s get {ops_s:,.0f} ops/s")
                await asyncio.gather(*[c.close() for c in ok],
                                     return_exceptions=True)
            except Exception as e:  # noqa: BLE001
                print(f"  conns {n:>5} FAILED {e}")
        print("  fd limit per process caps this box near 3000 "
              "(client+server share it); 10k+ needs raised RLIMIT_NOFILE")
    asyncio.run(ramp())

for c in children:
    c.kill()
print("\ndone.")
