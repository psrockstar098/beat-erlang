"""BEAT v2 Python bench: SDK v2 vs competent hand-written raw v2.
10 workloads: seq GET/SET/INCR, mixed, pipeline-10, pipeline-100,
batch-100, concurrent-64 (asyncio), pool-8x64 (asyncio), pubsub.
Same op counts both sides; sides alternate in small chunks inside each
repetition so scheduler drift cancels; median of 5 repetitions.
  python3 bench/bench_protocol.py
  BEAT_ADDR=127.0.0.1:5555 python3 bench/bench_protocol.py  (real v2 server)
Mock numbers measure client overhead + mock ceiling, not the real
server. Raw collects bare values (less work than the SDK's lazy
(ok, value) results). BEAT_BENCH_SCALE=0.25 shrinks op counts.
"""
import asyncio
import os
import resource
import socket
import subprocess
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from beat_protocol import (ClientV2, AsyncClientV2, AsyncPoolV2, BatchV2,  # noqa: E402
                     encode_frame, encode_hello_request, OP)

SCALE = float(os.environ.get("BEAT_BENCH_SCALE", "1"))


def sc(n):
    return max(25, round(n * SCALE))


def spawn_mock():
    here = os.path.dirname(os.path.abspath(__file__))
    child = subprocess.Popen(
        [sys.executable, os.path.join(here, "mock_protocol_server.py"),
         "--mode", "v2"], stdout=subprocess.PIPE, text=True)
    line = child.stdout.readline()
    return child, int(line.split()[1])


real = os.environ.get("BEAT_ADDR")
host, port, children = "127.0.0.1", 5555, []
if real:
    host, _, p = real.rpartition(":")
    port = int(p)
else:
    c, port = spawn_mock()
    children.append(c)
print(f"target: {'real server ' + real if real else 'MOCK v2 (client overhead only)'} scale={SCALE}")


class RawV2:
    """Competent hand-rolled sync: prebuilt frames, offset-scan parser."""

    def __init__(self):
        self.sock = socket.create_connection((host, port))
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.buf = b""
        self.off = 0
        self.sock.sendall(encode_hello_request())
        self._read_reply()

    def _read_reply(self):
        buf, off = self.buf, self.off
        while True:
            if len(buf) - off >= 8:
                body_len = int.from_bytes(buf[off + 4:off + 8], "little")
                total = 8 + (4 if buf[off + 1] & 2 else 0) + body_len
                if len(buf) - off >= total:
                    typ = buf[off]
                    p = off + 8 + (4 if buf[off + 1] & 2 else 0)
                    if buf[off + 1] & 0x10:
                        p += buf[p] | (buf[p + 1] << 8)
                    body = buf[p:off + total]
                    off += total
                    self.buf = buf[off:] if off < len(buf) else b""
                    self.off = 0
                    if typ == 1:
                        return body.decode()
                    if typ == 2:
                        return int.from_bytes(body, "little", signed=True)
                    return None
            chunk = self.sock.recv(65536)
            if not chunk:
                raise ConnectionError("closed")
            buf = buf[off:] + chunk if off else buf + chunk
            off = 0

    def op(self, frame):
        self.sock.sendall(frame)
        return self._read_reply()

    def pipeline(self, payload, n):
        self.sock.sendall(payload)
        return [self._read_reply() for _ in range(n)]

    def close(self):
        self.sock.close()


class RawAsync:
    """Competent hand-rolled asyncio: FIFO futures, write per op."""

    def __init__(self, reader, writer):
        self.reader, self.writer = reader, writer
        self.waiters = []
        self.head = 0
        self.buf = b""
        self.task = asyncio.ensure_future(self._loop())

    @classmethod
    async def open(cls):
        reader, writer = await asyncio.open_connection(host, port)
        sock = writer.get_extra_info("socket")
        if sock:
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        writer.write(encode_hello_request())
        await reader.read(65536)  # HELLO reply (single frame)
        return cls(reader, writer)

    async def _loop(self):
        buf = self.buf
        while True:
            chunk = await self.reader.read(65536)
            if not chunk:
                return
            buf += chunk
            off = 0
            while len(buf) - off >= 8:
                body_len = int.from_bytes(buf[off + 4:off + 8], "little")
                total = 8 + body_len
                if len(buf) - off < total:
                    break
                typ = buf[off]
                if typ == 1:
                    val = buf[off + 8:off + total].decode()
                elif typ == 2:
                    val = int.from_bytes(buf[off + 8:off + total],
                                         "little", signed=True)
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


def compare(label, chunk_ops, chunks, fns, reps=5, lat=False):
    """fns: {name: chunk_fn(lat|None)} sync chunk functions."""
    keys = list(fns)
    for k in keys:
        try:
            fns[k](None)
        except Exception:
            pass
    per_rep = {k: [] for k in keys}
    for rep in range(reps):
        acc = {k: {"ms": 0.0, "cpu": 0.0, "errors": 0,
                   "rss0": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                   "lat": [] if lat else None} for k in keys}
        for c in range(chunks):
            order = keys if (c + rep) % 2 == 0 else keys[::-1]
            for k in order:
                a = acc[k]
                cpu0 = time.process_time()
                t0 = time.perf_counter()
                try:
                    fns[k](a["lat"])
                except Exception as e:  # noqa: BLE001
                    a["errors"] += 1
                    print("  ERR", k, e)
                a["ms"] += (time.perf_counter() - t0) * 1000
                a["cpu"] += time.process_time() - cpu0
        for k in keys:
            a = acc[k]
            ops = chunk_ops * chunks
            r = {"ops_s": round(ops / (a["ms"] / 1000)),
                 "cpu_pct": round(a["cpu"] * 1000 / a["ms"] * 100, 1),
                 "rss_delta_mb": round(
                     (resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
                      - a["rss0"]) / 1024, 2),
                 "errors": a["errors"]}
            if a["lat"]:
                s = sorted(a["lat"])
                r["p50_us"] = round(s[len(s) // 2] * 1e6)
                r["p99_us"] = round(s[int(len(s) * 0.99)] * 1e6)
            per_rep[k].append(r)
    med = {k: sorted(v, key=lambda x: x["ops_s"])[reps // 2]
           for k, v in per_rep.items()}
    base = med["raw"]["ops_s"]
    print(f"\n{label} ({chunk_ops * chunks} ops/side/rep, median of {reps}, interleaved)")
    for k in keys:
        m = med[k]
        ratio = f"  {m['ops_s'] / base:.2f}x raw" if k != "raw" else "          "
        lat_s = f"  p50 {m['p50_us']}us p99 {m['p99_us']}us" if "p50_us" in m else ""
        print(f"  {k:<6} {m['ops_s']:>9} ops/s{ratio}{lat_s}  "
              f"cpu {m['cpu_pct']}% rssΔ {m['rss_delta_mb']}MB errors {m['errors']}")
    return med


sdk = ClientV2.connect(host=host, port=port, decode="utf8")
raw = RawV2()
sdk.set("bench-k", "bench-v")
GET_F = encode_frame(OP["GET"], b"bench-k")
SET_F = encode_frame(OP["SET"], b"bench-k", b"bench-v")
INCR_F = encode_frame(OP["INCR"], b"bench-ctr")


def seq_chunk(n, fn):
    def run(lat):
        for _ in range(n):
            t = time.perf_counter() if lat is not None else 0
            fn()
            if lat is not None:
                lat.append(time.perf_counter() - t)
    return run


SEQ_N, SEQ_CHUNKS = sc(25), 120
compare("1 sequential GET", SEQ_N, SEQ_CHUNKS, {
    "sdk": seq_chunk(SEQ_N, lambda: sdk.get("bench-k")),
    "raw": seq_chunk(SEQ_N, lambda: raw.op(GET_F)),
}, lat=True)
compare("2 sequential SET", SEQ_N, SEQ_CHUNKS, {
    "sdk": seq_chunk(SEQ_N, lambda: sdk.set("bench-k", "bench-v")),
    "raw": seq_chunk(SEQ_N, lambda: raw.op(SET_F)),
}, lat=True)
compare("3 sequential INCR", SEQ_N, SEQ_CHUNKS, {
    "sdk": seq_chunk(SEQ_N, lambda: sdk.incr("bench-ctr")),
    "raw": seq_chunk(SEQ_N, lambda: raw.op(INCR_F)),
}, lat=True)


def mixed_sdk(lat):
    for _ in range(SEQ_N):
        t = time.perf_counter() if lat is not None else 0
        sdk.get("bench-k")
        sdk.set("bench-k", "bench-v")
        sdk.incr("bench-ctr")
        sdk.get("bench-k")
        if lat is not None:
            lat.append((time.perf_counter() - t) / 4)


def mixed_raw(lat):
    for _ in range(SEQ_N):
        t = time.perf_counter() if lat is not None else 0
        raw.op(GET_F)
        raw.op(SET_F)
        raw.op(INCR_F)
        raw.op(GET_F)
        if lat is not None:
            lat.append((time.perf_counter() - t) / 4)


compare("4 mixed sequential GET/SET/INCR/GET", SEQ_N * 4, SEQ_CHUNKS,
        {"sdk": mixed_sdk, "raw": mixed_raw}, lat=True)

PIPE_ROUNDS = sc(120)
for label, n in [("5 pipeline-10 GET", 10), ("6 pipeline-100 GET", 100)]:
    rounds = max(1, round(100 / n))
    b = BatchV2()
    for _ in range(n):
        b.get("bench-k")
    payload = GET_F * n
    chunks = max(10, round(PIPE_ROUNDS * 100 / (n * rounds)))

    def sdk_pipe(_lat, b=b, rounds=rounds):
        for _ in range(rounds):
            sdk.pipeline(b)

    def raw_pipe(_lat, payload=payload, n=n, rounds=rounds):
        for _ in range(rounds):
            raw.pipeline(payload, n)

    compare(label, n * rounds, chunks, {"sdk": sdk_pipe, "raw": raw_pipe})

b100 = BatchV2()
for _ in range(100):
    b100.get("bench-k")
compare("7 batch-100 envelope GET (raw=pipeline-100)", 100, PIPE_ROUNDS, {
    "sdk": lambda _lat: sdk.batch(b100),
    "raw": lambda _lat: raw.pipeline(GET_F * 100, 100),
})

# Async concurrent + pool. Chunk functions drive one event loop run each;
# clients persist across chunks inside the loop via a holder.
CONC_OPS = sc(800)


def async_compare(label, setup):
    async def main():
        runners = {"sdk": await setup("sdk"), "raw": await setup("raw")}
        keys = ["sdk", "raw"]
        for k in keys:
            await runners[k](CONC_OPS)  # warmup
        per_rep = {k: [] for k in keys}
        for rep in range(5):
            acc = {k: {"ms": 0.0, "cpu": 0.0, "errors": 0,
                       "rss0": resource.getrusage(
                           resource.RUSAGE_SELF).ru_maxrss}
                   for k in keys}
            for c in range(30):
                order = keys if (c + rep) % 2 == 0 else keys[::-1]
                for k in order:
                    a = acc[k]
                    cpu0 = time.process_time()
                    t0 = time.perf_counter()
                    try:
                        await runners[k](CONC_OPS)
                    except Exception as e:  # noqa: BLE001
                        a["errors"] += 1
                        print("  ERR", k, e)
                    a["ms"] += (time.perf_counter() - t0) * 1000
                    a["cpu"] += time.process_time() - cpu0
            for k in keys:
                a = acc[k]
                per_rep[k].append({
                    "ops_s": round(CONC_OPS * 30 / (a["ms"] / 1000)),
                    "cpu_pct": round(a["cpu"] * 1000 / a["ms"] * 100, 1),
                    "rss_delta_mb": round(
                        (resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
                         - a["rss0"]) / 1024, 2),
                    "errors": a["errors"]})
        med = {k: sorted(v, key=lambda x: x["ops_s"])[2]
               for k, v in per_rep.items()}
        base = med["raw"]["ops_s"]
        print(f"\n{label} ({CONC_OPS * 30} ops/side/rep, median of 5, interleaved)")
        for k in keys:
            m = med[k]
            ratio = f"  {m['ops_s'] / base:.2f}x raw" if k != "raw" else "          "
            print(f"  {k:<6} {m['ops_s']:>9} ops/s{ratio}  "
                  f"cpu {m['cpu_pct']}% rssΔ {m['rss_delta_mb']}MB "
                  f"errors {m['errors']}")

    asyncio.run(main())


async def setup_concurrent(side):
    if side == "sdk":
        ac = await AsyncClientV2.connect(host=host, port=port, decode="utf8")

        async def run(n):
            done = 0

            async def worker():
                nonlocal done
                while done < n:
                    done += 1
                    await ac.get("bench-k")
            await asyncio.gather(*[worker() for _ in range(64)])
        return run
    rc = await RawAsync.open()

    async def run_raw(n):
        done = 0

        async def worker():
            nonlocal done
            while done < n:
                done += 1
                await rc.op(GET_F)
        await asyncio.gather(*[worker() for _ in range(64)])
    return run_raw


async_compare("8 concurrent 64 in-flight GET, 1 conn (asyncio)",
              setup_concurrent)


async def setup_pool(side):
    if side == "sdk":
        pool = await AsyncPoolV2.create(size=8, host=host, port=port,
                                        decode="utf8")

        async def run(n):
            done = 0

            async def worker():
                nonlocal done
                while done < n:
                    done += 1
                    await pool.get("bench-k")
            await asyncio.gather(*[worker() for _ in range(64)])
        return run
    conns = [await RawAsync.open() for _ in range(8)]

    async def run_raw(n):
        done = 0
        idx = 0

        async def worker():
            nonlocal done, idx
            c = conns[idx % 8]
            idx += 1
            while done < n:
                done += 1
                await c.op(GET_F)
        await asyncio.gather(*[worker() for _ in range(64)])
    return run_raw


async_compare("9 pool 8 conns, 64 workers GET (asyncio)", setup_pool)

# Pub/sub: publisher pipelines 100 publishes; one subscriber counts
# deliveries; chunk ends when all deliveries arrived. Separate channels
# per side so deliveries never cross-count.
sdk_sub = ClientV2.connect(host=host, port=port, decode="utf8")
sdk_got = [0]
sub = sdk_sub.subscribe("bench-chan-sdk",
                        lambda m: sdk_got.__setitem__(0, sdk_got[0] + 1))
raw_sub = RawV2()
raw_sub.op(encode_frame(OP["SUBSCRIBE"], b"bench-chan-raw"))
pub_batch = BatchV2()
for _ in range(100):
    pub_batch.publish("bench-chan-sdk", "hello")
PUB_PAYLOAD = encode_frame(OP["PUBLISH"], b"bench-chan-raw", b"hello") * 100
raw_got = [0]
raw_buf = [b""]


def sdk_pubsub(_lat):
    sdk_got[0] = 0
    sdk.pipeline(pub_batch)
    while sdk_got[0] < 100:
        sdk_sub._pump(1.0)


def raw_pubsub(_lat):
    raw_got[0] = 0
    raw.pipeline(PUB_PAYLOAD, 100)
    buf = raw_buf[0]
    while raw_got[0] < 100:
        chunk = raw_sub.sock.recv(65536)
        if not chunk:
            raise ConnectionError("closed")
        buf += chunk
        off = 0
        while len(buf) - off >= 8:
            body_len = int.from_bytes(buf[off + 4:off + 8], "little")
            total = 8 + body_len
            if len(buf) - off < total:
                break
            if buf[off] == 8:  # PUSH: parse channel+message
                p = off + 8
                clen = buf[p] | (buf[p + 1] << 8)
                p += 2
                channel = buf[p:p + clen].decode()
                p += clen
                plen = buf[p] | (buf[p + 1] << 8)
                p += 2 + plen + 16
                message = buf[p:off + total].decode()
                raw_got[0] += 1
            off += total
        buf = buf[off:]
    raw_buf[0] = buf


compare("10 pubsub publish-pipeline-100 -> 1 subscriber (deliveries/s)",
        100, sc(90), {"sdk": sdk_pubsub, "raw": raw_pubsub})

sub.close()
sdk_sub.close()
raw_sub.close()
raw.close()
sdk.close()
for c in children:
    c.kill()
print("\ndone. Ceilings: 2-CPU VM shared with other lanes; mock is Python "
      "threaded, GIL-bound per process.")
