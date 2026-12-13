"""BEAT v2 Python bench: SDK v2 (sync+async) vs raw socket v2 vs SDK v1.
  python3 bench/bench_v2.py                 (own mocks, separate processes)
  BEAT_ADDR=127.0.0.1:5555 python3 bench/bench_v2.py   (real v2; v1 skipped)
Mock numbers measure client overhead + mock ceiling, not the real server.
Same op counts, interleaved rounds, median reported.
"""
import asyncio
import os
import resource
import socket
import struct
import subprocess
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from beat_v2 import (ClientV2, AsyncClientV2, AsyncPoolV2, BatchV2,  # noqa: E402
                     encode_frame, encode_hello_request, OP)
import beat as beat_v1  # noqa: E402


def spawn_mock(mode):
    here = os.path.dirname(os.path.abspath(__file__))
    child = subprocess.Popen(
        [sys.executable, os.path.join(here, "mock_v2_server.py"),
         "--mode", mode], stdout=subprocess.PIPE, text=True)
    line = child.stdout.readline()
    return child, int(line.split()[1])


real = os.environ.get("BEAT_ADDR")
host, port, port_v1, children = "127.0.0.1", 5555, None, []
if real:
    host, _, p = real.rpartition(":")
    port = int(p)
else:
    c, port = spawn_mock("v2")
    children.append(c)
    c, port_v1 = spawn_mock("v1")
    children.append(c)
print(f"target: {'real server ' + real if real else 'MOCK v2+v1 (client overhead only)'}")


class RawV2:
    """Competent hand-rolled: prebuilt frames, buffered header-scan parser."""

    def __init__(self):
        self.sock = socket.create_connection((host, port))
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.buf = bytearray()
        self.sock.sendall(encode_hello_request())
        self._read_reply()  # HELLO

    def _read_reply(self):
        while True:
            if len(self.buf) >= 8:
                body_len = struct.unpack_from("<I", self.buf, 4)[0]
                total = 8 + (4 if self.buf[1] & 2 else 0) + body_len
                if len(self.buf) >= total:
                    typ = self.buf[0]
                    p = 8 + (4 if self.buf[1] & 2 else 0)
                    if self.buf[1] & 0x10:
                        p += struct.unpack_from("<H", self.buf, p)[0]
                    body = bytes(self.buf[p:total])
                    del self.buf[:total]
                    if typ == 1:
                        return body.decode()
                    if typ == 2:
                        return struct.unpack("<q", body)[0]
                    return None
            chunk = self.sock.recv(65536)
            if not chunk:
                raise ConnectionError("closed")
            self.buf += chunk

    def op(self, frame):
        self.sock.sendall(frame)
        return self._read_reply()

    def pipeline(self, payload, n):
        self.sock.sendall(payload)
        return [self._read_reply() for _ in range(n)]

    def close(self):
        self.sock.close()


def timed(ops, fn, lat=None):
    rss0 = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    cpu0 = time.process_time()
    t0 = time.perf_counter()
    errors = 0
    try:
        fn(lat)
    except Exception as e:  # noqa: BLE001
        errors += 1
        print("  ERR", e)
    ms = (time.perf_counter() - t0) * 1000
    cpu = time.process_time() - cpu0
    rss1 = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    r = {"ops_s": round(ops / (ms / 1000)), "errors": errors,
         "cpu_pct": round(cpu * 1000 / ms * 100, 1),
         "rss_delta_mb": round((rss1 - rss0) / 1024, 2)}
    if lat:
        s = sorted(lat)
        r["p50_us"] = round(s[len(s) // 2] * 1e6)
        r["p99_us"] = round(s[int(len(s) * 0.99)] * 1e6)
    return r


def compare(label, ops, fns, rounds=3, lat=False):
    acc = {k: [] for k in fns}
    keys = list(fns)
    for r in range(rounds):
        for k in (keys if r % 2 == 0 else keys[::-1]):
            acc[k].append(timed(ops, fns[k], [] if lat else None))
    med = {k: sorted(v, key=lambda x: x["ops_s"])[len(v) // 2]
           for k, v in acc.items()}
    base = med.get("raw", {}).get("ops_s")
    print(f"\n{label} ({ops} ops/round, median of {rounds})")
    for k in keys:
        m = med[k]
        ratio = f"  {m['ops_s'] / base:.2f}x raw" if base and k != "raw" else "          "
        lat_s = f"  p50 {m['p50_us']}us p99 {m['p99_us']}us" if "p50_us" in m else ""
        print(f"  {k:<10} {m['ops_s']:>9} ops/s{ratio}{lat_s}  "
              f"cpu {m['cpu_pct']}% rssΔ {m['rss_delta_mb']}MB errors {m['errors']}")


sdk = ClientV2.connect(host=host, port=port, decode="utf8")
raw = RawV2()
v1 = beat_v1.connect(host, port_v1, decode_responses=True) if port_v1 else None
sdk.set("bench-k", "bench-v")
GET_F = encode_frame(OP["GET"], b"bench-k")
SET_F = encode_frame(OP["SET"], b"bench-k", b"bench-v")
INCR_F = encode_frame(OP["INCR"], b"bench-ctr")
N = 1500


def seq(fn):
    def run(lat):
        for _ in range(N):
            t = time.perf_counter() if lat is not None else 0
            fn()
            if lat is not None:
                lat.append(time.perf_counter() - t)
    return run


def sdk_pipe(n):
    def run(_lat):
        b = BatchV2()
        for _ in range(n):
            b.get("bench-k")
        for _ in range(12000 // n):
            sdk.pipeline(b)
    return run


def raw_pipe(n):
    payload = GET_F * n

    def run(_lat):
        for _ in range(12000 // n):
            raw.pipeline(payload, n)
    return run


def v1_pipe(n):
    def run(_lat):
        b = beat_v1.Batch()
        for _ in range(n):
            b.get("bench-k")
        for _ in range(12000 // n):
            v1.pipeline_batch(b)
    return run


seq(lambda: sdk.get("bench-k"))(None)
seq(lambda: raw.op(GET_F))(None)

compare("sequential GET", N, {
    "sdk": seq(lambda: sdk.get("bench-k")),
    "raw": seq(lambda: raw.op(GET_F)),
    **({"v1sdk": seq(lambda: v1.get("bench-k"))} if v1 else {}),
}, lat=True)
compare("sequential SET", N, {
    "sdk": seq(lambda: sdk.set("bench-k", "bench-v")),
    "raw": seq(lambda: raw.op(SET_F)),
    **({"v1sdk": seq(lambda: v1.set("bench-k", "bench-v"))} if v1 else {}),
}, lat=True)
compare("sequential INCR", N, {
    "sdk": seq(lambda: sdk.incr("bench-ctr")),
    "raw": seq(lambda: raw.op(INCR_F)),
    **({"v1sdk": seq(lambda: v1.incr("bench-ctr"))} if v1 else {}),
}, lat=True)
compare("pipeline-10 GET", 12000, {
    "sdk": sdk_pipe(10), "raw": raw_pipe(10),
    **({"v1sdk": v1_pipe(10)} if v1 else {}),
})
compare("pipeline-100 GET", 12000, {
    "sdk": sdk_pipe(100), "raw": raw_pipe(100),
    **({"v1sdk": v1_pipe(100)} if v1 else {}),
})


def sdk_batch(_lat):
    b = BatchV2()
    for _ in range(100):
        b.get("bench-k")
    for _ in range(120):
        sdk.batch(b)


compare("batch-100 envelope GET (sdk) vs pipeline-100 raw", 12000,
        {"sdk": sdk_batch, "raw": raw_pipe(100)})


def run_concurrent(_lat):
    async def main():
        ac = await AsyncClientV2.connect(host=host, port=port, decode="utf8")
        done = 0

        async def worker():
            nonlocal done
            while done < 12000:
                done += 1
                await ac.get("bench-k")

        await asyncio.gather(*[worker() for _ in range(64)])
        await ac.close()

    asyncio.run(main())


def run_pooled(_lat):
    async def main():
        pool = await AsyncPoolV2.create(size=8, host=host, port=port,
                                        decode="utf8")
        done = 0

        async def worker():
            nonlocal done
            while done < 12000:
                done += 1
                await pool.get("bench-k")

        await asyncio.gather(*[worker() for _ in range(64)])
        await pool.close()

    asyncio.run(main())


# Raw concurrent equivalent in sync Python would be threads (GIL); compare
# async SDK against sync raw pipeline-100 and say so.
compare("async concurrent 64 in-flight GET, 1 conn (raw=pipeline-100)",
        12000, {"sdk": run_concurrent, "raw": raw_pipe(100)})
compare("async pool 8 conns, 64 workers GET (raw=pipeline-100)",
        12000, {"sdk": run_pooled, "raw": raw_pipe(100)})

raw.close()
sdk.close()
if v1:
    v1.close()
for c in children:
    c.kill()
print("\ndone. Ceilings: 2-CPU VM shared with other lanes; mock is Python "
      "threaded, GIL-bound per process.")
