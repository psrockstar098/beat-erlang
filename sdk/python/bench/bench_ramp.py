"""BEAT Python SDK connection-ramp / scale bench (CI-ready).

Holds N asyncio connections open at once, runs GET rounds on all of
them, and reports connect time, ops/s, per-op p50/p99, client CPU%,
RSS, and errors as one JSON object per scale (plus a human line).
Exit code is nonzero if any scale has errors or holds fewer
connections than requested, so CI can gate on it directly.

  BEAT_ADDR=127.0.0.1:5555 python3 bench/bench_ramp.py
  python3 bench/bench_ramp.py                 # mock server (labeled)
  BEAT_RAMP_CONNS=50000,100000,200000 BEAT_ADDR=... \\
      python3 bench/bench_ramp.py             # big-scale CI proof

BEAT_RAMP_CONNS   comma list of connection counts
                  (default 256,1024,4096 -- small CI runners;
                  big proof is an explicit opt-in, see above)
BEAT_RAMP_ROUNDS  GET rounds per connection (default 3)
BEAT_RAMP_CHUNK   connects/gathers issued per chunk (default 4096;
                  bounds transient future count, connections still
                  all stay open for the whole scale)

Honest limits: one Python process is the client ceiling -- at
50k+ connections the client event loop, fd limit (raise
ulimit -n), and ephemeral ports bound the result before the server
does. Report the client numbers with the server numbers; a ramp
that fails here is not proof the server cannot hold the scale.
"""
import asyncio
import json
import os
import resource
import subprocess
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)),
                                ".."))
from beat_v2 import AsyncClientV2, ClientV2  # noqa: E402

CONNS = [int(x) for x in
         os.environ.get("BEAT_RAMP_CONNS", "256,1024,4096").split(",")
         if x.strip()]
ROUNDS = int(os.environ.get("BEAT_RAMP_ROUNDS", "3"))
CHUNK = int(os.environ.get("BEAT_RAMP_CHUNK", "4096"))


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


async def ramp_scale(host, port, n):
    """Hold n connections, ROUNDS GETs each. Returns result dict."""
    clients = []
    errors = 0
    cpu0, rss0 = time.process_time(), rss_kb()
    t0 = time.perf_counter()
    for i in range(0, n, CHUNK):
        batch = await asyncio.gather(
            *[AsyncClientV2.connect(host=host, port=port, decode="utf8")
              for _ in range(min(CHUNK, n - i))],
            return_exceptions=True)
        for c in batch:
            if isinstance(c, BaseException):
                errors += 1
            else:
                clients.append(c)
    connect_s = time.perf_counter() - t0
    held = len(clients)
    lat = []            # per-chunk us/op samples
    ops = 0
    t1 = time.perf_counter()
    for _ in range(ROUNDS):
        for i in range(0, held, CHUNK):
            group = clients[i:i + CHUNK]
            c0 = time.perf_counter()
            res = await asyncio.gather(
                *[c.get("bench-k") for c in group],
                return_exceptions=True)
            dt = time.perf_counter() - c0
            bad = sum(1 for r in res if isinstance(r, BaseException))
            errors += bad
            ops += len(group) - bad
            if group:
                lat.append(dt / len(group) * 1e6)
    wall = time.perf_counter() - t1
    cpu = time.process_time() - cpu0
    total_wall = time.perf_counter() - t0
    result = {
        "conns_requested": n,
        "conns_held": held,
        "rounds": ROUNDS,
        "ops": ops,
        "errors": errors,
        "connect_s": round(connect_s, 3),
        "ops_per_s": round(ops / max(wall, 1e-9)),
        "p50_us_per_op": round(pct(lat, 0.5), 2),
        "p99_us_per_op": round(pct(lat, 0.99), 2),
        "client_cpu_pct": round(100 * cpu / max(total_wall, 1e-9), 1),
        "rss_mib_before": round(rss0 / 1024, 1),
        "rss_mib_held": round(rss_kb() / 1024, 1),
    }
    for i in range(0, held, CHUNK):
        await asyncio.gather(
            *[c.close() for c in clients[i:i + CHUNK]],
            return_exceptions=True)
    return result


def main():
    real = os.environ.get("BEAT_ADDR")
    host, child = "127.0.0.1", None
    if real:
        host, _, p = real.rpartition(":")
        port = int(p)
    else:
        here = os.path.dirname(os.path.abspath(__file__))
        child = subprocess.Popen(
            [sys.executable, os.path.join(here, "mock_v2_server.py"),
             "--mode", "v2"], stdout=subprocess.PIPE, text=True)
        port = int(child.stdout.readline().split()[1])
    print(f"target: {'real server ' + real if real else 'MOCK v2'}"
          f" conns={CONNS} rounds={ROUNDS} chunk={CHUNK}")
    print(f"load: {os.getloadavg()}  python: {sys.version.split()[0]}")
    seed = ClientV2.connect(host=host, port=port, decode="utf8")
    seed.set("bench-k", "bench-v")
    assert seed.get("bench-k") == "bench-v"
    seed.close()
    failed = False
    try:
        for n in CONNS:
            r = asyncio.run(ramp_scale(host, port, n))
            r["target"] = "real" if real else "mock"
            print(f"  conns {r['conns_requested']:>7} held "
                  f"{r['conns_held']:>7} errors {r['errors']} "
                  f"connect {r['connect_s']:.2f}s "
                  f"{r['ops_per_s']:>9,} ops/s "
                  f"p50 {r['p50_us_per_op']:.2f}us/op "
                  f"p99 {r['p99_us_per_op']:.2f}us/op "
                  f"cpu {r['client_cpu_pct']:.1f}% "
                  f"rss {r['rss_mib_before']:.1f}->"
                  f"{r['rss_mib_held']:.1f} MiB")
            print(json.dumps(r))
            if r["errors"] or r["conns_held"] != n:
                failed = True
    finally:
        if child:
            child.kill()
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
