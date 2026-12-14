#!/usr/bin/env python3
"""Real-browser fleet bench: N lightpanda fetch processes vs counting origin.

Backends: none | sqlite-local (per-worker --http-cache-dir) |
sqlite-shared (one dir for all workers) | beat (shared BEAT namespace).
Cold = empty caches; warm = fresh processes, persisted caches (restart).
Each page fetch is its own lightpanda process (the fetch CLI shape).
Origin counters are the ground truth for hit behaviour.
"""
import concurrent.futures as cf
import json, os, shutil, subprocess, sys, time, urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
BIN = os.path.join(HERE, "browser/zig-out/bin/lightpanda")
ORIGIN = f"http://127.0.0.1:{os.environ.get('ORIGIN_PORT', '18899')}"
BEAT = os.environ.get("BEAT_ADDR", "127.0.0.1:5655")
PAGES = int(os.environ.get("FLEET_PAGES", "12"))
WORKERS = int(os.environ.get("FLEET_WORKERS", "4"))
ENV = dict(os.environ)
ENV["LD_LIBRARY_PATH"] = os.path.join(
    HERE, "browser/.lp-cache/prebuilt-v8/v0.6.4") + ":" + ENV.get("LD_LIBRARY_PATH", "")

def stats():
    with urllib.request.urlopen(ORIGIN + "/stats", timeout=5) as r:
        return json.load(r)

def reset():
    urllib.request.urlopen(ORIGIN + "/reset", timeout=5).read()

def fetch_one(args):
    backend, wid, page, ns = args
    cmd = [BIN, "fetch", "--dump", "html", "--log-level", "error",
           "--load-resources", "stylesheet"]
    if backend == "sqlite-local":
        cmd += ["--http-cache-dir", os.path.join(HERE, "fleet-data", f"local-{wid}")]
    elif backend == "sqlite-shared":
        cmd += ["--http-cache-dir", os.path.join(HERE, "fleet-data", "shared")]
    elif backend == "beat":
        cmd += ["--http-cache-beat", f"{BEAT}/{ns}"]
    cmd.append(f"{ORIGIN}/page{page}.html")
    t0 = time.time()
    try:
        p = subprocess.run(cmd, capture_output=True, timeout=60, env=ENV)
        ok = p.returncode == 0 and f"PAGE{page}_MARKER".encode() in p.stdout
        err = "" if ok else (p.stderr or p.stdout)[-300:].decode(errors="replace")
    except subprocess.TimeoutExpired:
        ok, err = False, "timeout"
    return ok, time.time() - t0, err

def run_phase(backend, ns):
    reset()
    jobs = [(backend, w, p, ns) for w in range(WORKERS) for p in range(PAGES)]
    # each worker crawls sequentially; workers run in parallel
    def worker(w):
        return [fetch_one(j) for j in jobs if j[1] == w]
    t0 = time.time()
    with cf.ThreadPoolExecutor(WORKERS) as ex:
        results = [r for rs in ex.map(worker, range(WORKERS)) for r in rs]
    wall = time.time() - t0
    s = stats()
    errors = sum(1 for ok, _, _ in results if not ok)
    first_err = next((e for ok, _, e in results if not ok), "")
    return dict(wall_s=round(wall, 2), pages_s=round(len(jobs) / wall, 2),
                origin_requests=s["requests"], origin_mb=round(s["bytes"] / 1e6, 2),
                not_modified=s["not_modified"], errors=errors,
                **({"first_err": first_err} if first_err else {}))

def main():
    backends = sys.argv[1:] or ["none", "sqlite-local", "sqlite-shared", "beat"]
    rows = []
    for backend in backends:
        shutil.rmtree(os.path.join(HERE, "fleet-data"), ignore_errors=True)
        os.makedirs(os.path.join(HERE, "fleet-data"), exist_ok=True)
        ns = f"fleet{backend.replace('-', '')}{int(time.time())}"
        for phase in ("cold", "warm"):
            row = dict(backend=backend, workers=WORKERS, pages=PAGES, phase=phase)
            row.update(run_phase(backend, ns))
            print(json.dumps(row), flush=True)
            rows.append(row)
    json.dump(rows, open(os.path.join(HERE, "fleet-results.json"), "w"), indent=1)

if __name__ == "__main__":
    main()
