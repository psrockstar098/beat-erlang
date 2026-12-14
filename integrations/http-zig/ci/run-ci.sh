#!/usr/bin/env bash
# http.zig x BEAT integration bench for a quiet GitHub runner.
#
# Layout expected (PR branch of psrockstar098/beat-erlang):
#   integrations/http-zig/{build.zig,build.zig.zon,src/,bench/bench.py,ci/run-ci.sh}
#   zig/zig-out/bin/beat-zig          (built by the existing workflow step)
# Run from repo root:
#   bash integrations/http-zig/ci/run-ci.sh            # full, target <10 min
#   bash integrations/http-zig/ci/run-ci.sh --smoke    # build+correctness+tiny load
#
# Env overrides:
#   BEAT_BIN     BEAT server binary (default: $REPO_ROOT/zig/zig-out/bin/beat-zig,
#                then bundle-local beat-server/zig-out/bin/beat-zig for local runs)
#   RESULTS_DIR  output dir (default: $REPO_ROOT/bench/results, so the existing
#                workflow artifact upload picks the files up)
#   REPO_ROOT    default: $PWD
#   REDIS_BIN    default: redis-server on PATH (apt-installed if missing)
#   ZIG          default: zig on PATH (workflow installs 0.17.1)
#
# Writes $RESULTS_DIR/http-zig-results.json + http-zig-summary.md.
# Same app binary vs BEAT (L1 cache/session/rate-limit writes) vs Redis
# (AOF everysec), interleaved A/B, >=3 headline reps. No upstream contact.
set -euo pipefail

SMOKE=0
[[ "${1:-}" == "--smoke" ]] && SMOKE=1

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BUNDLE="$(cd "$SCRIPT_DIR/.." && pwd)"
REPO_ROOT="${REPO_ROOT:-$PWD}"
RESULTS_DIR="${RESULTS_DIR:-$REPO_ROOT/bench/results}"
ZIG="${ZIG:-zig}"
WORK="$(mktemp -d /tmp/httpz-ci.XXXXXX)"
mkdir -p "$RESULTS_DIR"

cleanup() { rm -rf "$WORK"; }
trap cleanup EXIT

echo "== http-zig CI bench (smoke=$SMOKE) bundle=$BUNDLE repo=$REPO_ROOT results=$RESULTS_DIR"

# ---- toolchain ------------------------------------------------------
command -v "$ZIG" >/dev/null || { echo "ERROR: zig not on PATH (workflow installs 0.17.1)"; exit 1; }
echo "zig: $("$ZIG" version)"
command -v python3 >/dev/null || { echo "ERROR: python3 required"; exit 1; }

if [[ -z "${REDIS_BIN:-}" ]]; then
  if command -v redis-server >/dev/null; then
    REDIS_BIN="$(command -v redis-server)"
  else
    echo "redis-server missing; apt installing"
    SUDO=""; [[ "$(id -u)" != "0" ]] && SUDO="sudo"
    $SUDO apt-get update -qq
    $SUDO apt-get install -y -qq --no-install-recommends redis-server
    REDIS_BIN="$(command -v redis-server)"
  fi
fi
echo "redis: $("$REDIS_BIN" --version)"

# ---- BEAT server binary ---------------------------------------------
if [[ -z "${BEAT_BIN:-}" ]]; then
  for cand in "$REPO_ROOT/zig/zig-out/bin/beat-zig" \
              "$BUNDLE/beat-server/zig-out/bin/beat-zig"; do
    [[ -x "$cand" ]] && BEAT_BIN="$cand" && break
  done
fi
[[ -n "${BEAT_BIN:-}" && -x "$BEAT_BIN" ]] || {
  echo "ERROR: BEAT server binary not found; set BEAT_BIN (expected zig/zig-out/bin/beat-zig)"; exit 1; }
echo "beat: $BEAT_BIN"

# ---- http.zig dependency: fetch pinned if not vendored --------------
# build.zig.zon points .httpz at path "upstream"; upstream/build.zig.zon
# points metrics/websocket at ../deps/*. Locally those are vendored
# clones (VM proxy blocks tarball fetch). In CI we fetch the exact
# pinned commits instead of vendoring ~1.1 MB of third-party source:
#   http.zig   karlseguin/http.zig   0e7d52126def9a59882f7d12d44b2d535ded2162
#   metrics    karlseguin/metrics.zig ac16729 (short pin from REPORT.md)
#   websocket  karlseguin/websocket.zig b37e0e5 (short pin from REPORT.md)
# All MIT (Karl Seguin). If upstream/ + deps/ are vendored in the
# bundle, this step is skipped entirely.
if [[ ! -d "$BUNDLE/upstream/src" ]]; then
  echo "fetching pinned http.zig + deps (not vendored)"
  mkdir -p "$BUNDLE/deps"
  clone_pin() { # repo dest pin
    [[ -d "$2/.git" ]] || git clone -q "$1" "$2"
    git -C "$2" checkout -q "$3"
    local head; head="$(git -C "$2" rev-parse HEAD)"
    [[ "$head" == "$3"* ]] || { echo "ERROR: $2 HEAD $head != pin $3"; exit 1; }
    echo "  $2 @ $head"
  }
  clone_pin https://github.com/karlseguin/http.zig      "$BUNDLE/upstream"       0e7d52126def9a59882f7d12d44b2d535ded2162
  clone_pin https://github.com/karlseguin/metrics.zig   "$BUNDLE/deps/metrics"   ac16729
  clone_pin https://github.com/karlseguin/websocket.zig "$BUNDLE/deps/websocket" b37e0e5
  # Point http.zig's deps at the sibling clones (same patch as the
  # vendored copy; pristine zon uses url+hash tarballs).
  cat > "$BUNDLE/upstream/build.zig.zon" <<'ZON'
.{
    .name = .httpz,
    .paths = .{""},
    .version = "0.0.0",
    .fingerprint = 0x472add02ac73d53c,
    .dependencies = .{
        .metrics = .{ .path = "../deps/metrics" },
        .websocket = .{ .path = "../deps/websocket" },
    },
}
ZON
fi

# ---- build example app (ReleaseFast is build.zig's default) ---------
echo "building example app"
(cd "$BUNDLE" && "$ZIG" build ${ZIG_BUILD_FLAGS:-})
APP_BIN="$BUNDLE/zig-out/bin/beat-httpz-example"
[[ -x "$APP_BIN" ]] || { echo "ERROR: app binary missing at $APP_BIN"; exit 1; }
echo "running store client unit tests"
(cd "$BUNDLE" && "$ZIG" build test ${ZIG_BUILD_FLAGS:-})

# ---- bench driver ----------------------------------------------------
cat > "$WORK/driver.py" <<'PYEOF'
#!/usr/bin/env python3
"""CI driver: same app binary vs BEAT (L1 writes) vs Redis (AOF everysec).
Interleaved A/B headline reps, concurrency sweep, fanout, large value,
kill/restart durability. Reuses bench/bench.py for load/check/fanout."""
import argparse, json, os, platform, shutil, signal, socket, subprocess
import statistics, sys, time

ap = argparse.ArgumentParser()
ap.add_argument("--bundle", required=True)
ap.add_argument("--app", required=True)
ap.add_argument("--beat-bin", required=True)
ap.add_argument("--redis-bin", required=True)
ap.add_argument("--results-dir", required=True)
ap.add_argument("--work", required=True)
ap.add_argument("--smoke", action="store_true")
A = ap.parse_args()
BENCH = os.path.join(A.bundle, "bench", "bench.py")
sys.path.insert(0, os.path.join(A.bundle, "bench"))
from bench import http as bench_http  # noqa: E402
CLK = os.sysconf("SC_CLK_TCK")

# Distinct ports so a local smoke never collides with other lanes.
BACKENDS = {
    "beat":  {"app_port": 18911, "store_port": 17655},
    "redis": {"app_port": 18912, "store_port": 17479},
}
ROUTES = [
    ("health_no_store", "GET", "/health", None),
    ("cache_hit", "GET", "/cached/bench1", None),
    ("kv_get", "GET", "/kv/benchkey", None),
    ("kv_put_setex", "PUT", "/kv/benchkey", "benchvalue-0123456789"),
    ("counter_incr", "GET", "/counter/benchc", None),
    ("session_get", "GET", "/session/benchsession", None),
    ("ratelimit_incr", "GET", "/limited-perf/benchuser", None),
]
SWEEP_ROUTES = ["cache_hit", "kv_put_setex", "counter_incr"]
SWEEP_WORKERS = [1, 8, 32, 64]

def wait_port(port, timeout=30):
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=2):
                return True
        except OSError:
            time.sleep(0.15)
    return False

def proc_stats(pid):
    try:
        with open(f"/proc/{pid}/stat") as f:
            parts = f.read().rsplit(") ", 1)[1].split()
        cpu_s = (int(parts[11]) + int(parts[12])) / CLK
        rss = 0
        with open(f"/proc/{pid}/status") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    rss = int(line.split()[1]) // 1024
        return cpu_s, rss
    except Exception:
        return None, None

def run_bench(*args, timeout=300):
    out = subprocess.run([sys.executable, BENCH, *args],
                         capture_output=True, text=True, timeout=timeout)
    if out.returncode != 0:
        return {"error": out.stderr[-1500:], "stdout": out.stdout[-1500:]}
    return json.loads(out.stdout)

class Backend:
    def __init__(self, name):
        self.name = name
        self.app_port = BACKENDS[name]["app_port"]
        self.store_port = BACKENDS[name]["store_port"]
        self.data_dir = os.path.join(A.work, f"{name}-data")
        self.store = None
        self.app = None

    def start_store(self):
        os.makedirs(self.data_dir, exist_ok=True)
        if self.name == "beat":
            cmd = [A.beat_bin, "--port", str(self.store_port),
                   "--data-dir", self.data_dir]
        else:
            cmd = [A.redis_bin, "--port", str(self.store_port), "--save", "",
                   "--appendonly", "yes", "--appendfsync", "everysec",
                   "--dir", self.data_dir, "--protected-mode", "no",
                   "--daemonize", "no", "--logfile", ""]
        log = open(os.path.join(A.work, f"{self.name}-store.log"), "ab")
        self.store = subprocess.Popen(cmd, stdout=log, stderr=log)
        assert wait_port(self.store_port), f"{self.name} store did not start"
        time.sleep(0.4)

    def start_app(self):
        log = open(os.path.join(A.work, f"{self.name}-app.log"), "ab")
        self.app = subprocess.Popen(
            [A.app, "--backend", self.name, "--port", str(self.app_port),
             "--store-port", str(self.store_port),
             "--pool", "64", "--threads", "64"],
            stdout=log, stderr=log)
        assert wait_port(self.app_port), f"{self.name} app did not start"
        time.sleep(0.4)

    def seed(self):
        bench_http(self.app_port, "PUT", "/kv/benchkey", "benchvalue-0123456789")
        bench_http(self.app_port, "POST", "/session/benchsession", "benchuser")
        bench_http(self.app_port, "GET", "/cached/bench1")

    def load(self, route, workers, count):
        name, method, path, body = route
        a_cpu, _ = proc_stats(self.app.pid)
        s_cpu, _ = proc_stats(self.store.pid)
        args = ["load", "--port", str(self.app_port), "--path", path,
                "--method", method, "--workers", str(workers),
                "--count", str(count)]
        if body:
            args += ["--body", body]
        r = run_bench(*args)
        a_cpu2, a_rss = proc_stats(self.app.pid)
        s_cpu2, s_rss = proc_stats(self.store.pid)
        if isinstance(r, dict) and "elapsed_s" in r and None not in (a_cpu, s_cpu):
            r["app_cpu_s"] = round(a_cpu2 - a_cpu, 3)
            r["store_cpu_s"] = round(s_cpu2 - s_cpu, 3)
            r["app_rss_mb"] = a_rss
            r["store_rss_mb"] = s_rss
        return r

    def stop(self):
        for p in (self.app, self.store):
            if p and p.poll() is None:
                p.terminate()
                try:
                    p.wait(timeout=8)
                except Exception:
                    p.kill()

def check_ok(c):
    try:
        return (c["health"] == 200
                and c["cache"]["miss_header"] == "MISS"
                and c["cache"]["hit_header"] == "HIT"
                and c["cache"]["body_equal"] is True
                and c["cache"]["origin_hits"] == 1
                and c["kv"]["status"] == 200
                and c["counter"]["delta"] == c["counter"]["expected"]
                and c["counter"]["errors"] == 0
                and c["session"]["post"] == 200 and c["session"]["set_cookie"]
                and c["rate_limit"]["statuses"].get("200") == 50
                and c["rate_limit"]["statuses"].get("429") == 150
                and c["websocket"]["ok"] is True)
    except Exception:
        return False

def seed_large(backend, size):
    """Seed `big` directly in the store (app PUT caps at 4096B).
    BEAT: raw v2.2.1 SETEX frame (opcode 0x10, ttl_ms i64le + value),
    no durability extension. Redis: RESP SET."""
    val = b"y" * size
    if backend.name == "beat":
        with socket.create_connection(("127.0.0.1", backend.store_port), timeout=15) as s:
            s.sendall(b"HELLO 2\n")
            def read_exact(n):
                buf = b""
                while len(buf) < n:
                    chunk = s.recv(n - len(buf))
                    if not chunk:
                        raise ConnectionError("eof")
                    buf += chunk
                return buf
            def read_reply():
                hdr = read_exact(8)
                body_len = int.from_bytes(hdr[4:8], "little")
                if hdr[1] & 0x02:
                    read_exact(4)
                return hdr[0], read_exact(body_len)
            read_reply()  # HELLO reply frame
            key = b"big"
            args = (3600_000).to_bytes(8, "little", signed=True) + val
            frame = (bytes([0x10, 0]) + len(key).to_bytes(2, "little")
                     + (len(key) + len(args)).to_bytes(4, "little") + key + args)
            s.sendall(frame)
            rtype, _ = read_reply()
            assert rtype == 0x00, f"SETEX reply type {rtype:#x}"
    else:
        with socket.create_connection(("127.0.0.1", backend.store_port), timeout=15) as s:
            s.sendall(b"*3\r\n$3\r\nSET\r\n$3\r\nbig\r\n$%d\r\n%s\r\n" % (size, val))
            assert s.recv(64).startswith(b"+OK")

def large_value(backend, sizes, gets):
    out = {}
    for size in sizes:
        seed_large(backend, size)
        lat, body_len = [], None
        for _ in range(gets):
            t = time.perf_counter()
            with socket.create_connection(("127.0.0.1", backend.app_port), timeout=30) as s:
                s.sendall(b"GET /kv/big HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
                data = b""
                while True:
                    chunk = s.recv(262144)
                    if not chunk:
                        break
                    data += chunk
            lat.append((time.perf_counter() - t) * 1000)
            head, _, body = data.partition(b"\r\n\r\n")
            assert head.split()[1] == b"200", head[:200]
            body_len = len(body)
        assert body_len == size + 24, (body_len, size)  # JSON wrapper
        lat.sort()
        out[str(size)] = {
            "get_p50_ms": round(lat[len(lat) // 2], 2),
            "get_p99_ms": round(lat[min(len(lat) - 1, int(len(lat) * 0.99))], 2),
            "body_bytes": body_len, "gets": gets}
    _, out["store_rss_mb"] = proc_stats(backend.store.pid)
    _, out["app_rss_mb"] = proc_stats(backend.app.pid)
    return out

def kill_restart(b):
    """SIGKILL store, app stays up; outage behaviour + durable readback.
    BEAT extra: L1 session written 300ms before kill must survive
    (sync tick flushed it)."""
    bench_http(b.app_port, "PUT", "/kv/durablekey", "survivor")
    bench_http(b.app_port, "POST", "/session/durablesess", "carol")
    time.sleep(1.5)  # WAL/AOF flush window
    b.store.send_signal(signal.SIGKILL)
    b.store.wait()
    time.sleep(0.5)
    res = {}
    for label, path in [("kv_during_outage", "/kv/durablekey"),
                        ("health_during_outage", "/health")]:
        try:
            res[label] = bench_http(b.app_port, "GET", path)[0]
        except Exception as e:
            res[label] = repr(e)
    try:
        st, hd, _ = bench_http(b.app_port, "GET", "/cached/bench1")
        res["cache_during_outage"] = {"status": st, "x_cache": hd.get("x-cache")}
    except Exception as e:
        res["cache_during_outage"] = repr(e)
    b.start_store()
    attempts, st, body = [], None, ""
    for _ in range(6):
        st, _, body = bench_http(b.app_port, "GET", "/kv/durablekey")
        attempts.append(st)
        if st == 200:
            break
        time.sleep(0.3)
    res["kv_after_restart"] = {"status": st, "body": body, "attempts": attempts}
    st, _, body = bench_http(b.app_port, "GET", "/session/durablesess")
    res["session_after_restart"] = {"status": st, "body": body}
    res["ok"] = (res["kv_during_outage"] == 503
                 and res["health_during_outage"] == 200
                 and isinstance(res["cache_during_outage"], dict)
                 and res["cache_during_outage"]["status"] == 200
                 and res["cache_during_outage"]["x_cache"] == "BYPASS"
                 and res["kv_after_restart"]["status"] == 200
                 and "survivor" in res["kv_after_restart"]["body"]
                 and "carol" in res["session_after_restart"]["body"])
    if b.name == "beat":
        bench_http(b.app_port, "POST", "/session/l1sess", "dominic")
        time.sleep(0.3)  # L1 sync tick (~2ms) flushes
        b.store.send_signal(signal.SIGKILL)
        b.store.wait()
        b.start_store()
        survived = False
        for _ in range(6):
            st, _, body = bench_http(b.app_port, "GET", "/session/l1sess")
            if "dominic" in body:
                survived = True
                break
            time.sleep(0.3)
        res["l1_session_survived_tick_kill"] = survived
        res["ok"] = res["ok"] and survived
    return res

def runner_specs():
    cpu = ""
    try:
        for line in open("/proc/cpuinfo"):
            if line.startswith("model name"):
                cpu = line.split(":", 1)[1].strip()
                break
    except Exception:
        pass
    mem_mb = None
    try:
        for line in open("/proc/meminfo"):
            if line.startswith("MemTotal:"):
                mem_mb = int(line.split()[1]) // 1024
    except Exception:
        pass
    return {
        "hostname": socket.gethostname(),
        "platform": platform.platform(),
        "kernel": platform.release(),
        "cpu_model": cpu,
        "cpus": os.cpu_count(),
        "mem_mb": mem_mb,
        "python": platform.python_version(),
        "github_sha": os.environ.get("GITHUB_SHA"),
        "github_run_id": os.environ.get("GITHUB_RUN_ID"),
        "loadavg_start": open("/proc/loadavg").read().split()[:3],
    }

def median_runs(runs):
    ok = [r for r in runs if isinstance(r, dict) and "req_per_s" in r]
    if not ok:
        return None
    return {
        "req_per_s_median": int(statistics.median(r["req_per_s"] for r in ok)),
        "req_per_s_runs": [r["req_per_s"] for r in ok],
        "p50_us_median": int(statistics.median(r["p50_us"] for r in ok)),
        "p99_us_median": int(statistics.median(r["p99_us"] for r in ok)),
        "errors_total": sum(r.get("error_count", 0) for r in ok),
        "store_rss_mb": ok[-1].get("store_rss_mb"),
        "app_rss_mb": ok[-1].get("app_rss_mb"),
        "store_cpu_s_median": statistics.median(
            [r["store_cpu_s"] for r in ok if "store_cpu_s" in r] or [0]),
        "app_cpu_s_median": statistics.median(
            [r["app_cpu_s"] for r in ok if "app_cpu_s" in r] or [0]),
    }

def main():
    t_start = time.time()
    res = {"lane": "http-zig", "smoke": A.smoke, "runner": runner_specs(),
           "config": {"app_pool": 64, "app_threads": 64,
                      "beat_durability": "L1 cache/session/ratelimit writes",
                      "redis_durability": "AOF appendfsync everysec",
                      "load_client": "bench/bench.py asyncio keep-alive, no pipelining"}}
    backends = {n: Backend(n) for n in ("beat", "redis")}
    failures = []
    try:
        for b in backends.values():
            shutil.rmtree(b.data_dir, ignore_errors=True)
            b.start_store()
            b.start_app()
            b.seed()

        # correctness, both backends, exact
        res["correctness"] = {}
        for name, b in backends.items():
            c = run_bench("check", "--port", str(b.app_port), "--label", name)
            c["ok"] = check_ok(c)
            res["correctness"][name] = c
            print(f"[{name}] correctness ok={c['ok']}", flush=True)
            if not c["ok"]:
                failures.append(f"correctness:{name}")

        if A.smoke:
            res["smoke_load"] = {}
            for name, b in backends.items():
                res["smoke_load"][name] = {
                    r[0]: b.load(r, workers=4, count=400)
                    for r in ROUTES if r[0] in ("cache_hit", "kv_put_setex")}
                print(f"[{name}] smoke load "
                      f"{ {k: v.get('req_per_s') for k, v in res['smoke_load'][name].items()} }",
                      flush=True)
        else:
            # warmup (untimed, both)
            for b in backends.values():
                for r in ROUTES:
                    b.load(r, workers=8, count=400)

            # headline: 3 interleaved reps per route, order alternates
            headline = {n: {r[0]: [] for r in ROUTES} for n in backends}
            for rep in range(3):
                order = ["beat", "redis"] if rep % 2 == 0 else ["redis", "beat"]
                for route in ROUTES:
                    for name in order:
                        r = backends[name].load(route, workers=32, count=12800)
                        headline[name][route[0]].append(r)
                        print(f"[rep{rep} {name}] {route[0]}: "
                              f"{r.get('req_per_s')} req/s p99={r.get('p99_us')}us "
                              f"err={r.get('error_count')}", flush=True)
                        if r.get("error_count"):
                            failures.append(f"load-errors:{name}:{route[0]}:rep{rep}")
            res["headline"] = {
                n: {route: {"runs": runs, "median": median_runs(runs)}
                    for route, runs in routes.items()}
                for n, routes in headline.items()}

            # concurrency sweep, interleaved, 1 rep
            sweep = {n: {} for n in backends}
            route_by_name = {r[0]: r for r in ROUTES}
            for rname in SWEEP_ROUTES:
                for w in SWEEP_WORKERS:
                    count = min(25600, max(3200, w * 400))
                    for name in ("beat", "redis"):
                        r = backends[name].load(route_by_name[rname], w, count)
                        sweep[name].setdefault(rname, {})[str(w)] = r
                        print(f"[sweep {name}] {rname} w={w}: "
                              f"{r.get('req_per_s')} req/s", flush=True)
            res["concurrency_sweep"] = sweep

            # fanout + connection scale
            res["fanout_100x20"] = {}
            res["sse_conns_1000"] = {}
            for name, b in backends.items():
                res["fanout_100x20"][name] = run_bench(
                    "fanout", "--port", str(b.app_port), "--subs", "100", "--msgs", "20")
                res["sse_conns_1000"][name] = run_bench(
                    "conns", "--port", str(b.app_port), "--count", "1000")
                print(f"[{name}] fanout={res['fanout_100x20'][name]} "
                      f"sse1000={res['sse_conns_1000'][name]}", flush=True)
                if res["fanout_100x20"][name].get("complete_subs") != 100:
                    failures.append(f"fanout:{name}")
                if res["sse_conns_1000"][name].get("complete_subs") != 1000:
                    failures.append(f"sse1000:{name}")

            # large values through the app
            res["large_value"] = {}
            for name, b in backends.items():
                res["large_value"][name] = large_value(
                    b, sizes=(700 * 1024, 1024 * 1024), gets=20)
                print(f"[{name}] large={res['large_value'][name]}", flush=True)

            # kill/restart durability (store SIGKILL, app stays up)
            res["kill_restart"] = {}
            for name, b in backends.items():
                res["kill_restart"][name] = kill_restart(b)
                print(f"[{name}] kill/restart ok={res['kill_restart'][name]['ok']}",
                      flush=True)
                if not res["kill_restart"][name]["ok"]:
                    failures.append(f"kill-restart:{name}")

            res["final_rss_mb"] = {
                n: {"app": proc_stats(b.app.pid)[1],
                    "store": proc_stats(b.store.pid)[1]}
                for n, b in backends.items()}
    finally:
        for b in backends.values():
            b.stop()

    res["runner"]["loadavg_end"] = open("/proc/loadavg").read().split()[:3]
    res["elapsed_s"] = round(time.time() - t_start, 1)
    res["failures"] = failures
    res["ok"] = not failures

    os.makedirs(A.results_dir, exist_ok=True)
    with open(os.path.join(A.results_dir, "http-zig-results.json"), "w") as f:
        json.dump(res, f, indent=1)
    with open(os.path.join(A.results_dir, "http-zig-summary.md"), "w") as f:
        f.write(summary_md(res))
    print(f"wrote {A.results_dir}/http-zig-results.json + http-zig-summary.md "
          f"ok={res['ok']} failures={failures} elapsed={res['elapsed_s']}s")
    sys.exit(0 if res["ok"] else 1)

def summary_md(res):
    r = res["runner"]
    lines = [
        "# http.zig x BEAT vs Redis — CI rerun",
        "",
        f"- Runner: {r['cpu_model']} x{r['cpus']} CPU, {r['mem_mb']} MB RAM, "
        f"{r['platform']}, kernel {r['kernel']}",
        f"- Load avg start/end: {r['loadavg_start']} / {r.get('loadavg_end')}",
        f"- GitHub SHA: {r['github_sha']}  run: {r['github_run_id']}",
        "- Same app binary both backends (pool=64, threads=64); "
        "BEAT cache/session/rate-limit writes at L1 durability; "
        "Redis AOF appendfsync=everysec.",
        "- Load: bench/bench.py asyncio keep-alive workers, sequential "
        "requests per connection, no pipelining. Headline = median of "
        "3 interleaved reps, 32 workers x 400 = 12,800 req/route/rep.",
        f"- Correctness exact both backends: "
        f"beat={res['correctness']['beat']['ok']} "
        f"redis={res['correctness']['redis']['ok']} "
        "(cache MISS->HIT origin_hits=1, counter exact, rate-limit "
        "exactly 50x200/150x429, session+cookie, WS echo).",
        "",
    ]
    if res["smoke"]:
        lines += ["SMOKE RUN ONLY — numbers are not results.", ""]
        for name in ("beat", "redis"):
            for route, run in res.get("smoke_load", {}).get(name, {}).items():
                lines.append(f"- smoke {name} {route}: {run.get('req_per_s')} req/s")
        return "\n".join(lines) + "\n"
    lines += ["| route | BEAT req/s (median, runs) | Redis req/s (median, runs) | "
              "BEAT p50/p99 us | Redis p50/p99 us | store RSS MB B/R | errors B/R |",
              "|---|---|---|---|---|---|---|"]
    for route, *_ in ROUTES:
        bm = res["headline"]["beat"][route]["median"]
        rm = res["headline"]["redis"][route]["median"]
        lines.append(
            f"| {route} | {bm['req_per_s_median']} {bm['req_per_s_runs']} "
            f"| {rm['req_per_s_median']} {rm['req_per_s_runs']} "
            f"| {bm['p50_us_median']}/{bm['p99_us_median']} "
            f"| {rm['p50_us_median']}/{rm['p99_us_median']} "
            f"| {bm['store_rss_mb']}/{rm['store_rss_mb']} "
            f"| {bm['errors_total']}/{rm['errors_total']} |")
    lines += ["", "## Concurrency sweep (req/s)", "",
              "| route | workers | BEAT | Redis |", "|---|---|---|---|"]
    for rname in SWEEP_ROUTES:
        for w in SWEEP_WORKERS:
            lines.append(
                f"| {rname} | {w} "
                f"| {res['concurrency_sweep']['beat'][rname][str(w)].get('req_per_s')} "
                f"| {res['concurrency_sweep']['redis'][rname][str(w)].get('req_per_s')} |")
    lines += ["", "## Fanout / large value / durability", ""]
    for name in ("beat", "redis"):
        fo = res["fanout_100x20"][name]
        sse = res["sse_conns_1000"][name]
        lv = res["large_value"][name]
        lines.append(
            f"- {name}: SSE fanout 100x20 complete={fo.get('complete_subs')}/100 "
            f"in {fo.get('elapsed_s')}s; SSE 1000 conns complete="
            f"{sse.get('complete_subs')}/1000 in {sse.get('elapsed_s')}s; "
            f"large GET p50/p99 ms 700KiB={lv['716800']['get_p50_ms']}/"
            f"{lv['716800']['get_p99_ms']} 1MiB={lv['1048576']['get_p50_ms']}/"
            f"{lv['1048576']['get_p99_ms']}; store RSS {lv['store_rss_mb']} MB; "
            f"kill/restart ok={res['kill_restart'][name]['ok']}"
            + (f"; L1 session survived tick kill="
               f"{res['kill_restart'][name].get('l1_session_survived_tick_kill')}"
               if name == "beat" else ""))
    lines += ["", f"Elapsed {res['elapsed_s']}s. Failures: {res['failures'] or 'none'}.",
              "Health route is the no-store ceiling: if store routes sit at "
              "health parity, the Python client/app bound the run, not the store."]
    return "\n".join(lines) + "\n"

if __name__ == "__main__":
    main()
PYEOF

SMOKE_FLAG=""
[[ "$SMOKE" == "1" ]] && SMOKE_FLAG="--smoke"
python3 "$WORK/driver.py" \
  --bundle "$BUNDLE" \
  --app "$APP_BIN" \
  --beat-bin "$BEAT_BIN" \
  --redis-bin "$REDIS_BIN" \
  --results-dir "$RESULTS_DIR" \
  --work "$WORK" \
  $SMOKE_FLAG

echo "== done: $RESULTS_DIR/http-zig-results.json $RESULTS_DIR/http-zig-summary.md"
