#!/usr/bin/env bash
# Celery-on-BEAT quiet-host CI rerun (one lane of the BEAT integrations
# bench).  Designed to run from the beat-erlang lab repo root on a
# GitHub ubuntu-24.04 runner with this bundle copied to
# integrations/celery/ and the BEAT server already built by the
# workflow (zig/zig-out/bin/*).  Also runnable locally from anywhere:
#
#   bash integrations/celery/ci/run-ci.sh           # full matrix (<12 min target)
#   bash integrations/celery/ci/run-ci.sh --smoke   # tiny validation (<3 min)
#
# Env vars:
#   BEAT_BIN     BEAT server binary.  Default discovery, in order:
#                $REPO_ROOT/zig/zig-out/bin/beat-zig, first other
#                executable in that dir (beat-test excluded),
#                $CELERY_DIR/vendor-beat-lab/zig/zig-out/bin/beat-zig
#                (local-only fallback; vendor tree is NOT in the PR
#                bundle).  Server flags used (from bench/bench.py):
#                --port N --data-dir DIR [--no-wal] [--snapshot-secs 0].
#   RESULTS_DIR  Output dir for celery-results.json + celery-summary.md
#                (+ records.jsonl and logs/).  Default: $PWD/celery-ci-results
#   REPO_ROOT    Lab repo root.  Default: two levels above this bundle
#                (integrations/celery -> repo root).
#   PYTHON       Python interpreter to use.  Default: $CELERY_DIR/.venv/bin/python
#                if present (local dev), else python3.  If celery/kombu/
#                redis/psutil are missing or unpinned, a throwaway venv
#                is created under the work dir and pinned versions are
#                pip-installed into it (never into the system python).
#   CELERY_CI_BUDGET_S  Soft wall-clock budget; optional (non-headline)
#                cells are skipped once exceeded.  Default 660.
#
# SDK source: celery_beat/client.py does `from ._beat_v2 import ...`
# (vendored copy of lab sdk/python/beat_v2.py, from 03d36b8, plus a
# TCP_QUICKACK tweak that the fixed server made non-load-bearing).
# PYTHONPATH alone cannot redirect that relative import, and
# bench/bench.py hardcodes the worker PYTHONPATH to the bundle root,
# so when $REPO_ROOT/sdk/python/beat_v2.py exists this script copies
# it over celery_beat/_beat_v2.py for the run (backup restored on
# exit) after an import/API preflight; on preflight failure it falls
# back to the vendored copy and records sdk_source in the results.
# The vendored file must therefore stay in the bundle as the import
# target/fallback.  PYTHONPATH is still set to
# $REPO_ROOT/sdk/python:$CELERY_DIR:$CELERY_DIR/bench for the
# producer/test processes.
#
# Durability configs compared:
#   ephemeral: BEAT --no-wal            vs Redis no persistence
#   durable:   BEAT WAL on, client L1 for lease/claim/ack/requeue/
#              result-delete, L2 for enqueue/result-set/chord/bindings
#              vs Redis AOF appendfsync everysec
# Note the fairness asymmetry: BEAT L2 acks only after the WAL record
# is written to the kernel (survives SIGKILL), Redis everysec can lose
# ~1 s of acked writes; BEAT L1 acks before the kernel write with a
# ~2 ms sync tick, and losing an L1 record only causes redelivery.
set -euo pipefail

SMOKE=0
for arg in "$@"; do
  case "$arg" in
    --smoke) SMOKE=1 ;;
    -h|--help) sed -n '2,55p' "$0"; exit 0 ;;
    *) echo "unknown arg: $arg" >&2; exit 2 ;;
  esac
done

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CELERY_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
REPO_ROOT="${REPO_ROOT:-$(cd "$CELERY_DIR/../.." && pwd)}"
RESULTS_DIR="${RESULTS_DIR:-$PWD/celery-ci-results}"
BUDGET_S="${CELERY_CI_BUDGET_S:-660}"
START_TS="$(date +%s)"
mkdir -p "$RESULTS_DIR/logs"
RESULTS_DIR="$(cd "$RESULTS_DIR" && pwd)"
WORK_DIR="$(mktemp -d "${TMPDIR:-/tmp}/celery-beat-ci.XXXXXX")"
RECORDS="$RESULTS_DIR/records.jsonl"
: > "$RECORDS"
FAILURES=0
SDK_SOURCE="vendored"
SDK_BACKUP=""
UNIT_BEAT_PID=""

cleanup() {
  if [ -n "$UNIT_BEAT_PID" ] && kill -0 "$UNIT_BEAT_PID" 2>/dev/null; then
    kill "$UNIT_BEAT_PID" 2>/dev/null || true
  fi
  if [ -n "$SDK_BACKUP" ] && [ -f "$SDK_BACKUP" ]; then
    cp "$SDK_BACKUP" "$CELERY_DIR/celery_beat/_beat_v2.py" || true
  fi
  rm -rf "$WORK_DIR"
}
trap cleanup EXIT

log() { echo "[celery-ci $(date +%H:%M:%S)] $*"; }
elapsed() { echo $(( $(date +%s) - START_TS )); }
over_budget() { [ "$(elapsed)" -gt "$BUDGET_S" ]; }

# ---------------------------------------------------------------- BEAT_BIN
if [ -z "${BEAT_BIN:-}" ]; then
  if [ -x "$REPO_ROOT/zig/zig-out/bin/beat-zig" ]; then
    BEAT_BIN="$REPO_ROOT/zig/zig-out/bin/beat-zig"
  elif [ -d "$REPO_ROOT/zig/zig-out/bin" ]; then
    for cand in "$REPO_ROOT/zig/zig-out/bin"/*; do
      case "$(basename "$cand")" in beat-test|*.dSYM) continue ;; esac
      if [ -f "$cand" ] && [ -x "$cand" ]; then BEAT_BIN="$cand"; break; fi
    done
  fi
  if [ -z "${BEAT_BIN:-}" ] && [ -x "$CELERY_DIR/vendor-beat-lab/zig/zig-out/bin/beat-zig" ]; then
    BEAT_BIN="$CELERY_DIR/vendor-beat-lab/zig/zig-out/bin/beat-zig"
  fi
fi
if [ -z "${BEAT_BIN:-}" ] || [ ! -x "$BEAT_BIN" ]; then
  echo "ERROR: BEAT server binary not found (set BEAT_BIN). Looked in" >&2
  echo "  $REPO_ROOT/zig/zig-out/bin/ and $CELERY_DIR/vendor-beat-lab/zig/zig-out/bin/" >&2
  exit 1
fi
export BEAT_BIN
log "BEAT_BIN=$BEAT_BIN"
log "CELERY_DIR=$CELERY_DIR REPO_ROOT=$REPO_ROOT RESULTS_DIR=$RESULTS_DIR smoke=$SMOKE"

# ---------------------------------------------------------------- python/deps
# Pinned to the versions the local results were produced with.
PIN_CELERY="celery==5.7.0"
PIN_KOMBU="kombu==5.7.0"
PIN_REDIS="redis==8.2.0"
PIN_PSUTIL="psutil==7.2.2"
PIN_PACKAGING="packaging==25.0"

if [ -n "${PYTHON:-}" ]; then
  PY="$PYTHON"
elif [ -x "$CELERY_DIR/.venv/bin/python" ]; then
  PY="$CELERY_DIR/.venv/bin/python"
else
  PY="python3"
fi

deps_ok() {
  "$1" - <<'PYEOF' >/dev/null 2>&1
import celery, kombu, redis, psutil
assert celery.__version__ == "5.7.0", celery.__version__
assert kombu.__version__ == "5.7.0", kombu.__version__
assert redis.__version__ == "8.2.0", redis.__version__
assert psutil.__version__ == "7.2.2", psutil.__version__
PYEOF
}

if deps_ok "$PY"; then
  log "python deps already pinned: $PY"
else
  log "creating venv + pip install $PIN_CELERY $PIN_KOMBU $PIN_REDIS $PIN_PSUTIL $PIN_PACKAGING"
  python3 -m venv "$WORK_DIR/venv"
  PY="$WORK_DIR/venv/bin/python"
  "$PY" -m pip install --quiet --upgrade pip
  "$PY" -m pip install --quiet "$PIN_CELERY" "$PIN_KOMBU" "$PIN_REDIS" "$PIN_PSUTIL" "$PIN_PACKAGING"
  deps_ok "$PY"
fi
export PYTHONPATH="$REPO_ROOT/sdk/python:$CELERY_DIR:$CELERY_DIR/bench${PYTHONPATH:+:$PYTHONPATH}"

# ---------------------------------------------------------------- redis-server
# bench/bench.py prefers $CELERY_DIR/run/redis-bin/usr/bin/redis-server
# when present (local VM extract); the PR bundle excludes run/, so CI
# uses the system redis-server installed here.
if [ ! -x "$CELERY_DIR/run/redis-bin/usr/bin/redis-server" ] \
   && ! command -v redis-server >/dev/null 2>&1; then
  log "installing redis-server via apt"
  if [ "$(id -u)" -eq 0 ]; then SUDO=""; else SUDO="sudo"; fi
  $SUDO apt-get update -qq
  $SUDO DEBIAN_FRONTEND=noninteractive apt-get install -y -qq redis-server
fi
log "redis-server: $(command -v redis-server || echo "$CELERY_DIR/run/redis-bin/usr/bin/redis-server")"

# ---------------------------------------------------------------- SDK sync
LAB_SDK="$REPO_ROOT/sdk/python/beat_v2.py"
if [ -f "$LAB_SDK" ]; then
  SDK_BACKUP="$WORK_DIR/_beat_v2.py.vendored"
  cp "$CELERY_DIR/celery_beat/_beat_v2.py" "$SDK_BACKUP"
  cp "$LAB_SDK" "$CELERY_DIR/celery_beat/_beat_v2.py"
  # Preflight: the API surface celery_beat/client.py depends on.
  if "$PY" - <<'PYEOF'
import inspect
from celery_beat._beat_v2 import ClientV2, PoolV2, BeatV2Error  # noqa: F401
import celery_beat.client  # noqa: F401
import celery_beat.transport  # noqa: F401
import celery_beat.backend  # noqa: F401
assert "durability" in inspect.signature(ClientV2.set).parameters or \
       "opts" in inspect.signature(ClientV2.set).parameters
PYEOF
  then
    SDK_SOURCE="lab sdk/python/beat_v2.py (synced over vendored _beat_v2.py for this run)"
    log "SDK: using lab $LAB_SDK"
  else
    cp "$SDK_BACKUP" "$CELERY_DIR/celery_beat/_beat_v2.py"
    SDK_BACKUP=""
    SDK_SOURCE="vendored (lab SDK preflight FAILED, fell back)"
    log "WARNING: lab SDK preflight failed; using vendored _beat_v2.py"
  fi
else
  log "SDK: no $LAB_SDK; using vendored celery_beat/_beat_v2.py"
fi
export SDK_SOURCE

# ---------------------------------------------------------------- helpers
# record_json <kind> <label> <json-file-or-string>
record() {
  local kind="$1" label="$2" payload="$3"
  KIND="$kind" LABEL="$label" PAYLOAD="$payload" "$PY" - >> "$RECORDS" <<'PYEOF'
import json, os
raw = os.environ["PAYLOAD"]
try:
    rec = json.loads(raw)
    if not isinstance(rec, dict):
        rec = {"value": rec}
except Exception:
    rec = {"raw": raw[-4000:]}
rec["kind"] = os.environ["KIND"]
rec["label"] = os.environ["LABEL"]
print(json.dumps(rec))
PYEOF
}

# run_logged <label> <logfile> <timeout_s> <cmd...> ; returns cmd status
run_logged() {
  local label="$1" logfile="$2" tmo="$3"; shift 3
  log "RUN $label"
  local start; start="$(date +%s)"
  set +e
  timeout "$tmo" "$@" > "$logfile" 2>&1
  local rc=$?
  set -e
  log "DONE $label rc=$rc wall=$(( $(date +%s) - start ))s (elapsed $(elapsed)s)"
  return $rc
}

wait_port() { # <port>
  "$PY" - "$1" <<'PYEOF'
import socket, sys, time
port = int(sys.argv[1]); deadline = time.time() + 20
while time.time() < deadline:
    try:
        socket.create_connection(("127.0.0.1", port), timeout=1).close()
        sys.exit(0)
    except OSError:
        time.sleep(0.1)
sys.exit(1)
PYEOF
}

# ---------------------------------------------------------------- correctness
# Unit tests need a live BEAT (WAL on) on 127.0.0.1:15555.
mkdir -p "$WORK_DIR/unit-data"
"$BEAT_BIN" --port 15555 --data-dir "$WORK_DIR/unit-data" \
  > "$RESULTS_DIR/logs/unit-beat.log" 2>&1 &
UNIT_BEAT_PID=$!
wait_port 15555
if BEAT_TEST_ADDR=127.0.0.1:15555 run_logged "unit tests (15)" \
     "$RESULTS_DIR/logs/unit.log" 300 \
     "$PY" -m unittest discover -s "$CELERY_DIR/tests" -v; then
  record correctness unit '{"ok": true}'
else
  record correctness unit '{"ok": false}'
  FAILURES=$((FAILURES + 1))
  tail -n 30 "$RESULTS_DIR/logs/unit.log" || true
fi
kill "$UNIT_BEAT_PID" 2>/dev/null || true
wait "$UNIT_BEAT_PID" 2>/dev/null || true
UNIT_BEAT_PID=""

# L1/L2 kill-9 durability (enqueue/result L2 survive immediate SIGKILL;
# unacked redelivered, acked not lost-forever).  Starts its own server
# on port 15557.  Runs in smoke too: it is the key new-semantics check.
if run_logged "kill_durability (L1/L2)" "$RESULTS_DIR/logs/kill-durability.log" 180 \
     "$PY" "$CELERY_DIR/bench/kill_durability.py"; then
  record correctness kill_durability "$(cat "$RESULTS_DIR/logs/kill-durability.log")"
else
  record correctness kill_durability '{"ok": false}'
  FAILURES=$((FAILURES + 1))
  tail -n 30 "$RESULTS_DIR/logs/kill-durability.log" || true
fi

# Live integration: basic/group/chord/countdown/inspect-fanout +
# worker kill-9 redelivery + broker kill-9 queued survival, per broker.
# Redis gets AOF everysec + tuned unacked restore (1s/1); with Redis
# defaults (10s x throttle 10) redelivery timed out locally in 2/3 runs.
if [ "$SMOKE" -eq 0 ]; then
  if BENCH_BEAT_NOWAL=0 run_logged "live integration BEAT (WAL)" \
       "$RESULTS_DIR/logs/integration-beat.log" 300 \
       "$PY" "$CELERY_DIR/bench/integration.py" --broker beat --backend beat; then
    record correctness integration_beat "$(cat "$RESULTS_DIR/logs/integration-beat.log")"
  else
    record correctness integration_beat '{"ok": false}'
    FAILURES=$((FAILURES + 1)); tail -n 30 "$RESULTS_DIR/logs/integration-beat.log" || true
  fi
  if BENCH_REDIS_AOF=1 BENCH_RESTORE_INTERVAL=1 BENCH_RESTORE_THROTTLE=1 \
     run_logged "live integration Redis (AOF everysec)" \
       "$RESULTS_DIR/logs/integration-redis.log" 300 \
       "$PY" "$CELERY_DIR/bench/integration.py" --broker redis --backend redis; then
    record correctness integration_redis "$(cat "$RESULTS_DIR/logs/integration-redis.log")"
  else
    record correctness integration_redis '{"ok": false}'
    FAILURES=$((FAILURES + 1)); tail -n 30 "$RESULTS_DIR/logs/integration-redis.log" || true
  fi
fi

# ---------------------------------------------------------------- bench cells
# bench.py starts/stops its own broker+worker per cell and prints one
# JSON line (tasks/s, submit/s, enqueue-to-start p50/p99, broker+worker
# peak RSS + CPU, errors).  Mode env: ephemeral = BEAT --no-wal /
# Redis no persistence; durable = BEAT WAL (L1 lease/ack, L2 enqueue/
# result) / Redis AOF everysec.
bench_cell() { # <mode> <broker> <workers> <tasks> <payload> <rep>
  local mode="$1" broker="$2" workers="$3" tasks="$4" payload="$5" rep="$6"
  local label="$mode-$broker-w$workers-p$payload-r$rep"
  local nowal=0 aof=1
  if [ "$mode" = "ephemeral" ]; then nowal=1; aof=0; fi
  local out="$WORK_DIR/$label.json"
  if BENCH_BEAT_NOWAL=$nowal BENCH_REDIS_AOF=$aof \
     BENCH_CONFIG_LABEL="$mode" \
     run_logged "bench $label tasks=$tasks" "$RESULTS_DIR/logs/bench-$label.log" 300 \
       "$PY" "$CELERY_DIR/bench/bench.py" --broker "$broker" --backend "$broker" \
         --workers "$workers" --pool threads --tasks "$tasks" --payload "$payload"; then
    tail -n 1 "$RESULTS_DIR/logs/bench-$label.log" > "$out"
    MODE="$mode" REP="$rep" "$PY" - "$out" >> "$RECORDS" <<'PYEOF'
import json, os, sys
rec = json.load(open(sys.argv[1]))
rec.update(kind="bench", mode=os.environ["MODE"], rep=int(os.environ["REP"]),
           label="%s-%s-w%d-p%d-r%s" % (os.environ["MODE"], rec["broker"],
                                        rec["workers"], rec["payload_bytes"],
                                        os.environ["REP"]))
print(json.dumps(rec))
PYEOF
  else
    record bench "$label" '{"ok": false, "errors": -1}'
    FAILURES=$((FAILURES + 1)); tail -n 20 "$RESULTS_DIR/logs/bench-$label.log" || true
  fi
}

latency_cell() { # <mode> <broker> <n> <payload>
  local mode="$1" broker="$2" n="$3" payload="$4"
  local label="latency-$mode-$broker-p$payload"
  local nowal=0 aof=1
  if [ "$mode" = "ephemeral" ]; then nowal=1; aof=0; fi
  if BENCH_BEAT_NOWAL=$nowal BENCH_REDIS_AOF=$aof BENCH_CONFIG_LABEL="$mode" \
     run_logged "$label n=$n" "$RESULTS_DIR/logs/$label.log" 300 \
       "$PY" "$CELERY_DIR/bench/latency.py" --broker "$broker" --backend "$broker" \
         --n "$n" --payload "$payload"; then
    MODE="$mode" "$PY" - "$RESULTS_DIR/logs/$label.log" >> "$RECORDS" <<'PYEOF'
import json, os, sys
rec = json.loads(open(sys.argv[1]).read().strip().splitlines()[-1])
rec.update(kind="latency", mode=os.environ["MODE"],
           label="latency-%s-%s-p%d" % (os.environ["MODE"], rec["broker"],
                                        rec["payload_bytes"]))
print(json.dumps(rec))
PYEOF
  else
    record latency "$label" '{"ok": false}'
    FAILURES=$((FAILURES + 1)); tail -n 20 "$RESULTS_DIR/logs/$label.log" || true
  fi
}

if [ "$SMOKE" -eq 1 ]; then
  # Smoke only: numbers are NOT results (shared/contended host).
  for broker in beat redis; do
    bench_cell ephemeral "$broker" 1 200 100 1
    bench_cell ephemeral "$broker" 4 200 100 1
  done
else
  # Headline cell first, interleaved A/B, 3 reps per mode:
  # w4 threads, 2000 x 100B, ephemeral + durable.
  for mode in ephemeral durable; do
    for rep in 1 2 3; do
      bench_cell "$mode" beat  4 2000 100 "$rep"
      bench_cell "$mode" redis 4 2000 100 "$rep"
    done
  done
  # Rest of matrix, budget-guarded.
  for mode in ephemeral durable; do
    for broker in beat redis; do
      if over_budget; then log "budget ${BUDGET_S}s exceeded; skipping optional cells"; break 3; fi
      bench_cell "$mode" "$broker" 1  1000 100     1
      bench_cell "$mode" "$broker" 16 2000 100     1
      bench_cell "$mode" "$broker" 4  1000 10240   1
      bench_cell "$mode" "$broker" 4  100  1048576 1
    done
  done
  # Low-load latency (submit-wait-repeat): enqueue-to-start p50/p99.
  for mode in ephemeral durable; do
    for broker in beat redis; do
      if over_budget; then log "budget ${BUDGET_S}s exceeded; skipping latency cells"; break 2; fi
      latency_cell "$mode" "$broker" 100 100
    done
  done
fi

mkdir -p "$RESULTS_DIR/logs/run"
cp "$CELERY_DIR"/run/*.log "$RESULTS_DIR/logs/run/" 2>/dev/null || true

# ---------------------------------------------------------------- aggregate
SMOKE="$SMOKE" FAILURES="$FAILURES" ELAPSED_S="$(elapsed)" \
RECORDS="$RECORDS" RESULTS_DIR="$RESULTS_DIR" BEAT_BIN="$BEAT_BIN" \
REPO_ROOT="$REPO_ROOT" "$PY" - <<'PYEOF'
import json, os, platform, statistics, subprocess, time

records = [json.loads(l) for l in open(os.environ["RECORDS"]) if l.strip()]
smoke = os.environ["SMOKE"] == "1"

def sh(cmd):
    try:
        return subprocess.run(cmd, shell=True, capture_output=True,
                              text=True, timeout=10).stdout.strip()
    except Exception:
        return ""

cpu = ""
for line in open("/proc/cpuinfo", errors="ignore"):
    if line.startswith("model name"):
        cpu = line.split(":", 1)[1].strip(); break
mem_kb = 0
for line in open("/proc/meminfo", errors="ignore"):
    if line.startswith("MemTotal:"):
        mem_kb = int(line.split()[1]); break

import celery, kombu, redis, psutil, sys
specs = {
    "hostname": platform.node(),
    "platform": platform.platform(),
    "cpu_model": cpu,
    "cpus": os.cpu_count(),
    "mem_gb": round(mem_kb / 1048576, 1),
    "loadavg_at_end": [round(x, 2) for x in os.getloadavg()],
    "python": sys.version.split()[0],
    "celery": celery.__version__, "kombu": kombu.__version__,
    "redis_py": redis.__version__, "psutil": psutil.__version__,
    "redis_server": sh("redis-server --version"),
    "beat_bin": os.environ["BEAT_BIN"],
    "repo_head": sh("git -C %s rev-parse --short HEAD 2>/dev/null"
                    % os.environ["REPO_ROOT"]),
    "sdk_source": os.environ.get("SDK_SOURCE", "vendored"),
    "github_actions": os.environ.get("GITHUB_ACTIONS", ""),
    "runner_os": os.environ.get("RUNNER_OS", ""),
}
out = {
    "generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    "smoke": smoke,
    "note": ("SMOKE ONLY - shared/contended host, numbers are not results"
             if smoke else
             "quiet-host CI rerun; durable = BEAT WAL L1 lease/ack + L2 "
             "enqueue/result vs Redis AOF everysec"),
    "elapsed_s": int(os.environ["ELAPSED_S"]),
    "failures": int(os.environ["FAILURES"]),
    "runner": specs,
    "records": records,
}
with open(os.path.join(os.environ["RESULTS_DIR"], "celery-results.json"), "w") as f:
    json.dump(out, f, indent=1)

bench = [r for r in records if r.get("kind") == "bench" and "tasks_per_s" in r]
cells = {}
for r in bench:
    key = (r["mode"], r["workers"], r["payload_bytes"])
    cells.setdefault(key, {}).setdefault(r["broker"], []).append(r)

def med(rows, field):
    vals = [r[field] for r in rows if r.get(field) is not None]
    return round(statistics.median(vals), 1) if vals else None

lines = []
lines.append("# Celery on BEAT vs Redis - %s" %
             ("SMOKE (not results)" if smoke else "CI rerun"))
lines.append("")
lines.append("- Generated: %s UTC, elapsed %ss, failures %s" %
             (out["generated_at"], out["elapsed_s"], out["failures"]))
lines.append("- Runner: %s, %s CPUs, %s GB RAM, loadavg at end %s" %
             (specs["cpu_model"] or specs["platform"], specs["cpus"],
              specs["mem_gb"], specs["loadavg_at_end"]))
lines.append("- Python %s, Celery %s, Kombu %s, redis-py %s, %s" %
             (specs["python"], specs["celery"], specs["kombu"],
              specs["redis_py"], specs["redis_server"] or "redis-server n/a"))
lines.append("- BEAT bin: `%s` (repo HEAD `%s`), SDK: %s" %
             (specs["beat_bin"], specs["repo_head"] or "n/a", specs["sdk_source"]))
lines.append("- Durable fairness: BEAT WAL with L1 lease/claim/ack + L2 "
             "enqueue/result (L2 ack = WAL-written, survives SIGKILL) vs "
             "Redis AOF everysec (can lose ~1s of acked writes). "
             "Ephemeral: BEAT --no-wal vs Redis no persistence.")
lines.append("")
lines.append("## Correctness")
lines.append("")
for r in records:
    if r.get("kind") != "correctness":
        continue
    if r["label"].startswith("integration"):
        detail = ", ".join("%s=%s" % (k, "ok" if v.get("ok") else "FAIL")
                           for k, v in r.get("results", {}).items())
        lines.append("- %s: %s" % (r["label"], detail or r.get("ok")))
    elif r["label"] == "kill_durability":
        lines.append("- kill_durability: ok=%s result_survived=%s "
                     "size_after_kill=%s unacked_all_back=%s "
                     "acked_redelivered=%s" %
                     (r.get("ok"), r.get("result_survived"),
                      r.get("size_after_kill"), r.get("unacked_all_back"),
                      r.get("acked_redelivered")))
    else:
        lines.append("- %s: ok=%s" % (r["label"], r.get("ok")))
lines.append("")
lines.append("## Throughput (median of reps; headline w4/100B = 3 interleaved reps)")
lines.append("")
lines.append("| mode | workers | payload | tasks | BEAT tasks/s | Redis tasks/s | ratio | "
             "BEAT submit/s | Redis submit/s | enq->start p50 ms BEAT/Redis | "
             "p99 ms BEAT/Redis | broker RSS MB BEAT/Redis | worker RSS MB BEAT/Redis | "
             "broker CPU s BEAT/Redis | worker CPU s BEAT/Redis | errors |")
lines.append("|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|")
for key in sorted(cells):
    mode, workers, payload = key
    b = cells[key].get("beat", []); r_ = cells[key].get("redis", [])
    if not b or not r_:
        continue
    bt, rt = med(b, "tasks_per_s"), med(r_, "tasks_per_s")
    ratio = round(bt / rt, 2) if bt and rt else None
    def usage(rows, who, field):
        vals = [x["usage"][who][field] for x in rows
                if x.get("usage", {}).get(who, {}).get(field) is not None]
        return round(statistics.median(vals), 1) if vals else None
    lines.append(
        "| %s | %d | %dB | %d | %s | %s | %sx | %s | %s | %s/%s | %s/%s | %s/%s | %s/%s | %s/%s | %s/%s | %d/%d |" % (
            mode, workers, payload, b[0]["tasks"], bt, rt, ratio,
            med(b, "submit_per_s"), med(r_, "submit_per_s"),
            med(b, "enqueue_to_start_ms_p50"), med(r_, "enqueue_to_start_ms_p50"),
            med(b, "enqueue_to_start_ms_p99"), med(r_, "enqueue_to_start_ms_p99"),
            usage(b, "broker_beat", "peak_rss_mb"), usage(r_, "broker_redis", "peak_rss_mb"),
            usage(b, "worker", "peak_rss_mb"), usage(r_, "worker", "peak_rss_mb"),
            usage(b, "broker_beat", "cpu_s"), usage(r_, "broker_redis", "cpu_s"),
            usage(b, "worker", "cpu_s"), usage(r_, "worker", "cpu_s"),
            med(b, "errors"), med(r_, "errors")))
lines.append("")
lat = [r for r in records if r.get("kind") == "latency" and "total_ms_p50" in r]
if lat:
    lines.append("## Low-load latency (submit-wait-repeat, n=100, 100B)")
    lines.append("")
    lines.append("| mode | broker | submit p50/p99 ms | enqueue->start p50/p99 ms | total p50/p99 ms |")
    lines.append("|---|---|---|---|---|")
    for r in sorted(lat, key=lambda x: (x["mode"], x["broker"])):
        lines.append("| %s | %s | %s/%s | %s/%s | %s/%s |" % (
            r["mode"], r["broker"], r["submit_ms_p50"], r["submit_ms_p99"],
            r["enqueue_to_start_ms_p50"], r["enqueue_to_start_ms_p99"],
            r["total_ms_p50"], r["total_ms_p99"]))
    lines.append("")
lines.append("Raw per-rep records: `records.jsonl`; full JSON: "
             "`celery-results.json`; per-cell logs: `logs/`.")
with open(os.path.join(os.environ["RESULTS_DIR"], "celery-summary.md"), "w") as f:
    f.write("\n".join(lines) + "\n")
print("\n".join(lines))
PYEOF

log "wrote $RESULTS_DIR/celery-results.json and $RESULTS_DIR/celery-summary.md (elapsed $(elapsed)s, failures=$FAILURES)"
if [ "$FAILURES" -ne 0 ]; then
  echo "ERROR: $FAILURES stage(s) failed; see $RESULTS_DIR/logs/" >&2
  exit 1
fi
