#!/usr/bin/env bash
# Socket.IO x BEAT vs Redis adapter: quiet-host CI lane.
#
# Expected layout in CI: this dir copied to integrations/socketio/ in
# the beat-erlang lab repo, workflow already built the Zig server to
# zig/zig-out/bin/*, then from repo root:
#   bash integrations/socketio/ci/run-ci.sh
# Also runs locally:  bash ci/run-ci.sh --smoke   (tiny, <2 min,
# pipeline proof only -- numbers are NOT results).
#
# Env: BEAT_BIN (server binary), RESULTS_DIR (output dir),
#      REPO_ROOT, REPS (default 3; smoke 1), SKIP_NPM_INSTALL=1,
#      SKIP_APT=1. Full run target <12 min on a GitHub runner.
# Exit code: nonzero if correctness tests fail or any bench/burst
# step fails; results files are written either way.
set -euo pipefail

MODE=full
for arg in "$@"; do
  case "$arg" in
    --smoke) MODE=smoke ;;
    *) echo "unknown arg: $arg (only --smoke)" >&2; exit 2 ;;
  esac
done

CI_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SIO_DIR="$(dirname "$CI_DIR")"
# Repo root: integrations/socketio -> ../.. ; otherwise cwd.
if [ -z "${REPO_ROOT:-}" ]; then
  case "$SIO_DIR" in
    */integrations/socketio) REPO_ROOT="$(cd "$SIO_DIR/../.." && pwd)" ;;
    *) REPO_ROOT="$PWD" ;;
  esac
fi
RESULTS_DIR="${RESULTS_DIR:-$SIO_DIR/ci/results}"
case "$RESULTS_DIR" in /*) ;; *) RESULTS_DIR="$PWD/$RESULTS_DIR" ;; esac
RAW="$RESULTS_DIR/raw"
mkdir -p "$RAW"
export RESULTS_DIR

log() { echo "[socketio-ci $(date -u +%H:%M:%S)] $*"; }
cleanup() { jobs -p | xargs -r kill 2>/dev/null || true; }
trap cleanup EXIT INT TERM
ulimit -n 65536 2>/dev/null || ulimit -n 8192 2>/dev/null || true
rm -rf /tmp/sio-test-beat /tmp/sio-bench-beat /tmp/sio-pub-beat /tmp/sio-sep-beat

# ---- BEAT server binary: env > workflow build > local builds > build ----
discover_beat() {
  if [ -n "${BEAT_BIN:-}" ] && [ -x "$BEAT_BIN" ]; then echo "$BEAT_BIN"; return; fi
  local c
  for c in "$REPO_ROOT/zig/zig-out/bin/beat-zig" \
           "$HOME/workspace/beat-fix-lane/zig/zig-out/bin/beat-zig" \
           "$HOME/workspace/beat-ultra-server/zig/zig-out/bin/beat-zig"; do
    [ -x "$c" ] && { echo "$c"; return; }
  done
  # Any other executable the workflow built (name may differ).
  for c in "$REPO_ROOT"/zig/zig-out/bin/*; do
    [ -x "$c" ] && [ -f "$c" ] && { echo "$c"; return; }
  done
}
BEAT_BIN="$(discover_beat || true)"
if [ -z "$BEAT_BIN" ] && [ -f "$REPO_ROOT/zig/build.zig" ] && command -v zig >/dev/null; then
  log "no BEAT binary found; building zig server (ReleaseFast)"
  (cd "$REPO_ROOT/zig" && zig build -Doptimize=ReleaseFast) || true
  BEAT_BIN="$(discover_beat || true)"
fi
if [ -z "$BEAT_BIN" ]; then
  echo "FATAL: no BEAT server binary. Set BEAT_BIN or build zig/ first" >&2
  echo "       (known local blocker: zwasm hash mismatch in build.zig.zon)." >&2
  exit 1
fi
export BEAT_BIN
log "mode=$MODE repo=$REPO_ROOT sio=$SIO_DIR results=$RESULTS_DIR"
log "BEAT_BIN=$BEAT_BIN"

# ---- Redis (comparison broker) ----
if ! command -v redis-server >/dev/null && [ "${SKIP_APT:-}" != 1 ]; then
  SUDO=""; [ "$(id -u)" -ne 0 ] && command -v sudo >/dev/null && SUDO=sudo
  log "installing redis-server via apt"
  $SUDO apt-get update -qq && $SUDO apt-get install -y -qq redis-server
fi
command -v redis-server >/dev/null || { echo "FATAL: redis-server missing" >&2; exit 1; }

# ---- Node deps ----
cd "$SIO_DIR"
if [ "${SKIP_NPM_INSTALL:-}" != 1 ]; then
  if [ "$MODE" = smoke ] && [ -d node_modules/socket.io ]; then
    log "smoke: node_modules present, skipping npm install"
  elif [ -f package-lock.json ]; then
    log "npm ci"; timeout 300 npm ci --no-audit --no-fund
  else
    log "npm install"; timeout 300 npm install --no-audit --no-fund
  fi
fi

# ---- Runner specs ----
SPECS="$RAW/specs.json"
node -e '
  const fs = require("fs"), os = require("os");
  const mem = fs.readFileSync("/proc/meminfo", "utf8");
  fs.writeFileSync(process.argv[1], JSON.stringify({
    nproc: os.cpus().length, cpuModel: os.cpus()[0]?.model,
    memTotalMB: Math.round(Number(mem.match(/MemTotal:\s+(\d+)/)[1]) / 1024),
    memAvailableMB: Math.round(Number(mem.match(/MemAvailable:\s+(\d+)/)[1]) / 1024),
    loadavg: os.loadavg().map((x) => +x.toFixed(2)).join(" "),
    kernel: os.release(), node: process.version,
    redis: process.argv[2], beatBin: process.env.BEAT_BIN,
    githubRun: process.env.GITHUB_RUN_ID ?? null,
  }, null, 2));
' "$SPECS" "$(redis-server --version)"
log "specs: $(tr -d '\n ' < "$SPECS")"

# ---- Profile ----
if [ "$MODE" = smoke ]; then
  REPS="${REPS:-1}"
  export SIO_CLIENTS=60 SIO_WORKERS=2 SIO_PHASE_MS=1500
  export SIO_FANOUT_RATES="5,10" SIO_SMALL_RATES="100,500"
  export SIO_ACK_SMALL_ROUNDS=20 SIO_ACK_FULL_ROUNDS=3
  BURST_N=2000
else
  REPS="${REPS:-3}"
  export SIO_CLIENTS=1000 SIO_WORKERS=4 SIO_PHASE_MS=5000
  export SIO_FANOUT_RATES="10,25,50" SIO_SMALL_RATES="500,2000,5000"
  export SIO_ACK_SMALL_ROUNDS=100 SIO_ACK_FULL_ROUNDS=10
  BURST_N=50000
fi

# ---- 1. Correctness (same assertions, both adapters, real brokers) ----
log "correctness tests (npm test)"
TEST_RC=0
timeout 240 npm test > "$RAW/test.log" 2>&1 || TEST_RC=$?
tail -n 15 "$RAW/test.log" || true
log "tests rc=$TEST_RC"

# ---- 2. Rate bench, interleaved A/B, order alternates per rep ----
# Rep 1 also runs node-kill + 1-node phases; later reps skip them
# (fanout/smallroom/ack/reconnect every rep) to stay in budget.
BENCH_RC=0
for rep in $(seq 1 "$REPS"); do
  if [ $((rep % 2)) -eq 1 ]; then ORDER="beat redis"; else ORDER="redis beat"; fi
  for adapter in $ORDER; do
    log "bench rep $rep adapter=$adapter"
    if [ "$rep" -eq 1 ] && [ "$MODE" = full ]; then export SIO_SKIP=""
    else export SIO_SKIP="nodekill,onenode"; fi
    SIO_OUT="$RAW/bench-$adapter-rep$rep.json" \
      timeout 360 node bench/run.mjs --adapter "$adapter" \
      > "$RAW/bench-$adapter-rep$rep.log" 2>&1 || BENCH_RC=$?
    tail -n 3 "$RAW/bench-$adapter-rep$rep.log" || true
  done
done
log "bench rc=$BENCH_RC"

# ---- 3. Burst push: 50k publishes x 100B to 3 subscriber processes
#         (BEAT, the fixed-server regression) + broker-path both ----
BURST_RC=0
log "burst push probe (N=$BURST_N, separate-process subscribers)"
N="$BURST_N" timeout 180 node bench/push-probe-separate.mjs \
  > "$RAW/burst-beat.jsonl" 2> "$RAW/burst-beat.err" || BURST_RC=$?
cat "$RAW/burst-beat.jsonl" || true
log "broker-path publish/delivery (N=$BURST_N, both brokers)"
SIO_BURST_N="$BURST_N" timeout 180 node bench/broker-pub.mjs \
  > "$RAW/broker-pub.jsonl" 2> "$RAW/broker-pub.err" || BURST_RC=$?
cat "$RAW/broker-pub.jsonl" || true
log "burst rc=$BURST_RC"

# ---- 4. Aggregate (always, even on failure) ----
SIO_MODE="$MODE" SIO_SPECS="$SPECS" SIO_TEST_RC="$TEST_RC" \
SIO_BENCH_RC="$BENCH_RC" SIO_BURST_RC="$BURST_RC" \
  node "$CI_DIR/aggregate.mjs"
log "wrote $RESULTS_DIR/socketio-results.json + socketio-summary.md"

if [ "$TEST_RC" -ne 0 ] || [ "$BENCH_RC" -ne 0 ] || [ "$BURST_RC" -ne 0 ]; then
  echo "socketio-ci FAILED (test=$TEST_RC bench=$BENCH_RC burst=$BURST_RC); see $RAW" >&2
  exit 1
fi
log "socketio-ci OK ($MODE)"
