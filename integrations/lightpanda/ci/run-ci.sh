#!/usr/bin/env bash
# Lightpanda + BeatCache CI lane for psrockstar098/beat-erlang bench.yml PR branch.
# Clones Lightpanda at the pinned base commit, applies beatcache.patch, builds,
# starts BEAT ($BEAT_BIN) + counting origin, runs cache tests (if time) and the
# real-browser fleet bench, writes $RESULTS_DIR/lightpanda-{results.json,summary.md}.
#
# Env:
#   BEAT_BIN              path to BEAT server binary (required, except --smoke)
#   RESULTS_DIR           output dir (default: $PWD/results)
#   BUILD_MODE            release (default) | debug
#   LIGHTPANDA_BUDGET_MIN hard lane budget in minutes (default: 15 shared / set 35 own run)
#   WORK_DIR              scratch dir (default: mktemp -d)
#   FLEET_PAGES/FLEET_WORKERS  bench shape (default 12 / 4, matches local runs)
#
# Time guard: if the build eats the budget, bench is skipped gracefully with
# status="skipped_time_budget" in the JSON + a clear marker in the summary,
# and the script still exits 0 so other lanes in the shared job are not killed.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
LANE_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"   # lightpanda/ (origin.py, fleet_bench.py live here)
RESULTS_DIR="${RESULTS_DIR:-$PWD/results}"
BUILD_MODE="${BUILD_MODE:-release}"
BUDGET_MIN="${LIGHTPANDA_BUDGET_MIN:-15}"
START_TS=$(date +%s)
mkdir -p "$RESULTS_DIR"

elapsed_min() { echo $(( ( $(date +%s) - START_TS ) / 60 )); }
log() { echo "[lightpanda-ci +$(elapsed_min)m] $*"; }

read_base() {
  BASE_COMMIT="$(awk -F': ' '/^base_commit:/{print $2; exit}' "$SCRIPT_DIR/BASE-COMMIT.txt")"
  UPSTREAM="$(awk -F': ' '/^upstream_repo:/{print $2; exit}' "$SCRIPT_DIR/BASE-COMMIT.txt")"
  [ -n "$BASE_COMMIT" ] && [ -n "$UPSTREAM" ] || { echo "BASE-COMMIT.txt unparsable" >&2; exit 1; }
}

clone_at_base() { # $1 = dest
  mkdir -p "$1"
  git -C "$1" init -q
  git -C "$1" remote add origin "$UPSTREAM"
  git -C "$1" fetch -q --depth 1 origin "$BASE_COMMIT"
  git -C "$1" checkout -q FETCH_HEAD
}

# ---------------------------------------------------------------- smoke mode
# Local, cheap: syntax check + patch applies cleanly to a fresh shallow clone.
# No build, no bench.
if [ "${1:-}" = "--smoke" ]; then
  bash -n "$SCRIPT_DIR/run-ci.sh" && echo "smoke: bash -n OK"
  [ -f "$SCRIPT_DIR/beatcache.patch" ] || { echo "smoke: FAIL beatcache.patch missing (see FEASIBILITY.md blocker)" >&2; exit 1; }
  read_base
  SMOKE_DIR="$(mktemp -d /tmp/lightpanda-smoke.XXXXXX)"
  trap 'rm -rf "$SMOKE_DIR"' EXIT
  log "smoke: shallow clone $UPSTREAM @ $BASE_COMMIT"
  clone_at_base "$SMOKE_DIR/browser"
  git -C "$SMOKE_DIR/browser" apply --check "$SCRIPT_DIR/beatcache.patch"
  git -C "$SMOKE_DIR/browser" apply "$SCRIPT_DIR/beatcache.patch"
  test -f "$SMOKE_DIR/browser/src/network/cache/BeatCache.zig"
  git -C "$SMOKE_DIR/browser" diff --stat
  echo "smoke: OK patch applies cleanly, BeatCache.zig present"
  exit 0
fi

# ------------------------------------------------------------------- CI mode
: "${BEAT_BIN:?BEAT_BIN must point at the BEAT server binary built by the workflow}"
[ -x "$BEAT_BIN" ] || { echo "BEAT_BIN not executable: $BEAT_BIN" >&2; exit 1; }
[ -f "$SCRIPT_DIR/beatcache.patch" ] || { echo "beatcache.patch missing (see FEASIBILITY.md blocker)" >&2; exit 1; }
read_base

WORK_DIR="${WORK_DIR:-$(mktemp -d /tmp/lightpanda-ci.XXXXXX)}"
mkdir -p "$WORK_DIR"
BEAT_PID=""; ORIGIN_PID=""
cleanup() {
  [ -n "$BEAT_PID" ] && kill "$BEAT_PID" 2>/dev/null || true
  [ -n "$ORIGIN_PID" ] && kill "$ORIGIN_PID" 2>/dev/null || true
}
trap cleanup EXIT

# Runner specs for the report (quiet-host evidence).
{
  echo "date_utc: $(date -u +%FT%TZ)"
  echo "kernel: $(uname -srm)"
  echo "cpus: $(nproc)"
  echo "mem_total: $(awk '/MemTotal/{print $2" "$3}' /proc/meminfo)"
  echo "disk_free_work: $(df -h "$WORK_DIR" | awk 'NR==2{print $4}')"
  echo "zig: $(zig version 2>/dev/null || echo MISSING)"
  echo "cargo: $(cargo --version 2>/dev/null || echo MISSING)"
  echo "clang: $(clang --version 2>/dev/null | head -1 || echo MISSING)"
  echo "build_mode: $BUILD_MODE"
  echo "budget_min: $BUDGET_MIN"
} > "$WORK_DIR/runner-specs.txt"
cat "$WORK_DIR/runner-specs.txt"

# Toolchain: workflow puts Zig 0.17.1 on PATH (Lightpanda minimum_zig_version
# is 0.17.0; 0.17.1 built it locally). Rust stable + clang are required by
# upstream's install action; ubuntu-24.04 runners normally ship both.
if ! command -v cargo >/dev/null; then
  log "cargo missing, installing rustup stable (adds minutes)"
  curl -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal --default-toolchain stable
  # shellcheck disable=SC1091
  . "$HOME/.cargo/env"
fi
if ! command -v clang >/dev/null; then
  log "clang missing, apt install"
  sudo apt-get update -qq && sudo apt-get install -y -qq clang make git xz-utils ca-certificates
fi

# Clone + patch.
log "cloning Lightpanda @ $BASE_COMMIT (shallow)"
clone_at_base "$WORK_DIR/browser"
git -C "$WORK_DIR/browser" apply "$SCRIPT_DIR/beatcache.patch"
log "patch applied"

# Prebuilt V8 (static .a for release, shared .so for debug/dev_fast).
# Without this every build compiles V8 from source (10+ min, upstream AGENTS.md).
log "downloading prebuilt V8"
make -C "$WORK_DIR/browser" download-v8

# Build. Release = snapshot_creator (fast) + exe (fast, static V8).
# Debug fallback (BUILD_MODE=debug) = dev_fast shared V8, faster to build,
# wall numbers startup-dominated and NOT comparable to release.
BUILD_START=$(date +%s)
if [ "$BUILD_MODE" = "release" ]; then
  log "building release (make build)"
  make -C "$WORK_DIR/browser" build
else
  log "building debug (make build-dev) — wall is indicative only"
  make -C "$WORK_DIR/browser" build-dev
fi
BUILD_S=$(( $(date +%s) - BUILD_START ))
LP_BIN="$WORK_DIR/browser/zig-out/bin/lightpanda"
[ -x "$LP_BIN" ] || { echo "lightpanda binary missing after build" >&2; exit 1; }
log "build done in ${BUILD_S}s; binary $(du -h "$LP_BIN" | cut -f1)"
# Debug builds link the shared V8 at runtime.
V8_SO_DIR="$(dirname "$(find "$WORK_DIR/browser/.lp-cache" -name libc_v8.so | head -1)" 2>/dev/null || true)"
[ -n "${V8_SO_DIR:-}" ] && export LD_LIBRARY_PATH="$V8_SO_DIR:${LD_LIBRARY_PATH:-}"
"$LP_BIN" version || true

write_results() { # $1 = status, $2 = tests_status
  python3 - "$WORK_DIR" "$RESULTS_DIR" "$1" "$2" "$BUILD_S" "$BUILD_MODE" "$BASE_COMMIT" <<'PY'
import json, os, sys
work, out, status, tests, build_s, mode, base = sys.argv[1:8]
fleet = []
p = os.path.join(work, "fleet-results.json")
if os.path.exists(p):
    fleet = json.load(open(p))
specs = {}
sp = os.path.join(work, "runner-specs.txt")
if os.path.exists(sp):
    for line in open(sp):
        if ": " in line:
            k, v = line.strip().split(": ", 1); specs[k] = v
rss = None
rp = os.path.join(work, "beat-rss-kb.txt")
if os.path.exists(rp):
    rss = int(open(rp).read().strip() or 0)
doc = {"lane": "lightpanda", "status": status, "build_mode": mode,
       "base_commit": base, "build_s": int(build_s), "cache_tests": tests,
       "runner": specs, "beat_rss_kb_after_bench": rss, "fleet": fleet}
json.dump(doc, open(os.path.join(out, "lightpanda-results.json"), "w"), indent=1)
lines = ["# Lightpanda + BeatCache — CI lane", "",
         f"Status: **{status}** · build: {mode} in {build_s}s · cache tests: {tests}",
         f"Base: lightpanda-io/browser @ {base[:12]} · runner: {specs.get('cpus','?')} CPU, {specs.get('mem_total','?')}",
         f"BEAT RSS after bench: {rss} kB" if rss else "BEAT RSS: n/a", ""]
if status == "skipped_time_budget":
    lines.append("> SKIPPED: build ate the lane budget; bench not run. See FEASIBILITY.md.")
if fleet:
    lines += ["| backend | phase | wall s | origin req | origin MB | 304s | errors |",
              "|---|---|---|---|---|---|---|"]
    for r in fleet:
        lines.append(f"| {r['backend']} | {r['phase']} | {r['wall_s']} | {r['origin_requests']} | {r['origin_mb']} | {r['not_modified']} | {r['errors']} |")
open(os.path.join(out, "lightpanda-summary.md"), "w").write("\n".join(lines) + "\n")
print("\n".join(lines))
PY
}

# Cache tests: ~2m49s locally on a warm cache (49/49). Only if budget allows
# with bench reserve (~8 min release / ~10 min debug for 4 backends x2 phases).
TESTS_STATUS="skipped_time_budget"
RESERVE_MIN=8; [ "$BUILD_MODE" = "debug" ] && RESERVE_MIN=10
if [ $(( $(elapsed_min) + 4 + RESERVE_MIN )) -le "$BUDGET_MIN" ]; then
  log "running cache tests (make test F=Cache)"
  if timeout 360 make -C "$WORK_DIR/browser" test F="Cache" > "$WORK_DIR/test-cache.log" 2>&1; then
    TESTS_STATUS="pass"
  else
    TESTS_STATUS="FAIL (see test-cache.log in artifacts)"
  fi
  tail -5 "$WORK_DIR/test-cache.log" || true
  cp "$WORK_DIR/test-cache.log" "$RESULTS_DIR/lightpanda-test-cache.log" || true
else
  log "skipping cache tests: budget guard"
fi

# Bench guard.
if [ $(( $(elapsed_min) + RESERVE_MIN )) -gt "$BUDGET_MIN" ]; then
  log "SKIP bench: elapsed $(elapsed_min)m + reserve ${RESERVE_MIN}m > budget ${BUDGET_MIN}m"
  write_results "skipped_time_budget" "$TESTS_STATUS"
  exit 0
fi

# Stage bench layout fleet_bench.py expects: HERE/browser/zig-out/bin/lightpanda,
# HERE/fleet-data/, writes HERE/fleet-results.json. Its LD_LIBRARY_PATH points at
# HERE/browser/.lp-cache/prebuilt-v8/v0.6.4 — keep the real browser tree in place.
cp "$LANE_DIR/origin.py" "$LANE_DIR/fleet_bench.py" "$WORK_DIR/"

# BEAT server (ephemeral; cache state dies with the process, as locally).
mkdir -p "$WORK_DIR/beat-data"
"$BEAT_BIN" --port 5655 --data-dir "$WORK_DIR/beat-data" --no-wal \
  > "$WORK_DIR/beat.log" 2>&1 &
BEAT_PID=$!

# Counting origin. NOTE port/delay must match fleet_bench.py expectations:
# local runs used ORIGIN_PORT=18899, 50ms delay (origin.py defaults differ).
ORIGIN_PORT=18899 ORIGIN_DELAY_MS=50 python3 "$WORK_DIR/origin.py" \
  > "$WORK_DIR/origin.log" 2>&1 &
ORIGIN_PID=$!

python3 - <<'PY'
import socket, time
for port in (5655, 18899):
    for _ in range(100):
        try:
            socket.create_connection(("127.0.0.1", port), 0.5).close(); break
        except OSError:
            time.sleep(0.2)
    else:
        raise SystemExit(f"port {port} never came up")
print("beat + origin up")
PY

log "fleet bench: ${FLEET_WORKERS:-4} workers x ${FLEET_PAGES:-12} pages, none/sqlite-local/sqlite-shared/beat, cold+warm"
ORIGIN_PORT=18899 BEAT_ADDR=127.0.0.1:5655 \
  FLEET_WORKERS="${FLEET_WORKERS:-4}" FLEET_PAGES="${FLEET_PAGES:-12}" \
  timeout $(( RESERVE_MIN * 60 )) python3 "$WORK_DIR/fleet_bench.py" \
  none sqlite-local sqlite-shared beat

awk '/VmRSS/{print $2}' "/proc/$BEAT_PID/status" > "$WORK_DIR/beat-rss-kb.txt" || echo 0 > "$WORK_DIR/beat-rss-kb.txt"
write_results "ok" "$TESTS_STATUS"
log "done in $(elapsed_min)m total"
[ "$TESTS_STATUS" = "FAIL (see test-cache.log in artifacts)" ] && exit 1
exit 0
