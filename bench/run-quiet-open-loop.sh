#!/usr/bin/env bash
# Quiet open-loop latency run: the only load on the box is this
# script, one impl at a time, fresh server per impl.
#
# Why: the headline CI compare is closed-loop (coordinated
# omission hides stalls) and runs back-to-back with the protocol
# bench and 500k attempts on a shared runner, so its latency
# columns are not a latency proof. This run instead holds
# 50k/100k/150k/200k connections (cumulative ramp) and offers
# open-loop load at 1 request/sec per held connection
# (--rate-per-conn 1: 50k offered ops/s at the 50k level, 200k
# at the 200k level) for 10 s per level, reporting offered /
# sent / completed / late / dropped, send lag, service latency
# and corrected latency (reply - intended send), p50/p99/p99.9
# from a histogram over every completed op.
#
# Default impls: zig-multi (the fair fight) and erlang.
# Override with IMPLS="zig-single zig-multi zig-uring zig-vm
# erlang", LEVELS=..., DURATION=..., RATE_PER_CONN=...,
# WORKLOAD=mixed|ping.
#
# Results: bench/results/quiet-open-loop-<label>.json/.log per
# impl (written as each impl finishes) plus
# quiet-open-loop-summary.md/.json. A failed impl is recorded in
# the summary, never hidden; exit is nonzero if any impl failed
# or was skipped.
#
# CI trigger: bench/run.sh runs ONLY this script (skipping the
# compare/proto/500k sequence, so the box stays quiet) when the
# CI compare invocation sees bench/quiet-open-loop.marker in the
# checkout or BEAT_QUIET_OPEN_LOOP=1. The marker is a one-shot
# trigger: commit it to get a quiet run, remove it afterwards so
# normal pushes go back to the headline compare.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"
BIN="$HERE/bench"
SRC="$HERE/bench.cpp"
LEVELS="${LEVELS:-50000,100000,150000,200000}"
DURATION="${DURATION:-10}"
RATE_PER_CONN="${RATE_PER_CONN:-1}"
WORKLOAD="${WORKLOAD:-mixed}"
IMPLS="${IMPLS:-zig-multi erlang}"
RESULTS="$HERE/results"
mkdir -p "$RESULTS"

if [[ ! -x "$BIN" || "$SRC" -nt "$BIN" ]]; then
  g++ -O2 -std=c++17 -pthread -Wall -Wextra -o "$BIN.tmp" "$SRC" || exit 1
  mv "$BIN.tmp" "$BIN"
fi
bash "$HERE/tune.sh" || true

cleanup_orphans() {
  # Same orphan risk as bench/run.sh: a killed harness can leave
  # a root-owned server holding the port (sudo prlimit re-exec).
  sudo -n pkill -9 -f 'beat-zi[g]|beam\.sm[p]' 2>/dev/null || true
  pkill -9 -f 'beat-zi[g]|beam\.sm[p]' 2>/dev/null || true
  sleep 3
}

# label -> bench run arguments. Source-IP bases match compare
# mode so TIME_WAIT from one impl cannot starve the next.
impl_args() {
  case "$1" in
    zig-single) echo "--impl zig --workers 1 --port 5555 --source-ip-base 0" ;;
    zig-multi)  echo "--impl zig --workers auto --port 5555 --source-ip-base 1" ;;
    zig-uring)  echo "--impl zig --workers auto --uring --port 5555 --source-ip-base 4" ;;
    zig-vm)     echo "--impl zig --vm --port 5555 --source-ip-base 3" ;;
    erlang)     echo "--impl erlang --port 5556 --source-ip-base 2" ;;
    dryrun)     echo "--impl dryrun --port 5557 --source-ip-base 5" ;;
    *) return 1 ;;
  esac
}

echo "quiet open-loop: levels=$LEVELS duration=${DURATION}s rate_per_conn=$RATE_PER_CONN workload=$WORKLOAD impls=$IMPLS" >&2
echo "bench env: somaxconn=$(cat /proc/sys/net/core/somaxconn 2>/dev/null || echo unknown) ulimit_n=$(ulimit -n) cpus=$(nproc 2>/dev/null || echo unknown)" >&2

FAIL=0
for label in $IMPLS; do
  args="$(impl_args "$label")" || { echo "unknown impl label: $label" >&2; FAIL=1; continue; }
  out="$RESULTS/quiet-open-loop-$label.json"
  log="$RESULTS/quiet-open-loop-$label.log"
  echo "== quiet open-loop: $label ==" >&2
  cleanup_orphans
  # Per-impl cap: connect to 200k cumulative + 4x10s measure +
  # settle/drain. 1500 s is generous; the CI job is 45 min and
  # builds already ate ~5, so two impls must fit in ~35.
  # shellcheck disable=SC2086
  timeout --signal=TERM --kill-after=30 1500 \
    "$BIN" run $args --ramp "$LEVELS" --duration "$DURATION" \
      --workload "$WORKLOAD" --rate-per-conn "$RATE_PER_CONN" \
      --data-dir "/tmp/beat-quiet-$label" --out "$out" \
      >"$log" 2>&1
  rc=$?
  echo "quiet open-loop $label rc=$rc log=$log out=$out" >&2
  tail -5 "$log" >&2 || true
  if [[ "$rc" != "0" ]]; then FAIL=1; fi
  # Record the exit code next to the result so the summary can
  # say failed/skipped even if the JSON is partial or missing.
  echo "$rc" > "$RESULTS/quiet-open-loop-$label.rc"
  cleanup_orphans
done

python3 - "$RESULTS" "$LEVELS" "$DURATION" "$RATE_PER_CONN" "$WORKLOAD" $IMPLS <<'PY'
import json, os, sys
results, levels, duration, rpc, workload = sys.argv[1:6]
labels = sys.argv[6:]
summary = {"mode": "quiet_open_loop", "levels": [int(x) for x in levels.split(",")],
           "duration_s": float(duration), "rate_per_conn": float(rpc),
           "workload": workload, "impls": {}}
lines = ["# Quiet open-loop latency run", "",
         f"Levels (held, cumulative): {levels}; offered load "
         f"{rpc} req/s per held connection (open-loop, intended-send "
         f"scheduling); {duration}s per level; workload {workload}.",
         "Corrected latency = reply - intended send; service = reply - "
         "actual send; late = send lag > 10 ms; dropped = offered but "
         "never sent (no idle connection / stale / send error). "
         "p50/p99/p99.9 from a 0.5%-bucket histogram over every "
         "completed op.", ""]
for label in labels:
    path = os.path.join(results, f"quiet-open-loop-{label}.json")
    rc_path = os.path.join(results, f"quiet-open-loop-{label}.rc")
    rc = open(rc_path).read().strip() if os.path.exists(rc_path) else "?"
    try:
        data = json.load(open(path))
    except Exception as e:
        data = {"error": f"no readable result json: {e}"}
    summary["impls"][label] = {"rc": rc, "result": data}
    lines += [f"## {label} (rc={rc})", ""]
    if data.get("skipped") or data.get("error") or "levels" not in data:
        lines += [f"SKIPPED/ERROR — {data.get('reason') or data.get('error') or 'no levels in result'}", ""]
        continue
    lines += ["| Held target | Held | Offered | Sent | Completed | Late | Dropped | "
              "Ops/sec | Service p50 | Service p99 | Service p99.9 | "
              "Corrected p50 | Corrected p99 | Corrected p99.9 | "
              "Send-lag p99 | Send-lag max | In-flight end | Server CPU | Client CPU | RSS |",
              "|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for lv in data["levels"]:
        def g(k, suf=""):
            v = lv.get(k)
            return "n/a" if v is None else f"{v}{suf}"
        lines.append(
            f"| {g('target_connections')} | {g('connections_held')} | {g('offered')} | "
            f"{g('sent')} | {g('completed')} | {g('late')} | {g('dropped')} | "
            f"{g('ops_sec')} | {g('service_p50_ms',' ms')} | {g('service_p99_ms',' ms')} | "
            f"{g('service_p99_9_ms',' ms')} | {g('corrected_p50_ms',' ms')} | "
            f"{g('corrected_p99_ms',' ms')} | {g('corrected_p99_9_ms',' ms')} | "
            f"{g('send_lag_p99_ms',' ms')} | {g('send_lag_max_ms',' ms')} | "
            f"{g('in_flight_at_end')} | {g('server_cpu_pct','%')} | "
            f"{g('client_cpu_pct','%')} | {g('server_max_rss_mb',' MB')} |")
    lines.append("")
lines += ["Honest limits: client and server share this machine; send-lag "
          "columns show when the load generator itself could not keep "
          "the schedule, and dropped slots are counted, not hidden. "
          "Compare within one run only; CI runner variance is real.", ""]
with open(os.path.join(results, "quiet-open-loop-summary.md"), "w") as f:
    f.write("\n".join(lines))
with open(os.path.join(results, "quiet-open-loop-summary.json"), "w") as f:
    json.dump(summary, f, indent=2)
print("\n".join(lines))
PY
SUMMARY_RC=$?
if [[ "$SUMMARY_RC" != "0" ]]; then FAIL=1; fi
echo "quiet open-loop done fail=$FAIL summary=$RESULTS/quiet-open-loop-summary.md" >&2
exit "$FAIL"
