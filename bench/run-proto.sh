#!/usr/bin/env bash
# BEAT protocol bench: v1 line vs v2 binary vs raw clients.
#   bash bench/run-proto.sh matrix [--reps 3] [--duration-ms 3000]
#   bash bench/run-proto.sh ramp   [--levels 1000,5000,...,50000]
#   bash bench/run-proto.sh all
# Builds the Zig worker + server if needed, runs the coordinator,
# writes bench/results/proto-<mode>-<stamp>.json. Server binary
# defaults to zig/zig-out/bin/beat-zig (build: cd zig && zig build
# --system zig-pkg if the zwasm fetch is unavailable offline).
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"
MODE="${1:-all}"; shift || true
ZIG="${ZIG:-$HOME/.local/bin/zig}"
command -v "$ZIG" >/dev/null 2>&1 || ZIG="$(command -v zig || true)"
if [[ -z "$ZIG" ]]; then echo "zig not found (set ZIG=)" >&2; exit 1; fi

if [[ ! -x "$ROOT/zig/zig-out/bin/beat-zig" ]]; then
  echo "building server..." >&2
  (cd "$ROOT/zig" && "$ZIG" build -j2) || \
  (cd "$ROOT/zig" && "$ZIG" build --system zig-pkg -j2) || exit 1
fi
mkdir -p "$HERE/results"
STAMP="$(date +%Y%m%d-%H%M%S)"
OUT="$HERE/results/proto-$MODE-$STAMP.json"
python3 "$HERE/proto_bench.py" "$MODE" --zig "$ZIG" --out "$OUT" "$@"
RC=$?
echo "results: $OUT (rc=$RC)" >&2
exit $RC
