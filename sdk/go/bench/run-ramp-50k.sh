#!/usr/bin/env bash
# Go SDK vs raw Go ramp to 50k connections (Dominic's ladder:
# 100,500,1k,2k,3k,5k,10k,20k,30k,50k), for CI / a bigger host.
#
# Why a script and not a workflow step: the gh token lacks
# `workflow` scope, so .github/workflows/bench.yml cannot gain a
# step from here. The workflow already runs `bash bench/run.sh
# compare ...`; once someone with workflow scope can edit it, add:
#
#   - name: Go SDK vs raw ramp (50k)
#     run: bash sdk/go/bench/run-ramp-50k.sh
#
# and upload sdk/go/bench/ramp-results/ as an artifact. Until then
# run this by hand on any host with Go + Zig (or set SERVER_BIN to
# a prebuilt beat-zig and SKIP_ZIG_BUILD=1).
#
# On a host where `ulimit -n` can be raised, ramp.py runs ONE
# server process + ONE client process per side (the honest
# single-server shape). Where it cannot (dev VM hard 4096), it
# shards via SO_REUSEPORT and labels every level "sharded".
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/../../.." && pwd)"
PORT="${PORT:-18101}"
LEVELS="${LEVELS:-100,500,1000,2000,3000,5000,10000,20000,30000,50000}"
REPS="${REPS:-3}"
OUT_DIR="$HERE/ramp-results"
mkdir -p "$OUT_DIR"

# fd headroom: 50k client + 50k server sockets in separate
# processes, plus accept/epoll/runtime fds.
ulimit -n 262144 2>/dev/null || ulimit -n 65536 2>/dev/null || true
echo "ulimit -n = $(ulimit -n) (hard $(ulimit -Hn))"

# Ephemeral ports: one dst ip:port caps at the local port range
# (~28k default). ramp.py already spreads dst over 127.0.0.1..8;
# widen the range too when permitted (CI sudo / root).
if [[ -w /proc/sys/net/ipv4/ip_local_port_range ]]; then
  echo "1024 65535" > /proc/sys/net/ipv4/ip_local_port_range || true
elif command -v sudo >/dev/null 2>&1; then
  sudo sysctl -w net.ipv4.ip_local_port_range="1024 65535" \
    net.core.somaxconn=65535 net.ipv4.tcp_max_syn_backlog=65535 || true
fi
echo "ip_local_port_range = $(cat /proc/sys/net/ipv4/ip_local_port_range 2>/dev/null)"

SERVER_BIN="${SERVER_BIN:-$ROOT/zig/zig-out/bin/beat-zig}"
if [[ -z "${SKIP_ZIG_BUILD:-}" ]]; then
  (cd "$ROOT/zig" && zig build -Doptimize=ReleaseFast) || exit 1
fi
(cd "$HERE/.." && go build -o "$OUT_DIR/bench-bin" ./bench) || exit 1

python3 "$HERE/ramp.py" \
  --bench-bin "$OUT_DIR/bench-bin" \
  --server-bin "$SERVER_BIN" \
  --port "$PORT" \
  --levels "$LEVELS" \
  --reps "$REPS" \
  --workdir "$OUT_DIR/work" \
  --out "$OUT_DIR/ramp.json" \
  2> >(tee "$OUT_DIR/ramp.log" >&2) | tee "$OUT_DIR/ramp.md"
