#!/usr/bin/env bash
# Single-server 50k-connection ramp for CI (GitHub runner).
#
# The dev VM hard-caps RLIMIT_NOFILE at 4096 and refuses to raise it
# (setrlimit/prlimit EPERM), so locally run_bench.py shards both
# sides across processes. A GitHub runner has passwordless sudo:
# re-exec under prlimit to raise the fd ceiling, then one server
# process + sharded client workers hold the full ramp against a
# single beat-zig. Client workers still shard at 3000 conns/process
# in run_bench.py; raise PER_PROC_CONNS there if you want fewer.
#
# Usage (from repo root, server built):
#   cd zig && zig build -Doptimize=ReleaseFast && cd ..
#   bash sdk/c/bench/ci-ramp.sh [levels] [secs]
# Add as a workflow step (needs workflow-scope token to push):
#   - run: bash sdk/c/bench/ci-ramp.sh 100,500,1000,2000,3000,5000,10000,20000,30000,50000 3
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
LEVELS="${1:-100,500,1000,2000,3000,5000,10000,20000,30000,50000}"
SECS="${2:-3}"

if [[ -z "${BEAT_RAMP_RAISED:-}" ]]; then
  if sudo -n true 2>/dev/null && command -v prlimit >/dev/null; then
    echo "re-exec under sudo prlimit --nofile=262144:262144"
    BEAT_RAMP_RAISED=1 exec sudo -n prlimit --nofile=262144:262144 \
      env BEAT_RAMP_RAISED=1 PATH="$PATH" HOME="$HOME" \
      bash "$HERE/ci-ramp.sh" "$LEVELS" "$SECS"
  fi
  echo "note: no passwordless sudo; running with ulimit -n = $(ulimit -n)" >&2
fi
echo "ulimit -n = $(ulimit -n)"
# Best-effort kernel tuning for connect bursts (same knobs as bench/tune.sh).
if sudo -n true 2>/dev/null; then
  sudo -n sysctl -w net.core.somaxconn=65535 >/dev/null 2>&1 || true
  sudo -n sysctl -w net.ipv4.tcp_max_syn_backlog=65535 >/dev/null 2>&1 || true
  sudo -n sysctl -w net.ipv4.ip_local_port_range="1024 65535" >/dev/null 2>&1 || true
  sudo -n sysctl -w net.ipv4.tcp_tw_reuse=1 >/dev/null 2>&1 || true
fi
exec python3 "$HERE/run_bench.py" ramp --single-server \
  --levels "$LEVELS" --secs "$SECS" --json-out "$HERE/results-ci.json"
