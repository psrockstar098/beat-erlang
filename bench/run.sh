#!/usr/bin/env bash
# Entry point for the C++ benchmark harness (bench/bench.cpp).
# Builds bench/bench with g++ if missing or stale, then execs it.
# No Python, no third-party dependencies.
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BIN="$HERE/bench"
SRC="$HERE/bench.cpp"
if [[ ! -x "$BIN" || "$SRC" -nt "$BIN" ]]; then
  g++ -O2 -std=c++17 -pthread -Wall -Wextra -o "$BIN.tmp" "$SRC"
  mv "$BIN.tmp" "$BIN"
fi
# Evidence for connect-burst failures: if the runner caps the
# listen queue (somaxconn) or fds (ulimit -n) below the ramp
# target, servers fail connects for kernel reasons, not code
# reasons. Log both on every run. (Here, not in the workflow:
# the gh token lacks workflow scope.)
echo "bench env: somaxconn=$(cat /proc/sys/net/core/somaxconn 2>/dev/null || echo unknown) ulimit_n=$(ulimit -n) tcp_max_syn_backlog=$(cat /proc/sys/net/ipv4/tcp_max_syn_backlog 2>/dev/null || echo unknown)" >&2
exec "$BIN" "$@"
