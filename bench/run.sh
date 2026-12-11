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
exec "$BIN" "$@"
