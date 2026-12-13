#!/bin/sh
# Integration tests against the real server.
#   BEAT_ADDR=127.0.0.1:5555 ./test.sh      # server already running
#   ./test.sh                               # spawns ../../zig build if present
# mTLS section: set BEAT_TLS_ADDR + BEAT_TLS_TRUSTSTORE/_KEYSTORE (+ passwords).
set -eu
cd "$(dirname "$0")"
mkdir -p out
javac -d out src/beat/*.java test/beat/*.java example/beat/*.java

SERVER_PID=""
DATA_DIR=""
cleanup() {
  [ -n "$SERVER_PID" ] && kill "$SERVER_PID" 2>/dev/null || true
  [ -n "$DATA_DIR" ] && rm -rf "$DATA_DIR" || true
}
trap cleanup EXIT INT TERM

if [ -z "${BEAT_ADDR:-}" ]; then
  BIN="../../zig/zig-out/bin/beat-zig"
  if [ ! -x "$BIN" ]; then
    echo "BEAT_ADDR unset and $BIN not built (cd ../../zig && zig build)" >&2
    exit 1
  fi
  DATA_DIR="$(mktemp -d)"
  "$BIN" --port 15555 --data-dir "$DATA_DIR" >/dev/null 2>&1 &
  SERVER_PID=$!
  BEAT_ADDR="127.0.0.1:15555"
  export BEAT_ADDR
  sleep 1
fi

java -cp out beat.TestMain
