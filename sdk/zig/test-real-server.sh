#!/bin/sh
# Real-server tests for the Zig SDK.
# Usage: ./test-real-server.sh host port
set -e
HOST="${1:?usage: test-real-server.sh host port}"
PORT="${2:?usage: test-real-server.sh host port}"
cd "$(dirname "$0")"
BEAT_V2_ADDR="$HOST:$PORT" BEAT_V1_ADDR="$HOST:$PORT" zig build test
