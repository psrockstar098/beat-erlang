#!/bin/sh
# BEAT v2 tests: golden vectors + mock server (no real server needed).
# Real v2 server: BEAT_V2_ADDR=127.0.0.1:5555 ./test-v2.sh
set -eu
cd "$(dirname "$0")"
mkdir -p out
javac -d out $(find src test -name "*.java")
java -cp out beat.v2.TestV2
