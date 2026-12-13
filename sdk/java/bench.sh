#!/bin/sh
# SDK vs raw bench. BEAT_ADDR=127.0.0.1:5555 ./bench.sh [-ramp]
set -eu
cd "$(dirname "$0")"
mkdir -p out
javac -d out src/beat/*.java bench/beat/*.java
java -cp out beat.Bench "$@"
