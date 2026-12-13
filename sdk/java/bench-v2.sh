#!/bin/sh
# BEAT v2 bench vs raw. Mock by default; BEAT_V2_ADDR=host:port for real.
set -eu
cd "$(dirname "$0")"
mkdir -p out
javac -d out $(find src bench test -name "*.java")
java -cp out beat.v2.BenchV2 "$@"
