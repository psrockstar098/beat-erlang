#!/bin/sh
# Zero-dependency build: javac only (JDK 21+). Produces out/ + beat.jar.
set -eu
cd "$(dirname "$0")"
mkdir -p out
javac -d out src/beat/*.java
jar --create --file beat.jar -C out .
echo "built beat.jar"
