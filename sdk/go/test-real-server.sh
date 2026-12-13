#!/bin/sh
# Real-server tests for the Go SDK.
# Usage: ./test-real-server.sh host:port
# Runs v2.2.1 real-server test + integration + HELLO2 verbs +
# v1 fallback against the given server. A v2.2.1 server passes all;
# a HELLO2/v1 server passes everything except TestV2RealServer.
set -e
ADDR="${1:?usage: test-real-server.sh host:port}"
cd "$(dirname "$0")"
BEAT_ADDR="$ADDR" BEAT_V2_ADDR="$ADDR" go test -count=1 -v \
  -run 'TestV2RealServer|TestIntegration$|TestHashPubSubHello2|TestV1Fallback|TestManyClientsDefault' .
