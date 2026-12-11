#!/usr/bin/env bash
# Beat-Erlang reference server launcher.
#   run.sh --port <n> --data-dir <path> [--peers host:port,host:port]
#          [--node <name>] [--dist-peer <node@host> ...] [--tls] [--help]
# Defaults: port 5555, data-dir ./data, no peers, no TLS.
# Gossip UDP port is tcp_port + 1000.
set -euo pipefail
cd "$(dirname "$0")"

ARGS=("$@")
DATA_DIR="./data"
TLS=0

# Scan args (without consuming them) for --data-dir / --tls.
i=0
while [ "$i" -lt "${#ARGS[@]}" ]; do
  case "${ARGS[$i]}" in
    --data-dir)
      # Trailing --data-dir with no value must not crash set -u;
      # beat_main reports the bad argument properly.
      if [ $((i+1)) -lt "${#ARGS[@]}" ]; then DATA_DIR="${ARGS[$((i+1))]}"; fi
      i=$((i+2));;
    --tls) TLS=1; i=$((i+1));;
    *) i=$((i+1));;
  esac
done

# TLS: generate a self-signed CA + server + client cert at RUNTIME
# into <data-dir>/tls/ (never committed). Regenerate nothing if the
# files already exist, so restarts keep the same identity.
if [ "$TLS" = 1 ]; then
  TLS_DIR="$DATA_DIR/tls"
  mkdir -p "$TLS_DIR"
  if [ ! -f "$TLS_DIR/server.crt" ]; then
    echo "generating mTLS test certificates in $TLS_DIR ..." >&2
    openssl req -x509 -newkey rsa:2048 -keyout "$TLS_DIR/ca.key" \
      -out "$TLS_DIR/ca.crt" -days 365 -nodes -subj "/CN=beat-erlang-ca" 2>/dev/null
    openssl req -newkey rsa:2048 -keyout "$TLS_DIR/server.key" \
      -out "$TLS_DIR/server.csr" -nodes -subj "/CN=localhost" 2>/dev/null
    openssl x509 -req -in "$TLS_DIR/server.csr" -CA "$TLS_DIR/ca.crt" \
      -CAkey "$TLS_DIR/ca.key" -CAcreateserial \
      -out "$TLS_DIR/server.crt" -days 365 2>/dev/null
    openssl req -newkey rsa:2048 -keyout "$TLS_DIR/client.key" \
      -out "$TLS_DIR/client.csr" -nodes -subj "/CN=beat-erlang-client" 2>/dev/null
    openssl x509 -req -in "$TLS_DIR/client.csr" -CA "$TLS_DIR/ca.crt" \
      -CAkey "$TLS_DIR/ca.key" -CAcreateserial \
      -out "$TLS_DIR/client.crt" -days 365 2>/dev/null
    rm -f "$TLS_DIR/server.csr" "$TLS_DIR/client.csr" "$TLS_DIR/ca.srl"
    chmod 600 "$TLS_DIR/ca.key" "$TLS_DIR/server.key" "$TLS_DIR/client.key"
  fi
fi

# Build if needed (plain erlc; no rebar3 here).
if [ ! -d ebin ] || [ -n "$(find src -name '*.erl' -newer ebin -print -quit 2>/dev/null)" ]; then
  make >/dev/null
fi

# VM flags a production Erlang service would run with: process and
# port headroom for 200k+ connections (defaults 262144/65536 cap
# the ramp before the server does). +IOt/+IOp: IO + poll threads
# for socket churn (default +IOt 1 serialises accept/connect
# handling). No +A async pool: WAL file IO is raw mode, which
# runs in the calling process and never touches the async pool.
# (+IOp needs OTP 25+; CI runs ubuntu-24.04 apt Erlang, OTP 26.)
exec erl -noshell -pa ebin +P 524288 +Q 1048576 +IOt 4 +IOp 4 \
  -eval 'beat_main:main(init:get_plain_arguments()).' \
  -extra "${ARGS[@]}"
