#!/usr/bin/env bash
# Fix for install-erlang.sh: the core Erlang binary packages live in MAIN,
# not universe, on Ubuntu 24.04. Uses the already-downloaded indexes:
#   /tmp/erlang-install/Packages-main (noble-updates main + noble main)
#   /tmp/erlang-install/Packages      (noble-updates universe + noble universe)
# Log: ~/workspace/beat-erlang-src/erlang-install.log
set -u
WORK=/tmp/erlang-install
cd "$WORK" || exit 1
BASE=http://archive.ubuntu.com/ubuntu
log() { echo "[$(date +%H:%M:%S)] $*"; }

getfile() {
  local pkg="$1" f=""
  f=$(awk -v pkg="$pkg" '$1=="Package:" && $2==pkg {f=1} f && $1=="Filename:" {print $2; exit}' Packages-main)
  [ -z "$f" ] && f=$(awk -v pkg="$pkg" '$1=="Package:" && $2==pkg {f=1} f && $1=="Filename:" {print $2; exit}' Packages)
  printf '%s' "$f"
}

PKGS="erlang-base erlang-dev erlang-asn1 erlang-crypto erlang-public-key erlang-ssl erlang-eunit erlang-parsetools"
MISSING=0
for p in $PKGS; do
  if ls ${p}_*.deb >/dev/null 2>&1; then log "$p already downloaded"; continue; fi
  f=$(getfile "$p")
  if [ -z "$f" ]; then log "NOT FOUND in indexes: $p"; MISSING=1; continue; fi
  log "$p -> $f"
  curl -fsSL -O "$BASE/$f" || { log "FAILED download: $p"; MISSING=1; }
done
if [ "$MISSING" = 1 ]; then log "some packages failed; aborting install"; exit 1; fi

log "installing debs..."
sudo dpkg -i erlang-*.deb 2>&1 | tail -30
log "resolving any missing deps (apt-get install -f)..."
sudo apt-get install -f -y 2>&1 | tail -10
log "erl: $(command -v erl || echo MISSING)"
erl -version 2>&1
log "DONE"
