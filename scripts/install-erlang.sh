#!/usr/bin/env bash
# Install Erlang/OTP 25 on Ubuntu 24.04 via direct .deb downloads.
# (apt's fetcher runs at ~26 kB/s through this VM's egress proxy;
#  curl to archive.ubuntu.com measured ~192 kB/s, so we fetch .debs directly.)
# Log: ~/workspace/beat-erlang-src/erlang-install.log
set -u
WORK=/tmp/erlang-install
mkdir -p "$WORK"
cd "$WORK" || exit 1
BASE=http://archive.ubuntu.com/ubuntu
log() { echo "[$(date +%H:%M:%S)] $*"; }

log "fetching package indexes (noble + noble-updates, universe)..."
curl -fsSL -o P-updates.gz "$BASE/dists/noble-updates/universe/binary-amd64/Packages.gz" \
  || { log "FAILED to fetch noble-updates Packages.gz"; exit 1; }
curl -fsSL -o P-noble.gz "$BASE/dists/noble/universe/binary-amd64/Packages.gz" \
  || { log "FAILED to fetch noble Packages.gz"; exit 1; }
{ gzip -dc P-updates.gz; gzip -dc P-noble.gz; } > Packages
log "index entries: $(grep -c '^Package:' Packages)"

getfile() { awk -v pkg="$1" '$1=="Package:" && $2==pkg {f=1} f && $1=="Filename:" {print $2; exit}' Packages; }

PKGS="erlang-base erlang-dev erlang-asn1 erlang-crypto erlang-public-key erlang-ssl erlang-eunit erlang-parsetools"
MISSING=0
for p in $PKGS; do
  f=$(getfile "$p")
  if [ -z "$f" ]; then log "NOT FOUND in index: $p"; MISSING=1; continue; fi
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
