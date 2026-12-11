#!/usr/bin/env bash
# Best-effort kernel tuning for large connection ramps (500k goal).
#
# Why: on the free GitHub runner the connect phase cliffs hard
# above ~50k connections (measured 2026-12-11, run 48838924699:
# 50k connects in 0.7 s, the next 50k in ~35 s, the next 100k in
# ~255 s, identical for every impl — a kernel/client limit, not a
# server limit). Suspects, all raisable from inside the job with
# passwordless sudo: listen/SYN backlogs, conntrack table size,
# TCP memory pressure thresholds, system file-max, TIME_WAIT
# buckets, ephemeral port range.
#
# Every change is best-effort and logged before/after to stderr
# and bench/results/ci-env.txt. Without sudo (local VM) this is a
# no-op apart from logging current values. Never fails the bench.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
LOG="$HERE/results/ci-env.txt"
mkdir -p "$HERE/results"

log() { echo "$*" | tee -a "$LOG" >&2; }

get_sysctl() { cat "/proc/sys/${1//.//}" 2>/dev/null || echo unknown; }

KEYS=(
  fs.file-max
  net.core.somaxconn
  net.core.netdev_max_backlog
  net.ipv4.tcp_max_syn_backlog
  net.ipv4.ip_local_port_range
  net.ipv4.tcp_tw_reuse
  net.ipv4.tcp_max_tw_buckets
  net.ipv4.tcp_mem
  net.ipv4.tcp_rmem
  net.ipv4.tcp_wmem
  net.netfilter.nf_conntrack_max
  vm.max_map_count
)

log "== bench env tuning $(date -u +%FT%TZ) host=$(hostname) =="
log "ulimit_n soft=$(ulimit -n) hard=$(ulimit -Hn) mem_total_kb=$(awk '/MemTotal/{print $2}' /proc/meminfo)"
for k in "${KEYS[@]}"; do log "before $k = $(get_sysctl "$k")"; done
if [ -r /proc/sys/net/netfilter/nf_conntrack_count ]; then
  log "before nf_conntrack_count = $(cat /proc/sys/net/netfilter/nf_conntrack_count)"
fi

if sudo -n true 2>/dev/null; then
  # key=value pairs; sysctl -w is best-effort per key.
  sudo -n sysctl -w fs.file-max=4194304 >/dev/null 2>&1 || true
  sudo -n sysctl -w net.core.somaxconn=65535 >/dev/null 2>&1 || true
  sudo -n sysctl -w net.core.netdev_max_backlog=65535 >/dev/null 2>&1 || true
  sudo -n sysctl -w net.ipv4.tcp_max_syn_backlog=65535 >/dev/null 2>&1 || true
  sudo -n sysctl -w net.ipv4.ip_local_port_range="1024 65535" >/dev/null 2>&1 || true
  sudo -n sysctl -w net.ipv4.tcp_tw_reuse=1 >/dev/null 2>&1 || true
  sudo -n sysctl -w net.ipv4.tcp_max_tw_buckets=1048576 >/dev/null 2>&1 || true
  # tcp_mem is in pages: raise pressure thresholds to ~1/2/4 GiB so
  # 1M loopback sockets (500k client + 500k server) do not trip
  # TCP memory pressure throttling on a 16 GiB runner.
  sudo -n sysctl -w net.ipv4.tcp_mem="262144 524288 1048576" >/dev/null 2>&1 || true
  # Small default socket buffers: replies are tiny, pipeline depth
  # 1; autotuned buffers waste kernel memory at 500k sockets.
  sudo -n sysctl -w net.ipv4.tcp_rmem="4096 4096 65536" >/dev/null 2>&1 || true
  sudo -n sysctl -w net.ipv4.tcp_wmem="4096 4096 65536" >/dev/null 2>&1 || true
  sudo -n sysctl -w net.netfilter.nf_conntrack_max=1048576 >/dev/null 2>&1 || true
  sudo -n sysctl -w vm.max_map_count=1048576 >/dev/null 2>&1 || true
  # Conntrack hash buckets (writable only via sysfs on some kernels).
  echo 262144 | sudo -n tee /sys/module/nf_conntrack/parameters/hashsize >/dev/null 2>&1 || true
  log "tuning applied via sudo (best-effort)"
else
  log "tuning skipped: no passwordless sudo here"
fi

for k in "${KEYS[@]}"; do log "after  $k = $(get_sysctl "$k")"; done
exit 0
