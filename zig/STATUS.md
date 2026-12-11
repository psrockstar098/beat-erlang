# Zig side — status

Updated 2026-12-11. Everything here was actually run; nothing claimed from
code-reading alone.

## State

- Builds with Zig 0.17.1: `cd zig && zig build -j2`
- Unit tests **48/48** (direct test binary; `zig build test` runner hangs in
  the dev VM sandbox, works in CI)
- Smoke suites pass: `smoke-test.py` (protocol, crash isolation, SIGKILL
  durability, replication, mTLS), `multi-test.py` (cross-shard),
  `vm-test.py` (VM trap/fuel/hot-swap/SIGKILL)
- CI green on main, including the four-way ramp

## Variants

| Mode | Flag | Notes |
|---|---|---|
| Single-core | `--workers 1` | One epoll reactor |
| Multi-core | `--workers N` / `auto` (default) | SO_REUSEPORT reactors, key-sharded store, SPSC rings |
| VM actors | `--vm` | WASM actors on zwasm; see `docs/vm.md` |
| Actor-per-connection | `--threaded` | Threaded runtime; not the scale path |

## Latest CI numbers (run 48827790663, commit `5774fee`)

| Target | Single | Multi | VM |
|---:|---|---|---|
| 50k | 44,732 ops/s, 0 err, 255.8 MB | 77,747 ops/s, 0 err, 47.9 MB | 31,454 ops/s, 0 err, 52.1 MB |
| 100k | 47,954 ops/s, 0 err, 484.3 MB | 79,513 ops/s, 0 err, 80.5 MB | held 62,044, 456 connect err |
| 200k | 35,977 ops/s, 0 err, 947.7 MB | 81,762 ops/s, 0 err, 93.2 MB | not reached |

Multi holds 200k at 440 bytes/conn. VM still fails 100k. Full table and
Erlang row: root `README.md`.

## What's real, what's not

- **Real:** epoll reactors, supervision, work-stealing, lock-free MPMC/SPSC,
  WAL group commit (SIGKILL-safe, ~2 ms power-loss window), snapshots,
  gossip, compact CRDTs, mTLS (OpenSSL), RocksDB LSM (bounded config),
  SIMD hash + SHA-256, NUMA detection (1 node here)
- **Scaffold/blocked here:** QUIC (ngtcp2 linked, no handshake — TCP
  fallback live), DPDK (`rte_eal` wired, no packet I/O), io_uring
  (code-complete, sandbox EPERM; epoll measured)
- **Planned only:** GPU, eBPF
- **Not yet:** 500k+ connections (needs bigger hardware), VM multi-core
  (zwasm is single-threaded per process), language bindings

## Verify

```sh
cd zig && zig build -j2
python3 smoke-test.py && python3 multi-test.py && python3 vm-test.py
bash ../bench/run.sh compare   # 50k+ ramp; needs CI-class fd limits
```
