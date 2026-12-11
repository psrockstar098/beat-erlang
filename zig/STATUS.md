# Zig side — status

Updated 2026-12-11. Everything here was actually run; nothing claimed from
code-reading alone.

## State

- Builds with Zig 0.17.1: `cd zig && zig build -j2`
- Unit tests **49 passed, 3 skipped** (direct test binary; `zig build test` runner hangs in
  the dev VM sandbox, works in CI)
- Smoke suites pass: `smoke-test.py` (protocol, crash isolation, SIGKILL
  durability, replication, mTLS), `multi-test.py` (cross-shard),
  `vm-test.py` (VM trap/fuel/hot-swap/SIGKILL)
- CI green on main, including the four-way ramp

## Variants

| Mode | Flag | Notes |
|---|---|---|
| Single-core | `--workers 1` | One epoll reactor |
| Multi-core | `--workers N` / `auto` (default) | SO_REUSEPORT reactors, key-sharded store, direct shard-mutex execution (pass 5; SPSC rings retained idle) |
| VM actors | `--vm` | WASM actors on zwasm; see `docs/vm.md` |
| Actor-per-connection | `--threaded` | Threaded runtime; not the scale path |

## Latest CI numbers (run 48862388992, commit `a5b9e44`, pass 5)

Runner slower than the previous run for everyone — compare within run.

| Target | Single | Multi | VM |
|---:|---|---|---|
| 50k | 61,093 ops/s, 0 err, 35.9 MB | 95,947 ops/s, 0 err, 42.5 MB | 42,095 ops/s, 0 err, 45.0 MB |
| 100k | 63,352 ops/s, 0 err, 65.2 MB | 95,964 ops/s, 0 err, 77.2 MB | 46,282 ops/s, 0 err, 54.9 MB |
| 200k | 58,686 ops/s, 0 err, 79.2 MB | 93,509 ops/s, 0 err, 102.7 MB | 42,649 ops/s, 0 err, 85.7 MB |

All held, 0 errors. Single memory collapsed 960→79 MB at 200k (386 B/conn)
— pass 5 made epoll the default single path. Multi 486 B/conn, VM 369 B/conn. Full table and Erlang row: root `README.md`.

## What's real, what's not

- **Real:** epoll reactors, supervision, work-stealing, lock-free MPMC/SPSC,
  WAL group commit (SIGKILL-safe, ~2 ms power-loss window), snapshots,
  gossip, compact CRDTs, mTLS (OpenSSL), RocksDB LSM (bounded config),
  SIMD hash + SHA-256, NUMA detection (1 node here)
- **Scaffold/blocked here:** QUIC (ngtcp2 linked, no handshake — TCP
  fallback live), DPDK (`rte_eal` wired, no packet I/O), io_uring
  (code-complete, opt-in `--uring`; epoll is default + measured.
  Pass 5 fix: uring used to be the silent single-core default
  where permitted, so CI measured uring while docs said epoll)
- **Planned only:** GPU, eBPF
- **Not yet:** 500k+ connections (needs bigger hardware), VM multi-core
  (zwasm is single-threaded per process), language bindings

## Verify

```sh
cd zig && zig build -j2
python3 smoke-test.py && python3 multi-test.py && python3 vm-test.py
bash ../bench/run.sh compare   # 50k+ ramp; needs CI-class fd limits
```
