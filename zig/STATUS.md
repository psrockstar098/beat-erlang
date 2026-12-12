# Zig side — status

Updated 2026-12-12. Everything here was actually run; nothing claimed from
code-reading alone.

## State

- Builds with Zig 0.17.1: `cd zig && zig build -j2`
- Unit tests **49 passed, 3 skipped** (direct test binary; `zig build test` runner hangs in
  the dev VM sandbox, works in CI)
- Smoke suites pass: `beat-test smoke` (protocol, crash isolation, SIGKILL
  durability, replication, mTLS), `beat-test multi` (cross-shard),
  `beat-test vm` (VM trap/fuel/hot-swap/SIGKILL)
- CI green on main, including the four-way ramp

## Variants

| Mode | Flag | Notes |
|---|---|---|
| Single-core | `--workers 1` | One epoll reactor |
| Multi-core | `--workers N` / `auto` (default) | SO_REUSEPORT reactors, key-sharded store, direct shard-mutex execution (pass 5; SPSC rings retained idle) |
| VM actors | `--vm` | WASM actors on zwasm; see `docs/vm.md` |
| Actor-per-connection | `--threaded` | Threaded runtime; not the scale path |

## Latest CI numbers (run 48964552112, commit `fa08479`, VM multi-worker + WAL stripes/shards)

Compare within run only — runner variance is large.

| Target | Single | Multi | VM |
|---:|---|---|---|
| 50k | 90,634 ops/s, 0 err, 58.7 MB | 147,839 ops/s, 0 err, 64.7 MB | 96,230 ops/s, 0 err, 86.6 MB |
| 100k | 92,314 ops/s, 0 err, 100.4 MB | 138,704 ops/s, 0 err, 106.6 MB | 85,306 ops/s, 0 err, 128.8 MB |
| 200k | 95,907 ops/s, 0 err, 121 MB | 135,483 ops/s, 0 err, 156.8 MB | 85,678 ops/s, 0 err, 153.3 MB |

All held, 0 errors. VM multi-worker now beats Erlang at 200k
(85,678 vs 80,373 ops/s). Full table and Erlang row: root `README.md`.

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
./zig-out/bin/beat-test all
bash ../bench/run.sh compare   # 50k+ ramp; needs CI-class fd limits
```
