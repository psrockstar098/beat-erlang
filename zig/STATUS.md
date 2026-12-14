# Zig side — status

Updated 2026-12-14 (ultra-server local pass; see
`bench/results/ultra-server-20261214.md`). Everything here was actually run; nothing claimed from
code-reading alone.

## State

- Builds with Zig 0.17.1: `cd zig && zig build -j2`
- Unit tests **98 passed, 3 skipped** (`zig build test --summary all`, 2026-12-14;
  zero-alloc SET overwrite, pub/sub prefix index + O(n) publish —
  frame-bench allocs/op 0.333 -> 0.000, psub publish ~11x at 1000 patterns)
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

## Latest CI numbers (run 48983438623, bench `20261212-141230`, pass 2: SSO inline keys, store memory −40%, VM fuel −15%)

Compare within run only — runner variance is large.

| Target | Single | Multi | VM |
|---:|---|---|---|
| 50k | 62,694 ops/s, 0 err, 44.4 MB | 105,331 ops/s, 0 err, 64.5 MB | 58,359 ops/s, 0 err, 58.6 MB |
| 100k | 65,746 ops/s, 0 err, 69.5 MB | 107,299 ops/s, 0 err, 103.4 MB | 65,695 ops/s, 0 err, 82.7 MB |
| 200k | 60,139 ops/s, 0 err, 115.4 MB | 109,870 ops/s, 0 err, 135.1 MB | 54,873 ops/s, 0 err, 130.9 MB |
| 350k | 57,799 ops/s, 0 err, 121.9 MB | 106,394 ops/s, 0 err, 166.0 MB | 48,875 ops/s, 0 err, 137.2 MB |

All four held 1k→350k, 0 errors; 500k held measured multi 96,877 /
VM 46,842 ops/s. All three Zig beat Erlang at 350k (39,363 ops/s).
Pass-2 targets: memory hit, VM CPU/op ~−15%, speed 1–2× missed
(syscall floor, pipeline 1; next io_uring). Full table: root `README.md`.

## What's real, what's not

- **Real:** epoll reactors, supervision, work-stealing, lock-free MPMC/SPSC,
  WAL group commit (SIGKILL-safe, ~2 ms power-loss window), snapshots,
  gossip, compact CRDTs, mTLS (OpenSSL), RocksDB LSM (bounded config),
  SIMD hash + SHA-256, NUMA detection (1 node here)
- **Scaffold/blocked here:** QUIC (ngtcp2 linked, no handshake — TCP
  fallback live), DPDK (`rte_eal` wired, no packet I/O), io_uring
  (multi-reactor since 2026-12-12: one ring/worker SO_REUSEPORT,
  one WAL barrier + one submit_and_wait per CQE batch; opt-in
  `--uring`, CI-benched 2026-12-12 (run 49020856843): 117,329 ops/s @350k, 1,967.5 MB RSS; epoll default.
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
