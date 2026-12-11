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
| Multi-core | `--workers N` / `auto` (default) | SO_REUSEPORT reactors, key-sharded store, direct shard-mutex execution (pass 5; SPSC rings retained idle) |
| VM actors | `--vm` | WASM actors on zwasm; see `docs/vm.md` |
| Actor-per-connection | `--threaded` | Threaded runtime; not the scale path |

## Latest CI numbers (run 48838924699, commit `879f372`)

| Target | Single | Multi | VM |
|---:|---|---|---|
| 50k | 86,912 ops/s, 0 err, 264.1 MB | 141,403 ops/s, 0 err, 48.3 MB | 46,538 ops/s, 0 err, 61.9 MB |
| 100k | 80,685 ops/s, 0 err, 514.8 MB | 136,779 ops/s, 0 err, 83.9 MB | 53,973 ops/s, 0 err, 91.1 MB |
| 200k | 76,659 ops/s, 0 err, 960.3 MB | 137,845 ops/s, 0 err, 143.3 MB | 45,176 ops/s, 0 err, 106.7 MB |

All held, 0 errors. Multi: 717 bytes/conn at 200k. VM now holds 100k and
200k (403 B/conn). Full table and Erlang row: root `README.md`.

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
