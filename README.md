# beat-erlang

One distributed key-value/echo program, four ways, one benchmark:

| Variant | What it is |
|---|---|
| Zig single | Raw Zig, one core (`--workers 1`) |
| Zig multi | Raw Zig, all cores (`--workers auto`, default) |
| Zig VM | Same program as WASM actors on [zwasm](https://github.com/zwasm/zwasm) (`--vm`) — isolation, fuel budgets, hot-swap |
| Erlang | OTP reference implementation |

Goal: beat Erlang on availability, distribution, self-healing restarts, and
hundreds of thousands of concurrent connections. All variants speak the same
protocol (`PING`, `SET`/`GET`/`DEL`, `INCR`, `ADDSET`/`HASSET`, `CRASH`,
`QUIT`) and have supervision, WAL + snapshots, and gossip replication.
Numbers are published as measured, including where Zig loses.

## Latest results — CI ramp, 2026-12-11

Run [48827790663](https://github.com/psrockstar098/beat-erlang/actions/runs/48827790663),
commit `5774fee`. C++ harness, mixed workload, pipeline 1, 5 s per level,
connections cumulative, same parameters for all, 4 vCPU runner shared by
client and server. CPU 100% = one core. Full data: `bench/results/`.

| Target | Zig single | Zig multi | Zig VM | Erlang |
|---:|---|---|---|---|
| 50k | 44,732 ops/s, held 50k | 77,747 ops/s, held 50k | 31,454 ops/s, held 50k | held 489 only (see below) |
| 100k | 47,954 ops/s, held 100k | 79,513 ops/s, held 100k | 31,204 ops/s, held 62,044 | not reached |
| 200k | 35,977 ops/s, held 200k | 81,762 ops/s, held 200k | not reached | not reached |

| Target | Single RSS / CPU / B-per-conn | Multi RSS / CPU / B-per-conn | VM RSS / CPU / B-per-conn |
|---:|---|---|---|
| 50k | 255.8 MB / 84% / 5,234 | 47.9 MB / 147% / 860 | 52.1 MB / 94% / 468 |
| 100k | 484.3 MB / 96% / 4,981 | 80.5 MB / 156% / 778 | 70.3 MB / 95% / 620 |
| 200k | 947.7 MB / 87% / 4,936 | 93.2 MB / 161% / 440 | — |

Errors: Zig single and multi, **0 at every level**. VM: 0 at 50k; at the 100k
target it held 62,044 with 456 connect errors — **VM still does not hold
100k**. Erlang: 11 connect timeouts in the first 500-connection batch, so the
ramp aborted at 489 held; those 489 then ran at 49,543 ops/s, p99 24 ms, 0
measure errors. That is a connect-path failure in CI, not a throughput
collapse — locally Erlang accepts 3,000 connections cleanly. Cause not yet
proven; do not read 489 as Erlang's ceiling.

Plain read: raw Zig multi is fastest and leanest and holds 200k with no
errors. VM buys isolation/fairness/hot-swap and pays for it in capacity.
Latency at pipeline 1 is mostly queueing (held ÷ ops/s); throughput, errors,
CPU and bytes/conn are the signal. Runner variance is large (20–40% between
runs) — compare within one run only. History, including bad runs:
`bench/STATUS.md`.

## What's inside

| Piece | Zig | Erlang |
|---|---|---|
| Actors + supervision | Hand-built; VM variant = WASM actors | Built-in OTP |
| Multi-core | SO_REUSEPORT reactors, key-sharded store, work-stealing | Built-in schedulers |
| Storage | WAL (group commit) + snapshots + RocksDB LSM | per-shard WAL files (group commit) + snapshots + ETS |
| Replication | Gossip (SWIM-lite), CRDTs (G-Counter, OR-Set) | Gossip, CRDTs |
| mTLS | OpenSSL 3.0, tested live | OTP `ssl`, tested live |
| SIMD | `@Vector` hash, OpenSSL SHA-256 (asm) | — |
| Lock-free queues | Hand-built MPMC + SPSC | Built-in |
| io_uring | Code-complete, blocked in sandbox (EPERM); epoll is the measured path | — |
| QUIC | ngtcp2 linked, handshake blocked here; TCP fallback live | Planned |
| DPDK | `rte_eal` wired, no packet I/O here | — |
| GPU, eBPF | Planned only — not built | — |

## Build, run, test

```sh
# Zig (0.17.1)
cd zig && zig build -j2
./zig-out/bin/beat-zig --port 5555 --data-dir /tmp/beat-zig            # multi-core
./zig-out/bin/beat-zig --workers 1 --port 5555 --data-dir /tmp/beat-zig # single-core
./zig-out/bin/beat-zig --vm --port 5555 --data-dir /tmp/beat-zig        # VM actors

# Erlang (OTP 25+)
cd apps/erlang && make && make test
bash run.sh --port 5556 --data-dir /tmp/beat-erl

# Benchmark: all four, 50k/100k/200k
bash bench/run.sh compare
```

Tests: Zig unit 48/48, Erlang eunit 11/11, plus smoke suites
(`zig/smoke-test.py`, `zig/multi-test.py`, `zig/vm-test.py`) and harness
kill-test/failover. CI runs all of it on every push to main.

## Honest limits

- 500k–1M connections untested: needs a large host and several load-generator
  machines. Client+server sharing one 4 vCPU runner caps measurement first.
- VM is an interpreter on one host thread (zwasm limit), bounded actor pool
  (default 64), ~23.6 MB binary vs ~5.8 MB raw. mTLS/`--threaded` don't
  combine with `--vm` yet. Detail: `docs/vm.md`.
- GPU and eBPF are planned, not built. QUIC handshake and DPDK packet I/O are
  blocked in this environment; TCP carries the real traffic.
- Erlang still wins on process isolation at scale, preemptive fairness (raw
  Zig has none), and hot code upgrades. Zig WAL group commit is SIGKILL-safe
  with a ~2 ms power-loss window.
- Language bindings (C/C++/Go/Rust) come after the library beats Erlang.

## Layout

```
zig/           Zig library + server (STATUS.md = current state)
apps/erlang/   OTP reference
bench/         C++ harness + results/ (README.md = how to run/read)
docs/vm.md     VM variant detail
```

License: MIT.
