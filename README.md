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

Run [48838924699](https://github.com/psrockstar098/beat-erlang/actions/runs/48838924699),
commit `879f372`. C++ harness, mixed workload, pipeline 1, 5 s per level,
connections cumulative, same parameters for all, 4 vCPU runner shared by
client and server. CPU 100% = one core. Full data: `bench/results/`.

| Target | Zig single | Zig multi | Zig VM | Erlang |
|---:|---|---|---|---|
| 50k | 86,912 ops/s, held 50k | 141,403 ops/s, held 50k | 46,538 ops/s, held 50k | 75,379 ops/s, held 50k |
| 100k | 80,685 ops/s, held 100k | 136,779 ops/s, held 100k | 53,973 ops/s, held 100k | 66,202 ops/s, held 100k |
| 200k | 76,659 ops/s, held 200k | 137,845 ops/s, held 200k | 45,176 ops/s, held 200k | 63,091 ops/s, held 200k |

| Target | Single RSS / CPU / B-per-conn | Multi RSS / CPU / B-per-conn | VM RSS / CPU / B-per-conn | Erlang RSS / CPU / B-per-conn |
|---:|---|---|---|---|
| 50k | 264.1 MB / 78% / 5,329 | 48.3 MB / 140% / 877 | 61.9 MB / 79% / 673 | 857.7 MB / 171% / 16,641 |
| 100k | 514.8 MB / 84% / 5,331 | 83.9 MB / 148% / 812 | 91.1 MB / 96% / 563 | 1,006.3 MB / 173% / 9,874 |
| 200k | 960.3 MB / 95% / 5,001 | 143.3 MB / 171% / 717 | 106.7 MB / 95% / 403 | 1,666.4 MB / 189% / 8,388 |

**All four held every level, 0 errors everywhere.** Erlang now genuinely
holds 50k/100k/200k — earlier runs stuck at ~489 held were a connect-path
bug in our Erlang code (per-request hibernate, one shared WAL process,
acceptor stalls), fixed 2026-12-11; history in `bench/STATUS.md`. VM now
holds 100k and 200k too (accept-starvation fix).

### Results in simple words

The six tests, same run as above:

1. **Scalability** — more connections, does it keep working? Yes, all four:
   50k, then 100k, then 200k held, 0 errors. Nobody fell.
2. **Concurrency** — many connections at the same time. All four held the
   full 200,000. (Erlang was stuck at 489 before its fix.)
3. **Load** — work done per second. At 200k: Zig multi 137,845 ops/s,
   Zig single 76,659, Erlang 63,091, Zig VM 45,176. (50k/100k in the
   table above — multi leads at every level.)
4. **Performance** — how fast replies come back. p99 means the slowest 1%
   of replies. At 200k: multi ~1.8 s, single ~2.6 s, VM ~4.1 s,
   Erlang ~5.7 s. Multi answers fastest under load. (At pipeline 1 most
   of this wait is queueing: held ÷ ops/s.)
5. **CPU** at 200k (100% = one core): single 95% and VM 95% — one core
   nearly full. Multi 171% spread over cores, Erlang 189% — most CPU,
   fewer ops.
6. **Memory** at 200k: VM 106.7 MB (lightest), multi 143.3 MB,
   single 960.3 MB, Erlang 1,666.4 MB (heaviest, ~12× multi).

Verdict: Zig multi wins load, speed, and memory — ~2.2× Erlang's
throughput at 200k at ~1/12 the memory. Even single-core Zig beats Erlang
on both. VM is slowest but leanest per connection (403 B) and buys
isolation/fairness/hot-swap. Erlang holds everything now, just heavy
and slower. Runner variance is large (20–40% between runs) — compare
within one run only. History, including bad runs: `bench/STATUS.md`.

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
| io_uring | Code-complete, opt-in `--uring` only; epoll is the default and measured path (pass 5: uring was silently measured before) | — |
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

- 500k connections: attempt wired into CI (kernel tuning + separate
  500k ramps after the 200k compare), no held number claimed until a run
  artifact proves it. 1M+ needs a large host and several load-generator
  machines. Client+server sharing one 4 vCPU runner caps measurement first.
- VM is an interpreter on one host thread (zwasm limit), bounded actor pool
  (default 16), ~23.6 MB binary vs ~5.8 MB raw. mTLS/`--threaded` don't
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
