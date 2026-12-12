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

## Latest results — CI ramp, 2026-12-12

Run [48964552112](https://github.com/psrockstar098/beat-erlang/actions/runs/48964552112),
commit `fa08479` (VM multi-worker, WAL stripes, 256 shards, core bug fixes). Runner
variance is large — compare within this run only. C++ harness, mixed workload, pipeline 1, 5 s per level,
connections cumulative, same parameters for all, 4 vCPU runner shared by
client and server. CPU 100% = one core. Full data: `bench/results/`.

| Target | Zig single | Zig multi | Zig VM | Erlang |
|---:|---|---|---|---|
| 50k | 90,634 ops/s, held 50k | 147,839 ops/s, held 50k | 96,230 ops/s, held 50k | 87,678 ops/s, held 50k |
| 100k | 92,314 ops/s, held 100k | 138,704 ops/s, held 100k | 85,306 ops/s, held 100k | 87,302 ops/s, held 100k |
| 200k | 95,907 ops/s, held 200k | 135,483 ops/s, held 200k | 85,678 ops/s, held 200k | 80,373 ops/s, held 200k |

| Target | Single RSS | Multi RSS | VM RSS | Erlang RSS |
|---:|---|---|---|---|
| 50k | 58.7 MB | 64.7 MB | 86.6 MB | 979.4 MB |
| 100k | 100.4 MB | 106.6 MB | 128.8 MB | 1,572.6 MB |
| 200k | 121 MB | 156.8 MB | 153.3 MB | 1,901.7 MB |

**All four held every level, 0 errors everywhere.** Erlang now genuinely
holds 50k/100k/200k — earlier runs stuck at ~489 held were a connect-path
bug in our Erlang code (per-request hibernate, one shared WAL process,
acceptor stalls), fixed 2026-12-11; history in `bench/STATUS.md`. VM now
holds 100k and 200k too. VM now runs one reactor per worker
(multi-worker zwasm) and beats Erlang at 200k.

### Results in simple words

The six tests, same run as above:

1. **Scalability** — more connections, does it keep working? Yes, all four:
   50k, then 100k, then 200k held, 0 errors. Nobody fell.
2. **Concurrency** — many connections at the same time. All four held the
   full 200,000. (Erlang was stuck at 489 before its fix.)
3. **Load** — work done per second. At 200k: Zig multi 135,483 ops/s,
   Zig single 95,907, Zig VM 85,678, Erlang 80,373. All three Zig
   variants beat Erlang. (50k/100k in the table above.)
4. **Performance** — how fast replies come back. p99 means the slowest 1%
   of replies. At 200k: multi ~2.2 s, single ~2.4 s, VM ~3.2 s,
   Erlang ~5.9 s. Multi answers fastest under load. (At pipeline 1 most
   of this wait is queueing: held ÷ ops/s.)
5. **CPU** at 200k (100% = one core): single 96% — one core nearly
   full. Multi 159%, Erlang 231%, VM 268% spread over cores; VM does
   more ops than Erlang but uses more CPU to do it.
6. **Memory** at 200k: single 121 MB (lightest), VM 153.3 MB,
   multi 156.8 MB, Erlang 1,901.7 MB (heaviest, ~12× multi).

Verdict: Zig multi wins load, speed, and memory — ~1.7× Erlang's
throughput at 200k at ~1/12 the memory. Even single-core Zig beats
Erlang on both. VM now beats Erlang too (85,678 vs 80,373 ops/s,
was 41,352 single-worker) and buys isolation/fairness/hot-swap, at
higher CPU. Erlang holds everything, just heavy and slower. Runner variance is large (20–40% between runs) — compare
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

# Benchmark: all four, 1k/5k/10k/30k/50k/80k/100k/150k/200k/350k
bash bench/run.sh compare
```

Tests: Zig unit 49 passed, 3 skipped, Erlang eunit 11/11, plus smoke suites
(`zig/tests/integration.zig`: `./zig-out/bin/beat-test smoke|multi|vm|all`)
and harness kill-test/failover.

## Honest limits

- 500k connections: attempted on the free CI runner (kernel tuning,
  5 iterations). Best proven: 450k held during connect (zig-multi and
  zig-single), connect cliff at ~400k held / ~800k sockets both sides
  on the shared 4 vCPU/16GB box — runner ceiling, not a server error.
  No measured 500k ops number yet; that needs the load client on a
  separate machine. 1M+ needs a large host + several load generators.
- VM is an interpreter on one host thread (zwasm limit), bounded actor pool
  (default 16), ~23.6 MB binary vs ~5.8 MB raw. mTLS/`--threaded` don't
  combine with `--vm` yet. Detail: `docs/vm.md`.
- GPU and eBPF are planned, not built. QUIC handshake and DPDK packet I/O are
  blocked in this environment; TCP carries the real traffic.
- Erlang still wins on process isolation at scale, preemptive fairness (raw
  Zig has none), and hot code upgrades. Zig WAL group commit is SIGKILL-safe
  with a ~2 ms power-loss window.
- Language bindings (C/C++/Go/Rust) come after the library beats Erlang.
- Security: hard-tested both sides 2026-12-12. Before fixes Erlang
  was less safe (unauthenticated gossip + unsafe deserialization =
  remote atom exhaustion); criticals fixed both sides, now roughly
  tied — Zig slightly ahead on attack surface, Erlang on fault
  isolation. Plaintext client port has no auth (trusted network
  only; mTLS is the authenticated mode), gossip accepts only
  configured peers, VM HOTSWAP/SPAWN need `--vm-admin`. Detail:
  `docs/security.md` + `docs/security-erlang.md`.

## Layout

```
zig/           Zig library + server (STATUS.md = current state)
apps/erlang/   OTP reference
bench/         C++ harness + results/ (README.md = how to run/read)
docs/concurrency.md    how 200k concurrent connections are achieved
docs/system-design.md  spec, components, data flow, durability, limits
docs/vm.md             VM variant detail
docs/security.md       threat model, fixed criticals, accepted risks
sdk/c, sdk/go          client SDKs (docs/sdk.md = design)
```

License: MIT.
