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

Run [48908593365](https://github.com/psrockstar098/beat-erlang/actions/runs/48908593365),
commit `1b06139` (pass-6 optimization + security fixes). Runner
variance is large — compare within this run only. C++ harness, mixed workload, pipeline 1, 5 s per level,
connections cumulative, same parameters for all, 4 vCPU runner shared by
client and server. CPU 100% = one core. Full data: `bench/results/`.

| Target | Zig single | Zig multi | Zig VM | Erlang |
|---:|---|---|---|---|
| 50k | 92,960 ops/s, held 50k | 137,460 ops/s, held 50k | 41,716 ops/s, held 50k | 84,466 ops/s, held 50k |
| 100k | 94,624 ops/s, held 100k | 135,292 ops/s, held 100k | 47,916 ops/s, held 100k | 81,654 ops/s, held 100k |
| 200k | 94,983 ops/s, held 200k | 134,207 ops/s, held 200k | 41,352 ops/s, held 200k | 75,672 ops/s, held 200k |

| Target | Single RSS / CPU / B-per-conn | Multi RSS / CPU / B-per-conn | VM RSS / CPU / B-per-conn | Erlang RSS / CPU / B-per-conn |
|---:|---|---|---|---|
| 50k | 44.3 MB / 79% / 734 | 43.8 MB / 147% / 782 | 45.3 MB / 88% / 619 | 932.0 MB / 215% / 17,555 |
| 100k | 74.3 MB / 88% / 719 | 78.9 MB / 149% / 758 | 55.3 MB / 99% / 381 | 1,568.6 MB / 234% / 15,485 |
| 200k | 111.9 MB / 99% / 474 | 137.6 MB / 157% / 687 | 82.6 MB / 96% / 338 | 1,892.4 MB / 234% / 8,902 |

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
3. **Load** — work done per second. At 200k: Zig multi 134,207 ops/s,
   Zig single 94,983, Erlang 75,672, Zig VM 41,352. (50k/100k in the
   table above — multi leads at every level.)
4. **Performance** — how fast replies come back. p99 means the slowest 1%
   of replies. At 200k: multi ~1.7 s, single ~2.4 s, VM ~4.7 s,
   Erlang ~5.5 s. Multi answers fastest under load. (At pipeline 1 most
   of this wait is queueing: held ÷ ops/s.)
5. **CPU** at 200k (100% = one core): single 99% and VM 96% — one core
   nearly full. Multi 157% spread over cores, Erlang 234% — most CPU,
   fewer ops.
6. **Memory** at 200k: VM 82.6 MB (lightest), single 111.9 MB,
   multi 137.6 MB, Erlang 1,892.4 MB (heaviest, ~14× multi).

Verdict: Zig multi wins load, speed, and memory — ~1.8× Erlang's
throughput at 200k at ~1/14 the memory. Even single-core Zig beats Erlang
on both. VM is slowest but leanest per connection (338 B) and buys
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
