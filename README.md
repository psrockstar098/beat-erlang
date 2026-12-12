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

Run [48862388992](https://github.com/psrockstar098/beat-erlang/actions/runs/48862388992),
commit `a5b9e44` (pass-5 optimization). This runner was slower than the
previous one for everyone — compare within this run only. C++ harness, mixed workload, pipeline 1, 5 s per level,
connections cumulative, same parameters for all, 4 vCPU runner shared by
client and server. CPU 100% = one core. Full data: `bench/results/`.

| Target | Zig single | Zig multi | Zig VM | Erlang |
|---:|---|---|---|---|
| 50k | 61,093 ops/s, held 50k | 95,947 ops/s, held 50k | 42,095 ops/s, held 50k | 69,484 ops/s, held 50k |
| 100k | 63,352 ops/s, held 100k | 95,964 ops/s, held 100k | 46,282 ops/s, held 100k | 69,459 ops/s, held 100k |
| 200k | 58,686 ops/s, held 200k | 93,509 ops/s, held 200k | 42,649 ops/s, held 200k | 45,393 ops/s, held 200k |

| Target | Single RSS / CPU / B-per-conn | Multi RSS / CPU / B-per-conn | VM RSS / CPU / B-per-conn | Erlang RSS / CPU / B-per-conn |
|---:|---|---|---|---|
| 50k | 35.9 MB / 81% / 635 | 42.5 MB / 147% / 751 | 45.0 MB / 88% / 621 | 829.7 MB / 201% / 15,395 |
| 100k | 65.2 MB / 93% / 549 | 77.2 MB / 150% / 742 | 54.9 MB / 98% / 381 | 1,482.8 MB / 217% / 14,550 |
| 200k | 79.2 MB / 95% / 386 | 102.7 MB / 156% / 486 | 85.7 MB / 97% / 369 | 1,782.3 MB / 218% / 7,760 |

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
3. **Load** — work done per second. At 200k: Zig multi 93,509 ops/s,
   Zig single 58,686, Erlang 45,393, Zig VM 42,649. (50k/100k in the
   table above — multi leads at every level.)
4. **Performance** — how fast replies come back. p99 means the slowest 1%
   of replies. At 200k: multi ~2.1 s, single ~3.2 s, VM ~4.4 s,
   Erlang ~5.9 s. Multi answers fastest under load. (At pipeline 1 most
   of this wait is queueing: held ÷ ops/s.)
5. **CPU** at 200k (100% = one core): single 95% and VM 97% — one core
   nearly full. Multi 156% spread over cores, Erlang 218% — most CPU,
   fewer ops.
6. **Memory** at 200k: single 79.2 MB (lightest — was 960 MB before pass 5 made epoll
   the default single path), VM 85.7 MB, multi 102.7 MB,
   Erlang 1,782.3 MB (heaviest, ~17× multi).

Verdict: Zig multi wins load, speed, and memory — ~2.1× Erlang's
throughput at 200k at ~1/17 the memory. Even single-core Zig beats Erlang
on both. VM is slowest but lean per connection (369 B) and buys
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
- Security: the plaintext client port has no auth (trusted network
  only; mTLS is the authenticated mode), gossip accepts only
  configured peers, VM HOTSWAP/SPAWN need `--vm-admin`. Threat
  model, fixed criticals, and accepted risks: `docs/security.md`.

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
