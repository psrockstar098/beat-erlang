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

Run [48983438623](https://github.com/psrockstar098/beat-erlang/actions/runs/48983438623),
bench `20261212-141230` (pass 2: SSO inline keys, store memory −40%,
VM fuel −15%, parallel connect issuing). Runner variance is large —
compare within this run only. C++ harness, mixed workload, pipeline 1,
5 s per level, connections cumulative, same parameters for all, 4 vCPU
runner shared by client and server. CPU 100% = one core.

| Target | Zig single | Zig multi | Zig VM | Erlang |
|---:|---|---|---|---|
| 1k | 57,866 ops/s | 137,169 ops/s | 96,522 ops/s | 50,229 ops/s |
| 5k | 39,007 | 104,479 | 73,149 | 44,458 |
| 10k | 44,329 | 85,218 | 59,398 | 43,800 |
| 30k | 45,941 | 75,136 | 44,715 | 45,888 |
| 50k | 62,694 | 105,331 | 58,359 | 64,740 |
| 80k | 64,851 | 105,694 | 62,106 | 64,479 |
| 100k | 65,746 | 107,299 | 65,695 | 67,922 |
| 150k | 64,535 | 106,995 | 58,753 | 60,747 |
| 200k | 60,139 | 109,870 | 54,873 | 57,257 |
| 350k | 57,799 | 106,394 | 48,875 | 39,363 |

**All four held every level 1k→350k, 0 errors everywhere.**
**500k held and measured** (separate run segment): multi 96,877 ops/s,
VM 46,842 ops/s, 0 errors; single/Erlang 500k skipped on time budget.

| Target | Single RSS | Multi RSS | VM RSS | Erlang RSS |
|---:|---|---|---|---|
| 50k | 44.4 MB | 64.5 MB | 58.6 MB | 1,076.2 MB |
| 100k | 69.5 MB | 103.4 MB | 82.7 MB | 1,732.7 MB |
| 200k | 115.4 MB | 135.1 MB | 130.9 MB | 2,454.4 MB |
| 350k | 121.9 MB | 166.0 MB | 137.2 MB | 3,323.0 MB |

### Results in simple words

The six tests, same run as above:

1. **Scalability** — more connections, does it keep working? Yes, all
   four held 1k→350k, 0 errors. Multi speed stayed flat ~106k ops/s
   from 50k to 350k.
2. **Concurrency** — many connections at the same time. All four held
   the full 350,000; multi and VM also held 500,000.
3. **Load** — work done per second. At 350k: multi 106,394 ops/s,
   single 57,799, VM 48,875, Erlang 39,363.
4. **Performance** — p99 (slowest 1% of replies) at 350k: multi
   ~3.2 s, VM ~5.0 s, single ~5.2 s, Erlang ~5.8 s. (Pipeline 1:
   most of this wait is queueing, held ÷ ops/s.)
5. **CPU** at 350k (100% = one core): single 91%, multi 168%,
   Erlang 209%, VM 229%.
6. **Memory** at 350k: single 121.9 MB, VM 137.2 MB, multi
   166.0 MB, Erlang 3,323.0 MB (~20× multi).

Verdict: multi ~2.7× Erlang's throughput at 350k at ~1/20 the
memory; all three Zig variants beat Erlang at 350k. Pass-2 targets,
honest: memory hit (store −40%), VM CPU/op ~−15%, speed 1–2×
missed — 2 syscalls/op floor at pipeline 1; next lever multi-reactor
io_uring. Runner variance 20–40% between runs — compare within one
run only. History, including bad runs: `bench/STATUS.md`.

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

- 500k held and measured for multi (96,877 ops/s) and VM (46,842),
  0 errors, on the shared 4 vCPU runner; single/Erlang 500k skipped
  on time budget. 1M+ needs a large host + several load generators.
- VM is a zwasm interpreter, one reactor per worker, bounded actor
  pool; mTLS doesn't combine with `--vm` yet. Detail: `docs/vm.md`.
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
