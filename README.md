<div align="center">

<img src="assets/brand/beat-logo-4k-white.png" alt="BEAT logo" width="720">

# Beat

### Erlang-class actors, distribution, and self-healing — in Zig, at 1/20 the memory.

Beat is a distributed actor/state library in Zig, built to beat Erlang
on availability, distribution, self-healing restarts, and hundreds of
thousands of concurrent connections. Measured, not claimed:
**500,000 connections held, 96,877 ops/s, 0 errors** — and at 350k,
~2.7× Erlang's throughput at ~1/20 its memory, same run, same machine.

[![CI](https://github.com/psrockstar098/beat-erlang/actions/workflows/bench.yml/badge.svg)](https://github.com/psrockstar098/beat-erlang/actions/workflows/bench.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![Zig](https://img.shields.io/badge/zig-0.17.1-orange.svg)](https://ziglang.org)
[![Stars](https://img.shields.io/github/stars/psrockstar098/beat-erlang?style=social)](https://github.com/psrockstar098/beat-erlang/stargazers)

<img src="assets/brand/beat-mascot-4k-transparent.png" alt="BEAT mascot" width="180">

</div>

One distributed key-value/echo program, four ways, one benchmark —
same protocol ([docs/protocol.md](docs/protocol.md): `SET`/`GET`/`DEL`,
`INCRBY`/`DECR`, `ADDSET`/`DELSET`/`CARD`/`MEMBERS`, `EXPIRE`/`TTL`,
`HSET`/`HGET`/`HDEL`/`HGETALL`/`HLEN`/`HINCRBY`, cross-node
pub/sub with `PSUBSCRIBE`/`CHANNELS`, 4096-byte v1 values and
binary-safe 1 MiB values over `HELLO 2` framing), same durability,
numbers published as measured,
including where Zig loses:

| Variant | What it is |
|---|---|
| Zig single | Raw Zig, one core (`--workers 1`) |
| Zig multi | Raw Zig, all cores (`--workers auto`, default) |
| Zig VM | Same program as WASM actors on [zwasm](https://github.com/zwasm/zwasm) (`--vm`) — isolation, fuel budgets, hot-swap |
| Erlang | OTP reference implementation |

## Features

- [x] **Actors + supervision** — self-healing restarts; VM variant adds WASM isolation, fuel budgets, hot-swap. [docs/vm.md](docs/vm.md)
- [x] **500k connections** — SO_REUSEPORT reactors, key-sharded store, work-stealing. [docs/concurrency.md](docs/concurrency.md)
- [x] **Durable state** — WAL group commit + snapshots + RocksDB LSM; SIGKILL-safe, ~2 ms power-loss window. [docs/system-design.md](docs/system-design.md)
- [x] **Distributed** — SWIM-lite gossip replication, CRDTs (PN-Counter, OR-Set).
- [x] **mTLS** — OpenSSL 3.0, tested live; client SDKs in JS/TS and Python (`sdk/`), with pooling, reconnect, batching. [docs/sdk.md](docs/sdk.md)
- [x] **SIMD + lock-free** — `@Vector` hash, OpenSSL SHA-256 (asm), hand-built MPMC/SPSC queues.
- [x] **io_uring** — multi-reactor opt-in `--uring` (one ring/worker, SO_REUSEPORT, batched WAL barrier + one submit per CQE batch); CI-benched 2026-12-12 (below); epoll multi stays default: same speed, ~11× less memory.

## Quick Start

```sh
# Zig 0.17.1
cd zig && zig build -j2
./zig-out/bin/beat-zig --port 5555 --data-dir /tmp/beat-zig             # multi-core
./zig-out/bin/beat-zig --workers 1 --port 5555 --data-dir /tmp/beat-zig # single-core
./zig-out/bin/beat-zig --vm --port 5555 --data-dir /tmp/beat-zig        # VM actors
```

```sh
# Erlang reference (OTP 25+)
cd apps/erlang && make && make test
bash run.sh --port 5556 --data-dir /tmp/beat-erl

# Benchmark all four: 1k/5k/10k/30k/50k/80k/100k/150k/200k/350k
bash bench/run.sh compare
```

Tests: Zig unit 49 passed, 3 skipped; Erlang eunit 11/11; smoke suites
`./zig-out/bin/beat-test smoke|multi|vm|all`, plus harness
kill-test/failover.

## Client SDKs

Two SDKs under `sdk/`, same API shape, each with its own README,
example, tests and bench results. Both include a BEAT Protocol
v2.2.1 client (HELLO, BATCH/QUIET, PUSH, extension TLVs, structured
errors):

| SDK | Path |
|---|---|
| JS/TS | [`sdk/js`](sdk/js) |
| Python | [`sdk/python`](sdk/python) |

SDKs ship in waves: **JS/TS + Python now**; next PHP + Java, then
Go + Ruby, then C# + Erlang/Elixir. The other SDKs were removed
from the tree on 2026-12-13 and archived (code intact in git
history); they return in that sequence. Design and shared
semantics: [docs/sdk.md](docs/sdk.md).

SDK speed, 2026-12-13 optimize pass (interleaved median-of-5, 0 errors;
full method/tables: `sdk/js/bench/RESULTS-audit2-2026-12-14.md`,
`sdk/python/bench/RESULTS-audit2-2026-12-14.md`). Two raw baselines, never mixed:
per-op raw (one round trip per op) and competent same-shape raw
(optimally batched, bare values — less work than typed SDK results).

- **Python** (real server, loopback): vs per-op raw, 10/10 app shapes
  ≥5× — write pipeline 27.80×, mixed 18.68×, pipeline-100 17.68×,
  gather-256 17.31×, batch-100 16.03×, get_many 14.94×, pool 11.63×,
  pubsub 9.26×; sequential parity (round-trip bound). Vs competent
  same-shape raw: 0.66–1.27× by shape — parity class, typed results
  included. RSS 24–33 MiB. Tests 58 pass, 1 skipped.
- **JS/TS** (mock v2 server, client overhead): Node vs per-op raw —
  pipeline-1000 398,246 ops/s (6.51×), concurrent-1024 230,413
  (5.21×), batch-100 231,500 (5.09×), pool 193,035 (4.86×);
  sequential parity. Vs competent same-shape raw: 0.86–1.03× outside
  pool (1.79×) — parity. Tests Node 60/60, Bun v2 34/34.

Honest: 10×/15× vs an optimally batched same-shape raw client is not
proven and is not claimed; the huge multiples are vs per-op raw,
which is how naive clients actually call it.

## Benchmarks — CI ramp, 2026-12-12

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
missed — 2 syscalls/op floor at pipeline 1. Runner variance 20–40%
between runs — compare within one run only. History, including bad
runs: `bench/STATUS.md`.

**io_uring measured** (CI run 49020856843, 2026-12-12, same-run
compare, serving-path evidence in artifact: multi-reactor active,
4 workers): all five held 1k→350k, 0 errors. At 350k: uring
117,329 ops/s vs epoll multi 114,215 (+2.7%), single 62,736,
VM 62,493, Erlang 47,460. At 500k: uring 106,380 vs multi 110,830
(−4%), VM 67,480, single 59,576, Erlang timed out. Honest cost:
uring RSS 1,967.5 MB at 350k vs multi 180.2 MB (~11×, ~5.9 KB/conn
buffers), CPU 182% vs 159%. No speed jump yet — epoll multi stays
default; next lever is shrinking uring per-connection buffers /
registered buffers, not more rings.

## Architecture

| Piece | Zig | Erlang |
|---|---|---|
| Actors + supervision | Hand-built; VM variant = WASM actors | Built-in OTP |
| Multi-core | SO_REUSEPORT reactors, key-sharded store, work-stealing | Built-in schedulers |
| Storage | WAL (group commit) + snapshots + RocksDB LSM | per-shard WAL files (group commit) + snapshots + ETS |
| Replication | Gossip (SWIM-lite), CRDTs (PN-Counter, OR-Set) | Gossip, CRDTs |
| mTLS | OpenSSL 3.0, tested live | OTP `ssl`, tested live |
| SIMD | `@Vector` hash, OpenSSL SHA-256 (asm) | — |
| Lock-free queues | Hand-built MPMC + SPSC | Built-in |
| io_uring | Multi-reactor, opt-in `--uring`; CI-benched: epoll-multi speed at ~11× memory, epoll stays default | — |
| QUIC | ngtcp2 linked, handshake blocked here; TCP fallback live | Planned |
| DPDK | `rte_eal` wired, no packet I/O here | — |
| GPU, eBPF | Planned only — not built | — |

## Honest limits

- 500k held and measured for multi (96,877 ops/s) and VM (46,842),
  0 errors, on the shared 4 vCPU runner; single/Erlang 500k skipped
  on time budget. 1M+ needs a large host + several load generators.
- VM is a zwasm interpreter, one reactor per worker, bounded actor
  pool; mTLS doesn't combine with `--vm` yet. Detail: `docs/vm.md`.
- GPU and eBPF are planned, not built. QUIC handshake and DPDK packet
  I/O are blocked in this environment; TCP carries the real traffic.
- Erlang still wins on process isolation at scale, preemptive
  fairness (raw Zig has none), and hot code upgrades.
- Language bindings (C/C++/Rust) come after the library beats
  Erlang. Client SDKs are JS/TS + Python only for now (return
  sequence in Client SDKs above); Zig is server/library only —
  no Zig or C client SDK.
- Security: hard-tested both sides 2026-12-12. Before fixes Erlang
  was less safe (unauthenticated gossip + unsafe deserialization =
  remote atom exhaustion); criticals fixed both sides, now roughly
  tied — Zig slightly ahead on attack surface, Erlang on fault
  isolation. Plaintext client port has no auth (trusted network
  only; mTLS is the authenticated mode), gossip accepts only
  configured peers, VM HOTSWAP/SPAWN need `--vm-admin`.

## Documentation

- [docs/concurrency.md](docs/concurrency.md) — how 350k concurrent connections are achieved
- [docs/system-design.md](docs/system-design.md) — spec, components, data flow, durability, limits
- [docs/vm.md](docs/vm.md) — VM variant detail
- [docs/sdk.md](docs/sdk.md) — client SDK design
- [docs/security.md](docs/security.md) + [docs/security-erlang.md](docs/security-erlang.md) — threat model, fixed criticals, accepted risks
- [bench/STATUS.md](bench/STATUS.md) — full run history, bad runs included
- [zig/STATUS.md](zig/STATUS.md) — current Zig state

## Layout

```
zig/           Zig library + server (STATUS.md = current state)
apps/erlang/   OTP reference
bench/         C++ harness + results/ (README.md = how to run/read)
docs/          concurrency, system-design, vm, sdk, security
sdk/           client SDKs (js, python)
```

## Community & Support

- [GitHub Issues](https://github.com/psrockstar098/beat-erlang/issues) — Best for: bugs and benchmark questions.
- [GitHub Discussions](https://github.com/psrockstar098/beat-erlang/discussions) — Best for: design ideas and use cases.

## Contributing

Contributions welcome. Benchmark claims need a run link and machine
spec — compare within one run only.

## Security

Found a vulnerability? Do **not** open a public issue — contact the
maintainer privately via GitHub.

## License

[MIT](LICENSE) © 2026 Dominic Rockson

## Brand

Logo, mascot, icon, and motion assets live in [`assets/brand/`](assets/brand/) — 4K transparent/white PNGs, 2K icon, and the logo/mascot motion MP4/GIF.
