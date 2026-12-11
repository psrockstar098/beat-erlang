# beat-erlang

Same distributed KV/echo program in three variants — raw Zig, VM Zig (WASM actors on zwasm), and an
Erlang/OTP reference — benchmarked by one harness on the same machine. The task: beat Erlang on high
availability, distribution, self-healing restarts, and hundreds of thousands of concurrent
connections. Numbers are published as measured, including the runs Zig lost. Wire protocol: `PING`,
`SET`/`GET`/`DEL`, `INCR`, `ADDSET`/`HASSET`, `CRASH`, `QUIT`; supervision, WAL + snapshots, gossip
replication on both sides.

## Results — CI connection ramp (2026-12-11)

Run [48803340380](https://github.com/psrockstar098/beat-erlang/actions/runs/48803340380) (commit
`c9705b6`): C++ harness, mixed, pipeline 1, 5 s/level, cumulative, identical parameters, sequential,
4 vCPU runner. Client binds 127/8 loopback aliases and raises the fd hard limit. Four entries: raw
Zig `--workers 1`, raw Zig `--workers auto`, VM Zig `--vm`, Erlang. Held = established at measure
start. CPU%: 100% = one core.

| Target | Zig single ops/s (p99) | Zig multi ops/s (p99) | Zig VM ops/s (p99) | Erlang ops/s (p99) |
|---:|---|---|---|---|
| 50000 | 50773.9 (1051 ms) | 90614.0 (686 ms) | 42265.1 (1160 ms) | 7289.6 (2631 ms) |
| 100000 | 57621.8 (1950 ms) | 94384.5 (1308 ms) | 49456.1 (1433 ms), held 61956 | 632.1 (50 ms), held 5359 |
| 200000 | 46295.6 (3810 ms) | 96935.5 (2207 ms) | not reached | not reached |

| Target | ZS RSS/CPU/B-conn | ZM RSS/CPU/B-conn | ZVM RSS/CPU/B-conn | Erlang RSS/CPU/B-conn |
|---:|---|---|---|---|
| 50000 | 294.8 MB / 72.4% / 6050 | 102.0 MB / 147.9% / 2005 | 115.5 MB / 77.9% / 1527 | 1438.8 MB / 125.3% / 28918 |
| 100000 | 550.7 MB / 92.9% / 5708 | 186.4 MB / 156.6% / 1887 | 145.8 MB / 85.8% / 1745 | 3327.9 MB / 182.1% / 50756 |
| 200000 | 1051.5 MB / 89.0% / 5480 | 230.4 MB / 164.0% / 1156 | — | — |

Errors: raw single/multi 0 at every level. VM 0 at 50k; at the 100k target, 44 connect timeouts, 0
measure errors, limiting factor ambiguous — it did not hold 100k. Erlang: 49088 measure errors at
50k; 53 connect + 5359 measure at 100k, server-limited. Honest read: client+server share 4 vCPUs
(client CPU up to 256%); pipeline-1 latency is queueing arithmetic (held ÷ ops/s), so
throughput/errors/CPU/B-conn are the signal. Raw multi is fastest and leanest at scale. VM
(interpreter, single host thread, 128-actor pool) held 50k clean at 5.8× Erlang's ops/s and 1/12 its
RSS, then failed 100k — isolation/fuel/hot-swap cost real capacity today. Runner variance is large
(previous run: Zig single 85k @50k, multi 128k) — compare within a run. History/bad runs:
`bench/STATUS.md`.

## Capability matrix

Hand-built = written here; C-lib = proven C/asm library via `@cImport`; built-in = BEAM/OTP; planned
= not implemented.

| Item | Zig library | Erlang reference |
|---|---|---|
| Zig | Implemented (0.17.1) | — (OTP 25 reference) |
| SIMD CPU | Implemented: `@Vector` hash + OpenSSL SHA-256 (asm-backed) | n/a |
| GPU | Planned (no GPU/CUDA here) | n/a |
| DPDK | C-lib scaffold: DPDK 24 `rte_eal_init` called live, no packet I/O here | n/a |
| eBPF | Planned (needs CAP_BPF + XDP NIC) | n/a |
| CRDT | Implemented, hand-built (G-Counter + OR-Set) | Implemented |
| NUMA-aware allocators | Implemented, hand-built (1 node here) | n/a |
| mTLS | Implemented, C-lib OpenSSL 3.0, tested live | Implemented, OTP `ssl`, tested live |
| LSM-tree storage | Implemented, C-lib RocksDB 8.9.1, tested live | n/a (ETS + WAL + snapshots) |
| Gossip protocol | Implemented, hand-built SWIM-lite (TCP fallback here) | Implemented SWIM-lite |
| Work-stealing scheduler | Implemented, hand-built | Built-in (BEAM scheduler) |
| Actor runtime | Implemented, hand-built | Built-in (`gen_server`) |
| Lock-free data structures | Implemented, hand-built (MPMC queue, SPSC ring) | Built-in |
| io_uring | Hand-built, blocked here (EPERM); epoll is the measured path | n/a |
| WAL | Implemented, hand-built group commit (fdatasync ≤ every 2 ms) | Implemented (`disk_log`, sync per mutation) |
| Snapshots | Implemented, hand-built (SHA-256 digest, atomic rename) | Implemented (every 60 s + on demand) |
| Actor model | Implemented (serving path = connection state machines; `--threaded` = actor-per-connection) | Built-in |
| Multi-core | Implemented: `--workers 1` single-core, `--workers N` SO_REUSEPORT reactors + key-sharded store, `auto` (default) = CPU count | Built-in (BEAM schedulers) |
| VM actors | Implemented: `--vm` WASM actors on zwasm (interpreter, fuel budgets, hot-swap; single host thread, 128-actor pool; `docs/vm.md`) | Built-in (BEAM processes) |
| Supervision trees | Implemented, hand-built | Built-in (OTP) |
| QUIC | C-lib scaffold ngtcp2 0.12.1, handshake blocked here, TCP fallback | Planned |

## Build and run

```sh
# Zig (needs Zig 0.17.1)
cd zig && zig build -j2
./zig-out/bin/beat-zig --port 5555 --data-dir /tmp/beat-zig
# flags: --peers --node --tls-cert/--tls-key/--tls-ca --quic
#        --no-uring --epoll --threaded --snapshot-secs
#        --workers <n|auto>  (1 = single-core, auto = CPU count)
#        --vm [--vm-actors N] [--vm-fuel N]  (zwasm actors)

# Erlang (needs Erlang/OTP 25+)
cd apps/erlang && make && make test
bash run.sh --port 5556 --data-dir /tmp/beat-erl

# Benchmarks (C++ harness; headline ramp starts at 50k connections)
bash bench/run.sh compare   # zig-single, zig-multi, zig-vm, Erlang: 50k/100k/200k
bash bench/run.sh run --impl zig --kill-test --port 5555 --data-dir /tmp/bench-zig
bash bench/run.sh run --impl erlang --failover --port 5556 --data-dir /tmp/bench-erl
```

Tests: Zig 33 passed / 3 skipped unit (LSM/QUIC/DPDK libs absent here; CI has the full set), Erlang
11/11 eunit. Smoke suite runs raw single/multi (`BEAT_WORKERS=1` / `=4 zig/smoke-test.py`),
`zig/multi-test.py` covers cross-shard behaviour, and `zig/vm-test.py` covers VM trap/fuel/hot-
swap/SIGKILL. Harness kill-test/failover also run with `--vm` (verified locally: recovery 446.6 ms
data survived; failover 62.5 ms). CI compare runs zig-single, zig-multi, zig-vm and Erlang.

## Honest limits

- Raw Zig's ceiling is above 200,000 and unmeasured; VM Zig's measured ceiling here is between
  50,000 and 61,956 held. A true 500k–1M test needs a large host, multiple load-generator machines,
  and fd/sysctl tuning; client+server sharing one 4 vCPU runner caps measurement before the server
  does.
- GPU and eBPF are planned only. DPDK and QUIC are C-lib scaffolds blocked by this environment; TCP
  fallback carries real traffic.
- io_uring is unproven here (sandbox blocks `io_uring_setup`); epoll carried the local numbers, and
  which path ran on the CI runner is not recorded, so it is not claimed.
- VM Zig limits: zwasm interpreter (not JIT — host imports force the Linker path), single host
  thread, bounded 128-actor pool (not actor-per-connection), ~23.6 MB binary vs ~5.8 MB raw;
  mTLS/`--threaded` don't combine with `--vm` yet.
- Erlang still wins on process isolation at scale, mature preemptive fairness, hot code upgrades,
  and per-mutation power-loss durability. Zig group commit is SIGKILL-safe with a ~2 ms power-loss
  window.
- `std.Io.Evented` does not compile in Zig 0.17.1; the state-machine event loops are the scale path.
- Bad runs are kept in `bench/STATUS.md`, not hidden. Local VM fd hard limit is 4096, so the 50k+
  ramp runs in CI, not here.

## Layout

```
apps/erlang/   OTP reference
zig/           Zig library (STATUS.md has verify commands)
bench/         C++ harness (bench.cpp, run.sh) + results/
.github/workflows/bench.yml   CI: build, tests, ramp on push/PR
```

License: MIT.
