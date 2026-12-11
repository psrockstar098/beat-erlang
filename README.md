# beat-erlang

Same distributed KV/echo program built twice — an Erlang/OTP
reference and a Zig actor library — benchmarked by one harness on
the same machine. The task: beat Erlang on high availability,
distribution, self-healing restarts, and hundreds of thousands of
concurrent connections. Numbers are published as measured,
including the runs Zig lost. Wire protocol: `PING`, `SET`/`GET`/`DEL`,
`INCR`, `ADDSET`/`HASSET`, `CRASH`, `QUIT`; supervision, WAL +
snapshots, gossip replication on both sides.

## Results — CI connection ramp (2026-12-11)

Run [48775123060](https://github.com/psrockstar098/beat-erlang/actions/runs/48775123060)
(commit `3b939a3`, AI Studio/Gemini 4 Hydrogen Medium + Extra High
reviews applied): mixed workload, 5 s per level, connections
cumulative, both sides identical parameters. Both held every level.

| Held | Zig ops/s | Zig p99 | Zig RSS | Zig errors | Erlang ops/s | Erlang p99 | Erlang RSS | Erlang errors |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1000 | 54283.2 | 26.134 ms | 16.4 MB | 0 | 5523.3 | 427.084 ms | 80.5 MB | 0 |
| 5000 | 49565.5 | 113.666 ms | 48.9 MB | 0 | 3782.2 | 2596.833 ms | 122.7 MB | 0 |
| 10000 | 48919.4 | 230.529 ms | 78.6 MB | 0 | 5809.7 | 4276.315 ms | 196.8 MB | 0 |
| 20000 | 48098.5 | 437.13 ms | 145.1 MB | 0 | 2946.2 | 5028.096 ms | 904.1 MB | 16804 |

Zig: 0 errors at every level, RSS down at every level vs the
previous ramp (185.7 -> 145.1 MB at 20,000; 32-byte connection
slots, idle connections hold no heap buffers), p99 down at 20,000
(509 -> 437 ms). Ops/s is lower than the previous run
(77,819 -> 54,283 at 1000, run
[48771821914](https://github.com/psrockstar098/beat-erlang/actions/runs/48771821914))
and Erlang moved down too (6,615 -> 5,523): runner variance, not
a claimed win or regression. Locally, pipelined A/B against the
previous commit measured disk median 303k -> 828k ops/s (WAL
fdatasync is now a background thread; write-before-reply and the
~2 ms power-loss window unchanged). Erlang broke under load at
20,000 (server-limited errors). Earlier: the first Zig build lost
badly (1841.3 mixed ops/s at 1000 connections, local VM).
Kill-test recovery: Zig 204.8 ms, Erlang 507.9 ms, data survived
both. Full result files in `bench/results/`.

## Capability matrix

Hand-built = written here; C-lib = proven C/asm library via
`@cImport`; built-in = BEAM/OTP; planned = not implemented.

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

# Erlang (needs Erlang/OTP 25+)
cd apps/erlang && make && make test
bash run.sh --port 5556 --data-dir /tmp/beat-erl

# Benchmarks (same workload both sides; --connections/ramp up to 1,000,000)
python3 bench/compare.py --ramp 1000,5000,10000,20000 --duration 5 --workload mixed
python3 bench/compare.py --connections 1000 --duration 10 --workload mixed
python3 bench/run.py --impl zig --kill-test --port 5555 --data-dir /tmp/bench-zig
python3 bench/run.py --impl erlang --failover --port 5556 --data-dir /tmp/bench-erl
```

Tests: Zig 32 passed / 3 skipped unit (LSM/QUIC/DPDK libs absent
here; CI has the full set), Erlang 11/11 eunit. Smoke suite runs
in both modes (`BEAT_WORKERS=1` / `BEAT_WORKERS=4 zig/smoke-test.py`);
`zig/multi-test.py` covers cross-shard FIFO, exact concurrent
INCR, snapshot restart, gossip and SIGKILL with workers > 1.
CI compare runs zig-single, zig-multi and Erlang.

## Honest limits

- Zig's ceiling is above 20,000 and unmeasured: one client IP caps
  around ~28k ephemeral ports per destination.
- A true 500k–1M test needs a large host, multiple client
  IPs/machines, and fd/sysctl tuning. Untested; CI ramps to 20,000.
- GPU and eBPF are planned only. DPDK and QUIC are C-lib scaffolds
  blocked by this environment; TCP fallback carries real traffic.
- io_uring is unproven here (sandbox blocks `io_uring_setup`);
  epoll carried the local numbers, and which path ran on the CI
  runner is not recorded, so it is not claimed.
- Erlang still wins on process isolation, preemptive fairness, hot
  code upgrades, and per-mutation power-loss durability. Zig group
  commit is SIGKILL-safe with a ~2 ms power-loss window.
- `std.Io.Evented` does not compile in Zig 0.17.1; the
  state-machine event loops are the scale path.
- Shared VM, Python load generator in every latency number; bad
  runs are kept in `bench/STATUS.md`, not hidden.

## Layout

```
apps/erlang/   OTP reference
zig/           Zig library (STATUS.md has verify commands)
bench/         harness (compare.py, run.py) + results/
.github/workflows/bench.yml   CI: build, tests, ramp on push/PR
```

License: MIT.
