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

Run [48771821914](https://github.com/psrockstar098/beat-erlang/actions/runs/48771821914)
(commit `4e2cf5f`, AI Studio/Gemini 4 Hydrogen review applied):
mixed workload, 5 s per level, connections cumulative, both sides
identical parameters. Both held every level.

| Held | Zig ops/s | Zig p99 | Zig RSS | Zig errors | Erlang ops/s | Erlang p99 | Erlang RSS | Erlang errors |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1000 | 77818.6 | 19.55 ms | 23.2 MB | 0 | 6614.6 | 416.385 ms | 78.7 MB | 0 |
| 5000 | 62556.8 | 96.767 ms | 62.2 MB | 0 | 3591.4 | 2532.71 ms | 128.8 MB | 0 |
| 10000 | 61401.6 | 237.373 ms | 106.0 MB | 0 | 4422.6 | 4822.131 ms | 439.6 MB | 4653 |
| 20000 | 58921.2 | 509.293 ms | 185.7 MB | 0 | 3727.1 | 4890.077 ms | 1235.8 MB | 14973 |

Zig: 0 errors at every level. The jump from the previous ramp
(42,241 -> 77,819 ops/s at 1000; 39,660 -> 58,921 at 20,000, run
[48768627727](https://github.com/psrockstar098/beat-erlang/actions/runs/48768627727))
is the WAL fix: `append` no longer fdatasyncs mid-batch (was every
128 records, a ~51k ops/s ceiling); sync is coalesced on the same
2 ms window, write-before-reply unchanged. Erlang did not move up
with it, so this is not a fast runner. Erlang broke under load at
10,000+ (server-limited errors). Earlier: the first Zig build lost
badly (1841.3 mixed ops/s at 1000 connections, local VM); after
optimization it reached 13177.2 vs Erlang 4590.0 locally.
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
| Supervision trees | Implemented, hand-built | Built-in (OTP) |
| QUIC | C-lib scaffold ngtcp2 0.12.1, handshake blocked here, TCP fallback | Planned |

## Build and run

```sh
# Zig (needs Zig 0.17.1)
cd zig && zig build -j2
./zig-out/bin/beat-zig --port 5555 --data-dir /tmp/beat-zig
# flags: --peers --node --tls-cert/--tls-key/--tls-ca --quic
#        --no-uring --epoll --threaded --snapshot-secs

# Erlang (needs Erlang/OTP 25+)
cd apps/erlang && make && make test
bash run.sh --port 5556 --data-dir /tmp/beat-erl

# Benchmarks (same workload both sides; --connections/ramp up to 1,000,000)
python3 bench/compare.py --ramp 1000,5000,10000,20000 --duration 5 --workload mixed
python3 bench/compare.py --connections 1000 --duration 10 --workload mixed
python3 bench/run.py --impl zig --kill-test --port 5555 --data-dir /tmp/bench-zig
python3 bench/run.py --impl erlang --failover --port 5556 --data-dir /tmp/bench-erl
```

Tests: Zig 31/31 unit tests, Erlang 11/11 eunit. On this VM
`zig build test` hangs; the reliable direct invocation is in
`zig/STATUS.md`.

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
