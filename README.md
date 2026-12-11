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

Run [48789257437](https://github.com/psrockstar098/beat-erlang/actions/runs/48789257437)
(commit `d38c3e2`): C++ harness (replaced the Python load
generator, which was the bottleneck), mixed, 5 s/level,
cumulative, identical parameters, sequential, 4 vCPU runner.
Client binds 127/8 loopback aliases above 20k and raises the fd
hard limit, so 50k/100k/200k all ran. Zig twice: `--workers 1`
(single-core) and `--workers auto` (multi-core, default); both
held 200,000 with 0 errors. Erlang held = established at measure
start; its errors are part of the result. CPU%: 100% = one core.

| Held | Zig single ops/s (p99) | Zig multi ops/s (p99) | Erlang ops/s (p99) | Erlang errors |
|---:|---|---|---|---:|
| 50000 | 85374.9 (591 ms) | 127904.8 (544 ms) | 7407.8 (4046 ms) | 48422 |
| 100000 | 79336.0 (1300 ms) | 115474.8 (1128 ms) | 14099.2 (1447 ms) | 54345 |
| 200000 | 72645.7 (2657 ms) | 118548.7 (2363 ms) | 213.6 (110 ms), held 47155 | 47155 |

| Held | ZS RSS | CPU | B/conn | ZM RSS | CPU | B/conn | Erlang RSS | CPU | B/conn |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 50000 | 304.1 MB | 78.9% | 6164 | 109.9 MB | 155.5% | 2177 | 2307.6 MB | 193.9% | 47144 |
| 100000 | 606.9 MB | 86.6% | 6303 | 200.7 MB | 165.5% | 2041 | 3249.3 MB | 165.8% | 12540 |
| 200000 | 1064.7 MB | 90.0% | 5552 | 294.8 MB | 192.8% | 1515 | 6652.1 MB | 124.5% | 7316 |

Honest read: client and server share the 4 vCPUs (client CPU
141–268%); at one request at a time per connection, latency is
queueing arithmetic (held ÷ ops/s) — throughput, errors, CPU
and bytes/conn are the signal. Multi-core ~1.6× single-core
ops/s at 200k on ~¼ the RSS; single-core CPU 90% is one
saturated core. Erlang reset connections from 50k up, collapsed
at 200k. Runner variance is large between runs (Zig single 50k:
46k ops/s previous run, 85k here) — compare within a run.
History: Python-harness 1k–20k ramps/bad runs in
`bench/STATUS.md`; kill-test Zig 204.8 ms, Erlang 507.9 ms,
data survived both (Python harness).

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

# Benchmarks (C++ harness; headline ramp starts at 50k connections)
bash bench/run.sh compare   # zig-single, zig-multi, Erlang: 50k/100k/200k
bash bench/run.sh run --impl zig --kill-test --port 5555 --data-dir /tmp/bench-zig
bash bench/run.sh run --impl erlang --failover --port 5556 --data-dir /tmp/bench-erl
```

Tests: Zig 32 passed / 3 skipped unit (LSM/QUIC/DPDK libs absent
here; CI has the full set), Erlang 11/11 eunit. Smoke suite runs
in both modes (`BEAT_WORKERS=1` / `BEAT_WORKERS=4 zig/smoke-test.py`);
`zig/multi-test.py` covers cross-shard FIFO, exact concurrent
INCR, snapshot restart, gossip and SIGKILL with workers > 1.
CI compare runs zig-single, zig-multi and Erlang.

## Honest limits

- Zig's ceiling is above 200,000 and unmeasured. A true
  500k–1M test needs a large host, multiple load-generator
  machines, and fd/sysctl tuning; client+server sharing one
  4 vCPU runner caps measurement before the server does.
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
- Bad runs are kept in `bench/STATUS.md`, not hidden. Local VM
  fd hard limit is 4096, so the 50k+ ramp runs in CI, not here.

## Layout

```
apps/erlang/   OTP reference
zig/           Zig library (STATUS.md has verify commands)
bench/         C++ harness (bench.cpp, run.sh) + results/
.github/workflows/bench.yml   CI: build, tests, ramp on push/PR
```

License: MIT.
