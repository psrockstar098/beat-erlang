# beat-erlang

A Zig actor library measured against an Erlang/OTP reference
implementation — same program, same workload, same machine, real
numbers. The question: can a Zig library match or beat Erlang on
high availability, distribution, self-healing restarts, and hundreds
of thousands of concurrent connections?

**Short answer so far (2026-12-11, this VM, 1000 connections): no —
not yet.** Erlang currently wins on throughput, p99 latency, and
memory at this scale. Both sides hold 1000/1000 connections, both
survive `SIGKILL` with data intact, and both fail over a killed node.
The numbers and the reasons are below. Nothing here is faked: every
number comes from a run of `bench/`, and the bad runs are documented
too.

## The program

Both sides implement the same distributed key-value/echo TCP service:

- One actor per connection, message passing only, no shared mutable state.
- Line protocol: `PING`, `SET`, `GET`, `DEL`, `INCR`, `ADDSET`,
  `HASSET`, `CRASH` (crash only that connection's actor), `QUIT`.
  Replies: `+PONG`, `+OK`, `$value` / `$-1`, `:n`, `-ERR ...`.
- Supervision: a crashed connection actor is observed and replaced;
  the server keeps serving.
- Persistence: WAL + snapshots. State survives `SIGKILL` + restart.
- Replication: gossip membership (SWIM-lite) + mutation broadcast;
  a write on node A is readable on node B.
- mTLS where feasible; QUIC as a module with TCP fallback.

## Layout

```
apps/erlang/   OTP reference: gen_server actors, supervisors,
               distributed Erlang, disk_log WAL, snapshots, gossip,
               CRDTs, mTLS. Plain erlc + Makefile (no rebar3).
zig/           The library: actor runtime, work-stealing scheduler,
               lock-free queues, io_uring loop + threaded fallback,
               WAL, snapshots, CRDTs, gossip, NUMA, SIMD,
               RocksDB-backed LSM, OpenSSL mTLS, ngtcp2/DPDK wired.
bench/         One harness (Python stdlib asyncio) that runs the same
               benchmark against both: load, kill-test, failover.
.github/workflows/bench.yml   CI (see "CI" below — NOT pushed by git).
```

## Build and run

```sh
# Zig (needs Zig 0.17.1)
cd zig && zig build -j2
./zig-out/bin/beat-zig --port 5555 --data-dir /tmp/beat-zig

# Erlang (needs Erlang/OTP 25+)
cd apps/erlang && make && make test
bash run.sh --port 5556 --data-dir /tmp/beat-erl
```

Tests (the reliable commands on this VM):

```sh
cd zig && zig test --dep build_options --dep c_openssl --dep c_lsm \
  --dep c_ngtcp2 --dep c_dpdk -Mroot=src/root.zig \
  -Mbuild_options=.zig-cache/o/8ef3041debaa59e1ddb21c9077d14e8e/options.zig \
  -Mc_openssl=.zig-cache/o/163b19b62a72ef2892ef6b929210d516/c_openssl.zig \
  -Mc_lsm=.zig-cache/o/fe530fc56a4698858821aded29bed6b8/c_rocksdb.zig \
  -Mc_ngtcp2=.zig-cache/o/7472af429e0798785f6ea8129effef78/c_ngtcp2.zig \
  -Mc_dpdk=.zig-cache/o/d3fdc11c10103d562113826959edebd7/c_dpdk.zig \
  -lssl -lcrypto -lrocksdb -lngtcp2 -lrte_eal -lc --cache-dir .zig-cache -j2
# (zig build test hangs in this VM's test-runner listen mode; the direct
#  invocation above is the reliable path. See zig/STATUS.md.)

cd apps/erlang && make test
```

## Benchmarks

```sh
python3 bench/compare.py --connections 1000 --duration 10 --workload mixed
python3 bench/compare.py --connections 1000 --duration 10 --workload ping
python3 bench/run.py --impl zig --kill-test --port 5555 --data-dir /tmp/bench-zig
python3 bench/run.py --impl erlang --failover --port 5556 --data-dir /tmp/bench-erl
```

Methodology: same machine, same parameters, both impls run
sequentially. Default scale is 1000 connections / 10 s — this VM
(4 CPUs, ~900 MB free RAM, shared with other services) cannot do
500k. Results live in `bench/results/` (committed headline runs)
and in `bench/STATUS.md`.

### Results — latest clean runs (2026-12-11, this VM)

Mixed workload (PING/SET/GET/INCR/ADDSET/HASSET), 1000 connections, 10 s
— `bench/results/20261211-042836.*`:

| Metric | zig | erlang |
|---|---|---|
| Connections held | 1000/1000 | 1000/1000 |
| Ops/sec | 1841.3 | 4606.2 |
| p50 latency | 399.1 ms | 197.0 ms |
| p99 latency | 2197.3 ms | 409.9 ms |
| Max latency | 3992.0 ms | 470.7 ms |
| Errors | 109 | 0 |
| Server max RSS | 403.1 MB | 83.3 MB |

Ping-only, 1000 connections, 10 s — `bench/results/20261211-042906.*`:

| Metric | zig | erlang |
|---|---|---|
| Connections held | 1000/1000 | 1000/1000 |
| Ops/sec | 2260.5 | 6985.0 |
| p50 latency | 180.5 ms | 131.8 ms |
| p99 latency | 2217.2 ms | 189.9 ms |
| Max latency | 5135.0 ms | 196.0 ms |
| Errors | 194 | 0 |
| Server max RSS | 372.8 MB | 68.8 MB |

Kill-test (SIGKILL → restart → first PING + key survives):

| Metric | zig | erlang |
|---|---|---|
| Recovery | 103.7 ms | 515.3 ms |
| Data survived | true | true |

Failover (two nodes, kill A, key readable on B):

| Metric | zig | erlang |
|---|---|---|
| Failover | 1.2 ms | 2.5 ms |
| Key visible on B | true | true |

Note on failover: both sides broadcast mutations immediately, so the
key had already replicated to B before A was killed. This measures
serve-after-kill of an already-replicated key, not failure-detection
time.

### Reading the numbers honestly

- **Erlang wins throughput and p99 at this scale, on both
  workloads.** Roughly 2.5–3x the ops/sec, ~5–10x better p99, ~5x
  less memory. That is the result; it is not close right now.
- **Why (best understanding, not all proven):** the Zig server runs
  one OS thread per connection under `std.Io` Threaded (1000 threads
  on 4 CPUs) while BEAM processes are ~2.6 KB each; every Zig
  mutation goes through RocksDB + an fsync'd WAL write, while
  Erlang's `disk_log` sync is lighter; and Zig shows a long tail
  (p99 > 2 s) that suggests a fairness/scheduling problem under load.
  The io_uring path — the thing that should fix the threading cost —
  cannot run on this VM (sandbox blocks `io_uring_setup` with EPERM),
  so the threaded path is what was measured.
- **Durability now matches:** both sides survive SIGKILL with data
  intact. Getting there found a real Erlang bug: `disk_log:log/2`
  buffers ~2 s, so a SIGKILL right after `+OK` lost the record until
  `disk_log:sync/1` was added per mutation (see
  `apps/erlang/STATUS.md`). Zig's WAL fsyncs per write. Neither
  claims power-loss safety.
- **Variance:** Zig's numbers moved between runs on this shared VM
  (mixed 2010.8 ops/s with 0 errors on an earlier run vs 1841.3 with
  109 errors later; ping 5122.5 vs 2260.5). Load average was 11.9 on
  4 CPUs during the later runs — this box is shared with other
  services, not a quiet dedicated bench machine. Erlang was stable
  across runs. Treat the headline as "latest clean runs", not as
  gospel; the earlier runs are in `bench/results/` too.
- **Two runs in `bench/results/` are bad on purpose to keep:** the
  run that filled `/tmp` (512 MB tmpfs) and the run that hit a
  harness bug are documented in `bench/STATUS.md`, not hidden.

## Capability matrix

Kind: **hand-built** = written here; **C-lib** = proven C/asm library
via Zig `@cImport`; **built-in** = comes with the BEAM/OTP;
**planned** = interface/design doc only, not implemented.

| Item | Zig library | Erlang reference |
|---|---|---|
| Zig | Implemented (0.17.1) | — (reference is Erlang/OTP 25) |
| SIMD CPU | Implemented: hand-built `@Vector` hash on the WAL path + OpenSSL EVP SHA-256 (asm-backed), tested | n/a |
| GPU | Planned only (no GPU on this VM, no CUDA/HIP) | n/a |
| DPDK | C-lib scaffold: DPDK 24 `rte_eal` linked, `rte_eal_init` called live, fails VFIO as expected; no packet I/O here | n/a |
| eBPF | Planned only (needs CAP_BPF + XDP NIC) | n/a |
| CRDT | Implemented, hand-built (G-Counter + OR-Set, merge tested) | Implemented (G-Counter + OR-Set, tested) |
| NUMA-aware allocators | Implemented, hand-built (parses `/sys`, `mbind` via syscall, fallback; 1 node here) | n/a (BEAM manages memory) |
| mTLS | Implemented, C-lib (OpenSSL 3.0, tested live) | Implemented (OTP `ssl`, tested live) |
| LSM-tree storage | Implemented, C-lib (RocksDB 8.9.1 C API, tested live) | n/a (ETS + WAL + snapshots instead) |
| Gossip protocol | Implemented, hand-built (SWIM-lite; UDP + TCP fallback, TCP is what replicates here) | Implemented (SWIM-lite; UDP + TCP fallback) |
| Work-stealing scheduler | Implemented, hand-built (per-worker deques, stealing proven) | Built-in (BEAM preemptive scheduler) |
| Actor runtime | Implemented, hand-built (mailbox, spawn/send/link/monitor) | Built-in (`gen_server` processes) |
| Lock-free data structures | Implemented, hand-built (MPMC queue, SPSC ring, tested) | Built-in (BEAM lock-free message queues) |
| io_uring | Hand-built, code-complete, **not runnable here** (sandbox blocks `io_uring_setup`, EPERM; threaded fallback is live) | n/a (BEAM async I/O) |
| WAL | Implemented, hand-built (append + fsync, replay, torn tail ignored) | Implemented (`disk_log` + sync per mutation) |
| Snapshots | Implemented, hand-built (SNAP1, SHA-256 digest, atomic rename) | Implemented (every 60 s + on demand, WAL rotation) |
| Actor model | Implemented (one actor per connection) | Built-in |
| Supervision trees | Implemented, hand-built (restartable factories, crash observed + restarted) | Built-in (OTP supervisors) |
| QUIC | C-lib scaffold, EXPERIMENTAL (ngtcp2 0.12.1 linked; handshake blocked — no `ngtcp2_crypto_ossl` on Ubuntu 24.04; TCP fallback live) | Planned only (no `quicer` NIF here) |

## Environment notes (this VM)

- Ubuntu 24.04, 4 CPUs, ~900 MB free RAM, no GPU, single NUMA node.
- `/tmp` is a 512 MB tmpfs: bench data lives there because fsync is
  ~0.0 ms on tmpfs vs ~12.7 ms median on the workspace disk, and
  both servers sync per mutation. Keep `/tmp` scratch clean or the
  runs fail with `enospc` (seen 2026-12-11). `bench/compare.py`
  removes stale run dirs first.
- UDP and `io_uring_setup` are blocked by the sandbox (EPERM), even
  to loopback. Both sides therefore gossip over a TCP fallback; the
  Zig io_uring loop is real code, never proven live here.
- Hot code upgrades (the BEAM way) have no Zig equivalent here;
  rolling restarts are the answer instead.

## CI

`.github/workflows/bench.yml` runs `zig build`, `zig build test`,
`make`, `make test`, and the 1000-connection benchmark on push/PR,
uploading results as artifacts. It is **not in this push**: the
GitHub token used here lacks the `workflow` scope, so workflow files
must be created through the GitHub web UI instead (see
`~/AGENTS.md`). The file is in the working tree at
`.github/workflows/bench.yml`, ready to be created that way.

## Status

- Zig: `zig build` passes; 30/30 unit tests pass; 30/30 live smoke
  checks pass. See `zig/STATUS.md`.
- Erlang: `make` clean; 11/11 eunit tests pass; live SIGKILL,
  replication, mTLS, and two-node distribution verified. See
  `apps/erlang/STATUS.md`.
- Bench: harness verified against a reference server; real runs
  above. See `bench/STATUS.md`.
- License: MIT.
