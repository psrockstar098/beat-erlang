# beat-erlang

A Zig actor library measured against an Erlang/OTP reference
implementation — same program, same workload, same machine, real
numbers. The question: can a Zig library match or beat Erlang on
high availability, distribution, self-healing restarts, and hundreds
of thousands of concurrent connections?

**Short answer so far (2026-12-11, this VM, 1000 connections): after
an optimization pass, Zig now wins this benchmark.** The first Zig
build lost badly (thread-per-connection, fsync per mutation,
allocation-heavy request path, Debug build). The optimized build —
epoll event loop, WAL group commit, allocation-light request path,
ReleaseFast — beats Erlang on throughput, p99, and memory at 1000
connections on this VM. That is one scale, on one shared VM, with
the io_uring path still unproven here. 500k–1M connections remain
untested and need real hardware (see below). Nothing here is faked:
every number comes from a run of `bench/`, and the bad runs are
documented too.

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
               lock-free queues, io_uring loop + epoll event loop
               (threaded path kept behind --threaded), WAL group
               commit, snapshots, CRDTs, gossip, NUMA, SIMD,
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
  -Mc_openssl=.zig-cache/o/6f2270eefd19554141f1722401bc933a/c_openssl.zig \
  -Mc_lsm=.zig-cache/o/49b8f79c9ce2b9f175495094a329737f/c_rocksdb.zig \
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
python3 bench/compare.py --ramp 100,500,1000 --duration 2 --workload mixed
# CI-survivable ramp (GitHub runner):
python3 bench/compare.py --ramp 1000,5000,10000,20000 --duration 5 --workload mixed
python3 bench/run.py --impl zig --kill-test --port 5555 --data-dir /tmp/bench-zig
python3 bench/run.py --impl erlang --failover --port 5556 --data-dir /tmp/bench-erl
```

Methodology: same machine, same parameters, both impls run
sequentially. Default scale is 1000 connections / 10 s — this VM
(4 CPUs, ~900 MB free RAM, shared with other services) cannot do
500k. Results live in `bench/results/` (committed headline runs)
and in `bench/STATUS.md`.

### Results — after optimization (2026-12-11, this VM)

Mixed workload, 1000 connections, 10 s — `bench/results/20261211-094502.*`:

| Metric | zig | erlang |
|---|---|---|
| Connections held | 1000/1000 | 1000/1000 |
| Ops/sec | 13177.2 | 4590.0 |
| p50 latency | 72.1 ms | 202.3 ms |
| p99 latency | 125.7 ms | 380.9 ms |
| Max latency | 188.2 ms | 472.0 ms |
| Errors | 0 | 0 |
| Server max RSS | 26.8 MB | 82.1 MB |

Ping-only, 1000 connections, 10 s — `bench/results/20261211-094526.*`:

| Metric | zig | erlang |
|---|---|---|
| Connections held | 1000/1000 | 1000/1000 |
| Ops/sec | 11711.3 | 7880.0 |
| p50 latency | 81.1 ms | 115.7 ms |
| p99 latency | 105.2 ms | 207.4 ms |
| Max latency | 130.4 ms | 239.6 ms |
| Errors | 0 | 0 |
| Server max RSS | 17.9 MB | 72.3 MB |

Connection ramp (cumulative, mixed, 2 s/level) — `bench/results/20261211-094550.*`.
Both held every level; the ceiling is above 1000, not measured here:

| Target | zig ops/s | zig p99 | zig RSS | erlang ops/s | erlang p99 | erlang RSS |
|---:|---:|---:|---:|---:|---:|---:|
| 100 | 20918.8 | 25.3 ms | 18.4 MB | 5527.5 | 80.0 ms | 52.0 MB |
| 500 | 19840.5 | 75.5 ms | 21.7 MB | 5498.8 | 252.0 ms | 58.0 MB |
| 1000 | 21923.3 | 80.8 ms | 25.0 MB | 5255.5 | 410.7 ms | 69.6 MB |

Kill-test (SIGKILL → restart → first PING + key survives):

| Metric | zig | erlang |
|---|---|---|
| Recovery | 204.8 ms | 507.9 ms |
| Data survived | true | true |

Failover (two nodes, kill A, key readable on B): zig 49.3 ms, key
visible; erlang 2.4 ms, key visible (one earlier erlang run in the
same session reported key not visible, then passed on rerun — a
flake, recorded here rather than hidden). Both sides broadcast
mutations immediately, so the key had already replicated before the
kill; this measures serve-after-kill, not failure-detection time.

### Before optimization (same VM, same benchmark, 2026-12-11)

The first Zig build, for honest before/after:

| Workload | zig before | zig after | erlang (after-run) |
|---|---|---|---|
| Mixed ops/sec | 1841.3 | 13177.2 | 4590.0 |
| Mixed p99 | 2197.3 ms | 125.7 ms | 380.9 ms |
| Mixed RSS | 403.1 MB | 26.8 MB | 82.1 MB |
| Mixed errors | 109 | 0 | 0 |
| Ping ops/sec | 2260.5 | 11711.3 | 7880.0 |
| Ping p99 | 2217.2 ms | 105.2 ms | 207.4 ms |
| Ping RSS | 372.8 MB | 17.9 MB | 72.3 MB |

What changed: thread-per-connection → single epoll event loop with
round-robin fairness budgets and pooled connection buffers (io_uring
probed first, blocked here); fsync-per-mutation (WAL + RocksDB sync)
→ WAL group commit (write before reply, fdatasync at most every
2 ms; RocksDB sync off, WAL is the durability barrier);
allocation-heavy `execute` → `executeInto` with fixed token array and
reusable output buffers; capacity-retaining values; cached G-Counter
totals; O(1) OR-Set membership; `smp_allocator`; ReleaseFast by
default (the first build was Debug).

Durability semantics of group commit, explicit: an acknowledged
write survives process `SIGKILL` immediately (the WAL `write()`
happens before the reply is sent — kill-test above proves it). The
power-loss window is at most ~2 ms plus one fdatasync duration.
Erlang syncs `disk_log` per mutation, so Erlang has the stronger
power-loss story and pays for it in throughput; that trade is stated,
not hidden.

### Reading the numbers honestly

- **Zig wins this benchmark now, at 1000 connections, on this VM.**
  ~2.9x Erlang's mixed throughput, ~3x better p99, ~3x less memory.
  Ping is closer (1.5x) and likely client-bound: the Python asyncio
  load generator with 1000 tasks is part of every latency number
  here (p50 of 72 ms at 13k ops/s is queueing in the client+server
  system, not server service time).
- **This does not prove 500k–1M connections.** See the next section.
  It also does not prove the io_uring path, which cannot run here;
  epoll carried these numbers. CI runners may allow io_uring and
  will measure that path instead.
- **Erlang still wins where Erlang wins:** process isolation (a
  memory bug in Zig can kill the whole server; a crashed BEAM process
  cannot), preemptive fairness, hot code upgrades, and per-mutation
  power-loss durability (above). Supervision/distribution are built
  here, not beaten.
- **Variance:** this is a shared VM (load average was 11.9 on 4 CPUs
  during the pre-optimization runs). Treat single runs as indicative;
  result files for every run are in `bench/results/`.
- **Bad runs are kept:** the `/tmp`-full run, the harness-bug run,
  and the first optimized run that collapsed (7 ops, 56k errors —
  uninitialized pooled connection structs, fixed) are documented in
  `bench/STATUS.md`, not hidden.

### Connection ceiling and the 500k–1M question

The ramp harness (`--ramp`) opens connections cumulatively, holds
them, and measures ops/s, latency, server RSS, and errors at each
level, classifying failures as client-side (fd exhaustion, ephemeral
ports) vs server-side (refused/reset/process exit). A client-limited
level does not prove a server ceiling, and the output says so.
`--connections` and ramp levels accept up to 1,000,000 for real
hardware.

Honest constraints:

- GitHub Actions runners (4 vCPU / 16 GB) cannot hold 500k–1M
  connections. CI ramps 1000→20000, levels a runner can survive, and
  reports the ceiling it actually reaches.
- One client machine/process/source IP cannot open 500k connections
  to one server IP:port: ephemeral ports run out around ~28k per
  destination (32768–60999 range), and fd limits bind first.
- This VM (4 CPUs, ~900 MB free, fd limit 4096) verifies ramp
  mechanics at 100/500/1000 only.
- A true 500k–1M run needs: a large server host (RAM/CPU/NIC),
  multiple client IPs or multiple load-generator machines separate
  from the server, raised fd limits on both sides, and sysctl tuning
  (ephemeral ports, somaxconn/backlog, TCP memory, TIME_WAIT,
  conntrack, NIC queues).
- The old Zig threaded-per-connection model will not scale there
  (500k threads). The epoll state-machine loop is built for it
  (~7 KB RSS per connection at 1000, mostly buffers + kernel), and
  the io_uring path is the other candidate — both still unproven at
  that scale until run on real hardware.
- `std.Io.Evented` (io_uring fibers) is not usable in Zig 0.17.1:
  its Uring implementation references `Operation.net_accept`, which
  does not exist in `std.Io.Operation`, so referencing it fails to
  compile (verified locally). Even once fixed, fiber-per-connection
  reserves a 60 MiB virtual stack per fiber in 0.17.1, which cannot
  reach 500k. The std.Io primitives that do work — `Future`,
  `Group`, `Select`, `Batch`/`Operation` on the Threaded
  implementation — are used for snapshots and gossip fan-out.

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
| io_uring | Hand-built, code-complete, **not runnable here** (sandbox blocks `io_uring_setup`, EPERM; epoll event loop is the measured fallback, probed at runtime) | n/a (BEAM async I/O) |
| WAL | Implemented, hand-built (group commit: write before reply, fdatasync ≤ every 2 ms; replay, torn tail ignored) | Implemented (`disk_log` + sync per mutation) |
| Snapshots | Implemented, hand-built (SNAP1, SHA-256 digest, atomic rename) | Implemented (every 60 s + on demand, WAL rotation) |
| Actor model | Implemented (actor runtime; optimized serving path uses connection state machines, `--threaded` keeps actor-per-connection) | Built-in |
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

`.github/workflows/bench.yml` runs on push/PR: builds both sides,
runs both test suites, then the connection ramp
(`--ramp 1000,5000,10000,20000 --duration 5 --workload mixed`) and
uploads `bench/results/` as artifacts. The harness exits nonzero if
either implementation is skipped, so a hollow green run (which
happened once, when config paths were absolute VM paths) cannot pass
silently again. Workflow file edits go through the GitHub web UI:
the CLI token lacks the `workflow` scope.

## Status

- Zig: `zig build` passes (ReleaseFast default); 31/31 unit tests pass; live smoke
  checks pass. See `zig/STATUS.md`.
- Erlang: `make` clean; 11/11 eunit tests pass; live SIGKILL,
  replication, mTLS, and two-node distribution verified. See
  `apps/erlang/STATUS.md`.
- Bench: harness verified against a reference server; real runs
  above. See `bench/STATUS.md`.
- License: MIT.
