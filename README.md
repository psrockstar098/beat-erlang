# beat-erlang

A Zig actor library measured against an Erlang/OTP reference
implementation — same program, same workload, same machine, real
numbers.

**The task:** write a library in Zig that beats Erlang — high
availability, distributed, self-healing restarts, hundreds of
thousands of concurrent connections, scalable, fault-tolerant.
Those are Erlang's home turf, so this repo does not argue about it:
it builds the same program twice (once in Erlang/OTP, once as a Zig
library), benchmarks both with one harness, and publishes whatever
the numbers say — including the runs where Zig lost.

**Short answer so far (2026-12-11): after an optimization pass, Zig
wins this benchmark, including a CI connection ramp to 20,000 held
connections.** The first Zig build lost badly (thread-per-connection,
fsync per mutation, allocation-heavy request path, Debug build).
The optimized build — epoll event loop, WAL group commit,
allocation-light request path, ReleaseFast — beats Erlang on
throughput, p99, and memory at 1000 connections on this VM, and in
CI held 20,000 connections at ~51k ops/s with 0 errors while Erlang
degraded to 2,562 ops/s with 15,856 measure errors at that level
(headline table below). The io_uring path is still unproven on this
VM, and 500k–1M connections remain untested and need real hardware
(see "Honest limits"). Nothing here is faked: every number comes
from a run of `bench/`, and the bad runs are documented too.

## The program both sides implement

A distributed key-value/echo TCP service, identical wire protocol:

- One actor per connection, message passing only, no shared mutable
  state. (The optimized Zig serving path uses connection state
  machines in an event loop; `--threaded` keeps actor-per-connection.
  Erlang uses one `gen_server` process per connection.)
- Line protocol: `PING` → `+PONG`; `SET`/`GET`/`DEL`;
  `INCR` (G-Counter CRDT); `ADDSET`/`HASSET` (OR-Set CRDT);
  `CRASH` (kills only that connection's actor); `QUIT`.
  Replies: `+OK`, `$value` / `$-1`, `:n`, `-ERR ...`.
- Supervision: a crashed connection actor is observed and replaced;
  the server keeps serving.
- Persistence: WAL + snapshots. State survives `SIGKILL` + restart.
- Replication: gossip membership (SWIM-lite) + mutation broadcast;
  a write on node A is readable on node B.
- mTLS where feasible; QUIC as a module with TCP fallback.

## Architecture

### Erlang reference (`apps/erlang/`)

Plain OTP, compiled with `erlc` + Makefile (no rebar3):

- `beat_erlang_sup` / `beat_conn_sup` — supervision tree;
  `beat_acceptor` accepts, one `beat_conn` `gen_server` per
  connection.
- `beat_kv` — ETS store, `disk_log` WAL synced per mutation,
  snapshots every 60 s + on demand with WAL rotation.
- `beat_gossip` — SWIM-lite membership (UDP + TCP fallback; TCP is
  what replicates in this sandbox) + mutation broadcast.
- `beat_crdt` — G-Counter + OR-Set. `beat_dist` — two-node
  distributed Erlang, verified. `beat_tls` — OTP `ssl` mTLS,
  verified live.

What Erlang gets for free here — preemptive scheduling, process
isolation, supervision, distribution — is exactly what the Zig side
has to build by hand. That asymmetry is the point of the exercise.

### Zig library (`zig/`)

Hand-built core, C/asm libraries for the heavy pieces (Dominic's
direction: use proven C and assembly libraries, don't build all
from scratch):

- Serving path, selected at startup in this order: mTLS (OpenSSL)
  when cert flags are given → hand-built io_uring loop when the
  ring can be created → epoll event loop (`event_loop.zig`:
  round-robin fairness budgets, pooled connection structs/buffers,
  backpressure, SIMD newline scan) → threaded `std.Io` server only
  with explicit `--threaded`. QUIC (ngtcp2) starts best-effort with
  `--quic` and never takes over from TCP.
- `actor.zig` / `supervisor.zig` — actor runtime (mailbox,
  spawn/send/link/monitor) and supervision trees with restartable
  factories. `scheduler.zig` — work-stealing scheduler (stealing
  proven in tests). `lockfree.zig` — MPMC queue + SPSC ring.
- `wal.zig` — group commit: write before reply, fdatasync at most
  every 2 ms / 128 records / 64 KiB; replay ignores a torn tail.
  `snapshot.zig` — SNAP1 format, SHA-256 digest, atomic rename.
  `lsm.zig` — RocksDB C API for LSM-tree storage.
- `gossip.zig` — SWIM-lite (UDP + TCP fallback), peer table in a
  `MultiArrayList`, per-peer ack history in a `BitStack`, fan-out
  via `std.Io` `Group`/`Batch`. `crdt.zig` — G-Counter + OR-Set.
- `simd.zig` — hand-built `@Vector` hash on the WAL path +
  OpenSSL EVP SHA-256 (assembly-backed). `numa.zig` — topology from
  `/sys`, `mbind` via syscall, single-node fallback.
  `tls.zig` — OpenSSL mTLS. `quic.zig` / `dpdk.zig` / `ebpf.zig` /
  `gpu.zig` — see the capability matrix; scaffold or planned, and
  labelled as such in code.

One honest find: `std.Io.Evented` (io_uring fibers) does not
compile in Zig 0.17.1 — its Uring implementation references
`Operation.net_accept`, which does not exist in `std.Io.Operation`
(verified locally). Even once fixed, fiber-per-connection reserves
a 60 MiB virtual stack per fiber in 0.17.1, which cannot reach
500k. The `std.Io` primitives that do work — `Future`, `Group`,
`Select`, `Batch`/`Operation` on the Threaded implementation — are
used for snapshots and gossip fan-out; the state-machine event
loops are the scale path.

## Capability matrix

Kind: **hand-built** = written here; **C-lib** = proven C/asm
library via Zig `@cImport`; **built-in** = comes with the BEAM/OTP;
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

## Build and run

```sh
# Zig (needs Zig 0.17.1)
cd zig && zig build -j2
./zig-out/bin/beat-zig --port 5555 --data-dir /tmp/beat-zig
# flags: --peers host:port,... --node <name>
#        --tls-cert/--tls-key/--tls-ca  --quic  --no-uring
#        --epoll  --threaded  --snapshot-secs <n>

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

One harness (`bench/`, Python stdlib asyncio — glue code, not part
of either implementation) runs the same workload against both
sides: same machine, same parameters, sequentially. Workloads:
`mixed` (PING/SET/GET/INCR/ADDSET/HASSET rotation) and `ping`.
Metrics: connections held, ops/sec, p50/p99/max latency, errors,
server max RSS. A missing implementation exits nonzero — no hollow
green runs, no invented numbers.

```sh
# Fixed scale
python3 bench/compare.py --connections 1000 --duration 10 --workload mixed
python3 bench/compare.py --connections 1000 --duration 10 --workload ping

# Connection ramp: cumulative levels, held/ops/latency/RSS/errors per
# level, failures classified client-side (fd/ephemeral ports) vs
# server-side (refused/reset/exit); reports the ceiling reached
python3 bench/compare.py --ramp 100,500,1000 --duration 2 --workload mixed
python3 bench/compare.py --ramp 1000,5000,10000,20000 --duration 5 --workload mixed  # CI

# Self-healing checks
python3 bench/run.py --impl zig --kill-test --port 5555 --data-dir /tmp/bench-zig
python3 bench/run.py --impl erlang --failover --port 5556 --data-dir /tmp/bench-erl
```

`--connections` and ramp levels accept up to 1,000,000 for real
hardware. Local runs default to 1000 connections / 10 s — this VM
(4 CPUs, ~900 MB free RAM, shared with other services) cannot do
500k. Results live in `bench/results/` (committed headline runs),
in CI run artifacts, and in `bench/STATUS.md`.

### Headline results — CI connection ramp (2026-12-11)

GitHub Actions run
[48763426925](https://github.com/psrockstar098/beat-erlang/actions/runs/48763426925)
(commit `c205004`): mixed workload, 5 s measured per level,
connections cumulative (connections opened for one level stay open
for the next), both impls identical parameters, run sequentially.
Both held every level.

Zig:

| Held | Ops/sec | p50 | p99 | Connect errors | Measure errors | Server max RSS |
|---:|---:|---:|---:|---:|---:|---:|
| 1000 | 51125.8 | 19.117 ms | 27.956 ms | 0 | 0 | 21.9 MB |
| 5000 | 50081.5 | 97.959 ms | 135.741 ms | 0 | 0 | 62.1 MB |
| 10000 | 51185.8 | 189.632 ms | 293.853 ms | 0 | 0 | 101.7 MB |
| 20000 | 51023.6 | 375.658 ms | 588.474 ms | 0 | 0 | 179.9 MB |

Erlang:

| Held | Ops/sec | p50 | p99 | Connect errors | Measure errors | Server max RSS |
|---:|---:|---:|---:|---:|---:|---:|
| 1000 | 10092.9 | 77.766 ms | 225.726 ms | 0 | 0 | 87.1 MB |
| 5000 | 5734.3 | 816.156 ms | 1785.705 ms | 0 | 0 | 139.1 MB |
| 10000 | 7241.5 | 475.051 ms | 4201.523 ms | 0 | 0 | 200.1 MB |
| 20000 | 2562.0 | 552.067 ms | 5049.232 ms | 0 | 15856 | 979.2 MB |

Zig's throughput is flat (~51k ops/s) across all four levels with
0 errors; its ceiling is above 20,000 and not measured — one
client IP caps out around ~28k ephemeral ports per destination, so
this ramp cannot find the server ceiling. Erlang held 20,000
connections but broke under load there: 15,856 measure errors,
p99 over 5 s, ~979 MB RSS, limiting factor classified as the
server, not the client. Which Zig network path ran on the CI
runner (io_uring vs epoll) is not recorded in the run log, so it
is not claimed here; epoll is the measured path on this VM.

Earlier CI run at a fixed scale, for the record: run
[48757413507](https://github.com/psrockstar098/beat-erlang/actions/runs/48757413507)
(2026-12-11, mixed workload, 1000 connections, 10 s): Zig 42633
ops/s, p99 33.8 ms, RSS 23.9 MB vs Erlang 17039.7 ops/s, p99
132.1 ms, RSS 103.6 MB, 0 errors both. Different parameters from
the ramp above (fixed 1000 vs cumulative levels, 10 s vs 5 s), so
the two runs are not directly comparable level-for-level.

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

Connection ramp (cumulative, mixed, 2 s/level) —
`bench/results/20261211-094550.*`. Both held every level; the
ceiling is above 1000, not measured here:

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
round-robin fairness budgets and pooled connection buffers
(io_uring probed first, blocked here); fsync-per-mutation (WAL +
RocksDB sync) → WAL group commit (write before reply, fdatasync at
most every 2 ms; RocksDB sync off, WAL is the durability barrier);
allocation-heavy `execute` → `executeInto` with fixed token array
and reusable output buffers; capacity-retaining values; cached
G-Counter totals; O(1) OR-Set membership; `smp_allocator`;
ReleaseFast by default (the first build was Debug).

Durability semantics of group commit, explicit: an acknowledged
write survives process `SIGKILL` immediately (the WAL `write()`
happens before the reply is sent — kill-test above proves it). The
power-loss window is at most ~2 ms plus one fdatasync duration.
Erlang syncs `disk_log` per mutation, so Erlang has the stronger
power-loss story and pays for it in throughput; that trade is
stated, not hidden.

## Honest limits

- **Zig wins this benchmark now** — on this VM at 1000 connections
  (~2.9x Erlang's mixed throughput, ~3x better p99, ~3x less
  memory) and in the CI ramp to 20,000 held connections. Ping
  locally is closer (1.5x) and likely client-bound: the Python
  asyncio load generator is part of every latency number here
  (p50 of 72 ms at 13k ops/s is queueing in the client+server
  system, not server service time).
- **This does not prove 500k–1M connections**, and it does not
  prove the io_uring path, which cannot run on this VM (sandbox
  blocks `io_uring_setup`, EPERM); epoll carried the local numbers,
  and which path ran on the CI runner is not in the run log, so it
  is not claimed.
- **Erlang still wins where Erlang wins:** process isolation (a
  memory bug in Zig can kill the whole server; a crashed BEAM
  process cannot), preemptive fairness, hot code upgrades, and
  per-mutation power-loss durability (above). Supervision and
  distribution are built here, not beaten.
- **GPU is planned only** — no GPU on this VM, no CUDA/HIP runtime;
  `gpu.zig` is a design doc with an honest status test, not a fake
  implementation. Same for eBPF (needs CAP_BPF + XDP NIC). DPDK
  and QUIC are C-library scaffolds, wired and called live, blocked
  by this environment (VFIO / missing crypto backend), with TCP
  fallback carrying real traffic.
- **Variance:** this is a shared VM (load average was 11.9 on 4
  CPUs during the pre-optimization runs). Treat single runs as
  indicative; result files for every run are in `bench/results/`.
- **Bad runs are kept:** the `/tmp`-full run, the harness-bug run,
  and the first optimized run that collapsed (7 ops, 56k errors —
  uninitialized pooled connection structs, fixed) are documented in
  `bench/STATUS.md`, not hidden.

### What a true 500k–1M connection test needs

- A large server host (RAM/CPU/NIC) — GitHub Actions runners
  (4 vCPU / 16 GB) cannot hold 500k–1M connections; CI ramps
  1000→20000, levels a runner can survive. In run 48763426925 both
  sides held 20,000, Zig cleanly (0 errors) and Erlang with 15,856
  measure errors. Zig's ceiling is above 20,000 and unmeasured.
- Multiple client IPs or multiple load-generator machines separate
  from the server: one client machine/process/source IP cannot open
  500k connections to one server IP:port — ephemeral ports run out
  around ~28k per destination (32768–60999 range), and fd limits
  bind first. A client-limited ramp level does not prove a server
  ceiling, and the harness output says so.
- Raised fd limits on both sides, and sysctl tuning (ephemeral
  ports, somaxconn/backlog, TCP memory, TIME_WAIT, conntrack, NIC
  queues).
- The old Zig threaded-per-connection model will not scale there
  (500k threads). The epoll state-machine loop is built for it
  (~7 KB RSS per connection at 1000, mostly buffers + kernel), and
  the io_uring path is the other candidate — both still unproven
  at that scale until run on real hardware. This VM (4 CPUs,
  ~900 MB free, fd limit 4096) verifies ramp mechanics at
  100/500/1000 only.

## Environment notes (this VM)

- Ubuntu 24.04, 4 CPUs, ~900 MB free RAM, no GPU, single NUMA node.
- `/tmp` is a 512 MB tmpfs: bench data lives there because fsync is
  ~0.0 ms on tmpfs vs ~12.7 ms median on the workspace disk (Erlang
  syncs per mutation; Zig group-commits its WAL). Keep `/tmp`
  scratch clean or the runs fail with `enospc` (seen 2026-12-11).
  `bench/compare.py` removes stale run dirs first.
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
happened once, when config paths were absolute VM paths) cannot
pass silently again. Workflow file edits go through the GitHub web
UI: the CLI token lacks the `workflow` scope.

## Layout

```
apps/erlang/   OTP reference (see Architecture). Plain erlc + Makefile.
zig/           The library (see Architecture). STATUS.md has verify commands.
bench/         Harness (compare.py fixed/ramp, run.py kill-test/failover),
               results/, STATUS.md.
.github/workflows/bench.yml   CI (see "CI" above).
```

## Status

- Zig: `zig build` passes (ReleaseFast default); 31/31 unit tests
  pass; live smoke checks pass. See `zig/STATUS.md`.
- Erlang: `make` clean; 11/11 eunit tests pass; live SIGKILL,
  replication, mTLS, and two-node distribution verified. See
  `apps/erlang/STATUS.md`.
- Bench: harness verified against a reference server; real runs
  above. See `bench/STATUS.md`.
- License: MIT.
