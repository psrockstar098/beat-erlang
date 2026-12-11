# beat-erlang benchmark harness

Measures both implementations of the distributed key-value/echo TCP
service with the same load generator, same parameters, same metrics.
C++17, **stdlib + POSIX only** (epoll client, multiple threads). The
Python harness was replaced on 2026-12-11 because the client was the
bottleneck: ramp ops/s measured the load generator, not the server.
Measurement semantics (workload, ramp levels, error classification,
JSON fields) are preserved so results stay comparable; new fields
add server/client CPU and bytes-per-connection. Real numbers only —
a missing or unbuilt server is reported as skipped, never faked.

Headline ramp starts at **50k connections**: 50000, 100000, 200000.
One source IP caps ~28k ephemeral ports per destination, so above
20k connections the client auto-binds across 127/8 loopback aliases
(127.0.0.1, 127.0.0.2, ...; Linux treats all of 127/8 as loopback).
Compare mode gives each impl its own source range
(127.0.x / 127.1.x / 127.2.x) so TIME_WAIT sockets from the previous
impl cannot exhaust the next impl's port space. Erlang is launched
with `ERL_FLAGS="+Q 1048576"` (see `config.json`) so OTP's default
65536-port limit does not cap the ramp before the server does; Zig
raises its own fd limit. The harness raises its fd soft limit
toward the hard limit and reports both; when the target exceeds
the hard limit (CI runners cap it at 65536) it raises the hard
limit directly or re-execs under `sudo prlimit` where passwordless
sudo exists, so client and server children inherit the headroom.
Where neither works it runs capped and the results record the fd
limit as evidence.

## Files

| File | What it is |
|---|---|
| `bench.cpp` | The harness: load generator, ramp, kill-test, failover, compare, dryrun reference server |
| `run.sh` | Builds `bench/bench` with g++ if stale, then execs it |
| `config.json` | Server start commands, default ports, defaults |
| `results/` | Timestamped comparison outputs (JSON + markdown) |

## The program under test

A TCP service, line-delimited commands ending `\n`, one-line replies,
default port 5555. `PING` → `+PONG`, `SET k v` → `+OK`, `GET k` → `$v`/`$-1`,
`DEL k` → `:1`/`:0`, `INCR k` → `:<int>`, `ADDSET`/`HASSET` for sets,
`CRASH` kills only that connection's actor, `QUIT` closes. Errors: `-ERR …`.
Each server prints exactly `listening on 0.0.0.0:<port>` on stdout when ready.

## How to run

```bash
# headline comparison: zig-single, zig-multi, zig-vm, Erlang, 50k+ ramp
bash bench/run.sh compare
bash bench/run.sh compare --ramp 50000,100000,200000 --duration 5 --workload mixed

# one impl, fixed load (default 50000 connections, 10 s, mixed)
bash bench/run.sh run --impl zig --workers 1 --port 5555 --data-dir /tmp/bench-zig
bash bench/run.sh run --impl erlang --port 5556 --data-dir /tmp/bench-erl

# pipelined client (labelled in output; default pipeline 1 = one
# request at a time per connection, comparable with history)
bash bench/run.sh run --impl zig --connections 50000 --pipeline 32 \
    --port 5555 --data-dir /tmp/bench-zig

# crash-recovery test: SIGKILL, restart, check the key survived
bash bench/run.sh run --impl zig --kill-test --port 5555 --data-dir /tmp/bench-zig
bash bench/run.sh run --impl zig --vm --kill-test --port 5555 --data-dir /tmp/bench-zig-vm
bash bench/run.sh run --impl erlang --kill-test --port 5556 --data-dir /tmp/bench-erl

# failover test: two nodes, kill A, watch B serve the key
bash bench/run.sh run --impl zig --failover --port 5555 --data-dir /tmp/bench-zig
bash bench/run.sh run --impl zig --vm --failover --port 5555 --data-dir /tmp/bench-zig-vm
bash bench/run.sh run --impl erlang --failover --port 5556 --data-dir /tmp/bench-erl

# harness self-test against the built-in reference server
# (small scale on purpose: proves the harness measures, not a result)
bash bench/run.sh run --impl dryrun --connections 200 --duration 3 \
    --port 5599 --data-dir /tmp/bench-dryrun
```

## What each metric means

| Metric | Meaning |
|---|---|
| `connections_requested` / `target_connections` | Connections asked for |
| `connections_held` | Connections actually established and held (lower = refused; failures also counted in errors) |
| `ops_total` / `ops_sec` | Completed request/reply round trips; ops/sec over the measured window (ramp includes drain, so drain cannot inflate it) |
| `p50_ms` / `p99_ms` / `max_ms` / `mean_ms` | Round-trip latency of completed ops (reservoir sample, cap 200k/thread) |
| `connect_errors` / `errors` | Failures split client vs server vs ambiguous, by category |
| `server_max_rss_mb` | Peak server RSS (`VmHWM`), sampled every 250 ms |
| `idle_baseline` | Server RSS + CPU at 0 connections, 1 s window before the run |
| `bytes_per_conn` | (RSS after measure − idle RSS) / peak held connections |
| `server_cpu_pct` / `client_cpu_pct` | CPU over the measure window from `/proc/<pid>/stat` / getrusage; 100% = one core |
| `ops_per_core` | ops/sec divided by server cores consumed |
| `recovery_ms` | Kill-test: restart to first successful `PING` |
| `data_survived` | Kill-test: `GET` after restart returns the pre-kill value |
| `failover_ms` / `key_visible_on_b` | Failover: kill A to B serving the key; whether it appeared within 30 s |
| `limiting_factor` | `client` / `server` / `ambiguous` / `none`, from error classification; CPU columns are the evidence for client-bound vs server-bound |

## Connection ramp mode

Cumulative levels: connections opened for one level stay open for
the next. Connects go in batches of 500, waiting for each batch to
complete (15 s batch deadline), so the client never SYN-floods the
server into fake failures; connect-phase failures are reported
separately from measure-phase errors. A level that cannot be fully
established ends the ramp and is reported as the ceiling with its
limiting factor. Client-side limits (fd exhaustion `EMFILE`/`ENFILE`,
ephemeral-port exhaustion `EADDRNOTAVAIL`) are labelled client, not
server. `--connections`/ramp levels accept up to 1,000,000 for real
hardware; `--source-ips` / `--source-ip-base` override alias binding.

## Honest limits

- **This VM cannot run the headline ramp**: fd hard limit is 4096
  (cannot be raised here), 4 shared CPUs (~1.5 CPU quota), ~1.6 GB
  RAM available. Local runs are harness verification at small scale;
  the 50k+ numbers come from CI (4 vCPU / 16 GB runner) or bigger
  hardware. Erlang is not installed on this VM; it runs in CI.
- Client and server share the machine, so at 50k+ they compete for
  CPU and kernel socket-buffer memory. CPU columns show who is
  saturated; a level where client CPU saturates first is
  client-bound and says so.
- `server_max_rss_mb` is sampled, not continuous — a brief spike
  between 250 ms samples can be missed. CPU% is `/proc` tick
  accounting (100 Hz), so short windows have ~1% resolution.
- A true 500k–1M test still needs a large server host, multiple
  client IPs or load-generator machines, and sysctl/fd tuning
  (ephemeral ports, somaxconn, TCP memory, TIME_WAIT) on both sides.
  The alias binding here gets one machine to 200k; it does not
  repeal kernel memory limits.
- `dryrun` is a reference implementation for harness verification
  only. Its numbers prove the harness measures; they are not a
  contender result.
