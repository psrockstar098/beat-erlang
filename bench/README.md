# beat-erlang benchmark harness

Measures both implementations of the distributed key-value/echo TCP service
with the same load generator, same parameters, same metrics. Python 3.12,
**stdlib only** (`asyncio`, no third-party deps). Real numbers only — a
missing or unbuilt server is reported as skipped, never faked.

## Files

| File | What it is |
|---|---|
| `run.py` | The harness: starts a server, generates load, reports JSON |
| `compare.py` | Runs both impls identically, writes `results/<stamp>.json` + `.md` |
| `config.json` | Server start commands, default ports, defaults |
| `dryrun_server.py` | Tiny (~100-line) reference server, used only to prove the harness works |
| `results/` | Timestamped comparison outputs |

## The program under test

A TCP service, line-delimited commands ending `\n`, one-line replies,
default port 5555. `PING` → `+PONG`, `SET k v` → `+OK`, `GET k` → `$v`/`$-1`,
`DEL k` → `:1`/`:0`, `INCR k` → `:<int>`, `ADDSET`/`HASSET` for sets,
`CRASH` kills only that connection's actor, `QUIT` closes. Errors: `-ERR …`.
Each server prints exactly `listening on 0.0.0.0:<port>` on stdout when ready.

## How to run

```bash
# one impl, load test (1000 connections, 10 s, mixed workload)
python3 bench/run.py --impl zig --connections 1000 --duration 10 \
    --port 5555 --data-dir /tmp/bench-zig
python3 bench/run.py --impl erlang --connections 1000 --duration 10 \
    --port 5556 --data-dir /tmp/bench-erl

# ping-only workload
python3 bench/run.py --impl zig --workload ping --connections 500 \
    --duration 10 --port 5555 --data-dir /tmp/bench-zig

# crash-recovery test: SIGKILL, restart, check the key survived
python3 bench/run.py --impl zig --kill-test --port 5555 --data-dir /tmp/bench-zig
python3 bench/run.py --impl erlang --kill-test --port 5556 --data-dir /tmp/bench-erl

# failover test: two nodes, kill A, watch B serve the key
python3 bench/run.py --impl zig --failover --port 5555 --data-dir /tmp/bench-zig
python3 bench/run.py --impl erlang --failover --port 5556 --data-dir /tmp/bench-erl

# both impls, identical parameters, comparison table + files
python3 bench/compare.py                       # defaults: 1000 conn, 10 s
python3 bench/compare.py --connections 500 --duration 20 --workload ping

# dry run against the built-in reference server (proves the harness works)
python3 bench/run.py --impl dryrun --connections 200 --duration 5 \
    --port 5599 --data-dir /tmp/bench-dryrun
```

## What each metric means

| Metric | Meaning |
|---|---|
| `connections_requested` | N passed to `--connections` |
| `connections_held` | Peak concurrent connections actually established (lower than requested = the server or OS refused some; connection failures are also counted in `errors`) |
| `ops_total` | Completed request/reply round trips during the run |
| `ops_sec` | `ops_total / duration_s` |
| `p50_ms` / `p99_ms` / `max_ms` / `mean_ms` | Round-trip latency percentiles of completed ops |
| `errors` | Failed connects, timeouts, dropped connections, `-ERR` replies |
| `server_max_rss_mb` | Peak resident memory of the server process (`VmHWM` from `/proc/<pid>/status`), sampled every 250 ms |
| `duration_s` | Actual measured wall time of the load phase. It can exceed the requested duration slightly: workers stop starting new ops at the deadline, but the run waits for in-flight ops to finish, so a slow server stretches it (seen in dry-run: 12.48 s for a 10 s request) |
| `recovery_ms` / `time_to_first_ping_ms` | (kill-test) time from restart to first successful `PING` |
| `data_survived` | (kill-test) whether `GET` after restart returns the pre-kill value |
| `failover_ms` | (failover) time from killing node A until node B serves the key |
| `key_visible_on_b` | (failover) whether the key ever appeared on node B within 30 s |

## Honest limits of this VM

- **4 CPUs, ~900 MB free RAM, no GPU.** The default 1000 connections / 10 s
  is what this box can do without the harness itself becoming the bottleneck.
  The 500k-connection target in the spec is **not testable here** — that
  needs a bigger machine (and a server that can actually hold that many
  sockets; the OS file-descriptor limit matters too).
- The load generator runs in the same VM as the server, so at high
  connection counts the client and server compete for the same 4 CPUs.
  Latency numbers at the top end partly measure that contention.
- `server_max_rss_mb` is sampled, not continuous — a brief spike between
  250 ms samples can be missed.
- Failover assumes the impl accepts `--peers 127.0.0.1:<port>` and
  replicates writes to the peer. If an impl does not support peers, the
  failover run will report `key_visible_on_b: false` honestly rather than
  pretend replication happened.
- `dryrun` is a reference implementation for harness verification only.
  Its numbers prove the harness measures; they are not a contender result.

## Connection ramp mode

```sh
# cumulative levels: connections opened for one level stay open
python3 bench/compare.py --ramp 100,500,1000 --duration 2 --workload mixed
# CI-survivable levels on a GitHub runner
python3 bench/compare.py --ramp 1000,5000,10000,20000 --duration 5 --workload mixed
# --connections and ramp levels accept up to 1,000,000 for real hardware
python3 bench/compare.py --connections 500000 --duration 30 --workload mixed
```

Each level reports held connections, ops/sec, p50/p99/max latency,
connect errors, measure errors, server RSS, and a limiting factor.
Failures are classified client-side (fd exhaustion `EMFILE`/`ENFILE`,
ephemeral-port exhaustion `EADDRNOTAVAIL`) vs server-side
(`ECONNREFUSED`/`ECONNRESET`, process exit, `-ERR` replies) vs
ambiguous timeouts. When the client is the limit, the output says so;
a client-limited level does not prove the server ceiling. The harness
raises its own fd soft limit toward the hard limit where possible and
reports both, plus the ephemeral-port range.

Honest limits: one load-generator process/source IP to one
destination IP:port is bounded by fd limits and ~28k ephemeral ports
(32768-60999). GitHub runners (4 vCPU / 16 GB) cannot hold 500k-1M
connections; CI ramps to 20000 and reports the ceiling reached. A
true 500k-1M run needs a large server host, multiple client IPs or
load-generator machines, raised fd limits, and sysctl tuning
(ephemeral ports, somaxconn, TCP memory, TIME_WAIT, conntrack, NIC
queues) on both sides.
