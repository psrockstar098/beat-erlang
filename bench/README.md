# Benchmark harness

One C++ load generator measures all four variants (Zig single, Zig multi,
Zig VM, Erlang) with identical parameters, one at a time. Real numbers
only: a missing server is reported skipped, never faked.

## What it measures

The six required tests, per ramp level:

| Test | Numbers |
|---|---|
| Scalability | Ramp 1k → 5k → 10k → 30k → 50k → 80k → 100k → 150k → 200k → 350k connections, cumulative (levels stay open) |
| Concurrency | Connections held vs target; connect errors counted separately |
| Load | Ops/sec over the measured window |
| Performance | p50 / p99 / max round-trip latency |
| CPU | Server and client CPU% (100% = one core), ops per core |
| Memory | Peak server RSS, bytes per connection vs idle baseline |

Plus two self-healing tests: **kill-test** (SIGKILL, restart, key must
survive; reports recovery ms) and **failover** (two nodes, kill A, B must
serve the key; reports failover ms).

## Run

```sh
bash bench/run.sh compare                     # all four, 1k..350k ramp (see below)
bash bench/run.sh compare --duration 5 --workload mixed
bash bench/run.sh run --impl zig --workers 1 --port 5555 --data-dir /tmp/bz
bash bench/run.sh run --impl zig --vm --kill-test --port 5555 --data-dir /tmp/bz
bash bench/run.sh run --impl erlang --failover --port 5556 --data-dir /tmp/be
```

Workload `mixed` rotates PING/SET/GET/INCR/ADDSET/HASSET; pipeline 1 = one
request at a time per connection (default). Measure window: 2 s per level
below 50k, 5 s per level at 50k and above — identical for every variant,
recorded per level as `measure_duration_s`. Results land in `bench/results/`
as JSON + markdown, rewritten after every variant (`complete: false` until
the last one lands, so a killed run still leaves the finished variants'
numbers). CI runs `compare` on every push to main and uploads the results
as an artifact; the workflow's hardcoded 50k/100k/200k ramp argument is
rewritten to the full ramp by `bench/run.sh` (the gh token cannot edit
workflows), the compare runs first on a fresh kernel, and the separate
500k attempts follow while the time budget allows.

## How to read results

- **Held < target** = the ceiling was hit at that level; the ramp stops and
  says so. `limiting_factor` says whether client, server, or ambiguous.
- **Connect errors vs measure errors** are split: failing to accept is a
  different failure from failing under load.
- **Latency at pipeline 1 is queueing arithmetic** (held ÷ ops/s). Compare
  throughput, errors, CPU, and bytes/conn first.
- **Client CPU near saturation** means the load generator is the limit, not
  the server. Client and server share the machine.
- **Compare within one run only.** CI runner variance is 20–40% between runs.

## How it reaches 350k on one machine

One source IP caps at ~28k ephemeral ports, so above 20k connections the
client binds across 127/8 loopback aliases; each variant gets its own range
so TIME_WAIT sockets can't starve the next one. Connects go in batches of
500 with a 15 s batch deadline (5000 / 60 s above 200k) — no SYN-flood fake
failures. The harness raises its fd limit (sudo prlimit re-exec on CI) and
records it in the results. 350k sits below the ~400k-held connect cliff
measured on the CI runner; above it, connects slow to ~250 s per extra
25k held regardless of impl — a shared-box kernel wall, not a server
ceiling.

## Honest limits

- The dev VM (fd hard limit 4096) cannot run the headline ramp; 50k+ numbers
  come from CI (4 vCPU / 16 GB) or bigger hardware.
- RSS is sampled every 250 ms; a brief spike can be missed.
- A true 500k–1M test needs a large server host, multiple load-generator
  machines, and sysctl/fd tuning on both sides.
- `dryrun` is a reference server for harness self-test only. Its numbers
  prove the harness measures; they are not a contender result.

History and bad runs: `bench/STATUS.md`.
