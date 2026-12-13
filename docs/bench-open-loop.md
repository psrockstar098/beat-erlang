# Open-loop bench mode and the quiet latency run

## Why

The headline ramp is closed-loop: each connection sends its next
request only after the previous reply. That is coordinated
omission — when the server stalls, the client politely offers
less load, so the stall disappears from the latency numbers and
only shows up as lower ops/s. The old harness also kept a 200k
reservoir sample of latencies and reported only p50/p99, so
p99.9 was not measured at all. And the CI job runs the compare,
the protocol bench, and the 500k attempts back to back on a
shared runner, so its latency columns are measured through
TIME_WAIT/conntrack pollution from earlier phases.

## Open-loop mode

`bench/bench.cpp` now takes:

- `--rate R` — offer R requests/sec, scheduled at intended send
  times `start + i/R`, whether or not earlier replies arrived.
- `--rate-per-conn X` — offer `X * held target` requests/sec per
  ramp level (mutually exclusive with `--rate`).
- `--late-ms M` (default 10) — a send whose actual time lags its
  intended time by more than M counts as late.
- `--max-lag-ms M` (default 1000) — a slot the client reaches
  later than this is dropped as stale instead of being burst-sent
  as catch-up load.

With `--connections N` and no `--ramp`, open-loop runs as a
single held level (same JSON shape as a ramp level); fixed mode
stays closed-loop. `--rate` does not apply to
`--kill-test`/`--failover`.

Per level, JSON and markdown report:

| Field | Meaning |
|---|---|
| `offered` | scheduled slots in the window |
| `sent` | slots actually handed to a socket |
| `completed` | replies received (including during drain) |
| `late` / `late_sends` | sent with send lag > `--late-ms` |
| `dropped` | offered but never sent; split into `dropped_no_idle` (every connection already at pipeline depth), `dropped_stale` (lag > `--max-lag-ms` or window ended), `dropped_send_error` |
| `completed_after_deadline` | replies that landed in the drain window |
| `in_flight_at_end` | sent, still unanswered when drain ended |

Invariant: `offered == sent + dropped`.

Three latencies, each p50/p99/p99.9/max/mean:

- **service** (`p50_ms`, `p99_ms`, `p99_9_ms`, also `service_*`):
  reply − actual send. The legacy field names keep this meaning.
- **corrected** (`corrected_*`): reply − intended send. This is
  the coordinated-omission-corrected number; a stall the client
  waited through is inside it.
- **send lag** (`send_lag_*`): actual − intended send, for sent
  slots. This is the load generator grading itself; if send-lag
  p99 is large, the client could not keep the schedule and the
  corrected numbers are partly client queueing.

All latencies go through a log-bucket histogram (0.5% buckets,
percentiles return the bucket upper bound, so ≤0.5% high) over
every completed op — no reservoir sample — in closed-loop mode
too, which gains `p99_9_ms` the same way. Closed-loop corrected
latency equals service latency by construction and is labelled
`load_mode: closed_loop`; open-loop levels are labelled
`open_loop` with `offered_rate` recorded. Open-loop `ops_sec` is
completions per offered window (drain excluded); closed-loop
keeps the legacy wall-clock denominator.

Bounded concurrency is deliberate: a slot is sent only on a
connection below pipeline depth (default 1 outstanding). When
the server falls behind, connections fill up and further slots
drop as `dropped_no_idle` instead of queueing unboundedly in
client memory. Offered load above what held connections ×
pipeline can carry therefore shows up as drops, which is the
honest signal to raise connections/pipeline or lower the rate.

## Quiet run

`bench/run-quiet-open-loop.sh` is the latency proof run: nothing
else loads the box, one impl at a time, fresh server per impl.
It holds 50k/100k/150k/200k connections (cumulative) and offers
1 request/sec per held connection (50k offered ops/s at the 50k
level, 200k at the 200k level) for 10 s per level, mixed
workload, zig-multi vs Erlang by default. `IMPLS`, `LEVELS`,
`DURATION`, `RATE_PER_CONN`, `WORKLOAD` override. Results land
in `bench/results/quiet-open-loop-<label>.json/.log` as each
impl finishes, plus `quiet-open-loop-summary.md/.json`; a failed
or skipped impl is recorded in the summary and the script exits
nonzero.

CI trigger without editing the workflow (the gh token lacks
workflow scope): when the CI compare invocation in
`bench/run.sh` sees `bench/quiet-open-loop.marker` in the
checkout (or `BEAT_QUIET_OPEN_LOOP=1`), it runs **only** the
quiet script — no headline compare, protocol bench, or 500k
attempts first — so the box is quiet and the kernel fresh. The
marker is one-shot: commit it to get a quiet run, remove it
afterwards so normal pushes return to the headline compare. If
an impl fails, the summary is still printed and the step exits
0 so the artifact upload (which has no `if: always()`) preserves
the evidence; the failure is stated in the log and summary, and
a run with no summary at all fails the step.

## Honest limits

- Client and server still share one machine. Send-lag and
  client-CPU columns say when the generator is the limit.
- "Actual send" is the queue-to-socket attempt time; a partial
  write finishing later is not separately timestamped.
- No warmup window: the first level includes a cold-ish server;
  later levels inherit a warm one. A 0.25 s lead-in keeps
  thread-start skew out of the first slots' send lag.
- Compare within one run only; CI runner variance is real.
