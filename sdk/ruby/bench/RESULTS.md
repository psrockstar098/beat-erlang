# BEAT Ruby SDK vs raw Ruby socket — measured 2026-12-13

Harness: `bench/bench.rb`. Raw is competent hand-written Ruby
(`TCPSocket` + `TCP_NODELAY`, prebuilt frozen lines, `gets` +
first-byte check / slice parse). Same server for both sides
(`beat-zig` multi-worker epoll, `--no-wal`, built from beat-erlang
`94ea651`), Ruby 3.2.3, paired interleaved bursts, alternating order,
median ops/s.

**Conditions, honestly:** the shared dev VM was running many other
agent lanes throughout. Load average was 39–53 at the start of the
full run, peaked above 300 mid-run, and was 88–294 during the quick
run (1.5-CPU quota). Absolute ops/s are load-depressed and swing
wildly between runs (e.g. HASSET −57% in one run, +0.4% in the
other; SET raw at 76 ops/s in the full run is a load artifact, not a
client property). Compare raw vs SDK within a run only, and
re-measure on a quiet box before quoting any number. Held/errors are
the solid numbers.

## Full run (9 rounds × 600-op bursts; ramp to 500)

| Workload | raw ops/s | SDK ops/s | SDK vs raw |
|---|---:|---:|---:|
| PING | 589 | 535 | −9.0% |
| GET hit | 395 | 345 | −12.7% |
| GET miss | 293 | 142 | −51.6% |
| SET | 76 | 227 | +198.0% (load artifact) |
| DEL distinct | 937 | 485 | −48.2% |
| INCR same key | 881 | 557 | −36.8% |
| INCR distinct | 727 | 931 | +28.0% |
| ADDSET distinct member | 653 | 760 | +16.5% |
| HASSET | 1,740 | 1,748 | +0.4% |
| mixed (set/get/incr/hasset) | 1,628 | 1,933 | +18.8% |
| pipeline depth 10 | 7,530 | 5,783 | −23.2% |
| pipeline depth 100 | 61,098 | 55,132 | −9.8% |
| pipeline mixed 100 | 48,953 | 26,751 | −45.4% |

SDK faster on 5/13.

Concurrent mixed (pool vs own-socket threads, 12k ops/level):
raw ahead at 10 threads (2,385 vs 1,663), near-tied at 50
(3,192 vs 3,122) and 100 (3,065 vs 2,859), 0 errors both.

Ramp (20 mixed ops/connection): both held every level
10/50/100/250/500, 0 errors. SDK ahead at 50 (2,747 vs 2,320),
100 (4,152 vs 3,078) and 250 (3,071 vs 2,593); tied at 500
(2,741 vs 2,775, p50 1.39 vs 1.64 ms, p99 ~1.1 s both — CPU
starvation queueing). Client RSS at 500 conns: SDK 526 MB vs raw
528 MB (Ruby thread stacks dominate; ~1 MB/conn either way).

## Quick run after pipeline/single-op optimization (7 × 400)

Inline integer parsing + preallocated pipeline results + flattened
single-op path landed between the runs. SDK faster on 3/13 this
time, but the shape moved: pipeline depth 100 went to the SDK
113,959 vs 66,494 (+71%), SET +23%, INCR same key +52%; raw took
PING/GET/DEL-distinct/INCR-distinct/ADDSET/HASSET/mixed and
pipeline depth 10 (−17%) and pipeline mixed 100 (−46%).
Concurrent: raw ahead at 10/50, SDK ahead at 100 (4,887 vs 3,759,
p50 0.65 vs 1.71 ms). Ramp 10/50/100 held, 0 errors; SDK ahead
at 10, raw ahead at 50/100.

## Verdict

Honest lose on single-connection ops in these conditions: raw
`gets` (C-implemented buffered IO, first-byte check only) beats the
SDK's typed parse + validation/cache bookkeeping on most
single-op workloads, and pipeline mixed-100 (typed results for
every reply vs raw's first-byte check) is raw's clearest win.
The SDK wins or ties where its shape helps: repeated SET/INCR
(prepared-line cache), deep homogeneous pipelines after the inline
parser (depth 100), and several concurrent/ramp levels. Both held
500 connections with zero errors. None of these percentages should
be quoted off this VM; the harness is the deliverable, re-run it
quiet.
