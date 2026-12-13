# Bench results — REAL server (beat-zig, origin/main b84aa74)

2026-12-13, Node 24, shared VM under heavy contention from other
lanes (load average 6.3–8.2 during the runs; absolute ops/s are
depressed and move a lot between runs — ratios within a run are
the signal, and even those swung on pipeline shapes). Server:
`zig build -Dcpu=baseline` (ReleaseFast), default workers
(4, epoll multi-core), loopback. Raw baseline: prebuilt lines,
one socket per worker, FIFO waiter queue, string-split parser,
setNoDelay. Median of 3 interleaved rounds (2 for many-conn),
same op counts both sides. Two full runs, reported as-is:

| Shape | Run 1 SDK | Run 1 raw | ratio | Run 2 SDK | Run 2 raw | ratio |
|---|---:|---:|---:|---:|---:|---:|
| seq 1conn GET | 5,256 | 6,952 | 0.76× | 7,126 | 7,305 | 0.98× |
| seq 1conn SET | 5,425 | 5,991 | 0.91× | 7,297 | 5,744 | 1.27× |
| seq 1conn INCR | 6,170 | 4,770 | 1.29× | 10,119 | 9,629 | 1.05× |
| 1conn 256-concurrent GET | 180,613 | 25,987 | **6.95×** | 236,165 | 33,467 | **7.06×** |
| pipeline 10 mixed | 27,083 | 25,658 | 1.06× | 40,934 | 77,203 | 0.53× |
| pipeline 100 mixed | 99,583 | 133,571 | 0.75× | 60,814 | 62,869 | 0.97× |
| pool32 vs 32 raw sockets mixed | 7,308 | 7,711 | 0.95× | 6,469 | 7,217 | 0.90× |
| 128 conns × 150 GET | 13,352 | 12,970 | 1.03× | 14,318 | 16,828 | 0.85× |

SDK faster in 4/8 shapes (run 1) and 3/8 (run 2). The one stable,
large win is the idiomatic JS shape — concurrent promises on one
connection, where write coalescing turns 256 socket writes into
one (~7× both runs). Sequential single-op is near parity (run 2:
0.98–1.27×). Deep pipeline and pool/many-conn shapes trail the
prebuilt-line raw client by ~3–15% in run 2; pipeline-10 swung
1.06× → 0.53× between runs under contention, so no verdict there
until a quieter box.

Memory: bench process RSS 87.9 MB / 87.2 MB at end of run 1 / 2
(heapUsed 13.7 / 14.5 MB) — that is the whole Node process
running both sides plus 128-connection shapes, not SDK-only.
Per-shape RSS deltas (median round) were ~0 MB for both sides
except the 256-concurrent shape (SDK +3.7 / +6.1 MB, raw
+0 / +0.5 MB — the coalesced outbox + 256 pending promises);
deltas are GC-noisy and reported in the bench JSON output.

Reproduce: build the server, then
`BEAT_ADDR=127.0.0.1:5555 node bench/bench.mjs`.

## Re-run 2026-12-13 — merged protocol-extensions server, quiet VM

Same bench, server built from the merged tree (protocol extensions
+ JS SDK integration fixes), loopback, load ~1. One run, median of
interleaved rounds. Absolute numbers are not comparable with the
contended runs above; ratios are the signal.

| Shape | SDK | raw | ratio |
|---|---:|---:|---:|
| seq 1conn GET | 16,827 | 15,609 | 1.08× |
| seq 1conn SET | 13,449 | 14,263 | 0.94× |
| seq 1conn INCR | 13,435 | 14,559 | 0.92× |
| 1conn 256-concurrent GET | 550,014 | 49,372 | **11.14×** |
| pipeline 10 mixed | 108,557 | 114,748 | 0.95× |
| pipeline 100 mixed | 709,902 | 875,741 | 0.81× |
| pool32 vs 32 raw sockets mixed | 24,701 | 25,262 | 0.98× |
| 128 conns × 150 GET | 30,532 | 30,249 | 1.01× |

SDK faster in 3/8 shapes; concurrent-on-one-connection is the big
win (11.14× here, ~7× under contention), sequential/pool/many-conn
near parity, deep pipeline trails raw by ~19%. Bench process RSS
87.7 MB at end (both sides, as above).

## Improve pass 2026-12-13 — single-flight + bulk pipeline, contended VM

Changes: seq op on an idle connection is one write with no
queue/outbox/entry allocation; a pipeline is one bulk collector
parsing replies straight into the results array in a single chunk
loop; in-place reply parser (no line slice, manual int parse,
interned `+OK`/`+PONG`); reused `Batch` skips the payload compare
via `batch.version`; lazy per-client containers + hot GET/SET/INCR
line fields; `localAddress` source bind. Same bench, real server
(`--no-wal`, default workers, loopback), Node 24, shared VM under
heavy contention from other SDK lanes (load average ~8–11, seq
absolute ops/s ~3–4k vs 13–16k in the quiet run above — ratios
within a run are the signal and even those swung; two full runs
reported as-is). Errors 0 both sides, every shape.

| Shape | Run 1 SDK | Run 1 raw | ratio | Run 2 SDK | Run 2 raw | ratio |
|---|---:|---:|---:|---:|---:|---:|
| seq 1conn GET | 3,067 | 4,506 | 0.68× | 1,952 | 3,016 | 0.65× |
| seq 1conn SET | 3,547 | 3,702 | 0.96× | 3,998 | 1,740 | 2.30× |
| seq 1conn INCR | 3,573 | 3,897 | 0.92× | 4,067 | 3,461 | 1.18× |
| 1conn 256-concurrent GET | 110,108 | 12,295 | **8.96×** | 163,687 | 15,624 | **10.48×** |
| pipeline 10 mixed | 21,042 | 18,163 | 1.16× | 22,716 | 16,571 | 1.37× |
| pipelineBatch 10 mixed | 43,280 | 16,682 | 2.59× | 17,507 | 44,435 | 0.39× |
| pipeline 100 mixed | 385,470 | 295,878 | **1.30×** | 165,869 | 223,714 | 0.74× |
| pipelineBatch 100 mixed | 280,994 | 177,046 | 1.59× | 203,698 | 184,072 | 1.11× |
| pool32 vs 32 raw sockets mixed | 7,802 | 7,385 | 1.06× | 6,157 | 4,743 | 1.30× |
| 128 conns × 150 GET | 9,966 | 9,295 | 1.07× | 10,211 | 9,138 | 1.12× |

SDK faster in 7/10 shapes in both runs (was 3/8 in the quiet run
above). Pipeline-100 — the shape this pass targeted, 0.81× before —
won run 1 (1.30×) and lost run 2 (0.74×) under contention;
pipelineBatch-100 won both (1.59×/1.11×), pipeline-10 won both,
concurrent GET stayed ~9–10×, pool/many-conn flipped to wins.
Sequential single-op still trails on GET (0.65–0.68× here; SET/INCR
swung both ways) — a quiet-box re-run is needed for a seq verdict.
CPU (% of wall, median round) tracked the winner per shape; bench
process RSS at end 84.5 MB / 59.1 MB (both sides, as above).

### Connection ramp 10k–50k (`bench/ramp.mjs`)

13 server instances (`--workers 1 --no-wal`, one per port, each
under this VM's 4096 fd hard limit — a single instance caps near
4k), client connections sharded ≤2500 per worker process, source
addresses rotating over `127.0.0.1..8`, 10 sequential GETs per
connection, replies verified. Both sides held every level with
zero connect/op errors; cap ≥50k on this host shape (not probed
higher). RSS/CPU are client-worker totals (CPU includes dialing).

| Conns | SDK ops/s | raw ops/s | ratio | SDK CPU | raw CPU | SDK RSS | raw RSS | errors |
|---:|---:|---:|---:|---:|---:|---:|---:|---|
| 10,000 | 10,413 | 10,686 | 0.97× | 6,783ms | 6,324ms | 447.5MB | 406.1MB | 0/0 |
| 20,000 | 12,241 | 13,784 | 0.89× | 14,216ms | 14,739ms | 878.5MB | 802.9MB | 0/0 |
| 30,000 | 11,627 | 12,164 | 0.96× | 22,572ms | 21,569ms | 1,306MB | 1,191MB | 0/0 |
| 50,000 | 11,354 | 13,334 | 0.85× | 90,523ms | 53,122ms | 1,725MB | 1,366MB | 0/0 |

Re-run of 10k/50k after the lazy-container + hot-line pass:
10k SDK 11,276 vs raw 13,805 (0.82×, RSS 426.5 vs 391.8MB),
50k SDK 13,325 vs raw 14,383 (0.93×, RSS 1,963.5 vs 1,601.6MB),
held with 0 errors both. Honest read: at many-connection
sequential GET the SDK holds the same 50k cap as raw but trails
~5–15% on ops/s and uses ~10–25% more client RSS — the remaining
gap is per-connection client state/dial cost, not the op path.

## Parallel pass 2026-12-13 — range parser, 1-entry pipeline, shared timer (merged)

Measured on the parallel branch before merging with the improve
pass above (its A/B baseline is the pre-improve-pass code, so the
deltas overlap the section above; the merged tree keeps both: the
shared deadline timer, single-entry general pipeline, flat
snapshot compare, and this ramp shape on top of single-flight +
bulk pipeline). Same VM, worse contention: load average 9–18 on 4 CPUs during
these runs (other lanes building). Absolute ops/s are
scheduler-bound (sequential ~1.3k ops/s vs ~7k in the runs
above); treat wall numbers as load artifacts. Server: prebuilt
beat-merge `beat-zig`, port 18102, `--no-wal`, 4 workers.

Same-process A/B (before = HEAD src, after = this branch,
alternating rounds, median of 9, 80k ops/round):

| Shape | before ops/s | after ops/s | before CPU ms/10k | after CPU ms/10k |
|---|---:|---:|---:|---:|
| pipeline 100 mixed | 84,570 | 107,512 | 11.4 | 9.8 |
| 1conn 256-concurrent GET | 108,530 | 131,522 | 11.5 | 10.9 |

Client CPU per op (the load-insensitive metric) drops ~14% on
pipeline100 and ~5% on concurrent. Full bench vs raw this run:
SDK faster in 4/9 shapes, sequential ratios 0.71–0.88× under
load 13.5 — noise-dominated, no verdict; re-run quiet for
publishable ratios.

Connection ramp, SDK-only ladder (`bench/ramp.mjs --sdk-only`,
sharded clients, all sockets
held open, sequential SET/GET/INCR per connection, ~50k ops per
level; p50/p99 are histogram bucket upper edges):

| Level | Connected | Ops | Ops/s | p50≤ | p99≤ | Errors | Client RSS | Server RSS | Server FDs |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 100 | 100 | 20,000 | 6,910 | 20ms | 100ms | 0 | 81.6MB | 3.0MB | 115 |
| 500 | 500 | 50,000 | 6,687 | 100ms | 500ms | 0 | 88.8MB | 3.2MB | 515 |
| 1,000 | 1,000 | 50,000 | 5,050 | 200ms | 1s | 0 | 95.4MB | 3.4MB | 1,015 |
| 2,000 | 2,000 | 50,000 | 4,152 | 500ms | 2s | 0 | 115.1MB | 3.9MB | 2,015 |
| 3,000 | 3,000 | 51,000 | 6,693 | 500ms | 2s | 0 | 207MB | 4.5MB | 3,015 |
| 5,000 | 5,000 | 50,000 | 6,947 | 500ms | 5s | 0 | 319.4MB | 5.9MB | 4,096 |
| 10,000 | 10,000 | 20,405 | 1,435 | 1s | 2s | 5,919 timeout | 487.7MB | 6.8MB | 4,096 |
| 20,000 | 16,000 | 20,405 | 1,539 | 500ms | 2s | 11,919 + 4,000 connect | 893.1MB | 9.0MB | 4,096 |

This is the single-server-instance shape: one server process
under the fd cap, vs the 13-instance shape above that held 50k.
Hard cap named: VM `RLIMIT_NOFILE` = 4096 soft = hard. Server
FDs pin at 4,096 from the 5k level up; past that, extra
"connected" sockets are kernel backlog the server cannot
accept, and their ops time out (10k/20k rows). Clean serving
holds through 3k with 0 errors; 5k still completed all ops.
30k/50k not attempted on this VM — cap already proven and
client RSS alone was 893MB at 20k. True 50k ladder: CI step
documented in `../README.md` (raised limits + this script).
Latency is load-inflated throughout (mean 13.5ms @100 →
437ms @5k); server RSS stays ≤9MB at every level.

## Wave1 pass — v1 ring/shared lines + ramp, 2026-12-13 (beat-zig cd16253)

Changes: circular-FIFO pending ring (was head-index array +
slice compaction), hot GET/SET/INCR lines shared across clients
(many-connection clients retain one line string), shared empty
frame buffer. Server/load conditions as in RESULTS-v2.md Wave1
section (load 5–11, errors 0 everywhere).

`BEAT_ADDR=127.0.0.1:17656 BEAT_BENCH_SCALE=0.25 node|bun bench/bench.mjs`
(median of 3 interleaved rounds):

| Shape | Node SDK | Node raw | x | Bun SDK | Bun raw | x |
|---|---:|---:|---:|---:|---:|---:|
| seq GET | 1,870 | 1,869 | 1.00x | 3,046 | 3,104 | 0.98x |
| seq SET | 2,355 | 1,673 | 1.41x | 2,825 | 3,554 | 0.79x |
| seq INCR | 2,547 | 1,833 | 1.39x | 6,643 | 4,137 | 1.61x |
| seq SET timeout5s | 1,923 | 1,539 | 1.25x | 3,155 | 3,169 | 1.00x |
| 256-concurrent GET | 45,959 | 11,444 | **4.02x** | 53,145 | 15,197 | 3.50x |
| pipeline 10 mixed | 20,862 | 27,200 | 0.77x | 30,970 | 20,109 | 1.54x |
| pipelineBatch 10 | 14,179 | 19,837 | 0.71x | 26,291 | 27,870 | 0.94x |
| pipeline 100 mixed | 135,504 | 164,379 | 0.82x | 229,467 | 51,152 | 4.49x |
| pipelineBatch 100 | 175,456 | 171,492 | 1.02x | 123,779 | 51,342 | 2.41x |
| pool32 mixed | 6,213 | 5,656 | 1.10x | 5,622 | 6,451 | 0.87x |
| 128 conns x 38 GET | 6,724 | 5,191 | 1.30x | 6,580 | 5,989 | 1.10x |

Node 7/11, Bun 6/11 — 10/10 NOT achieved under this load;
pipeline-10/100 Node losses are the open item (eager bulk
collector vs raw bare-line waiter; CPU%wall SDK below raw in
both, wall is worker-pinning/scheduler). Focus-4 shape:
v1 concurrent-256 in isolation measured **5.15x** Node
(67,214 vs 13,044 ops/s, cpu/op 4.31 vs 17.81us, median of 5
interleaved). Bench process RSS at end: Node 80.6MB, Bun
47.6MB (both sides, all shapes).

### Ramp 10k vs raw (4 server instances, sharded clients)

`BEAT_ADDRS=127.0.0.1:17656,127.0.0.1:17658,127.0.0.1:17659,127.0.0.1:17660
BEAT_RAMP_LEVELS=10000 BEAT_RAMP_OPS=10 node bench/ramp.mjs`
(17657 was another lane's server; instances are `--workers 1
--no-wal` except 17656 default workers; fd cap 4096/process):

| Conns | SDK ops/s | raw ops/s | ratio | SDK CPU | raw CPU | SDK RSS | raw RSS | errors |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 10,000 | 7,331 | 6,970 | **1.05x** | 9,651ms | 9,684ms | 452.9MB | 417.8MB | 0/0 |

Both held 10k/10k connected, 100k ops, zero connect/op errors.
Was 0.82–0.97x ops and +10–25% RSS in the previous pass; now
1.05x ops, equal CPU, +8.4% client RSS. p50/p99 are histogram
upper edges (SDK ≤2s/≤5s, raw ≤1s/≤5s) under load ~10 — latency
is scheduler-bound at this level, not SDK-bound. 20k–50k not
re-run this pass (host RAM/load shared with other lanes; cap
shape already proven, CI ladder in README).
