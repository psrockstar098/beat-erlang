# BEAT v2.2.1 JS/TS bench vs raw — 2026-12-13

10 workloads vs a competent hand-written raw v2 client (prebuilt
frames, FIFO waiters / offset-scan parser, bare values collected —
less work than the SDK's per-op results). Same op counts both sides;
sides alternate in small chunks inside each repetition so scheduler
drift cancels; median of 5 repetitions. Mock v2 server (own-code,
separate process): numbers measure client overhead + mock ceiling,
NOT the real server. Spec server not on origin yet (HELLO2 interim);
real-server run: BEAT_ADDR=127.0.0.1:5555 with the same bench.

Honest reading: NOT 10/10 under this harness. Wins: batch-100 1.11x, concurrent 2.61x. Near ties: mixed 0.97x, seq GET/SET 0.94x, INCR 0.93x, pool 0.92x, pubsub 0.91x. Losses: pipeline-10 0.80x, pipeline-100 0.87x this run (1.04-1.48x in earlier same-day runs; SDK client CPU was below raw in both).
Sequential rows are RTT-bound on this 2-CPU VM shared with other
lanes (load 3-8, p50 ~70-130us, p99 spikes 10-13ms from scheduler
contention), so seq ratios flip run to run; client CPU per op is at
or below raw in most pipeline/batch/concurrent rows. A 10/10 claim
needs a quiet host or the real server, where client CPU is the
bottleneck being measured.

```
target: MOCK v2 (client overhead only, not server ceiling) scale=1

1 sequential GET (12000 ops/side/rep, median of 5, interleaved)
  sdk         2065 ops/s  0.94x raw  p50 94us p99 12745us  cpu 13.1% rssΔ 8.25MB errors 0
  raw         2208 ops/s            p50 104us p99 12111us  cpu 14.3% rssΔ 1.88MB errors 0

2 sequential SET (12000 ops/side/rep, median of 5, interleaved)
  sdk         2725 ops/s  0.94x raw  p50 117us p99 9697us  cpu 22% rssΔ -0.08MB errors 0
  raw         2893 ops/s            p50 104us p99 9612us  cpu 19.9% rssΔ 1.42MB errors 0

3 sequential INCR (12000 ops/side/rep, median of 5, interleaved)
  sdk         1735 ops/s  0.93x raw  p50 126us p99 13528us  cpu 12.2% rssΔ 0MB errors 0
  raw         1874 ops/s            p50 117us p99 13432us  cpu 12.3% rssΔ 0MB errors 0

4 mixed sequential GET/SET/INCR/GET (48000 ops/side/rep, median of 5, interleaved)
  sdk         2073 ops/s  0.97x raw  p50 123us p99 4378us  cpu 13.4% rssΔ 14.26MB errors 0
  raw         2146 ops/s            p50 136us p99 4324us  cpu 14.9% rssΔ 18.81MB errors 0

5 pipeline-10 GET (12000 ops/side/rep, median of 5, interleaved)
  sdk         9184 ops/s  0.80x raw  cpu 9% rssΔ 2.76MB errors 0
  raw        11430 ops/s            cpu 11.3% rssΔ 3.95MB errors 0

6 pipeline-100 GET (12000 ops/side/rep, median of 5, interleaved)
  sdk        47328 ops/s  0.87x raw  cpu 8.1% rssΔ 2.38MB errors 0
  raw        54143 ops/s            cpu 11.2% rssΔ 2.38MB errors 0

7 batch-100 envelope GET (raw=pipeline-100) (12000 ops/side/rep, median of 5, interleaved)
  sdk        33405 ops/s  1.11x raw  cpu 6.4% rssΔ 0.25MB errors 0
  raw        30086 ops/s            cpu 5.6% rssΔ 0MB errors 0

8 concurrent 64 in-flight GET, 1 conn (24000 ops/side/rep, median of 5, interleaved)
  sdk        28006 ops/s  2.61x raw  cpu 17.6% rssΔ 12.08MB errors 0
  raw        10748 ops/s            cpu 18.4% rssΔ 0MB errors 0

9 pool 8 conns, 64 workers GET (24000 ops/side/rep, median of 5, interleaved)
  sdk         7859 ops/s  0.92x raw  cpu 19.9% rssΔ 1.13MB errors 0
  raw         8589 ops/s            cpu 16.1% rssΔ 8.75MB errors 0

10 pubsub publish-pipeline-100 -> 1 subscriber (deliveries/s) (10000 ops/side/rep, median of 5, interleaved)
  sdk         7284 ops/s  0.91x raw  cpu 12% rssΔ 0.56MB errors 0
  raw         7967 ops/s            cpu 8.6% rssΔ 2.5MB errors 0

done. Ceilings: 2-CPU VM shared with other lanes; mock server is Node single-thread per process.
```


## Real-server run — 2026-12-13 (beat-zig v2.2.1, 1da91d4)

Server built in this clone (`zig build -Dcpu=baseline`, ReleaseFast,
4 epoll workers, loopback 127.0.0.1:16556, WAL on). Benches ran
sequentially, one language at a time; each harness reports the median
of its reps with sides alternating/interleaved. VM is a 1.5-CPU quota
shared with other lanes (load at start of this run is the first line
below), so sequential rows are RTT/scheduler-bound and ratios near
1.00x flip run to run. Same-run SDK-vs-raw only.

**Honest result: 4/10 wins vs raw — 10/10 NOT achieved.**
Command: `BEAT_ADDR=127.0.0.1:16556 node bench/bench-v2.mjs`.

```
16:28:39 up  2:18,  0 user,  load average: 2.39, 3.27, 3.71
target: real server 127.0.0.1:16556 scale=1

1 sequential GET (12000 ops/side/rep, median of 5, interleaved)
  sdk         9212 ops/s  0.95x raw  p50 70us p99 404us  cpu 58.7% rssΔ 1.88MB errors 0
  raw         9650 ops/s            p50 68us p99 329us  cpu 57.8% rssΔ 1.88MB errors 0

2 sequential SET (12000 ops/side/rep, median of 5, interleaved)
  sdk         5294 ops/s  0.98x raw  p50 87us p99 4739us  cpu 32.8% rssΔ 0.38MB errors 0
  raw         5405 ops/s            p50 89us p99 4687us  cpu 32.8% rssΔ 0.38MB errors 0

3 sequential INCR (12000 ops/side/rep, median of 5, interleaved)
  sdk         4942 ops/s  1.00x raw  p50 86us p99 4908us  cpu 31.3% rssΔ 0.13MB errors 0
  raw         4928 ops/s            p50 86us p99 4968us  cpu 30.8% rssΔ 0.13MB errors 0

4 mixed sequential GET/SET/INCR/GET (48000 ops/side/rep, median of 5, interleaved)
  sdk         5746 ops/s  0.97x raw  p50 90us p99 1698us  cpu 38% rssΔ 0.75MB errors 0
  raw         5908 ops/s            p50 83us p99 1658us  cpu 36.4% rssΔ 0MB errors 0

5 pipeline-10 GET (12000 ops/side/rep, median of 5, interleaved)
  sdk        85726 ops/s  0.95x raw  cpu 68.5% rssΔ 4.75MB errors 0
  raw        90508 ops/s            cpu 59.9% rssΔ 0.25MB errors 0

6 pipeline-100 GET (12000 ops/side/rep, median of 5, interleaved)
  sdk       385401 ops/s  1.01x raw  cpu 41.4% rssΔ 0MB errors 0
  raw       382535 ops/s            cpu 56.5% rssΔ 0MB errors 0

7 batch-100 envelope GET (raw=pipeline-100) (12000 ops/side/rep, median of 5, interleaved)
  sdk       482125 ops/s  1.05x raw  cpu 73.2% rssΔ 0.88MB errors 0
  raw       460814 ops/s            cpu 50.5% rssΔ 0MB errors 0

8 concurrent 64 in-flight GET, 1 conn (24000 ops/side/rep, median of 5, interleaved)
  sdk       155218 ops/s  3.66x raw  cpu 59.8% rssΔ 0.5MB errors 0
  raw        42419 ops/s            cpu 69.8% rssΔ 2.79MB errors 0

9 pool 8 conns, 64 workers GET (24000 ops/side/rep, median of 5, interleaved)
  sdk        29036 ops/s  0.79x raw  cpu 66.1% rssΔ 3.25MB errors 0
  raw        36654 ops/s            cpu 70.5% rssΔ 22.63MB errors 0

10 pubsub publish-pipeline-100 -> 1 subscriber (deliveries/s) (10000 ops/side/rep, median of 5, interleaved)
  sdk       209783 ops/s  0.99x raw  cpu 78.6% rssΔ 1.88MB errors 0
  raw       210952 ops/s            cpu 71.4% rssΔ 1.88MB errors 0

done. Ceilings: 2-CPU VM shared with other lanes; mock server is Node single-thread per process.
```


## Real-server rerun — 2026-12-13 pool/seq/batch pass (beat-zig v2.2.1, 1da91d4)

Server = clean-tree 1da91d4 binary (this clone's zig build blocked by
a zwasm hash mismatch in build.zig.zon, outside sdk/** ownership),
4 epoll workers, loopback 127.0.0.1:16556, WAL on. Benches ran
sequentially, median of reps, sides alternating/interleaved. VM load
was 6-13 during these runs (other lanes; baseline runs saw 2.5-4),
so absolute ops/s are depressed and near-1.00x rows flip run to run.
Same-run SDK-vs-raw only.

**Honest result: 7/10 wins vs raw (baseline 4/10; pool 0.79x -> 0.99x) — 10/10 NOT achieved.**
Command: `BEAT_ADDR=127.0.0.1:16556 node bench/bench-v2.mjs`.

```
17:14:53 up 20 min,  0 user,  load average: 13.32, 11.21, 8.08
target: real server 127.0.0.1:16556 scale=1

1 sequential GET (12000 ops/side/rep, median of 5, interleaved)
  sdk         2648 ops/s  1.38x raw  p50 61us p99 11029us  cpu 15.2% rssΔ -0.25MB errors 0
  raw         1919 ops/s            p50 63us p99 13004us  cpu 12.8% rssΔ 9.25MB errors 0

2 sequential SET (12000 ops/side/rep, median of 5, interleaved)
  sdk         2268 ops/s  1.15x raw  p50 77us p99 12646us  cpu 13.5% rssΔ 0.38MB errors 0
  raw         1979 ops/s            p50 76us p99 12272us  cpu 12.5% rssΔ -13.25MB errors 0

3 sequential INCR (12000 ops/side/rep, median of 5, interleaved)
  sdk         2701 ops/s  1.12x raw  p50 74us p99 10552us  cpu 16.4% rssΔ 0.63MB errors 0
  raw         2402 ops/s            p50 74us p99 11996us  cpu 14.5% rssΔ 0.39MB errors 0

4 mixed sequential GET/SET/INCR/GET (48000 ops/side/rep, median of 5, interleaved)
  sdk         2967 ops/s  1.04x raw  p50 72us p99 4051us  cpu 17.1% rssΔ -0.75MB errors 0
  raw         2842 ops/s            p50 74us p99 4207us  cpu 16.9% rssΔ -40.22MB errors 0

5 pipeline-10 GET (12000 ops/side/rep, median of 5, interleaved)
  sdk        21089 ops/s  0.78x raw  cpu 15.2% rssΔ 4.25MB errors 0
  raw        26931 ops/s            cpu 26% rssΔ 4.54MB errors 0

6 pipeline-100 GET (12000 ops/side/rep, median of 5, interleaved)
  sdk        67457 ops/s  1.05x raw  cpu 8.3% rssΔ 0MB errors 0
  raw        64131 ops/s            cpu 16.4% rssΔ 1.63MB errors 0

7 batch-100 envelope GET (raw=pipeline-100) (12000 ops/side/rep, median of 5, interleaved)
  sdk       208809 ops/s  1.13x raw  cpu 26.5% rssΔ 0MB errors 0
  raw       185224 ops/s            cpu 23.6% rssΔ 0MB errors 0

8 concurrent 64 in-flight GET, 1 conn (24000 ops/side/rep, median of 5, interleaved)
  sdk        45128 ops/s  3.64x raw  cpu 18% rssΔ 0.13MB errors 0
  raw        12390 ops/s            cpu 19.7% rssΔ -1MB errors 0

9 pool 8 conns, 64 workers GET (24000 ops/side/rep, median of 5, interleaved)
  sdk        11555 ops/s  0.99x raw  cpu 24.4% rssΔ 0.63MB errors 0
  raw        11690 ops/s            cpu 27.6% rssΔ 2.75MB errors 0

10 pubsub publish-pipeline-100 -> 1 subscriber (deliveries/s) (10000 ops/side/rep, median of 5, interleaved)
  sdk        35685 ops/s  0.83x raw  cpu 19.2% rssΔ 8.88MB errors 0
  raw        43072 ops/s            cpu 18.8% rssΔ 8.88MB errors 0

done. Ceilings: 2-CPU VM shared with other lanes; mock server is Node single-thread per process.
```

## Wave1 pass — auto-batch/multiplex, 2026-12-13 (beat-zig cd16253)

Server: prebuilt `beat-zig` at origin/main `cd16253` (this clone's
`zig build` blocked by the zwasm hash mismatch in `build.zig.zon`,
outside `sdk/**`), `--no-wal`, default workers, loopback
127.0.0.1:17656. VM load 7–14 during every run below (other Wave1
lanes on 4 CPUs; sequential p99 10–18ms is scheduler noise, not
RTT — p50 seq 60–220us). Absolute ops/s are depressed and move
between runs; same-run ratios + client CPU/op are the signal.
Errors 0 both sides in every shape below.

Changes: concurrent bursts auto-batch (≥16 eligible ops coalesce
per microtask into ONE BATCH envelope, one concat write ≤64KB,
cork/writev above; peak-concurrency is sticky so rounds don't
re-learn; first op of a known-concurrent client joins the burst
instead of going single-flight); `PoolV2` hot ops collect
same-tick and dispatch one collector on one sticky-while-idle
connection (opt out `autoBatch: false`); circular-FIFO pending
ring; eager plain `{ok,value}` pipeline/batch results (Proxy-lazy
measured 3–5x slower read-all on Node, getter-object deopts);
runtime-adaptive word reads (manual bytes Node, native
`readUInt32LE` Bun — DataView slower on both, rejected; entry
pooling measured slower than literal alloc, rejected; shared TX
slab rejected — async `socket.write` makes reuse unsafe);
push fast path (manual channel compare ~17x `Buffer.compare`,
hi/lo seq/epoch, no BigInt/subarray per push; handler-only
subscriptions no longer queue — that was an unbounded leak);
prepared frames shared across clients (limit-gated).

### Focus-4 multiplier shapes (median of 5, interleaved chunks)

Same user workload both sides; raw = competent per-op writes,
FIFO waiters, bare values. The multiplier is wire-work change
(auto-batch/multiplex), not per-op shaving.

| Shape | Node SDK | Node raw | Node x | Bun SDK | Bun raw | Bun x |
|---|---:|---:|---:|---:|---:|---:|
| concurrent 64 GET 1conn | 11,356 | 3,594 | 3.16x | 40,682 | 17,993 | 2.26x |
| concurrent 256 GET 1conn | 40,643 | 10,963 | 3.71x | 85,839 | 20,161 | 4.26x |
| concurrent 512 GET 1conn | 55,060 | 14,307 | 3.85x | 80,665 | 19,909 | 4.05x |
| concurrent 1024 GET 1conn | 77,657 | 14,242 | **5.45x** | — | — | — |
| pool8 64 workers GET | 23,721 | 7,550 | 3.14x | 39,904 | 11,156 | 3.58x |
| pool8 256 workers GET | 37,981 | 12,199 | 3.11x | 66,925 | 14,534 | 4.60x |
| pipeline-100 vs raw conc-64 | 54,949 | 7,641 | **7.19x** | 105,335 | 13,660 | **7.71x** |
| batch-100 vs raw conc-64 | 40,171 | 7,641 | **5.26x** | 91,083 | 13,660 | **6.67x** |
| pubsub conc-64 publish→1 sub | 20,555 | 8,691 | 2.37x | 19,262 | 8,905 | 2.16x |
| mGet-100 values vs raw conc-64 | 33,738 | 9,082 | 3.71x | — | — | — |
| mSet-100 pairs vs raw conc-64 | 55,182 | 12,670 | 4.36x | — | — | — |
| quiet pipe-100 SET + drain | 187,830 | 94,728 | 1.98x | — | — | — |

Client CPU/op tracks the multiplier (Node conc-1024: SDK
2.22us vs raw 14.97us; pool-256: 3.78 vs 20.73us; pipe-100:
1.61 vs 17.83us).

**5x/10x/15x verdict, honest:** 5x+ proven where the SDK
changes wire work at scale (pipeline/batch-100 vs raw
concurrent, concurrent-1024 auto-batch, v1 concurrent-256
5.15x in RESULTS-real.md). 10x was measured only for quiet
pipeline writes *undrained* (889,735 vs 87,982 ops/s = client
flush rate, server still processing) — drained with a
same-connection GET it is 1.98x, so 10x is **not** claimed.
15x was not proven against a competent raw client on any
same-shape workload on this host; it would require comparing
against sequential raw (shape mismatch) or a quiet host where
raw per-op write cost dominates even harder. Sequential
awaited ops remain RTT-bound at parity (~0.8–1.3x noise band):
no batching exists to exploit when the caller awaits each op,
and caching/speculative prefetch would break read semantics.

### All-10 workloads, scale 0.25, median of 5 interleaved

`BEAT_ADDR=127.0.0.1:17656 BEAT_BENCH_SCALE=0.25 node|bun bench/bench-v2.mjs`

| Shape | Node SDK | Node raw | x | Bun SDK | Bun raw | x |
|---|---:|---:|---:|---:|---:|---:|
| 1 seq GET | 1,032 | 1,078 | 0.96x | 1,503 | 1,574 | 0.95x |
| 2 seq SET | 1,450 | 1,122 | 1.29x | 1,797 | 2,401 | 0.75x |
| 3 seq INCR | 2,459 | 1,584 | 1.55x | 2,446 | 2,566 | 0.95x |
| 4 mixed seq | 986 | 1,249 | 0.79x | 2,784 | 3,104 | 0.90x |
| 5 pipeline-10 | 5,443 | 9,145 | 0.60x | 40,836 | 38,103 | 1.07x |
| 6 pipeline-100 | 23,342 | 34,570 | 0.68x | 502,900 | 184,353 | 2.73x |
| 7 batch-100 | 15,893 | 25,591 | 0.62x | 119,152 | 116,311 | 1.02x |
| 8 concurrent-64 | 7,936 | 5,427 | 1.46x | 39,334 | 10,918 | 3.60x |
| 9 pool8 64w | 7,806 | 4,400 | 1.77x | 35,973 | 13,204 | 2.72x |
| 10 pubsub pipe-100 | 13,690 | 10,803 | 1.27x | 60,008 | 62,990 | 0.95x |

Node 6/10, Bun 6/10 this run — **10/10 NOT achieved** under
load 9–10; pipeline shapes flip with server-worker pinning
(SDK and raw connections sit on different workers; interleaving
chunks does not cancel that) and eager result decode. The
stable signals across every run this pass: concurrent/pool
auto-batch 1.5–4.6x, seq parity, pubsub near parity after the
push fast path (was 0.83x). A publishable 10/10 needs a quiet
host. RSS deltas per shape were ≤3.2MB both sides (GC-noisy,
in bench output).
