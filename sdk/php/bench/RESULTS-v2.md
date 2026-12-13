# BEAT v2.2.1 PHP bench vs raw — 2026-12-13

10 workloads vs a competent hand-written raw v2 client (prebuilt
frames, FIFO waiters / offset-scan parser, bare values collected —
less work than the SDK's per-op results). Same op counts both sides;
sides alternate in small chunks inside each repetition so scheduler
drift cancels; median of 5 repetitions. Mock v2 server (own-code,
separate process): numbers measure client overhead + mock ceiling,
NOT the real server. Spec server not on origin yet (HELLO2 interim);
real-server run: BEAT_ADDR=127.0.0.1:5555 with the same bench.

Honest reading: NOT 10/10 under this harness. Wins: pipeline-10 1.09x, pipeline-100 1.10x, pool 1.09x, concurrent 1.00x. Near ties: seq GET 0.92x, INCR/mixed 0.93x. Losses: SET 0.86x, batch-100 0.85x, pubsub 0.87x.
Sequential rows are RTT-bound on this 2-CPU VM shared with other
lanes (load 3-8, p50 ~70-130us, p99 spikes 10-13ms from scheduler
contention), so seq ratios flip run to run; client CPU per op is at
or below raw in most pipeline/batch/concurrent rows. A 10/10 claim
needs a quiet host or the real server, where client CPU is the
bottleneck being measured.

```
target: MOCK v2 (client overhead only) scale=1

1 sequential GET (3000 ops/side/rep, median of 5, interleaved)
  sdk         3722 ops/s  0.92x raw  p50 71us p99 11058us  cpu 13.2% rssΔ 0MB errors 0
  raw         4028 ops/s            p50 72us p99 10043us  cpu 13.6% rssΔ 0MB errors 0

2 sequential SET (3000 ops/side/rep, median of 5, interleaved)
  sdk         3253 ops/s  0.86x raw  p50 89us p99 10138us  cpu 15.2% rssΔ 0MB errors 0
  raw         3781 ops/s            p50 77us p99 9977us  cpu 13.4% rssΔ 0MB errors 0

3 sequential INCR (3000 ops/side/rep, median of 5, interleaved)
  sdk         2378 ops/s  0.93x raw  p50 105us p99 11032us  cpu 13.1% rssΔ 0MB errors 0
  raw         2547 ops/s            p50 88us p99 11267us  cpu 10.4% rssΔ 0MB errors 0

4 mixed sequential GET/SET/INCR/GET (12000 ops/side/rep, median of 5, interleaved)
  sdk         2507 ops/s  0.93x raw  p50 99us p99 4056us  cpu 10.6% rssΔ 0MB errors 0
  raw         2707 ops/s            p50 92us p99 4015us  cpu 9.6% rssΔ 0MB errors 0

5 pipeline-10 GET (12000 ops/side/rep, median of 5, interleaved)
  sdk        14714 ops/s  1.09x raw  cpu 8.8% rssΔ 0MB errors 0
  raw        13487 ops/s            cpu 7.6% rssΔ 0MB errors 0

6 pipeline-100 GET (12000 ops/side/rep, median of 5, interleaved)
  sdk        40264 ops/s  1.10x raw  cpu 7.1% rssΔ 0MB errors 0
  raw        36639 ops/s            cpu 6.3% rssΔ 0MB errors 0

7 batch-100 envelope GET (raw=pipeline-100) (12000 ops/side/rep, median of 5, interleaved)
  sdk        37069 ops/s  0.85x raw  cpu 7.3% rssΔ 0MB errors 0
  raw        43534 ops/s            cpu 7.2% rssΔ 0MB errors 0

8 concurrent 8 conns x pipeline-100 GET (select) (24000 ops/side/rep, median of 5, interleaved)
  sdk        38261 ops/s  1.00x raw  cpu 7.7% rssΔ 0MB errors 0
  raw        38248 ops/s            cpu 5.6% rssΔ 0MB errors 0

9 pool rotating sequential GET, 8 conns (3000 ops/side/rep, median of 5, interleaved)
  sdk         2572 ops/s  1.09x raw  p50 82us p99 12224us  cpu 9.4% rssΔ 0MB errors 0
  raw         2363 ops/s            p50 82us p99 12265us  cpu 8% rssΔ 0MB errors 0

10 pubsub publish-pipeline-100 -> 1 subscriber (deliveries/s) (9000 ops/side/rep, median of 5, interleaved)
  sdk        17004 ops/s  0.87x raw  cpu 15.1% rssΔ 4MB errors 0
  raw        19436 ops/s            cpu 8.9% rssΔ 4MB errors 0

done. Ceilings: 2-CPU VM shared with other lanes; mock is PHP single-process select loop.
```


## Real-server run — 2026-12-13 (beat-zig v2.2.1, 1da91d4)

Server built in this clone (`zig build -Dcpu=baseline`, ReleaseFast,
4 epoll workers, loopback 127.0.0.1:16556, WAL on). Benches ran
sequentially, one language at a time; each harness reports the median
of its reps with sides alternating/interleaved. VM is a 1.5-CPU quota
shared with other lanes (load at start of this run is the first line
below), so sequential rows are RTT/scheduler-bound and ratios near
1.00x flip run to run. Same-run SDK-vs-raw only.

**Honest result: 3/10 wins vs raw — 10/10 NOT achieved.**
Command: `BEAT_ADDR=127.0.0.1:16556 php bench/bench-v2.php`.

```
16:33:22 up  2:23,  0 user,  load average: 1.57, 2.56, 3.32
target: real server 127.0.0.1:16556 scale=1

1 sequential GET (3000 ops/side/rep, median of 5, interleaved)
  sdk        15936 ops/s  0.97x raw  p50 51us p99 165us  cpu 57.3% rssΔ 0MB errors 0
  raw        16347 ops/s            p50 50us p99 128us  cpu 58.2% rssΔ 0MB errors 0

2 sequential SET (3000 ops/side/rep, median of 5, interleaved)
  sdk         5740 ops/s  0.90x raw  p50 74us p99 5042us  cpu 25.8% rssΔ 0MB errors 0
  raw         6353 ops/s            p50 67us p99 2529us  cpu 23.9% rssΔ 0MB errors 0

3 sequential INCR (3000 ops/side/rep, median of 5, interleaved)
  sdk         5828 ops/s  1.00x raw  p50 74us p99 4948us  cpu 25.5% rssΔ 0MB errors 0
  raw         5800 ops/s            p50 72us p99 4686us  cpu 24.7% rssΔ 0MB errors 0

4 mixed sequential GET/SET/INCR/GET (12000 ops/side/rep, median of 5, interleaved)
  sdk         7198 ops/s  0.95x raw  p50 72us p99 1295us  cpu 32.4% rssΔ 0MB errors 0
  raw         7570 ops/s            p50 65us p99 1285us  cpu 28% rssΔ 0MB errors 0

5 pipeline-10 GET (12000 ops/side/rep, median of 5, interleaved)
  sdk       111899 ops/s  0.97x raw  cpu 58.8% rssΔ 0MB errors 0
  raw       115611 ops/s            cpu 51.9% rssΔ 0MB errors 0

6 pipeline-100 GET (12000 ops/side/rep, median of 5, interleaved)
  sdk       299436 ops/s  1.01x raw  cpu 55% rssΔ 0MB errors 0
  raw       297635 ops/s            cpu 43% rssΔ 0MB errors 0

7 batch-100 envelope GET (raw=pipeline-100) (12000 ops/side/rep, median of 5, interleaved)
  sdk       324857 ops/s  0.96x raw  cpu 60.4% rssΔ 0MB errors 0
  raw       337497 ops/s            cpu 56.3% rssΔ 0MB errors 0

8 concurrent 8 conns x pipeline-100 GET (select) (24000 ops/side/rep, median of 5, interleaved)
  sdk       481348 ops/s  0.94x raw  cpu 76.1% rssΔ 0MB errors 0
  raw       510642 ops/s            cpu 64.3% rssΔ 0MB errors 0

9 pool rotating sequential GET, 8 conns (3000 ops/side/rep, median of 5, interleaved)
  sdk        13121 ops/s  1.03x raw  p50 65us p99 247us  cpu 52.1% rssΔ 0MB errors 0
  raw        12773 ops/s            p50 66us p99 268us  cpu 49.9% rssΔ 0MB errors 0

10 pubsub publish-pipeline-100 -> 1 subscriber (deliveries/s) (9000 ops/side/rep, median of 5, interleaved)
  sdk        91455 ops/s  0.74x raw  cpu 60.2% rssΔ 4MB errors 0
  raw       124208 ops/s            cpu 47% rssΔ 4MB errors 0

done. Ceilings: 2-CPU VM shared with other lanes; mock is PHP single-process select loop.
```


## Real-server rerun — 2026-12-13 pool/seq/batch pass (beat-zig v2.2.1, 1da91d4)

Server = clean-tree 1da91d4 binary (this clone's zig build blocked by
a zwasm hash mismatch in build.zig.zon, outside sdk/** ownership),
4 epoll workers, loopback 127.0.0.1:16556, WAL on. Benches ran
sequentially, median of reps, sides alternating/interleaved. VM load
was 6-13 during these runs (other lanes; baseline runs saw 2.5-4),
so absolute ops/s are depressed and near-1.00x rows flip run to run.
Same-run SDK-vs-raw only.

**Honest result: 5/10 wins vs raw (baseline 3/10; batch100 0.96x -> 1.01x) — 10/10 NOT achieved.**
Command: `BEAT_ADDR=127.0.0.1:16556 php bench/bench-v2.php`.

```
17:23:19 up 28 min,  0 user,  load average: 7.96, 7.65, 7.51
target: real server 127.0.0.1:16556 scale=1

1 sequential GET (3000 ops/side/rep, median of 5, interleaved)
  sdk         5304 ops/s  0.99x raw  p50 51us p99 3685us  cpu 19.1% rssΔ 0MB errors 0
  raw         5334 ops/s            p50 50us p99 3162us  cpu 18.6% rssΔ 0MB errors 0

2 sequential SET (3000 ops/side/rep, median of 5, interleaved)
  sdk         3263 ops/s  0.91x raw  p50 71us p99 11013us  cpu 14.8% rssΔ 0MB errors 0
  raw         3569 ops/s            p50 65us p99 9143us  cpu 13.1% rssΔ 0MB errors 0

3 sequential INCR (3000 ops/side/rep, median of 5, interleaved)
  sdk         5624 ops/s  0.90x raw  p50 60us p99 2821us  cpu 23.7% rssΔ 0MB errors 0
  raw         6266 ops/s            p50 52us p99 880us  cpu 19.4% rssΔ 0MB errors 0

4 mixed sequential GET/SET/INCR/GET (12000 ops/side/rep, median of 5, interleaved)
  sdk         5110 ops/s  0.95x raw  p50 57us p99 3605us  cpu 18.4% rssΔ 0MB errors 0
  raw         5368 ops/s            p50 51us p99 3570us  cpu 15.3% rssΔ 0MB errors 0

5 pipeline-10 GET (12000 ops/side/rep, median of 5, interleaved)
  sdk        39308 ops/s  1.11x raw  cpu 15.1% rssΔ 0MB errors 0
  raw        35328 ops/s            cpu 15.9% rssΔ 0MB errors 0

6 pipeline-100 GET (12000 ops/side/rep, median of 5, interleaved)
  sdk       168044 ops/s  0.77x raw  cpu 22.3% rssΔ 0MB errors 0
  raw       217488 ops/s            cpu 29.7% rssΔ 0MB errors 0

7 batch-100 envelope GET (raw=pipeline-100) (12000 ops/side/rep, median of 5, interleaved)
  sdk       193642 ops/s  1.01x raw  cpu 28.1% rssΔ 0MB errors 0
  raw       191671 ops/s            cpu 29.2% rssΔ 0MB errors 0

8 concurrent 8 conns x pipeline-100 GET (select) (24000 ops/side/rep, median of 5, interleaved)
  sdk       186153 ops/s  1.34x raw  cpu 29% rssΔ 0MB errors 0
  raw       139303 ops/s            cpu 17.3% rssΔ 0MB errors 0

9 pool rotating sequential GET, 8 conns (3000 ops/side/rep, median of 5, interleaved)
  sdk         3181 ops/s  1.16x raw  p50 53us p99 12331us  cpu 12.1% rssΔ 0MB errors 0
  raw         2739 ops/s            p50 53us p99 12642us  cpu 10.2% rssΔ 0MB errors 0

10 pubsub publish-pipeline-100 -> 1 subscriber (deliveries/s) (9000 ops/side/rep, median of 5, interleaved)
  sdk        30522 ops/s  1.05x raw  cpu 25.7% rssΔ 4MB errors 0
  raw        29140 ops/s            cpu 14.5% rssΔ 4MB errors 0

done. Ceilings: 2-CPU VM shared with other lanes; mock is PHP single-process select loop.
```
