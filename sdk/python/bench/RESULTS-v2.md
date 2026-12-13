# BEAT v2.2.1 Python bench vs raw — 2026-12-13

10 workloads vs a competent hand-written raw v2 client (prebuilt
frames, FIFO waiters / offset-scan parser, bare values collected —
less work than the SDK's per-op results). Same op counts both sides;
sides alternate in small chunks inside each repetition so scheduler
drift cancels; median of 5 repetitions. Mock v2 server (own-code,
separate process): numbers measure client overhead + mock ceiling,
NOT the real server. Spec server not on origin yet (HELLO2 interim);
real-server run: BEAT_ADDR=127.0.0.1:5555 with the same bench.

Honest reading: NOT 10/10 under this harness. Wins: pipeline-100 1.09x, batch-100 1.05x, concurrent 1.22x. Near ties: seq GET 0.98x, pubsub 0.96x, pipeline-10 0.95x, mixed 0.93x, INCR 0.91x. Losses: SET 0.76x, pool 0.79x.
Sequential rows are RTT-bound on this 2-CPU VM shared with other
lanes (load 3-8, p50 ~70-130us, p99 spikes 10-13ms from scheduler
contention), so seq ratios flip run to run; client CPU per op is at
or below raw in most pipeline/batch/concurrent rows. A 10/10 claim
needs a quiet host or the real server, where client CPU is the
bottleneck being measured.

```
target: MOCK v2 (client overhead only) scale=1.0

1 sequential GET (3000 ops/side/rep, median of 5, interleaved)
  sdk         2466 ops/s  0.98x raw  p50 70us p99 11768us  cpu 9.0% rssΔ 0.0MB errors 0
  raw         2516 ops/s            p50 68us p99 13572us  cpu 8.6% rssΔ 0.0MB errors 0

2 sequential SET (3000 ops/side/rep, median of 5, interleaved)
  sdk         2394 ops/s  0.76x raw  p50 101us p99 12747us  cpu 12.0% rssΔ 0.0MB errors 0
  raw         3169 ops/s            p50 75us p99 11737us  cpu 11.0% rssΔ 0.0MB errors 0

3 sequential INCR (3000 ops/side/rep, median of 5, interleaved)
  sdk         2422 ops/s  0.91x raw  p50 107us p99 13164us  cpu 13.5% rssΔ 0.0MB errors 0
  raw         2656 ops/s            p50 91us p99 10515us  cpu 11.1% rssΔ 0.0MB errors 0

4 mixed sequential GET/SET/INCR/GET (12000 ops/side/rep, median of 5, interleaved)
  sdk         3073 ops/s  0.93x raw  p50 91us p99 3912us  cpu 13.7% rssΔ 0.0MB errors 0
  raw         3306 ops/s            p50 85us p99 3765us  cpu 11.6% rssΔ 0.0MB errors 0

5 pipeline-10 GET (12000 ops/side/rep, median of 5, interleaved)
  sdk        11460 ops/s  0.95x raw  cpu 9.0% rssΔ 0.0MB errors 0
  raw        12012 ops/s            cpu 8.3% rssΔ 0.0MB errors 0

6 pipeline-100 GET (12000 ops/side/rep, median of 5, interleaved)
  sdk        21870 ops/s  1.09x raw  cpu 7.5% rssΔ 0.0MB errors 0
  raw        20054 ops/s            cpu 8.1% rssΔ 0.0MB errors 0

7 batch-100 envelope GET (raw=pipeline-100) (12000 ops/side/rep, median of 5, interleaved)
  sdk        24612 ops/s  1.05x raw  cpu 7.6% rssΔ 0.0MB errors 0
  raw        23396 ops/s            cpu 9.0% rssΔ 0.0MB errors 0

8 concurrent 64 in-flight GET, 1 conn (asyncio) (24000 ops/side/rep, median of 5, interleaved)
  sdk         9998 ops/s  1.22x raw  cpu 23.1% rssΔ 0.0MB errors 0
  raw         8216 ops/s            cpu 26.0% rssΔ 0.0MB errors 0

9 pool 8 conns, 64 workers GET (asyncio) (24000 ops/side/rep, median of 5, interleaved)
  sdk         4807 ops/s  0.79x raw  cpu 30.2% rssΔ 0.0MB errors 0
  raw         6051 ops/s            cpu 27.8% rssΔ 1.38MB errors 0

10 pubsub publish-pipeline-100 -> 1 subscriber (deliveries/s) (9000 ops/side/rep, median of 5, interleaved)
  sdk         7413 ops/s  0.96x raw  cpu 10.9% rssΔ 1.25MB errors 0
  raw         7721 ops/s            cpu 7.1% rssΔ 3.25MB errors 0

done. Ceilings: 2-CPU VM shared with other lanes; mock is Python threaded, GIL-bound per process.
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
Command: `BEAT_ADDR=127.0.0.1:16556 python3 bench/bench_v2.py`.

```
16:32:27 up  2:22,  0 user,  load average: 1.22, 2.69, 3.41
target: real server 127.0.0.1:16556 scale=1.0

1 sequential GET (3000 ops/side/rep, median of 5, interleaved)
  sdk        10979 ops/s  1.00x raw  p50 65us p99 721us  cpu 46.4% rssΔ 0.0MB errors 0
  raw        11007 ops/s            p50 62us p99 866us  cpu 43.0% rssΔ 0.0MB errors 0

2 sequential SET (3000 ops/side/rep, median of 5, interleaved)
  sdk         5313 ops/s  0.90x raw  p50 77us p99 4663us  cpu 26.9% rssΔ 0.0MB errors 0
  raw         5919 ops/s            p50 68us p99 4308us  cpu 22.6% rssΔ 0.0MB errors 0

3 sequential INCR (3000 ops/side/rep, median of 5, interleaved)
  sdk         5642 ops/s  0.87x raw  p50 79us p99 4708us  cpu 29.6% rssΔ 0.0MB errors 0
  raw         6457 ops/s            p50 70us p99 4590us  cpu 26.5% rssΔ 0.0MB errors 0

4 mixed sequential GET/SET/INCR/GET (12000 ops/side/rep, median of 5, interleaved)
  sdk         6728 ops/s  0.93x raw  p50 75us p99 1431us  cpu 32.5% rssΔ 0.0MB errors 0
  raw         7223 ops/s            p50 69us p99 1404us  cpu 29.5% rssΔ 0.0MB errors 0

5 pipeline-10 GET (12000 ops/side/rep, median of 5, interleaved)
  sdk        99179 ops/s  1.01x raw  cpu 62.8% rssΔ 0.0MB errors 0
  raw        98424 ops/s            cpu 62.7% rssΔ 0.0MB errors 0

6 pipeline-100 GET (12000 ops/side/rep, median of 5, interleaved)
  sdk       250299 ops/s  1.14x raw  cpu 63.2% rssΔ 0.0MB errors 0
  raw       220331 ops/s            cpu 68.3% rssΔ 0.0MB errors 0

7 batch-100 envelope GET (raw=pipeline-100) (12000 ops/side/rep, median of 5, interleaved)
  sdk       234579 ops/s  1.13x raw  cpu 63.0% rssΔ 0.0MB errors 0
  raw       208236 ops/s            cpu 69.1% rssΔ 0.0MB errors 0

8 concurrent 64 in-flight GET, 1 conn (asyncio) (24000 ops/side/rep, median of 5, interleaved)
  sdk        57563 ops/s  1.70x raw  cpu 95.8% rssΔ 0.62MB errors 0
  raw        33946 ops/s            cpu 92.5% rssΔ 0.0MB errors 0

9 pool 8 conns, 64 workers GET (asyncio) (24000 ops/side/rep, median of 5, interleaved)
  sdk        18750 ops/s  0.77x raw  cpu 90.1% rssΔ 1.12MB errors 0
  raw        24485 ops/s            cpu 92.8% rssΔ 1.12MB errors 0

10 pubsub publish-pipeline-100 -> 1 subscriber (deliveries/s) (9000 ops/side/rep, median of 5, interleaved)
  sdk        61835 ops/s  0.57x raw  cpu 83.7% rssΔ 2.25MB errors 0
  raw       108831 ops/s            cpu 70.3% rssΔ 3.5MB errors 0

done. Ceilings: 2-CPU VM shared with other lanes; mock is Python threaded, GIL-bound per process.
```


## Real-server rerun — 2026-12-13 pool/seq/batch pass (beat-zig v2.2.1, 1da91d4)

Server = clean-tree 1da91d4 binary (this clone's zig build blocked by
a zwasm hash mismatch in build.zig.zon, outside sdk/** ownership),
4 epoll workers, loopback 127.0.0.1:16556, WAL on. Benches ran
sequentially, median of reps, sides alternating/interleaved. VM load
was 6-13 during these runs (other lanes; baseline runs saw 2.5-4),
so absolute ops/s are depressed and near-1.00x rows flip run to run.
Same-run SDK-vs-raw only.

**Honest result: 3/10 wins vs raw (baseline 4/10; pool 0.77x -> 0.82x; seq rows scheduler-noise-bound at this load) — 10/10 NOT achieved.**
Command: `BEAT_ADDR=127.0.0.1:16556 python3 bench/bench_v2.py`.

```
17:21:13 up 26 min,  0 user,  load average: 6.02, 7.72, 7.54
target: real server 127.0.0.1:16556 scale=1.0

1 sequential GET (3000 ops/side/rep, median of 5, interleaved)
  sdk         4783 ops/s  1.25x raw  p50 44us p99 4082us  cpu 15.7% rssΔ 0.0MB errors 0
  raw         3835 ops/s            p50 44us p99 12313us  cpu 12.2% rssΔ 0.0MB errors 0

2 sequential SET (3000 ops/side/rep, median of 5, interleaved)
  sdk         3188 ops/s  0.78x raw  p50 65us p99 10206us  cpu 14.9% rssΔ 0.0MB errors 0
  raw         4107 ops/s            p50 53us p99 10323us  cpu 14.6% rssΔ 0.0MB errors 0

3 sequential INCR (3000 ops/side/rep, median of 5, interleaved)
  sdk         2708 ops/s  0.58x raw  p50 61us p99 12410us  cpu 11.8% rssΔ 0.0MB errors 0
  raw         4703 ops/s            p50 52us p99 8689us  cpu 14.9% rssΔ 0.0MB errors 0

4 mixed sequential GET/SET/INCR/GET (12000 ops/side/rep, median of 5, interleaved)
  sdk         4376 ops/s  0.82x raw  p50 59us p99 3698us  cpu 17.6% rssΔ 0.0MB errors 0
  raw         5355 ops/s            p50 53us p99 3579us  cpu 16.6% rssΔ 0.0MB errors 0

5 pipeline-10 GET (12000 ops/side/rep, median of 5, interleaved)
  sdk        26451 ops/s  1.34x raw  cpu 17.5% rssΔ 0.0MB errors 0
  raw        19687 ops/s            cpu 12.6% rssΔ 0.0MB errors 0

6 pipeline-100 GET (12000 ops/side/rep, median of 5, interleaved)
  sdk        99167 ops/s  0.94x raw  cpu 30.1% rssΔ 0.0MB errors 0
  raw       105753 ops/s            cpu 39.3% rssΔ 0.0MB errors 0

7 batch-100 envelope GET (raw=pipeline-100) (12000 ops/side/rep, median of 5, interleaved)
  sdk       128862 ops/s  0.87x raw  cpu 32.2% rssΔ 0.0MB errors 0
  raw       147555 ops/s            cpu 59.5% rssΔ 0.0MB errors 0

8 concurrent 64 in-flight GET, 1 conn (asyncio) (24000 ops/side/rep, median of 5, interleaved)
  sdk        11958 ops/s  1.26x raw  cpu 28.4% rssΔ 0.0MB errors 0
  raw         9490 ops/s            cpu 29.1% rssΔ 0.0MB errors 0

9 pool 8 conns, 64 workers GET (asyncio) (24000 ops/side/rep, median of 5, interleaved)
  sdk         6007 ops/s  0.82x raw  cpu 32.2% rssΔ 6.25MB errors 0
  raw         7351 ops/s            cpu 31.5% rssΔ 6.25MB errors 0

10 pubsub publish-pipeline-100 -> 1 subscriber (deliveries/s) (9000 ops/side/rep, median of 5, interleaved)
  sdk        17337 ops/s  0.69x raw  cpu 25.3% rssΔ 3.25MB errors 0
  raw        25283 ops/s            cpu 21.8% rssΔ 3.5MB errors 0

done. Ceilings: 2-CPU VM shared with other lanes; mock is Python threaded, GIL-bound per process.
```
