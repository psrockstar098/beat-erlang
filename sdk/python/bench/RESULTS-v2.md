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
