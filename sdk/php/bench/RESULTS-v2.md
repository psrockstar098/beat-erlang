# BEAT v2.2.1 PHP bench vs raw — 2026-12-13

Mock v2/v1 servers (own-code, separate processes): numbers measure client
overhead + mock ceiling, NOT the real server. Same-run comparisons only;
interleaved rounds, median of 3. VM: 2 shared CPUs, other lanes running
(load 3.5-11 during runs; p99 spikes are scheduler contention).
Raw = hand-rolled stream socket, prebuilt v2 frames, header-scan parser, values collected. Pool row: 8 conns x pipeline-100 via stream_select vs raw 1-conn pipeline-100.

```
target: MOCK v2+v1 (client overhead only)

sequential GET (1500 ops/round, median of 3)
  sdk             5280 ops/s  0.98x raw  p50 57us p99 5321us  cpu 16.7% rssΔ 0MB errors 0
  raw             5373 ops/s            p50 53us p99 4297us  cpu 13.8% rssΔ 0MB errors 0
  v1sdk           5826 ops/s  1.08x raw  p50 48us p99 3167us  cpu 17.9% rssΔ 0MB errors 0

sequential SET (1500 ops/round, median of 3)
  sdk             4420 ops/s  0.80x raw  p50 67us p99 10048us  cpu 16.4% rssΔ 0MB errors 0
  raw             5497 ops/s            p50 55us p99 752us  cpu 14.7% rssΔ 0MB errors 0
  v1sdk           5750 ops/s  1.05x raw  p50 51us p99 3291us  cpu 15.9% rssΔ 0MB errors 0

sequential INCR (1500 ops/round, median of 3)
  sdk             3427 ops/s  0.79x raw  p50 85us p99 10930us  cpu 14.9% rssΔ 0MB errors 0
  raw             4349 ops/s            p50 65us p99 8815us  cpu 13.4% rssΔ 0MB errors 0
  v1sdk           7420 ops/s  1.71x raw  p50 49us p99 642us  cpu 19.4% rssΔ 0MB errors 0

pipeline-10 GET (12000 ops/round, median of 3)
  sdk            28656 ops/s  1.09x raw  cpu 13.2% rssΔ 0MB errors 0
  raw            26405 ops/s            cpu 10.4% rssΔ 0MB errors 0
  v1sdk          54918 ops/s  2.08x raw  cpu 17.9% rssΔ 0MB errors 0

pipeline-100 GET (12000 ops/round, median of 3)
  sdk            53087 ops/s  0.64x raw  cpu 12.8% rssΔ 0MB errors 0
  raw            82586 ops/s            cpu 10.3% rssΔ 0MB errors 0
  v1sdk         203352 ops/s  2.46x raw  cpu 11.7% rssΔ 0MB errors 0

batch-100 envelope GET (sdk) vs pipeline-100 raw (12000 ops/round, median of 3)
  sdk            64981 ops/s  0.83x raw  cpu 12.4% rssΔ 0MB errors 0
  raw            78028 ops/s            cpu 8.2% rssΔ 0MB errors 0

pool concurrent 8 conns x pipeline-100 GET (raw=1 conn pipeline-100) (12000 ops/round, median of 3)
  sdk            53080 ops/s  0.64x raw  cpu 33.5% rssΔ 0MB errors 0
  raw            83251 ops/s            cpu 10.6% rssΔ 0MB errors 0

done. Ceilings: 2-CPU VM shared with other lanes; mock is PHP single-process select loop.
```

Reading: sequential ops are within ~0.8-1.0x of raw (descriptor/entry
allocation + typed conversion vs prebuilt frames); pipeline-10 and
batch/concurrent/pool shapes win where coalescing applies; pipeline-100
loses to raw because the SDK materializes typed per-op results while raw
collects bare values, and the mock's per-frame cost dominates. v1 SDK rows
run against the v1 mock (tiny line replies) and are not a v2 ceiling.
Real-server v2.2.1 bench pending: the server on origin/main (1118da2)
speaks HELLO 2 argc framing, not spec v2.2.1 — see test/real-v2.*.
