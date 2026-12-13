# BEAT v2.2.1 JS/TS bench vs raw — 2026-12-13

Mock v2/v1 servers (own-code, separate processes): numbers measure client
overhead + mock ceiling, NOT the real server. Same-run comparisons only;
interleaved rounds, median of 3. VM: 2 shared CPUs, other lanes running
(load 3.5-11 during runs; p99 spikes are scheduler contention).
Raw = hand-rolled net socket, prebuilt v2 frames, FIFO waiters, values collected. SDK pipeline/batch materialize per-op {ok,value} results; raw collects bare values.

```
target: MOCK v2+v1 (client overhead only, not server ceiling)

sequential GET (1500 ops/round, median of 3)
  sdk             2806 ops/s  0.96x raw  p50 92us p99 11725us  cpu 20.9% rssΔ 0.25MB errors 0
  raw             2910 ops/s            p50 90us p99 9589us  cpu 14.9% rssΔ 0MB errors 0
  v1sdk           3159 ops/s  1.09x raw  p50 86us p99 10768us  cpu 21.3% rssΔ 0.5MB errors 0

sequential SET (1500 ops/round, median of 3)
  sdk             2670 ops/s  0.82x raw  p50 127us p99 12247us  cpu 20.6% rssΔ 0.38MB errors 0
  raw             3275 ops/s            p50 85us p99 12091us  cpu 18.3% rssΔ 0MB errors 0
  v1sdk           3609 ops/s  1.10x raw  p50 78us p99 11286us  cpu 23.5% rssΔ 0.44MB errors 0

sequential INCR (1500 ops/round, median of 3)
  sdk             3125 ops/s  0.88x raw  p50 88us p99 12184us  cpu 21.7% rssΔ 0.77MB errors 0
  raw             3565 ops/s            p50 71us p99 11485us  cpu 16.1% rssΔ 0MB errors 0
  v1sdk           3932 ops/s  1.10x raw  p50 67us p99 10223us  cpu 17.9% rssΔ 0MB errors 0

pipeline-10 GET (12000 ops/round, median of 3)
  sdk            27338 ops/s  1.09x raw  cpu 22.4% rssΔ 1MB errors 0
  raw            25016 ops/s            cpu 17.6% rssΔ 0.13MB errors 0
  v1sdk          35791 ops/s  1.43x raw  cpu 19.6% rssΔ 0MB errors 0

pipeline-100 GET (12000 ops/round, median of 3)
  sdk           115683 ops/s  0.61x raw  cpu 16.9% rssΔ 2.5MB errors 0
  raw           188373 ops/s            cpu 14.5% rssΔ 0MB errors 0
  v1sdk         129601 ops/s  0.69x raw  cpu 7.1% rssΔ 0MB errors 0

batch-100 envelope GET (sdk) vs pipeline-100 raw (12000 ops/round, median of 3)
  sdk            96623 ops/s  1.04x raw  cpu 32% rssΔ 3MB errors 0
  raw            92942 ops/s            cpu 19% rssΔ 2MB errors 0
```

Reading: sequential ops are within ~0.8-1.0x of raw (descriptor/entry
allocation + typed conversion vs prebuilt frames); pipeline-10 and
batch/concurrent/pool shapes win where coalescing applies; pipeline-100
loses to raw because the SDK materializes typed per-op results while raw
collects bare values, and the mock's per-frame cost dominates. v1 SDK rows
run against the v1 mock (tiny line replies) and are not a v2 ceiling.
Real-server v2.2.1 bench pending: the server on origin/main (1118da2)
speaks HELLO 2 argc framing, not spec v2.2.1 — see test/real-v2.*.
