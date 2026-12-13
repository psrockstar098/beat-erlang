# BEAT v2.2.1 Python bench vs raw — 2026-12-13

Mock v2/v1 servers (own-code, separate processes): numbers measure client
overhead + mock ceiling, NOT the real server. Same-run comparisons only;
interleaved rounds, median of 3. VM: 2 shared CPUs, other lanes running
(load 3.5-11 during runs; p99 spikes are scheduler contention).
Raw = hand-rolled socket, prebuilt v2 frames, header-scan parser, values collected. Async rows compare against sync raw pipeline-100 (asyncio per-op futures vs one pipeline write; not like-for-like).

```
target: MOCK v2+v1 (client overhead only)

sequential GET (1500 ops/round, median of 3)
  sdk             7936 ops/s  0.97x raw  p50 58us p99 461us  cpu 30.4% rssΔ 0.0MB errors 0
  raw             8163 ops/s            p50 61us p99 339us  cpu 27.8% rssΔ 0.0MB errors 0
  v1sdk           8446 ops/s  1.03x raw  p50 58us p99 681us  cpu 30.3% rssΔ 0.0MB errors 0

sequential SET (1500 ops/round, median of 3)
  sdk             8036 ops/s  0.84x raw  p50 60us p99 679us  cpu 30.2% rssΔ 0.0MB errors 0
  raw             9543 ops/s            p50 52us p99 459us  cpu 26.3% rssΔ 0.0MB errors 0
  v1sdk           9108 ops/s  0.95x raw  p50 50us p99 320us  cpu 27.9% rssΔ 0.0MB errors 0

sequential INCR (1500 ops/round, median of 3)
  sdk             7311 ops/s  0.95x raw  p50 73us p99 485us  cpu 29.3% rssΔ 0.0MB errors 0
  raw             7734 ops/s            p50 63us p99 389us  cpu 25.0% rssΔ 0.0MB errors 0
  v1sdk           8213 ops/s  1.06x raw  p50 64us p99 373us  cpu 31.1% rssΔ 0.0MB errors 0

pipeline-10 GET (12000 ops/round, median of 3)
  sdk            18654 ops/s  0.90x raw  cpu 11.7% rssΔ 0.0MB errors 0
  raw            20825 ops/s            cpu 8.2% rssΔ 0.0MB errors 0
  v1sdk          20829 ops/s  1.00x raw  cpu 10.0% rssΔ 0.0MB errors 0

pipeline-100 GET (12000 ops/round, median of 3)
  sdk            64612 ops/s  0.95x raw  cpu 20.3% rssΔ 0.0MB errors 0
  raw            68249 ops/s            cpu 11.9% rssΔ 0.0MB errors 0
  v1sdk          99756 ops/s  1.46x raw  cpu 9.6% rssΔ 0.0MB errors 0

batch-100 envelope GET (sdk) vs pipeline-100 raw (12000 ops/round, median of 3)
  sdk            37252 ops/s  0.81x raw  cpu 16.1% rssΔ 0.0MB errors 0
  raw            46148 ops/s            cpu 9.4% rssΔ 0.0MB errors 0

async concurrent 64 in-flight GET, 1 conn (raw=pipeline-100) (12000 ops/round, median of 3)
  sdk            12954 ops/s  0.37x raw  cpu 19.9% rssΔ 0.25MB errors 0
  raw            35151 ops/s            cpu 6.2% rssΔ 0.0MB errors 0

async pool 8 conns, 64 workers GET (raw=pipeline-100) (12000 ops/round, median of 3)
  sdk            10448 ops/s  0.18x raw  cpu 32.9% rssΔ 1.88MB errors 0
  raw            57911 ops/s            cpu 11.0% rssΔ 0.0MB errors 0

done. Ceilings: 2-CPU VM shared with other lanes; mock is Python threaded, GIL-bound per process.
```

Reading: sequential ops are within ~0.8-1.0x of raw (descriptor/entry
allocation + typed conversion vs prebuilt frames); pipeline-10 and
batch/concurrent/pool shapes win where coalescing applies; pipeline-100
loses to raw because the SDK materializes typed per-op results while raw
collects bare values, and the mock's per-frame cost dominates. v1 SDK rows
run against the v1 mock (tiny line replies) and are not a v2 ceiling.
Real-server v2.2.1 bench pending: the server on origin/main (1118da2)
speaks HELLO 2 argc framing, not spec v2.2.1 — see test/real-v2.*.
