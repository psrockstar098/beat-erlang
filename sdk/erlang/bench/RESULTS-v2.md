# BEAT v2.2.1 Erlang bench vs raw — 2026-12-13

Erlang OTP 25. 10 workloads (seqGET seqSET seqINCR mixed pipe10 pipe100
batch100 concurrent pool pubsub), 10000 ops/workload, 16B value,
3 reps alternating order, median. Raw = competent hand-written v2
frame client: prebuilt frames, offset buffer, values collected,
batch slots decoded, raw pool/pubsub. Server = in-VM mock (loopback):
numbers measure client codec + loopback + mock ceiling, NOT the
real Zig server — no spec-v2.2.1 server exists on origin/main yet,
so real-server bench/proof is pending. Same-run comparisons only.

**Honest result: 3/10 wins in this run — 10/10 NOT achieved.**
VM load at run start: 7.51 7.14 6.26 on a 1.5-CPU quota shared with other
lanes; p99 spikes of 7-15ms are scheduler contention, and win
counts moved run to run (5/10 (load 3.4-6.3), 2/10, 3/10 across three full runs today).
p50s are near parity on sequential ops; batch/pipe shapes win or
lose by run. Re-measure on a quiet box / against the real server
before quoting a win count. Command: `make bench-v2 (BENCH_OPS=10000)`.

```
BEAT v2 Erlang bench, 10000 ops/workload, value 16B, server=in-VM mock (loopback), 3 reps alternating, median
sdk seqGET 3328 ops/s  p50 98us p99 7399us  cpu 610ms mem 15MB errors 0
raw v2 seqGET 3318 ops/s  p50 111us p99 9882us  cpu 594ms mem 15MB errors 0
  -> WIN 1.00x raw
sdk seqSET 3568 ops/s  p50 96us p99 8385us  cpu 584ms mem 15MB errors 0
raw v2 seqSET 3473 ops/s  p50 98us p99 11057us  cpu 591ms mem 15MB errors 0
  -> WIN 1.03x raw
sdk seqINCR 2856 ops/s  p50 113us p99 7320us  cpu 613ms mem 15MB errors 0
raw v2 seqINCR 3422 ops/s  p50 103us p99 11133us  cpu 561ms mem 15MB errors 0
  -> LOSS 0.83x raw
sdk mixed 3379 ops/s  p50 98us p99 10393us  cpu 606ms mem 15MB errors 0
raw v2 mixed 3876 ops/s  p50 95us p99 10320us  cpu 543ms mem 15MB errors 0
  -> LOSS 0.87x raw
sdk pipe10 7888 ops/s  p50 41us p99 1423us  cpu 201ms mem 16MB errors 0
raw v2 pipe10 8791 ops/s  p50 38us p99 1393us  cpu 265ms mem 16MB errors 0
  -> LOSS 0.90x raw
sdk pipe100 9827 ops/s  p50 58us p99 399us  cpu 153ms mem 17MB errors 0
raw v2 pipe100 12405 ops/s  p50 42us p99 226us  cpu 230ms mem 17MB errors 0
  -> LOSS 0.79x raw
sdk batch100 165752 ops/s  p50 3us p99 96us  cpu 27ms mem 16MB errors 0
raw v2 batch100 125732 ops/s  p50 3us p99 111us  cpu 22ms mem 16MB errors 0
  -> WIN 1.32x raw
sdk concurrent 3225 ops/s  p50 0us p99 0us  cpu 797ms mem 16MB errors 0
raw v2 concurrent 3847 ops/s  p50 0us p99 0us  cpu 644ms mem 15MB errors 0
  -> LOSS 0.84x raw
sdk pool 3243 ops/s  p50 0us p99 0us  cpu 1268ms mem 17MB errors 0
raw v2 pool 4637 ops/s  p50 0us p99 0us  cpu 699ms mem 16MB errors 0
  -> LOSS 0.70x raw
sdk pubsub 1356 ops/s  p50 190us p99 14640us  cpu 1126ms mem 17MB errors 0
raw v2 pubsub 2173 ops/s  p50 165us p99 12211us  cpu 978ms mem 16MB errors 0
  -> LOSS 0.62x raw
WINS 3/10
```

Workload shapes: concurrent = 8 workers, own connection each;
pool = pool size 8, 32 workers, checkout per op; pubsub = 1
subscriber + 1 publisher, reader consumes every push. SDK
prepared-frame/wire caches apply to repeated identical hot ops
and reused pipeline/batch command lists (documented performance
shape, same as the v1 SDKs).
