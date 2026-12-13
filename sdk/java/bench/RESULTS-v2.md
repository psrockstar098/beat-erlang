# BEAT v2.2.1 Java bench vs raw — 2026-12-13

Java 21 (Temurin 21.0.13.1). 10 workloads (seqGET seqSET seqINCR mixed pipe10 pipe100
batch100 concurrent pool pubsub), 10000 ops/workload, 16B value,
3 reps alternating order, median. Raw = competent hand-written v2
frame client: prebuilt frames, offset buffer, values collected,
batch slots decoded, raw pool/pubsub. Server = in-process mock (loopback):
numbers measure client codec + loopback + mock ceiling, NOT the
real Zig server — no spec-v2.2.1 server exists on origin/main yet,
so real-server bench/proof is pending. Same-run comparisons only.

**Honest result: 3/10 wins in this run — 10/10 NOT achieved.**
VM load at run start: 6.56 6.20 5.76 on a 1.5-CPU quota shared with other
lanes; p99 spikes of 7-15ms are scheduler contention, and win
counts moved run to run (4/10 (load 3.5-6.3), 3/10, 3/10 across three full runs today).
p50s are near parity on sequential ops; batch/pipe shapes win or
lose by run. Re-measure on a quiet box / against the real server
before quoting a win count. Command: `./bench-v2.sh 10000`.

```
BEAT v2 Java bench, 10000 ops/workload, value 16B, server=in-process mock (loopback), 3 reps alternating, median
sdk seqGET                        6020 ops/s  p50    52.0us p99   2049.0us  cpu 0.68s heap 3MB errors 0
raw v2 seqGET                     5250 ops/s  p50    44.0us p99  12130.0us  cpu 0.93s heap 8MB errors 0
  -> WIN 1.15x raw
sdk seqSET                        5752 ops/s  p50    49.0us p99   8389.0us  cpu 0.89s heap 11MB errors 0
raw v2 seqSET                     4737 ops/s  p50    47.0us p99   1666.0us  cpu 0.60s heap 14MB errors 0
  -> WIN 1.21x raw
sdk seqINCR                       5754 ops/s  p50    42.0us p99   1639.0us  cpu 0.60s heap 3MB errors 0
raw v2 seqINCR                    5156 ops/s  p50    48.0us p99  10085.0us  cpu 0.57s heap 36MB errors 0
  -> WIN 1.12x raw
sdk mixed                         4124 ops/s  p50    44.0us p99   5206.0us  cpu 0.86s heap 25MB errors 0
raw v2 mixed                      5313 ops/s  p50    43.0us p99   1327.0us  cpu 0.55s heap 28MB errors 0
  -> LOSS 0.78x raw
sdk pipe10                       11840 ops/s  p50    26.0us p99   1434.0us  cpu 0.35s heap 39MB errors 0
raw v2 pipe10                    12265 ops/s  p50    22.0us p99   1360.0us  cpu 0.29s heap 44MB errors 0
  -> LOSS 0.97x raw
sdk pipe100                      17015 ops/s  p50    26.0us p99    192.0us  cpu 0.19s heap 58MB errors 0
raw v2 pipe100                   17275 ops/s  p50    29.0us p99    187.0us  cpu 0.24s heap 52MB errors 0
  -> LOSS 0.98x raw
sdk batch100                     82790 ops/s  p50     3.0us p99    146.0us  cpu 0.05s heap 64MB errors 0
raw v2 batch100                 102229 ops/s  p50     2.0us p99    143.0us  cpu 0.04s heap 69MB errors 0
  -> LOSS 0.81x raw
sdk concurrent                    9882 ops/s  p50     0.0us p99      0.0us  cpu 0.83s heap 53MB errors 0
raw v2 concurrent                12858 ops/s  p50     0.0us p99      0.0us  cpu 0.74s heap 36MB errors 0
  -> LOSS 0.77x raw
sdk pool                          8412 ops/s  p50     0.0us p99      0.0us  cpu 1.06s heap 13MB errors 0
raw v2 pool                       9010 ops/s  p50     0.0us p99      0.0us  cpu 0.88s heap 26MB errors 0
  -> LOSS 0.93x raw
sdk pubsub                        2923 ops/s  p50    78.0us p99  12179.0us  cpu 1.42s heap 74MB errors 0
raw v2 pubsub                     3047 ops/s  p50    68.0us p99  10904.0us  cpu 1.06s heap 6MB errors 0
  -> LOSS 0.96x raw
WINS 3/10
```

Workload shapes: concurrent = 8 workers, own connection each;
pool = pool size 8, 32 workers, checkout per op; pubsub = 1
subscriber + 1 publisher, reader consumes every push. SDK
prepared-frame/wire caches apply to repeated identical hot ops
and reused pipeline/batch command lists (documented performance
shape, same as the v1 SDKs).


## Real-server run — 2026-12-13 (beat-zig v2.2.1, 1da91d4)

Server built in this clone (`zig build -Dcpu=baseline`, ReleaseFast,
4 epoll workers, loopback 127.0.0.1:16556, WAL on). Benches ran
sequentially, one language at a time; each harness reports the median
of its reps with sides alternating/interleaved. VM is a 1.5-CPU quota
shared with other lanes (load at start of this run is the first line
below), so sequential rows are RTT/scheduler-bound and ratios near
1.00x flip run to run. Same-run SDK-vs-raw only.

**Honest result: 3/10 wins vs raw — 10/10 NOT achieved.**
Command: `BEAT_V2_ADDR=127.0.0.1:16556 ./bench-v2.sh 10000`.

```
16:33:58 up  2:23,  0 user,  load average: 1.82, 2.51, 3.28
BEAT v2 Java bench, 10000 ops/workload, value 16B, server=127.0.0.1:16556, 3 reps alternating, median
sdk seqGET                       13284 ops/s  p50    52.0us p99    279.0us  cpu 0.56s heap 6MB errors 0
raw v2 seqGET                    16295 ops/s  p50    50.0us p99    220.0us  cpu 0.40s heap 7MB errors 0
  -> LOSS 0.82x raw
sdk seqSET                        5685 ops/s  p50    72.0us p99   4409.0us  cpu 0.57s heap 14MB errors 0
raw v2 seqSET                     6397 ops/s  p50    70.0us p99   4440.0us  cpu 0.45s heap 4MB errors 0
  -> LOSS 0.89x raw
sdk seqINCR                       5981 ops/s  p50    78.0us p99   4530.0us  cpu 0.58s heap 7MB errors 0
raw v2 seqINCR                    6153 ops/s  p50    70.0us p99   4524.0us  cpu 0.42s heap 7MB errors 0
  -> LOSS 0.97x raw
sdk mixed                         6228 ops/s  p50    78.0us p99   4552.0us  cpu 0.57s heap 19MB errors 0
raw v2 mixed                      7362 ops/s  p50    67.0us p99   4649.0us  cpu 0.47s heap 19MB errors 0
  -> LOSS 0.85x raw
sdk pipe10                       45552 ops/s  p50     9.0us p99    649.0us  cpu 0.09s heap 24MB errors 0
raw v2 pipe10                    49470 ops/s  p50     8.0us p99    495.0us  cpu 0.04s heap 22MB errors 0
  -> LOSS 0.92x raw
sdk pipe100                     202717 ops/s  p50     2.0us p99    131.0us  cpu 0.02s heap 28MB errors 0
raw v2 pipe100                  181385 ops/s  p50     2.0us p99     72.0us  cpu 0.02s heap 27MB errors 0
  -> WIN 1.12x raw
sdk batch100                    150285 ops/s  p50     3.0us p99    158.0us  cpu 0.03s heap 31MB errors 0
raw v2 batch100                 208236 ops/s  p50     2.0us p99     78.0us  cpu 0.01s heap 32MB errors 0
  -> LOSS 0.72x raw
sdk concurrent                   14358 ops/s  p50     0.0us p99      0.0us  cpu 0.47s heap 7MB errors 0
raw v2 concurrent                15930 ops/s  p50     0.0us p99      0.0us  cpu 0.42s heap 40MB errors 0
  -> LOSS 0.90x raw
sdk pool                         10932 ops/s  p50     0.0us p99      0.0us  cpu 0.72s heap 56MB errors 0
raw v2 pool                      10518 ops/s  p50     0.0us p99      0.0us  cpu 0.69s heap 9MB errors 0
  -> WIN 1.04x raw
sdk pubsub                        9569 ops/s  p50    62.0us p99    330.0us  cpu 0.91s heap 10MB errors 0
raw v2 pubsub                     9437 ops/s  p50    72.0us p99    334.0us  cpu 0.75s heap 15MB errors 0
  -> WIN 1.01x raw
WINS 3/10
```
