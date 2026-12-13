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
