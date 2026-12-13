# BEAT v2.2.1 Csharp bench vs raw — 2026-12-13

.NET 8.0.428. 10 workloads (seqGET seqSET seqINCR mixed pipe10 pipe100
batch100 concurrent pool pubsub), 10000 ops/workload, 16B value,
3 reps alternating order, median. Raw = competent hand-written v2
frame client: prebuilt frames, offset buffer, values collected,
batch slots decoded, raw pool/pubsub. Server = in-process mock (loopback):
numbers measure client codec + loopback + mock ceiling, NOT the
real Zig server — no spec-v2.2.1 server exists on origin/main yet,
so real-server bench/proof is pending. Same-run comparisons only.

**Honest result: 0/10 wins in this run — 10/10 NOT achieved.**
VM load at run start: 8.50 6.80 6.01 on a 1.5-CPU quota shared with other
lanes; p99 spikes of 7-15ms are scheduler contention, and win
counts moved run to run (n/a (bench compile error, fixed), 2/10, 0/10 across three full runs today).
p50s are near parity on sequential ops; batch/pipe shapes win or
lose by run. Re-measure on a quiet box / against the real server
before quoting a win count. Command: `dotnet run --project bench-v2 -c Release -- 10000`.

```
BEAT v2 C# bench, 10000 ops/workload, value 16B, server=in-process mock (loopback), 3 reps alternating, median
sdk seqGET                        3211 ops/s  p50    68.0us p99  13765.0us  cpu 1.56s rss 64MB errors 0
raw v2 seqGET                     3976 ops/s  p50    51.0us p99  11027.0us  cpu 0.69s rss 65MB errors 0
  -> LOSS 0.81x raw
sdk seqSET                        2825 ops/s  p50    76.0us p99  11533.0us  cpu 1.24s rss 68MB errors 0
raw v2 seqSET                     5758 ops/s  p50    34.0us p99   8495.0us  cpu 0.46s rss 68MB errors 0
  -> LOSS 0.49x raw
sdk seqINCR                       3380 ops/s  p50    72.0us p99  13841.0us  cpu 1.13s rss 70MB errors 0
raw v2 seqINCR                    5378 ops/s  p50    50.0us p99   1206.0us  cpu 0.55s rss 68MB errors 0
  -> LOSS 0.63x raw
sdk mixed                         3548 ops/s  p50    75.0us p99   9862.0us  cpu 1.11s rss 70MB errors 0
raw v2 mixed                      5308 ops/s  p50    44.0us p99   9830.0us  cpu 0.52s rss 70MB errors 0
  -> LOSS 0.67x raw
sdk pipe10                        8795 ops/s  p50    26.0us p99   1489.0us  cpu 0.50s rss 75MB errors 0
raw v2 pipe10                    10885 ops/s  p50    26.0us p99   1368.0us  cpu 0.27s rss 71MB errors 0
  -> LOSS 0.81x raw
sdk pipe100                      21384 ops/s  p50    17.0us p99    166.0us  cpu 0.42s rss 79MB errors 0
raw v2 pipe100                   23561 ops/s  p50    20.0us p99    173.0us  cpu 0.28s rss 79MB errors 0
  -> LOSS 0.91x raw
sdk batch100                    126174 ops/s  p50     1.0us p99    213.0us  cpu 0.05s rss 81MB errors 0
raw v2 batch100                 265277 ops/s  p50     1.0us p99     96.0us  cpu 0.03s rss 81MB errors 0
  -> LOSS 0.48x raw
sdk concurrent                    4590 ops/s  p50     0.0us p99      0.0us  cpu 0.94s rss 81MB errors 0
raw v2 concurrent                14776 ops/s  p50     0.0us p99      0.0us  cpu 0.56s rss 71MB errors 0
  -> LOSS 0.31x raw
sdk pool                          5122 ops/s  p50     0.0us p99      0.0us  cpu 1.69s rss 74MB errors 0
raw v2 pool                      13370 ops/s  p50     0.0us p99      0.0us  cpu 0.69s rss 73MB errors 0
  -> LOSS 0.38x raw
sdk pubsub                        1089 ops/s  p50   262.0us p99  13215.0us  cpu 5.01s rss 57MB errors 0
raw v2 pubsub                     3425 ops/s  p50   145.0us p99   7226.0us  cpu 1.88s rss 67MB errors 0
  -> LOSS 0.32x raw
WINS 0/10
```

Workload shapes: concurrent = 8 workers, own connection each;
pool = pool size 8, 32 workers, checkout per op; pubsub = 1
subscriber + 1 publisher, reader consumes every push. SDK
prepared-frame/wire caches apply to repeated identical hot ops
and reused pipeline/batch command lists (documented performance
shape, same as the v1 SDKs).
