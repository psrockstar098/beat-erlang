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


## Real-server run — 2026-12-13 (beat-zig v2.2.1, 1da91d4)

Server built in this clone (`zig build -Dcpu=baseline`, ReleaseFast,
4 epoll workers, loopback 127.0.0.1:16556, WAL on). Benches ran
sequentially, one language at a time; each harness reports the median
of its reps with sides alternating/interleaved. VM is a 1.5-CPU quota
shared with other lanes (load at start of this run is the first line
below), so sequential rows are RTT/scheduler-bound and ratios near
1.00x flip run to run. Same-run SDK-vs-raw only.

**Honest result: 0/10 wins vs raw — 10/10 NOT achieved.**
Command: `BEAT_V2_ADDR=127.0.0.1:16556 dotnet run --project bench-v2 -c Release -- 10000`.

```
16:35:01 up  2:25,  0 user,  load average: 2.50, 2.54, 3.23
BEAT v2 C# bench, 10000 ops/workload, value 16B, server=127.0.0.1:16556, 3 reps alternating, median
sdk seqGET                        3872 ops/s  p50    72.0us p99   4005.0us  cpu 1.23s rss 53MB errors 0
raw v2 seqGET                     6813 ops/s  p50    41.0us p99    347.0us  cpu 0.38s rss 48MB errors 0
  -> LOSS 0.57x raw
sdk seqSET                        4377 ops/s  p50   109.0us p99   4810.0us  cpu 1.96s rss 67MB errors 0
raw v2 seqSET                     6895 ops/s  p50    65.0us p99   4544.0us  cpu 0.31s rss 66MB errors 0
  -> LOSS 0.63x raw
sdk seqINCR                       3754 ops/s  p50   118.0us p99   5052.0us  cpu 2.05s rss 67MB errors 0
raw v2 seqINCR                    6697 ops/s  p50    66.0us p99    405.0us  cpu 0.33s rss 67MB errors 0
  -> LOSS 0.56x raw
sdk mixed                         5021 ops/s  p50   104.0us p99   4359.0us  cpu 1.95s rss 68MB errors 0
raw v2 mixed                      7948 ops/s  p50    61.0us p99    649.0us  cpu 0.31s rss 68MB errors 0
  -> LOSS 0.63x raw
sdk pipe10                       34587 ops/s  p50    14.0us p99    568.0us  cpu 0.24s rss 68MB errors 0
raw v2 pipe10                    53834 ops/s  p50     9.0us p99    462.0us  cpu 0.05s rss 68MB errors 0
  -> LOSS 0.64x raw
sdk pipe100                     150258 ops/s  p50     3.0us p99     52.0us  cpu 0.04s rss 68MB errors 0
raw v2 pipe100                  179032 ops/s  p50     3.0us p99     70.0us  cpu 0.02s rss 68MB errors 0
  -> LOSS 0.84x raw
sdk batch100                    134484 ops/s  p50     4.0us p99     55.0us  cpu 0.06s rss 68MB errors 0
raw v2 batch100                 167370 ops/s  p50     3.0us p99     76.0us  cpu 0.01s rss 68MB errors 0
  -> LOSS 0.80x raw
sdk concurrent                    8930 ops/s  p50     0.0us p99      0.0us  cpu 1.04s rss 70MB errors 0
raw v2 concurrent                17750 ops/s  p50     0.0us p99      0.0us  cpu 0.32s rss 69MB errors 0
  -> LOSS 0.50x raw
sdk pool                          1127 ops/s  p50     0.0us p99      0.0us  cpu 1.77s rss 72MB errors 0
raw v2 pool                      12583 ops/s  p50     0.0us p99      0.0us  cpu 0.56s rss 72MB errors 0
  -> LOSS 0.09x raw
sdk pubsub                        4476 ops/s  p50    98.0us p99   7798.0us  cpu 2.20s rss 75MB errors 0
raw v2 pubsub                    11956 ops/s  p50    63.0us p99    242.0us  cpu 0.47s rss 74MB errors 0
  -> LOSS 0.37x raw
WINS 0/10
```


## Real-server rerun — 2026-12-13 pool/seq/batch pass (beat-zig v2.2.1, 1da91d4)

Server = clean-tree 1da91d4 binary (this clone's zig build blocked by
a zwasm hash mismatch in build.zig.zon, outside sdk/** ownership),
4 epoll workers, loopback 127.0.0.1:16556, WAL on. Benches ran
sequentially, median of reps, sides alternating/interleaved. VM load
was 6-13 during these runs (other lanes; baseline runs saw 2.5-4),
so absolute ops/s are depressed and near-1.00x rows flip run to run.
Same-run SDK-vs-raw only.

**Honest result: 0/10 wins vs raw (baseline 0/10; pool 0.09x -> 0.46x, seqGET 0.57x -> 0.84x, concurrent 0.50x -> 0.77x under far worse load) — 10/10 NOT achieved.**
Command: `BEAT_V2_ADDR=127.0.0.1:16556 dotnet run --project bench-v2 -c Release -- 10000`.

```
17:12:22 up 17 min,  0 user,  load average: 10.32, 10.45, 7.35
BEAT v2 C# bench, 10000 ops/workload, value 16B, server=127.0.0.1:16556, 3 reps alternating, median
sdk seqGET                        2604 ops/s  p50    71.0us p99  10897.0us  cpu 0.84s rss 53MB errors 0
raw v2 seqGET                     3104 ops/s  p50    44.0us p99  11649.0us  cpu 0.41s rss 49MB errors 0
  -> LOSS 0.84x raw
sdk seqSET                        2730 ops/s  p50    76.0us p99  10291.0us  cpu 0.90s rss 68MB errors 0
raw v2 seqSET                     4315 ops/s  p50    46.0us p99   4566.0us  cpu 0.25s rss 66MB errors 0
  -> LOSS 0.63x raw
sdk seqINCR                       2487 ops/s  p50   101.0us p99  13176.0us  cpu 0.94s rss 68MB errors 0
raw v2 seqINCR                    4389 ops/s  p50    49.0us p99   4718.0us  cpu 0.24s rss 68MB errors 0
  -> LOSS 0.57x raw
sdk mixed                         3402 ops/s  p50    84.0us p99  10911.0us  cpu 0.85s rss 68MB errors 0
raw v2 mixed                      7443 ops/s  p50    46.0us p99   1068.0us  cpu 0.24s rss 68MB errors 0
  -> LOSS 0.46x raw
sdk pipe10                       24897 ops/s  p50     9.0us p99   1108.0us  cpu 0.10s rss 68MB errors 0
raw v2 pipe10                    30941 ops/s  p50     6.0us p99   1017.0us  cpu 0.06s rss 68MB errors 0
  -> LOSS 0.80x raw
sdk pipe100                      55659 ops/s  p50     3.0us p99    155.0us  cpu 0.09s rss 69MB errors 0
raw v2 pipe100                  159873 ops/s  p50     1.0us p99    149.0us  cpu 0.01s rss 68MB errors 0
  -> LOSS 0.35x raw
sdk batch100                     64323 ops/s  p50     4.0us p99    152.0us  cpu 0.05s rss 69MB errors 0
raw v2 batch100                 103713 ops/s  p50     3.0us p99    144.0us  cpu 0.01s rss 69MB errors 0
  -> LOSS 0.62x raw
sdk concurrent                    3963 ops/s  p50     0.0us p99      0.0us  cpu 0.82s rss 70MB errors 0
raw v2 concurrent                 5124 ops/s  p50     0.0us p99      0.0us  cpu 0.30s rss 70MB errors 0
  -> LOSS 0.77x raw
sdk pool                          3109 ops/s  p50     0.0us p99      0.0us  cpu 0.97s rss 72MB errors 0
raw v2 pool                       6741 ops/s  p50     0.0us p99      0.0us  cpu 0.47s rss 71MB errors 0
  -> LOSS 0.46x raw
sdk pubsub                        1696 ops/s  p50   102.0us p99  11666.0us  cpu 1.30s rss 59MB errors 0
raw v2 pubsub                     2659 ops/s  p50    52.0us p99  11626.0us  cpu 0.35s rss 59MB errors 0
  -> LOSS 0.64x raw
WINS 0/10
```
