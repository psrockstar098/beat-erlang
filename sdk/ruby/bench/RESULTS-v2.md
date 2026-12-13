# BEAT v2.2.1 Ruby bench vs raw — 2026-12-13

Ruby 3.2.3. 10 workloads (seqGET seqSET seqINCR mixed pipe10 pipe100
batch100 concurrent pool pubsub), 10000 ops/workload, 16B value,
3 reps alternating order, median. Raw = competent hand-written v2
frame client: prebuilt frames, offset buffer, values collected,
batch slots decoded, raw pool/pubsub. Server = forked mock process (loopback):
numbers measure client codec + loopback + mock ceiling, NOT the
real Zig server — no spec-v2.2.1 server exists on origin/main yet,
so real-server bench/proof is pending. Same-run comparisons only.

**Honest result: 1/10 wins in this run — 10/10 NOT achieved.**
VM load at run start: 6.64 6.37 5.74 on a 1.5-CPU quota shared with other
lanes; p99 spikes of 7-15ms are scheduler contention, and win
counts moved run to run (3/10 (load 3.5-6.3), 1/10, 1/10 across three full runs today).
p50s are near parity on sequential ops; batch/pipe shapes win or
lose by run. Re-measure on a quiet box / against the real server
before quoting a win count. Command: `ruby -Ilib bench/bench_v2.rb 10000`.

```
BEAT v2 Ruby bench, 10000 ops/workload, value 16B, server=forked mock (loopback), 3 reps alternating, median
sdk seqGET                        3498 ops/s  p50    94.0us p99  10125.2us  cpu 0.59s rss 30MB errors 0
raw v2 seqGET                     4344 ops/s  p50    67.1us p99  10021.7us  cpu 0.42s rss 30MB errors 0
  -> LOSS 0.81x raw
sdk seqSET                        3733 ops/s  p50    79.1us p99  11457.4us  cpu 0.54s rss 30MB errors 0
raw v2 seqSET                     4381 ops/s  p50    67.9us p99   7316.4us  cpu 0.41s rss 30MB errors 0
  -> LOSS 0.85x raw
sdk seqINCR                       4164 ops/s  p50    78.0us p99  10099.7us  cpu 0.50s rss 30MB errors 0
raw v2 seqINCR                    4894 ops/s  p50    66.9us p99   9383.2us  cpu 0.39s rss 30MB errors 0
  -> LOSS 0.85x raw
sdk mixed                         3166 ops/s  p50    88.1us p99  10220.9us  cpu 0.66s rss 31MB errors 0
raw v2 mixed                      4433 ops/s  p50    70.0us p99   1794.9us  cpu 0.43s rss 31MB errors 0
  -> LOSS 0.71x raw
sdk pipe10                        6824 ops/s  p50    53.9us p99   1471.0us  cpu 0.23s rss 31MB errors 0
raw v2 pipe10                     7342 ops/s  p50    51.6us p99   1403.6us  cpu 0.22s rss 31MB errors 0
  -> LOSS 0.93x raw
sdk pipe100                      10882 ops/s  p50    63.3us p99    301.9us  cpu 0.18s rss 32MB errors 0
raw v2 pipe100                    9411 ops/s  p50    86.0us p99    218.6us  cpu 0.19s rss 32MB errors 0
  -> WIN 1.16x raw
sdk batch100                     29614 ops/s  p50    19.0us p99    141.3us  cpu 0.10s rss 32MB errors 0
raw v2 batch100                  41185 ops/s  p50    11.3us p99    132.0us  cpu 0.03s rss 33MB errors 0
  -> LOSS 0.72x raw
sdk concurrent                    3630 ops/s  p50     0.0us p99      0.0us  cpu 1.01s rss 41MB errors 0
raw v2 concurrent                 4604 ops/s  p50     0.0us p99      0.0us  cpu 0.64s rss 43MB errors 0
  -> LOSS 0.79x raw
sdk pool                          2157 ops/s  p50     0.0us p99      0.0us  cpu 1.60s rss 62MB errors 0
raw v2 pool                       2673 ops/s  p50     0.0us p99      0.0us  cpu 1.24s rss 69MB errors 0
  -> LOSS 0.81x raw
sdk pubsub                        1090 ops/s  p50   262.0us p99  14358.9us  cpu 1.50s rss 39MB errors 0
raw v2 pubsub                     1251 ops/s  p50   184.9us p99  12898.4us  cpu 1.06s rss 39MB errors 0
  -> LOSS 0.87x raw
WINS 1/10
```

Workload shapes: concurrent = 8 workers, own connection each;
pool = pool size 8, 32 workers, checkout per op; pubsub = 1
subscriber + 1 publisher, reader consumes every push. SDK
prepared-frame/wire caches apply to repeated identical hot ops
and reused pipeline/batch command lists (documented performance
shape, same as the v1 SDKs).
