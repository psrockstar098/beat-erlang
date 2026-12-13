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


## Real-server run — 2026-12-13 (beat-zig v2.2.1, 1da91d4)

Server built in this clone (`zig build -Dcpu=baseline`, ReleaseFast,
4 epoll workers, loopback 127.0.0.1:16556, WAL on). Benches ran
sequentially, one language at a time; each harness reports the median
of its reps with sides alternating/interleaved. VM is a 1.5-CPU quota
shared with other lanes (load at start of this run is the first line
below), so sequential rows are RTT/scheduler-bound and ratios near
1.00x flip run to run. Same-run SDK-vs-raw only.

**Honest result: 0/10 wins vs raw — 10/10 NOT achieved.**
Command: `BEAT_V2_ADDR=127.0.0.1:16556 ruby -Ilib bench/bench_v2.rb 10000`.

```
16:37:04 up  2:27,  0 user,  load average: 3.30, 2.85, 3.26
BEAT v2 Ruby bench, 10000 ops/workload, value 16B, server=127.0.0.1:16556, 3 reps alternating, median
sdk seqGET                       11247 ops/s  p50    65.4us p99    262.1us  cpu 0.60s rss 30MB errors 0
raw v2 seqGET                    14505 ops/s  p50    57.9us p99    210.4us  cpu 0.46s rss 30MB errors 0
  -> LOSS 0.78x raw
sdk seqSET                        4791 ops/s  p50    92.0us p99   4686.0us  cpu 0.75s rss 30MB errors 0
raw v2 seqSET                     5679 ops/s  p50    82.8us p99   2620.6us  cpu 0.55s rss 30MB errors 0
  -> LOSS 0.84x raw
sdk seqINCR                       4475 ops/s  p50    94.0us p99   4836.6us  cpu 0.74s rss 30MB errors 0
raw v2 seqINCR                    5702 ops/s  p50    79.7us p99   4705.8us  cpu 0.54s rss 31MB errors 0
  -> LOSS 0.78x raw
sdk mixed                         5042 ops/s  p50    97.4us p99   4441.4us  cpu 0.81s rss 31MB errors 0
raw v2 mixed                      6157 ops/s  p50    76.8us p99   4389.9us  cpu 0.55s rss 31MB errors 0
  -> LOSS 0.82x raw
sdk pipe10                       31639 ops/s  p50    14.3us p99    618.4us  cpu 0.11s rss 31MB errors 0
raw v2 pipe10                    34219 ops/s  p50    11.9us p99    661.1us  cpu 0.09s rss 31MB errors 0
  -> LOSS 0.92x raw
sdk pipe100                      83097 ops/s  p50     7.2us p99    142.2us  cpu 0.06s rss 31MB errors 0
raw v2 pipe100                   99140 ops/s  p50     6.1us p99    119.8us  cpu 0.04s rss 31MB errors 0
  -> LOSS 0.84x raw
sdk batch100                     49127 ops/s  p50    13.9us p99     72.3us  cpu 0.12s rss 31MB errors 0
raw v2 batch100                 131619 ops/s  p50     4.1us p99     56.7us  cpu 0.03s rss 31MB errors 0
  -> LOSS 0.37x raw
sdk concurrent                    5152 ops/s  p50     0.0us p99      0.0us  cpu 1.51s rss 41MB errors 0
raw v2 concurrent                 7045 ops/s  p50     0.0us p99      0.0us  cpu 1.11s rss 42MB errors 0
  -> LOSS 0.73x raw
sdk pool                          4699 ops/s  p50     0.0us p99      0.0us  cpu 1.92s rss 67MB errors 0
raw v2 pool                       6354 ops/s  p50     0.0us p99      0.0us  cpu 1.39s rss 67MB errors 0
  -> LOSS 0.74x raw
sdk pubsub                        6182 ops/s  p50   109.4us p99    988.3us  cpu 1.55s rss 68MB errors 0
raw v2 pubsub                     8859 ops/s  p50    72.5us p99    363.3us  cpu 0.87s rss 57MB errors 0
  -> LOSS 0.70x raw
WINS 0/10
```


## Real-server rerun — 2026-12-13 pool/seq/batch pass (beat-zig v2.2.1, 1da91d4)

Server = clean-tree 1da91d4 binary (this clone's zig build blocked by
a zwasm hash mismatch in build.zig.zon, outside sdk/** ownership),
4 epoll workers, loopback 127.0.0.1:16556, WAL on. Sequential,
median of reps, sides alternating. VM load 5-7 during these runs
(baseline 2.5-4); same-run SDK-vs-raw only. Ruby/Erlang toolchains
restored from Ubuntu debs extracted under ~/.local after VM reboot
wiped the apt installs.

**Honest result: 0/10 wins vs raw (baseline 0/10; batch100 0.37x ->
0.50x, pipe100 0.84x -> 0.96x, pool 0.74x -> 0.75x) — 10/10 NOT achieved.**
Command: `BEAT_V2_ADDR=127.0.0.1:16556 ruby -Ilib bench/bench_v2.rb 10000`.

```
17:38:05 up 43 min,  0 user,  load average: 4.93, 5.50, 6.15
BEAT v2 Ruby bench, 10000 ops/workload, value 16B, server=127.0.0.1:16556, 3 reps alternating, median
sdk seqGET                        4849 ops/s  p50    65.3us p99    908.3us  cpu 0.58s rss 30MB errors 0
raw v2 seqGET                     6256 ops/s  p50    64.0us p99    997.5us  cpu 0.49s rss 30MB errors 0
  -> LOSS 0.78x raw
sdk seqSET                        3170 ops/s  p50    80.4us p99  11180.9us  cpu 0.72s rss 31MB errors 0
raw v2 seqSET                     4417 ops/s  p50    73.7us p99  10007.2us  cpu 0.53s rss 31MB errors 0
  -> LOSS 0.72x raw
sdk seqINCR                       3787 ops/s  p50    82.5us p99  10443.0us  cpu 0.69s rss 31MB errors 0
raw v2 seqINCR                    5770 ops/s  p50    63.3us p99    817.3us  cpu 0.44s rss 31MB errors 0
  -> LOSS 0.66x raw
sdk mixed                         4330 ops/s  p50    83.1us p99   7111.9us  cpu 0.66s rss 31MB errors 0
raw v2 mixed                      5502 ops/s  p50    65.7us p99   1393.0us  cpu 0.48s rss 31MB errors 0
  -> LOSS 0.79x raw
sdk pipe10                       18551 ops/s  p50    14.5us p99   1344.7us  cpu 0.13s rss 31MB errors 0
raw v2 pipe10                    24753 ops/s  p50    11.2us p99   1313.9us  cpu 0.09s rss 31MB errors 0
  -> LOSS 0.75x raw
sdk pipe100                      61342 ops/s  p50     6.6us p99    139.7us  cpu 0.05s rss 31MB errors 0
raw v2 pipe100                   64083 ops/s  p50     5.7us p99    131.4us  cpu 0.04s rss 31MB errors 0
  -> LOSS 0.96x raw
sdk batch100                     51110 ops/s  p50     7.7us p99    141.2us  cpu 0.07s rss 32MB errors 0
raw v2 batch100                 103056 ops/s  p50     3.4us p99    127.8us  cpu 0.02s rss 32MB errors 0
  -> LOSS 0.50x raw
sdk concurrent                    4267 ops/s  p50     0.0us p99      0.0us  cpu 0.99s rss 40MB errors 0
raw v2 concurrent                 6093 ops/s  p50     0.0us p99      0.0us  cpu 0.59s rss 42MB errors 0
  -> LOSS 0.70x raw
sdk pool                          2595 ops/s  p50     0.0us p99      0.0us  cpu 1.56s rss 64MB errors 0
raw v2 pool                       3451 ops/s  p50     0.0us p99      0.0us  cpu 1.10s rss 64MB errors 0
  -> LOSS 0.75x raw
sdk pubsub                        2497 ops/s  p50   118.8us p99  12140.0us  cpu 1.28s rss 36MB errors 0
raw v2 pubsub                     4389 ops/s  p50    66.7us p99    890.8us  cpu 0.73s rss 35MB errors 0
  -> LOSS 0.57x raw
WINS 0/10
```
