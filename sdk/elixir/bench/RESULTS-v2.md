# BEAT v2.2.1 Elixir bench vs raw — 2026-12-13

Elixir 1.14.0 / OTP 25. 10 workloads (seqGET seqSET seqINCR mixed pipe10 pipe100
batch100 concurrent pool pubsub), 10000 ops/workload, 16B value,
3 reps alternating order, median. Raw = competent hand-written v2
frame client: prebuilt frames, offset buffer, values collected,
batch slots decoded, raw pool/pubsub. Server = in-VM mock (loopback):
numbers measure client codec + loopback + mock ceiling, NOT the
real Zig server — no spec-v2.2.1 server exists on origin/main yet,
so real-server bench/proof is pending. Same-run comparisons only.

**Honest result: 5/10 wins in this run — 10/10 NOT achieved.**
VM load at run start: 6.97 6.81 6.26 on a 1.5-CPU quota shared with other
lanes; p99 spikes of 7-15ms are scheduler contention, and win
counts moved run to run (n/a (bench compile error, fixed), 3/10, 5/10 across three full runs today).
p50s are near parity on sequential ops; batch/pipe shapes win or
lose by run. Re-measure on a quiet box / against the real server
before quoting a win count. Command: `BENCH_OPS=10000 mix run bench/bench_v2.exs`.

```
BEAT v2 Elixir bench, 10000 ops/workload, value 16B, server=in-VM mock (loopback), 3 reps alternating, median
sdk seqGET                   1792 ops/s  p50 115us p99 12388us  cpu 764ms mem 28MB errors 0
raw v2 seqGET                1816 ops/s  p50 116us p99 13622us  cpu 771ms mem 28MB errors 0
  -> LOSS 0.99x raw
sdk seqSET                   3081 ops/s  p50 104us p99 1391us  cpu 652ms mem 28MB errors 0
raw v2 seqSET                2828 ops/s  p50 109us p99 8285us  cpu 603ms mem 28MB errors 0
  -> WIN 1.09x raw
sdk seqINCR                  3041 ops/s  p50 117us p99 9881us  cpu 652ms mem 28MB errors 0
raw v2 seqINCR               2954 ops/s  p50 113us p99 10181us  cpu 646ms mem 28MB errors 0
  -> WIN 1.03x raw
sdk mixed                    5058 ops/s  p50 100us p99 1175us  cpu 605ms mem 28MB errors 0
raw v2 mixed                 3443 ops/s  p50 92us p99 3954us  cpu 670ms mem 28MB errors 0
  -> WIN 1.47x raw
sdk pipe10                   6152 ops/s  p50 47us p99 1546us  cpu 244ms mem 29MB errors 0
raw v2 pipe10                8495 ops/s  p50 42us p99 1399us  cpu 254ms mem 27MB errors 0
  -> LOSS 0.72x raw
sdk pipe100                  14182 ops/s  p50 36us p99 189us  cpu 199ms mem 29MB errors 0
raw v2 pipe100               16444 ops/s  p50 30us p99 167us  cpu 176ms mem 28MB errors 0
  -> LOSS 0.86x raw
sdk batch100                 231793 ops/s  p50 3us p99 56us  cpu 23ms mem 28MB errors 0
raw v2 batch100              157361 ops/s  p50 2us p99 60us  cpu 26ms mem 28MB errors 0
  -> WIN 1.47x raw
sdk concurrent               4812 ops/s  p50 0us p99 0us  cpu 658ms mem 29MB errors 0
raw v2 concurrent            4716 ops/s  p50 0us p99 0us  cpu 652ms mem 27MB errors 0
  -> WIN 1.02x raw
sdk pool                     2688 ops/s  p50 0us p99 0us  cpu 1340ms mem 31MB errors 0
raw v2 pool                  3785 ops/s  p50 0us p99 0us  cpu 618ms mem 28MB errors 0
  -> LOSS 0.71x raw
sdk pubsub                   1162 ops/s  p50 192us p99 14705us  cpu 1321ms mem 29MB errors 0
raw v2 pubsub                1219 ops/s  p50 181us p99 14349us  cpu 1147ms mem 28MB errors 0
  -> LOSS 0.95x raw
WINS 5/10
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

**Honest result: 2/10 wins vs raw — 10/10 NOT achieved.**
Command: `BEAT_V2_ADDR=127.0.0.1:16556 BENCH_OPS=10000 mix run bench/bench_v2.exs`.

```
16:39:30 up  2:29,  0 user,  load average: 3.45, 3.13, 3.30
BEAT v2 Elixir bench, 10000 ops/workload, value 16B, server=127.0.0.1:16556, 3 reps alternating, median
sdk seqGET                   10351 ops/s  p50 66us p99 473us  cpu 513ms mem 29MB errors 0
raw v2 seqGET                11033 ops/s  p50 63us p99 434us  cpu 483ms mem 29MB errors 0
  -> LOSS 0.94x raw
sdk seqSET                   4448 ops/s  p50 106us p99 4738us  cpu 770ms mem 29MB errors 0
raw v2 seqSET                4881 ops/s  p50 101us p99 4703us  cpu 580ms mem 29MB errors 0
  -> LOSS 0.91x raw
sdk seqINCR                  3561 ops/s  p50 134us p99 5054us  cpu 510ms mem 29MB errors 0
raw v2 seqINCR               3891 ops/s  p50 132us p99 4994us  cpu 394ms mem 29MB errors 0
  -> LOSS 0.92x raw
sdk mixed                    4318 ops/s  p50 125us p99 4789us  cpu 447ms mem 29MB errors 0
raw v2 mixed                 4233 ops/s  p50 123us p99 4435us  cpu 396ms mem 29MB errors 0
  -> WIN 1.02x raw
sdk pipe10                   44623 ops/s  p50 12us p99 483us  cpu 96ms mem 29MB errors 0
raw v2 pipe10                32736 ops/s  p50 15us p99 490us  cpu 56ms mem 29MB errors 0
  -> WIN 1.36x raw
sdk pipe100                  148401 ops/s  p50 5us p99 55us  cpu 43ms mem 29MB errors 0
raw v2 pipe100               159309 ops/s  p50 3us p99 53us  cpu 31ms mem 29MB errors 0
  -> LOSS 0.93x raw
sdk batch100                 109459 ops/s  p50 5us p99 55us  cpu 22ms mem 29MB errors 0
raw v2 batch100              156666 ops/s  p50 3us p99 55us  cpu 9ms mem 29MB errors 0
  -> LOSS 0.7x raw
sdk concurrent               6599 ops/s  p50 0us p99 0us  cpu 618ms mem 31MB errors 0
raw v2 concurrent            8036 ops/s  p50 0us p99 0us  cpu 543ms mem 29MB errors 0
  -> LOSS 0.82x raw
sdk pool                     5825 ops/s  p50 0us p99 0us  cpu 1198ms mem 31MB errors 0
raw v2 pool                  8939 ops/s  p50 0us p99 0us  cpu 612ms mem 29MB errors 0
  -> LOSS 0.65x raw
sdk pubsub                   8002 ops/s  p50 92us p99 365us  cpu 464ms mem 30MB errors 0
raw v2 pubsub                8488 ops/s  p50 72us p99 289us  cpu 468ms mem 30MB errors 0
  -> LOSS 0.94x raw
WINS 2/10
```
