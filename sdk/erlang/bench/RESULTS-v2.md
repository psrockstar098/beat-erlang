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


## Real-server run — 2026-12-13 (beat-zig v2.2.1, 1da91d4)

Server built in this clone (`zig build -Dcpu=baseline`, ReleaseFast,
4 epoll workers, loopback 127.0.0.1:16556, WAL on). Benches ran
sequentially, one language at a time; each harness reports the median
of its reps with sides alternating/interleaved. VM is a 1.5-CPU quota
shared with other lanes (load at start of this run is the first line
below), so sequential rows are RTT/scheduler-bound and ratios near
1.00x flip run to run. Same-run SDK-vs-raw only.

**Honest result: 5/10 wins vs raw — 10/10 NOT achieved.**
Command: `BEAT_V2_ADDR=127.0.0.1:16556 BENCH_OPS=10000 make bench-v2`.

```
16:38:18 up  2:28,  0 user,  load average: 4.23, 3.13, 3.32
BEAT v2 Erlang bench, 10000 ops/workload, value 16B, server=127.0.0.1:16556, 3 reps alternating, median
sdk seqGET 11999 ops/s  p50 62us p99 718us  cpu 426ms mem 16MB errors 0
raw v2 seqGET 11494 ops/s  p50 58us p99 237us  cpu 432ms mem 16MB errors 0
  -> WIN 1.04x raw
sdk seqSET 4863 ops/s  p50 99us p99 4566us  cpu 808ms mem 16MB errors 0
raw v2 seqSET 6343 ops/s  p50 85us p99 3369us  cpu 668ms mem 16MB errors 0
  -> LOSS 0.77x raw
sdk seqINCR 5061 ops/s  p50 92us p99 4695us  cpu 775ms mem 16MB errors 0
raw v2 seqINCR 5496 ops/s  p50 89us p99 4961us  cpu 751ms mem 16MB errors 0
  -> LOSS 0.92x raw
sdk mixed 5577 ops/s  p50 90us p99 4808us  cpu 745ms mem 16MB errors 0
raw v2 mixed 5185 ops/s  p50 90us p99 4526us  cpu 726ms mem 16MB errors 0
  -> WIN 1.08x raw
sdk pipe10 31443 ops/s  p50 15us p99 491us  cpu 74ms mem 16MB errors 0
raw v2 pipe10 35099 ops/s  p50 14us p99 642us  cpu 44ms mem 16MB errors 0
  -> LOSS 0.90x raw
sdk pipe100 128251 ops/s  p50 5us p99 52us  cpu 41ms mem 16MB errors 0
raw v2 pipe100 163180 ops/s  p50 3us p99 55us  cpu 27ms mem 16MB errors 0
  -> LOSS 0.79x raw
sdk batch100 166875 ops/s  p50 3us p99 51us  cpu 31ms mem 16MB errors 0
raw v2 batch100 147291 ops/s  p50 4us p99 53us  cpu 10ms mem 16MB errors 0
  -> WIN 1.13x raw
sdk concurrent 9038 ops/s  p50 0us p99 0us  cpu 540ms mem 18MB errors 0
raw v2 concurrent 8929 ops/s  p50 0us p99 0us  cpu 475ms mem 16MB errors 0
  -> WIN 1.01x raw
sdk pool 5380 ops/s  p50 0us p99 0us  cpu 1269ms mem 18MB errors 0
raw v2 pool 8468 ops/s  p50 0us p99 0us  cpu 585ms mem 16MB errors 0
  -> LOSS 0.64x raw
sdk pubsub 7894 ops/s  p50 103us p99 413us  cpu 468ms mem 17MB errors 0
raw v2 pubsub 7700 ops/s  p50 93us p99 831us  cpu 507ms mem 17MB errors 0
  -> WIN 1.03x raw
WINS 5/10
```


## Real-server rerun — 2026-12-13 pool/seq/batch pass (beat-zig v2.2.1, 1da91d4)

Server = clean-tree 1da91d4 binary (this clone's zig build blocked by
a zwasm hash mismatch in build.zig.zon, outside sdk/** ownership),
4 epoll workers, loopback 127.0.0.1:16556, WAL on. Sequential,
median of reps, sides alternating. VM load 5-7 during these runs
(baseline 2.5-4); same-run SDK-vs-raw only. Ruby/Erlang toolchains
restored from Ubuntu debs extracted under ~/.local after VM reboot
wiped the apt installs.

**Honest result: 4 wins in the 9 workloads completed before the
110s bench timeout cut pubsub (baseline 5/10; pool 0.64x -> 0.58x
this run, 0.65x in the run before; batch100 1.30x, pipe10 1.30x) —
10/10 NOT achieved.** A prior full run this pass scored 2/10 at
load 6.3. Pool cpu remains ~2.5x raw: attach/detach + pool-process
handoff per op vs raw's bare queue process.
Command: `BEAT_V2_ADDR=127.0.0.1:16556 BENCH_OPS=10000 make bench-v2`.

```
BEAT v2 Erlang bench, 10000 ops/workload, value 16B, server=127.0.0.1:16556, 3 reps alternating, median
sdk seqGET 4847 ops/s  p50 57us p99 10073us  cpu 263ms mem 16MB errors 0
raw v2 seqGET 5563 ops/s  p50 57us p99 1722us  cpu 207ms mem 16MB errors 0
  -> LOSS 0.87x raw
sdk seqSET 4300 ops/s  p50 75us p99 856us  cpu 381ms mem 17MB errors 0
raw v2 seqSET 4136 ops/s  p50 69us p99 10488us  cpu 369ms mem 16MB errors 0
  -> WIN 1.04x raw
sdk seqINCR 3845 ops/s  p50 79us p99 10525us  cpu 267ms mem 17MB errors 0
raw v2 seqINCR 4384 ops/s  p50 71us p99 1654us  cpu 339ms mem 17MB errors 0
  -> LOSS 0.88x raw
sdk mixed 4132 ops/s  p50 70us p99 9225us  cpu 342ms mem 17MB errors 0
raw v2 mixed 4192 ops/s  p50 64us p99 8356us  cpu 210ms mem 17MB errors 0
  -> LOSS 0.99x raw
sdk pipe10 32378 ops/s  p50 10us p99 1005us  cpu 57ms mem 17MB errors 0
raw v2 pipe10 24846 ops/s  p50 12us p99 1218us  cpu 34ms mem 16MB errors 0
  -> WIN 1.30x raw
sdk pipe100 132167 ops/s  p50 4us p99 85us  cpu 22ms mem 16MB errors 0
raw v2 pipe100 138748 ops/s  p50 3us p99 110us  cpu 20ms mem 16MB errors 0
  -> LOSS 0.95x raw
sdk batch100 158180 ops/s  p50 3us p99 74us  cpu 13ms mem 16MB errors 0
raw v2 batch100 122018 ops/s  p50 3us p99 115us  cpu 21ms mem 16MB errors 0
  -> WIN 1.30x raw
sdk concurrent 4684 ops/s  p50 0us p99 0us  cpu 416ms mem 18MB errors 0
raw v2 concurrent 4454 ops/s  p50 0us p99 0us  cpu 434ms mem 16MB errors 0
  -> WIN 1.05x raw
sdk pool 3783 ops/s  p50 0us p99 0us  cpu 973ms mem 19MB errors 0
raw v2 pool 6493 ops/s  p50 0us p99 0us  cpu 371ms mem 16MB errors 0
  -> LOSS 0.58x raw
=INFO REPORT==== 13-Dec-2026::17:46:32.425152 ===
SIGTERM received - shutting down

make: *** wait: No child processes.  Stop.
make: *** Waiting for unfinished jobs....
make: *** wait: No child processes.  Stop.
```
