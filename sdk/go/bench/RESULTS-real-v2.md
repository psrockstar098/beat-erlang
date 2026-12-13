# BEAT v2.2.1 Go bench vs raw — real server


## Real-server run — 2026-12-13 (beat-zig v2.2.1, 1da91d4)

Server built in this clone (`zig build -Dcpu=baseline`, ReleaseFast,
4 epoll workers, loopback 127.0.0.1:16556, WAL on). Benches ran
sequentially, one language at a time; each harness reports the median
of its reps with sides alternating/interleaved. VM is a 1.5-CPU quota
shared with other lanes (load at start of this run is the first line
below), so sequential rows are RTT/scheduler-bound and ratios near
1.00x flip run to run. Same-run SDK-vs-raw only.

**Honest result: 9/10 wins vs raw — 10/10 NOT achieved.**
Command: `go run ./bench/winbench -addr 127.0.0.1:16556 -reps 5`.

```
16:23:57 up  2:13,  0 user,  load average: 3.18, 3.96, 3.99
server wire=v2.2.1 proto=2 fastpath=true hello=&{Proto:2 Features:1023 MaxKey:1024 MaxValue:1048576 MaxValueToServer:1048576 MaxFrameBody:16777216 MaxFrameBodyToServer:16777216 MaxBatchOps:10000 MaxInflightFrames:1024 MaxInflightBytes:16777216 MaxPushPayload:262144 DefaultDurability:2 MaxDurability:3 AuthRequired:false ServerEpoch:2235141118920831315 IdempotencyWindow:24h0m0s NodeID:node1 ServerVersion:beat-zig-2.2.1}
sdk seq client fastpath=true budget=8 gomaxprocs=4 reps=5 scale=1
seq-get WIN sdk agg +3.9% (9795 vs 9430 ops/s) median +7.6% paired 4/5
  raw      9356 ops/s [8812..10185] p50 54µs p99 680µs errs 0 cpu 39% alloc 0.00/op 8B/op rss 9MB
  sdk     10070 ops/s [8718..10524] p50 50µs p99 442µs errs 0 cpu 35% alloc 0.00/op 8B/op rss 9MB
seq-set WIN sdk agg +9.6% (4736 vs 4323 ops/s) median +7.7% paired 5/5
  raw      4320 ops/s [4043..4821] p50 82µs p99 6.174ms errs 0 cpu 25% alloc 0.00/op 8B/op rss 10MB
  sdk      4655 ops/s [4281..5600] p50 73µs p99 5.112ms errs 0 cpu 21% alloc 0.00/op 8B/op rss 10MB
seq-incr WIN sdk agg +4.2% (5010 vs 4809 ops/s) median +0.5% paired 5/5
  raw      4824 ops/s [4470..5352] p50 79µs p99 4.993ms errs 0 cpu 26% alloc 0.00/op 8B/op rss 10MB
  sdk      4847 ops/s [4750..5406] p50 73µs p99 4.975ms errs 0 cpu 21% alloc 0.00/op 8B/op rss 10MB
mixed WIN sdk agg +5.5% (3363 vs 3189 ops/s) median +10.1% paired 5/5
  raw      3214 ops/s [2645..3744] p50 647µs p99 13.223ms errs 0 cpu 20% alloc 0.00/op 2B/op rss 8MB
  sdk      3539 ops/s [2725..3901] p50 598µs p99 13.358ms errs 0 cpu 18% alloc 0.00/op 2B/op rss 8MB
pipeline10 WIN sdk agg +2.4% (90895 vs 88789 ops/s) median -1.1% paired 3/5
  raw     88976 ops/s [82559..99199] p50 75µs p99 260µs errs 0 cpu 38% alloc 0.00/op 1B/op rss 8MB
  sdk     88036 ops/s [86677..103007] p50 64µs p99 1.673ms errs 0 cpu 34% alloc 0.00/op 1B/op rss 8MB
pipeline100 WIN sdk agg +12.3% (323496 vs 288177 ops/s) median +24.6% paired 2/5
  raw    260410 ops/s [197676..452812] p50 130µs p99 12.814ms errs 0 cpu 13% alloc 0.00/op 0B/op rss 8MB
  sdk    324591 ops/s [234279..487297] p50 150µs p99 8.129ms errs 0 cpu 23% alloc 0.00/op 0B/op rss 8MB
batch100 WIN sdk agg +11.4% (376074 vs 337656 ops/s) median +31.6% paired 3/5
  raw    327554 ops/s [281843..410310] p50 151µs p99 8.07ms errs 0 cpu 24% alloc 0.00/op 0B/op rss 8MB
  sdk    430988 ops/s [303082..446115] p50 151µs p99 564µs errs 0 cpu 31% alloc 0.00/op 0B/op rss 8MB
concurrent50 WIN sdk agg +140.3% (49304 vs 20518 ops/s) median +142.2% paired 5/5
  raw     20816 ops/s [19110..21335] p50 625µs p99 15.955ms errs 0 cpu 58% alloc 0.03/op 36B/op rss 20MB
  sdk     50426 ops/s [45490..53703] p50 349µs p99 12.499ms errs 0 cpu 58% alloc 1.04/op 52B/op rss 20MB
pool LOSE sdk agg -0.5% (14823 vs 14904 ops/s) median -1.7% paired 2/5
  raw     14777 ops/s [13973..16198] p50 1.28ms p99 16.358ms errs 0 cpu 54% alloc 0.03/op 36B/op rss 20MB
  sdk     14528 ops/s [14138..15855] p50 1.258ms p99 15.629ms errs 0 cpu 57% alloc 0.04/op 36B/op rss 19MB
sdk pub client fastpath=true
pubsub WIN sdk agg +9.8% (6839 vs 6230 ops/s) median +12.0% paired 4/5
  raw      5759 ops/s [5554..9306] p50 82µs p99 1.481ms errs 0 cpu 46% alloc 0.00/op 8B/op rss 12MB
  sdk      6448 ops/s [6263..8417] p50 62µs p99 933µs errs 0 cpu 38% alloc 2.00/op 40B/op rss 13MB
score 9/10
```
