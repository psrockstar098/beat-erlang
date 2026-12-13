# Bench results — REAL server (beat-zig, origin/main b84aa74)

2026-12-13, Node 24, shared VM under heavy contention from other
lanes (load average 6.3–8.2 during the runs; absolute ops/s are
depressed and move a lot between runs — ratios within a run are
the signal, and even those swung on pipeline shapes). Server:
`zig build -Dcpu=baseline` (ReleaseFast), default workers
(4, epoll multi-core), loopback. Raw baseline: prebuilt lines,
one socket per worker, FIFO waiter queue, string-split parser,
setNoDelay. Median of 3 interleaved rounds (2 for many-conn),
same op counts both sides. Two full runs, reported as-is:

| Shape | Run 1 SDK | Run 1 raw | ratio | Run 2 SDK | Run 2 raw | ratio |
|---|---:|---:|---:|---:|---:|---:|
| seq 1conn GET | 5,256 | 6,952 | 0.76× | 7,126 | 7,305 | 0.98× |
| seq 1conn SET | 5,425 | 5,991 | 0.91× | 7,297 | 5,744 | 1.27× |
| seq 1conn INCR | 6,170 | 4,770 | 1.29× | 10,119 | 9,629 | 1.05× |
| 1conn 256-concurrent GET | 180,613 | 25,987 | **6.95×** | 236,165 | 33,467 | **7.06×** |
| pipeline 10 mixed | 27,083 | 25,658 | 1.06× | 40,934 | 77,203 | 0.53× |
| pipeline 100 mixed | 99,583 | 133,571 | 0.75× | 60,814 | 62,869 | 0.97× |
| pool32 vs 32 raw sockets mixed | 7,308 | 7,711 | 0.95× | 6,469 | 7,217 | 0.90× |
| 128 conns × 150 GET | 13,352 | 12,970 | 1.03× | 14,318 | 16,828 | 0.85× |

SDK faster in 4/8 shapes (run 1) and 3/8 (run 2). The one stable,
large win is the idiomatic JS shape — concurrent promises on one
connection, where write coalescing turns 256 socket writes into
one (~7× both runs). Sequential single-op is near parity (run 2:
0.98–1.27×). Deep pipeline and pool/many-conn shapes trail the
prebuilt-line raw client by ~3–15% in run 2; pipeline-10 swung
1.06× → 0.53× between runs under contention, so no verdict there
until a quieter box.

Memory: bench process RSS 87.9 MB / 87.2 MB at end of run 1 / 2
(heapUsed 13.7 / 14.5 MB) — that is the whole Node process
running both sides plus 128-connection shapes, not SDK-only.
Per-shape RSS deltas (median round) were ~0 MB for both sides
except the 256-concurrent shape (SDK +3.7 / +6.1 MB, raw
+0 / +0.5 MB — the coalesced outbox + 256 pending promises);
deltas are GC-noisy and reported in the bench JSON output.

Reproduce: build the server, then
`BEAT_ADDR=127.0.0.1:5555 node bench/bench.mjs`.

## Re-run 2026-12-13 — merged protocol-extensions server, quiet VM

Same bench, server built from the merged tree (protocol extensions
+ JS SDK integration fixes), loopback, load ~1. One run, median of
interleaved rounds. Absolute numbers are not comparable with the
contended runs above; ratios are the signal.

| Shape | SDK | raw | ratio |
|---|---:|---:|---:|
| seq 1conn GET | 16,827 | 15,609 | 1.08× |
| seq 1conn SET | 13,449 | 14,263 | 0.94× |
| seq 1conn INCR | 13,435 | 14,559 | 0.92× |
| 1conn 256-concurrent GET | 550,014 | 49,372 | **11.14×** |
| pipeline 10 mixed | 108,557 | 114,748 | 0.95× |
| pipeline 100 mixed | 709,902 | 875,741 | 0.81× |
| pool32 vs 32 raw sockets mixed | 24,701 | 25,262 | 0.98× |
| 128 conns × 150 GET | 30,532 | 30,249 | 1.01× |

SDK faster in 3/8 shapes; concurrent-on-one-connection is the big
win (11.14× here, ~7× under contention), sequential/pool/many-conn
near parity, deep pipeline trails raw by ~19%. Bench process RSS
87.7 MB at end (both sides, as above).
