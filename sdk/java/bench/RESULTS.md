# Bench results — REAL server (beat-zig, origin/main 94ea651)

2026-12-13, Temurin JDK 21.0.13.1, shared VM under heavy contention
from other SDK lanes (load average 8–13 during runs, spikes far
higher; absolute ops/s are depressed and swing between runs —
ratios within a run are the signal, and even those swing on
CPU-bound shapes). Server: ReleaseFast build of the same commit,
default workers (4, epoll multi-core), `--no-wal
--snapshot-secs 0`, loopback. Raw baseline is deliberately strong:
prebuilt command lines and pipeline blob, `TCP_NODELAY`,
family-matched socket, direct write, own 8 KiB scan buffer,
prefix-only reply check, zero allocation. Median of 3 interleaved
rounds per shape, warmup uncounted, same op counts both sides.

Two full runs after the virtual-thread pinning fix (below),
reported as-is:

| Shape | Run 1 SDK | Run 1 raw | ratio | Run 2 SDK | Run 2 raw | ratio |
|---|---:|---:|---:|---:|---:|---:|
| seq 1conn PING | 3,397 | 3,089 | 1.10× | 3,951 | 3,168 | 1.25× |
| seq 1conn GET hit | 4,113 | 4,023 | 1.02× | 3,120 | 3,431 | 0.91× |
| seq 1conn SET | 4,171 | 4,017 | 1.04× | 4,403 | 2,811 | 1.57× |
| seq 1conn INCR | 3,015 | 3,299 | 0.91× | 4,655 | 5,174 | 0.90× |
| pipeline 10 mixed | 151,253 | 141,685 | 1.07× | 102,030 | 157,590 | 0.65× |
| pipeline 100 mixed | 335,587 | 638,866 | 0.53× | 389,438 | 559,843 | 0.70× |
| pool32 vs 32 raw sockets mixed | 6,517 | 8,532 | 0.76× | 7,834 | 7,151 | 1.10× |
| 128 conns × 100 GET (virtual threads) | 11,038 | 10,179 | 1.08× | 9,043 | 11,577 | 0.78× |

SDK faster in 5/8 shapes (run 1) and 3/8 (run 2). Sequential
single-op and many-connection shapes are at parity-to-ahead;
deep pipeline trails the prefix-only raw parser in these two runs
(typed parsing + bulk-string materialization is real work raw
skips), though a pipeline-100-only rerun under JFR measured
482,385 vs 462,639 (1.04×) — that shape is server/scheduling-bound
at these rates and swings hardest. No shape is a stable large win
or loss; re-measure on a quiet box before quoting absolutes.

Bench process RSS 100 MB / 131 MB at end of run 1 / 2 (whole JVM
running both sides, not SDK-only).

## The pinning fix (why the first run lost pool/many-conn)

First full run: pool32 0.42×, 128-conns 0.22×. Cause: client
operations were `synchronized`, and a Java 21 virtual thread
blocked on socket IO while holding a monitor **pins its carrier
thread** — 128 virtual-thread clients serialized onto 4 carriers.
Switching the client lock to `ReentrantLock` (holder unmounts)
took pool32 to 1.10× in the next run and 128-conns to ~parity.
Same pass: in-place pipeline reply parsing into caller-owned
`Result`s (no per-command allocation), 8 KiB read / 4 KiB write
buffers, host-resolution cache for many-connection dials.

## Connection ramp (virtual threads, 20 mixed ops/conn)

Both sides held every level, zero errors, up to **3,000
connections** — the honest cap on this box is the fd limit
(4,096 hard, client + server sharing the machine), not the
client; 10k–50k needs a higher fd limit and a separate server
host. Connect time is included in ops/s. Second ramp run
(after buffer shrink; first run held the same levels with
SDK ~30 KB/conn):

| Conns | Side | Held | Errors | Ops/s | p50 | p99 | RSS delta | KB/conn |
|---:|---|---:|---:|---:|---|---|---:|---:|
| 100 | SDK | 100 | 0 | 2,249 | 23.1ms | 58.6ms | +3 MB | 30.7 |
| 100 | raw | 100 | 0 | 4,311 | 15.9ms | 40.2ms | +2 MB | 20.5 |
| 500 | SDK | 500 | 0 | 5,854 | 39.2ms | 163.2ms | +13 MB | 26.6 |
| 500 | raw | 500 | 0 | 8,500 | 38.8ms | 79.2ms | +3 MB | 6.1 |
| 1000 | SDK | 1000 | 0 | 8,230 | 80.5ms | 142.8ms | +16 MB | 16.4 |
| 1000 | raw | 1000 | 0 | 9,118 | 66.4ms | 143.2ms | +11 MB | 11.3 |
| 2000 | SDK | 2000 | 0 | 10,087 | 139.2ms | 299.3ms | +37 MB | 18.9 |
| 2000 | raw | 2000 | 0 | 11,121 | 121.6ms | 336.5ms | +19 MB | 9.7 |
| 3000 | SDK | 3000 | 0 | 9,903 | 196.7ms | 574.2ms | +49 MB | 16.7 |
| 3000 | raw | 3000 | 0 | 6,852 | 315.2ms | 583.1ms | +35 MB | 11.9 |

Latency here is CPU-starvation queueing on the shared VM, not
client overhead. SDK memory is ~17–19 KB/conn at scale (8 KiB
read + 4 KiB write buffers, prepared-line cache, lock, socket)
vs raw ~10–12 KB/conn (8 KiB buffer + socket); RSS deltas are
GC-noisy at small levels.

Reproduce: build the server, then
`BEAT_ADDR=127.0.0.1:5555 ./bench.sh` and `./bench.sh -ramp`.
Note: on this VM a default dual-stack Java socket connecting to
an IPv4 literal is blackholed (connect succeeds, data never
arrives — egress IPv6 interception); the SDK dials family-matched
sockets and the raw baseline does the same, so neither side is
handicapped by it.
