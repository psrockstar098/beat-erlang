# BEAT protocol bench report — v1 vs v2 vs raw, ramp to 200k

Harness: `bench/proto_worker.zig` (Zig epoll load worker, up to 16
client processes, source IPs rotate across 127/8 aliases) +
`bench/proto_bench.py` coordinator. Run: `bash bench/run-proto.sh
matrix|ramp|all`. Client styles, same server build, same run,
alternating order, median of reps: v1 = line protocol built+parsed
per op; v2 = landed binary framing built+parsed per op; raw1/raw2
= prebuilt bytes reused, replies counted by framing only (the
hand-rolled ceiling reference).

Important divergence, plainly: the landed server v2 (1118da2,
docs/protocol.md) is text `HELLO 2` upgrade then u32be argc/argv
frames with command names on the wire. It is NOT spec v2.2.1
opcode framing: no binary HELLO schema, no BATCH/QUIET/HAS_ID
opcodes. Probe evidence: v1 PING ok, `HELLO 2` -> `+HELLO 2`,
spec binary HELLO frame -> timeout/no reply. Batch workloads
below are therefore N frames/lines in one send for every style.
SDK lanes speak spec v2.2.1 to their mock doubles; the server
does not yet. Numbers here measure the real server.

## VM matrix (server 1118da2, workers auto=4, WAL on)

Dev VM shared with other lanes (load average 4-7 on 4 vCPU,
1.5 CPU cell), so absolute ops/s and p99 are depressed and noisy;
compare within this run only. CI numbers are the clean ones.
Median of 3 reps, 3 s measure, 0 errors and 0 connect errors in
every cell below.

Sequential 1 conn pipeline1: v1 2,004 ops/s p50 81us p99 12.2ms;
v2 1,120 ops/s p50 121us p99 15.1ms; raw1 4,666 ops/s p50 44us
p99 5.5ms; raw2 4,107 ops/s p50 49us p99 9.4ms. Server CPU
11-14% of one core, RSS ~17 MB.

Concurrent 100 conns pipeline1: v1 7,933 ops/s p50 12.9ms p99
48.7ms; v2 6,960 p50 14.5ms p99 44.9ms; raw1 11,609 p50 3.4ms
p99 37.6ms; raw2 11,076 p50 4.7ms p99 39.1ms. Server CPU
22-23%, RSS 18.3 MB.

Pipeline10 100 conns: v1 56,208 ops/s p50 18.1ms p99 58.1ms;
v2 65,980 p50 16.4ms p99 52.7ms; raw1 68,027 p50 16.4ms p99
42.4ms; raw2 64,665 p50 16.1ms p99 54.8ms. Server CPU 22-26%.

Pipeline100 100 conns: v1 230,397 ops/s p50 39.1ms p99 162.8ms;
v2 227,388 p50 39.1ms p99 162.8ms; raw1 276,541 p50 26.3ms p99
289.1ms; raw2 311,800 p50 23.8ms p99 144.6ms. Server CPU
23-31%, RSS 19.7 MB.

Batch10 (10 in one send): v1 19,787 ops/s; v2 31,641; raw1
36,924; raw2 24,215. Batch100: v1 161,913; v2 161,446; raw1
179,768; raw2 154,414. No BATCH opcode exists server-side, so
batch == pipeline here by construction.

Mixed presence cycle 100 conns: v1 4,209 ops/s p50 16.1ms p99
219.1ms; v2 5,431 p50 14.8ms p99 261.9ms; raw1 7,954; raw2
8,027. Mixed pipeline10: v1 41,383; v2 43,745; raw1 11,769;
raw2 10,990 (raw cells hit server-side set growth from earlier
cells; treat raw mixed-pipeline10 as polluted, rerun on CI).

Hot-key INCR/GET 100 conns: v1 7,928 ops/s p50 10.8ms p99
51.6ms; v2 8,267 p50 11.7ms p99 44.1ms; raw1 7,849; raw2
7,931. Server CPU 18-21%, RSS ~32 MB.

Value 16B SET/GET 50 conns: v1 5,062 ops/s; v2 5,611; raw1
6,717; raw2 6,555. Value 256B: v1 4,964; v2 5,684; raw1 5,695;
raw2 5,171. Value 4KB: v1 4,472 p50 9.8ms; v2 5,239 p50
4.7ms; raw1 5,157; raw2 5,447. Value 64KB (v2 only, v1 cap
4096B): v2 646 ops/s p50 23.4ms p99 107.4ms, server CPU 38%,
RSS 140.5 MB; raw2 361 ops/s.

Pubsub fanout 500 subs, 4 pubs pipeline10: v1 457 publish ops/s,
231,152 push/s delivered, server CPU 46%, RSS 145.7 MB; v2 533
publish ops/s, 265,129 push/s, server CPU 67%, RSS 224.8 MB;
raw1 544 / 272,249 push/s; raw2 503 / 251,219 push/s. 0 errors.

## VM ramp and the exact ceiling

Ramp = connect all, idle hold 2 s, then every connection active
pipeline1 mixed 3 s. Held means accepted and answered (PONG /
HELLO reply), not handshake-in-backlog.

1000 conns: v1 held 1000/1000 idle 1000, 10,427 ops/s p50
81.4ms p99 338.8ms, server CPU 17%, RSS 16.3 MB, 1 client proc;
v2 held 1000, 13,610 ops/s p50 64.2ms p99 241.9ms, CPU 22%,
RSS 21.4 MB; raw1 held 1000, 15,740 ops/s; raw2 held 1000,
11,542 ops/s. 0 errors.

5000 conns: every style held exactly 4076/5000, idle held 4076,
0 measure errors on held conns. v1 15,026-17,881 ops/s, v2
13,764-21,324, raw1 22,302, raw2 28,756 (two runs). Server CPU
6-8% (connect-bound, not load-bound), RSS 22-37 MB, 2 client
procs x 2500.

10000 conns: held 4076/10000 all styles, 0 errors on held.
v1 17,629 ops/s, v2 15,552, raw1 24,116, raw2 24,430. 3 client
procs x 3334.

Exact VM blocker: RLIMIT_NOFILE hard = soft = 4096 for every
process; `sudo prlimit` raise fails EPERM despite root
(no-new-privs), server /proc limits confirm 4096/4096, server fd
count pins at exactly 4096. 4076 held = 4096 minus ~20 server
fds (listeners, WAL stripes, epoll). No client sharding fixes a
single server process fd cap. 20k-200k on this VM is impossible,
not slow. That is the honest ceiling: 4,076 connections.

## 50k/100k/150k/200k proof path (CI)

The existing bench workflow (cannot edit it: gh token lacks
workflow scope) runs on every push to main on a 4 vCPU/16 GB
runner where sudo prlimit works (existing harness already
re-execs under it; that runner has held 350k and measured 500k
v1, see bench/STATUS.md). bench/run.sh now runs this protocol
bench after the compare, budget-guarded: matrix reps1 plus ramp
50,000 / 100,000 / 150,000 / 200,000, all four styles,
idle+active, up to 16 client processes (12,500 conns/proc at
200k, fd limit 262,144/proc via prlimit, one 127/8 source alias
per proc = ~28k ephemeral ports per proc, source base rotates
per cell against TIME_WAIT). Results: bench/results/proto-ci.json
+ proto-ci.log in the bench-results artifact, written
incrementally so a timeout still leaves finished levels.
Sharding plan if one host caps: same worker binary on N client
hosts, each --src-base disjoint, coordinator aggregates the
per-worker JSON histograms exactly; server stays one process.

## Scalability / concurrency / performance / CPU / memory / jump

Scalability: VM proves 1k held+active all styles and a hard
4,076 ceiling at 5k/10k targets, 0 errors at the ceiling; the
50k-200k levels run on CI where fd limits lift. Concurrency:
held == target at 1k, idle hold loses zero connections, active
phase 0 errors at every level run. Performance: v2 beats v1
where framing should win (pipeline10 +17%, batch10 +60%, mixed
+29%, values +11-17%, pubsub push +15%) and loses where it
should not (sequential -44%, pipeline1 100 conns -12%,
pipeline100 -1%): landed v2 still sends command names and
argc/argv lengths, so small-op overhead is real until spec
opcode framing lands server-side. CPU: server 17-26% of one
core in matrix cells (shared VM, client+other lanes compete);
v2 server CPU similar to v1 per cell, pubsub v2 hotter (67%
vs 46%). Memory: RSS 16-20 MB matrix, 21-37 MB ramp, pubsub
146-225 MB, 64KB values 140 MB; per-connection RSS at 1k held
is ~5 KB over baseline and falling with scale on CI data.
Jump vs v1: no uniform jump yet. v2 is a pipelining/bulk/
binary-value win and a small-sequential-op loss on this server
build. Spec v2.2.1 opcode framing (8-byte header, no command
names, BATCH/QUIET) is the unlanded piece that targets exactly
the losing cells; this harness measures it the day it lands
(probe flips, batch becomes a real opcode).

SDK vs raw per language, 10 workloads, 10/10 target: owned by
the SDK lanes (sdk/* bench vs raw in each language); this lane
provides the server-side v1/v2/raw reference those numbers
compare against. Not claimed here.
