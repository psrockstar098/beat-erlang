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

## CI proof run 49120035895 (fb4b5c1, 4 vCPU/16 GB runner)

Matrix reps1 2 s, ramp idle 2 s + active 3 s. Server CPU/RSS
sampling matched the prlimit wrapper this run (0% / 7.2 MB
constant = invalid, fixed after); ops/latency/held/errors are
client-measured and valid. Client CPU is sum across procs.

Sequential: v1 24,790 ops/s p50 32.6us p99 193.9us; v2 24,736
p50 32.6us p99 197.8us; raw1 38,540 p50 25.7us p99 49.5us;
raw2 33,791 p50 27.9us p99 54.6us.
100 conns pipeline1: v1 172,438 p50 576us p99 1,153us; v2
170,568 p50 576us p99 1,176us; raw1 173,364 p99 731us; raw2
176,979 p99 636us.
Pipeline10: v1 1,543,625; v2 1,520,675; raw1 1,643,645; raw2
1,624,630. Pipeline100: v1 5,610,700 p50 1,747us p99 4,175us;
v2 5,842,350 p50 1,614us p99 4,344us; raw1 6,745,350; raw2
7,103,200. Batch10: v1 1,527,590; v2 1,529,710; raw ~1.67M.
Batch100: v1 5,629,900; v2 5,825,300; raw1 6,730,050; raw2
7,117,791.
Mixed 100 conns: v1 168,161; v2 169,402; raw1 170,060; raw2
179,354. Mixed pipeline10: v1 1,250,645; v2 999,535; raw
collapsed (113,140 / 66,622, same anomaly as VM, prebuilt-round
key reuse interacts with server set state; not a raw ceiling).
Hot-key: v1 162,376; v2 162,464; raw1 164,420; raw2 165,192,
p50 ~600us p99 ~1,150us all.
Value 16B: v1 156,524; v2 156,232; raw ~145k. 256B: v1
154,490; v2 152,548; raw ~151k. 4KB: v1 143,881 p99 1,405us;
v2 145,459 p99 1,223us; raw ~75k (same prebuilt-key anomaly).
64KB v2 only: v2 11,152 ops/s p50 1,614us p99 4,990us; raw2
4,446.
Pubsub 500 subs: v1 3,548 publish/s, 1,769,221 push/s; v2
4,010 publish/s, 2,007,320 push/s (+13%); raw1 4,005 /
2,000,128; raw2 4,198 / 2,097,425. 0 errors.

Ramp, every level held idle and active, 0 errors, 0 connect
errors, all four styles:
50,000: v1 148,722 ops/s p50 332ms p99 484ms; v2 147,514 p50
339ms p99 513ms; raw1 176,214; raw2 175,425. 13 client procs.
100,000: v1 140,823 p50 691ms p99 912ms; v2 137,691 p50 705ms
p99 1,007ms; raw1 172,463; raw2 171,492. 16 procs x 6,250.
150,000: v1 135,235 p50 1,112ms p99 1,496ms; v2 136,420 p50
1,112ms p99 1,438ms; raw1 161,658; raw2 162,627. 16 x 9,375.
200,000: v1 133,592 p50 1,496ms p99 1,974ms p99.9 2,095ms; v2
128,614 p50 1,496ms p99 1,974ms; raw1 159,478 p50 1,203ms p99
1,588ms; raw2 155,616 p50 1,227ms p99 1,685ms. 16 x 12,500.
Latency at pipeline1 is queueing arithmetic (held / ops/s);
throughput holds ~130-176k ops/s from 50k to 200k, no cliff.
Client CPU 135-176% of one core total across procs: load
generator and server share the runner, so these are floors.

Verdict update: on a clean host v2 == v1 within noise on small
ops (sequential, pipeline1, hot-key, values), v2 +3-4% at
pipeline100/batch100, +13% pubsub fanout, and v2 alone carries
64KB values. Raw prebuilt ceilings sit 15-35% above both at
depth. The spec opcode framing remains the unlanded jump.

## Spec v2.2.1 CI proof — runs 49133175939 (5ca3b66) and 49137991259 (e218f35)

Harness updated to spec framing against spec server 1da91d4:
direct binary HELLO (all features, no HAS_ID), opcode frames,
real BATCH envelope (MORE-aware BATCH_REPLY counting), PUSH
0x08 / ERROR 0x07 parsing. Ramp runs before matrix in CI.
Probe both runs: v1 true, spec frame HELLO true (97-byte reply),
text HELLO 2 upgrade true. Local smoke before push: all matrix
cells + 1k ramp, 0 errors.

Ramp (idle hold 2 s, then every connection active pipeline1
mixed 3 s; held = accepted and answered). Every level, every
style, both runs: held == idle held == target, 0 connect
errors, 0 measure errors, no worker errors. 13 client procs at
50k, 16 at 100k-200k (12,500 conns/proc at 200k).

Run 49137991259 (server CPU/RSS sampling valid; CPU is % of one
core, RSS is server peak during the cell on one long-lived
server process, so it is cumulative across cells):
50,000: v1 121,316 ops/s p50 413ms p99 602ms, server CPU 130%,
RSS 21.2 MB; v2 112,042 p50 447ms p99 826ms, CPU 134%, RSS
44.4 MB; raw1 121,700 p50 397ms p99 810ms, CPU 125%, RSS
44.5 MB; raw2 118,026 p50 405ms p99 651ms, CPU 127%, RSS
45.7 MB. Client CPU 162-173% total across procs.
100,000: v1 114,545 p50 876ms p99 1,438ms, CPU 118%, RSS
49.3 MB; v2 109,633 p50 894ms p99 1,355ms, CPU 126%, RSS
76.2 MB; raw1 116,759 p50 810ms p99 1,252ms, CPU 115%, RSS
76.6 MB; raw2 114,724 p50 876ms p99 1,382ms, CPU 120%, RSS
78.3 MB.
150,000: v1 106,672 p50 1,277ms p99 2,095ms, CPU 125%, RSS
79.9 MB; v2 100,823 p50 1,355ms p99 2,013ms, CPU 125%, RSS
101.2 MB; raw1 116,630 p50 1,252ms p99 1,753ms, CPU 118%,
RSS 112.9 MB; raw2 108,333 p50 1,277ms p99 2,054ms, CPU
134%, RSS 115.6 MB.
200,000: v1 95,828 p50 1,467ms p99 2,605ms p99.9 2,764ms,
CPU 124%, RSS 120.8 MB; v2 98,694 p50 1,619ms p99 2,454ms
p99.9 2,605ms, CPU 127%, RSS 138.8 MB; raw1 113,999 p50
1,438ms p99 2,406ms, CPU 116%, RSS 139.5 MB; raw2 103,723
p50 1,496ms p99 2,876ms, CPU 128%, RSS 140.4 MB. Client CPU
182-196%: load generator and server share the 4 vCPU runner,
so ops/s are floors; p50/p99 at pipeline1 are queueing
arithmetic (held / ops/s), not per-op service latency.

Run 49133175939 (same proof, faster runner draw; server
CPU/RSS invalid — pid sampling matched the sudo wrapper, 0% /
7.4 MB constant, fixed in e218f35 by matching argv0; ops,
latency, held, errors are client-measured and valid):
50,000: v1 210,813 ops/s p50 233ms p99 405ms; v2 198,553 p50
247ms p99 389ms; raw1 222,666; raw2 209,749.
100,000: v1 194,292 p50 513ms p99 778ms; v2 175,992 p50
556ms p99 748ms; raw1 216,018; raw2 204,177.
150,000: v1 182,145 p50 810ms p99 1,090ms; v2 170,247 p50
876ms p99 1,156ms; raw1 210,844; raw2 200,041.
200,000: v1 177,438 p50 1,112ms p99 1,467ms; v2 162,024 p50
1,156ms p99 1,652ms; raw1 203,601; raw2 194,330.
Between-run spread is runner variance (compare within a run);
the held/errors result is identical: 200k idle+active, all
four styles, zero errors, twice.

Matrix (run 49137991259, reps1 2 s, 0 errors everywhere):
sequential v1 20,646 / v2 20,040 / raw1 27,474 / raw2 26,849
ops/s. 100 conns pipeline1: v1 84,284, v2 97,160 (+15%),
raw1 85,686, raw2 99,274. Pipeline10: v1 902,615, v2
871,875, raw1 938,055, raw2 910,190. Pipeline100: v1
5,292,700, v2 2,786,607, raw1 5,803,450, raw2 2,974,600 —
deep-pipeline v2 is server-bound at ~half v1 (raw2 confirms:
prebuilt frames, same ceiling; server CPU 319-333% vs v1
269%). Batch10 (real BATCH envelope): v2 855,820 vs v1
876,940; batch100: v2 2,799,750 vs v1 5,308,250, same
deep-depth server cost as pipeline100. Mixed: v1 97,708, v2
95,255; mixed pipeline10 v1 645,640, v2 615,045, raw
collapsed again (110,829 / 63,516, known prebuilt-round
anomaly, not a ceiling). Hot-key: v1 90,973, v2 94,141.
Values 16B/256B/4KB: v1 and v2 within noise (84-91k); 64KB
v2 only 6,920 ops/s, raw2 3,416. Pubsub 500 subs: v1 3,631
publish/s, 1,816,492 push/s; v2 7,080 publish/s, 3,535,632
push/s (+95%); raw2 5,914 / 2,956,185.

Verdict: production-ready connection proof stands — 50k,
100k, 150k, 200k idle+active held with 0 errors in both spec
styles and both raw ceilings, twice, server RSS ~139 MB and
~127% of one core at 200k v2 (client+server sharing 4 vCPU).
Spec v2 wins pipeline1 concurrency and pubsub fanout, ties
sequential/mixed/hot-key/values, and loses deep pipeline/batch
100 server-side (~2.8M vs 5.3M ops/s) — that is the next
server lever, not a client or framing-format limit (raw2
prebuilt hits the same wall). Bigger-host/sharded path stays
as documented: same worker on N client hosts, disjoint
--src-base, exact histogram aggregation; not needed at 200k
on one 4 vCPU/16 GB runner.
