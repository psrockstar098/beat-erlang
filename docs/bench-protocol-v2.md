# Protocol bench: v1 vs spec v2.2.1 vs raw

One Zig epoll load worker (`bench/proto_worker.zig`, up to 16
client processes, 127/8 source aliases) plus a Python coordinator
(`bench/proto_bench.py`) measure four client styles against one
server build in one run: v1 line, v2 spec v2.2.1 binary framing
(direct binary HELLO, 8-byte opcode/flags/key_len/body_len
header, no HAS_ID, real BATCH envelope for batch workloads),
raw1 and raw2 prebuilt-byte ceilings. Matrix: sequential,
pipeline 1/10/100, batch 10/100, mixed, hot-key, value sizes
16B-64KB, pubsub fanout 500. Ramp: connect, idle hold, then all
connections active pipeline1 mixed, at 50k/100k/150k/200k on CI
(the dev VM fd hard cap is 4096/process, ceiling 4,076 held,
measured). Held means accepted and answered (PONG / HELLO reply
frame), never handshake-in-backlog. Every level records held,
idle held, ops/s, p50/p99/p99.9/max, connect errors, measure
errors, server CPU (% of one core) and peak RSS, client CPU and
client process shape. Full numbers and ceiling evidence:
`bench/REPORT-proto-v2.md`; run history: `bench/STATUS.md`.

Run locally: `bash bench/run-proto.sh matrix` or
`ramp --levels 1000,5000`. CI: the existing bench workflow runs
the 50k-200k ramp first, then the matrix, after the compare via
`bench/run.sh` (workflow file untouched; ramp-first so a budget
timeout can never eat the headline levels for matrix cells);
`proto-ci.json` + `proto-ci.log` land in the bench-results
artifact, written incrementally per level/cell. Sharding if one
host caps: same worker binary on N client hosts, disjoint
`--src-base`, coordinator aggregates per-worker JSON histograms
exactly; server stays one process on the bigger host.
