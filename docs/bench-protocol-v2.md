# Protocol bench: v1 vs v2 vs raw

One Zig epoll load worker (`bench/proto_worker.zig`, up to 16
client processes, 127/8 source aliases) plus a Python coordinator
(`bench/proto_bench.py`) measure four client styles against one
server build in one run: v1 line, v2 landed binary framing
(`HELLO 2` + u32be argc/argv), raw1 and raw2 prebuilt-byte
ceilings. Matrix: sequential, pipeline 1/10/100, batch 10/100
(no BATCH opcode server-side yet, so N in one send), mixed,
hot-key, value sizes 16B-64KB, pubsub fanout 500. Ramp: connect,
idle hold, then all connections active, at 50k/100k/150k/200k
on CI (the dev VM fd hard cap is 4096/process, ceiling 4,076
held, measured). Held means accepted and answered, never
handshake-in-backlog. Full numbers, ceiling evidence and the
spec-vs-landed divergence: `bench/REPORT-proto-v2.md`.

Run locally: `bash bench/run-proto.sh matrix` or `ramp --levels
1000,5000`. CI: the existing bench workflow runs matrix + the
50k-200k ramp after the compare via `bench/run.sh`;
`proto-ci.json` lands in the bench-results artifact.
