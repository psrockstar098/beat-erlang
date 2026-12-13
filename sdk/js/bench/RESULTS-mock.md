# Bench results — MOCK target (client overhead only)

2026-12-12, Node 24, shared VM (other lanes running; absolute numbers
depressed, ratios within run are the signal; pool shape moved
11.8k→16.4k ops/s between runs on both sides). Target was the own-code
mock server in `test/mock-server.mjs` running in the same process —
server CPU shares the client's event loop, so this measures client
overhead, NOT the real BEAT server ceiling. Real-server numbers need
`BEAT_ADDR=... node bench/bench.mjs` against a built beat-zig.

Raw baseline: prebuilt lines, one socket per worker, FIFO waiter
queue, string-split parser, setNoDelay. Median of 3 interleaved
rounds (2 for many-conn), same op counts both sides.

| Shape | SDK ops/s | raw ops/s | SDK/raw |
|---|---:|---:|---:|
| seq 1conn GET | 10,914 | 11,579 | 0.94× |
| seq 1conn SET | 10,514 | 9,599 | 1.10× |
| seq 1conn INCR | 10,195 | 11,325 | 0.90× |
| 1conn 256-concurrent GET | 46,614 | 22,010 | **2.12×** |
| pipeline 10 mixed | 30,394 | 29,320 | 1.04× |
| pipeline 100 mixed | 42,496 | 50,297 | 0.84× |
| pool32 vs 32 raw sockets mixed | 16,434 | 16,903 | 0.97× |
| 128 conns × 150 GET | 16,944 | 15,864 | 1.07× |

SDK faster in 4/8 shapes; the big win is the idiomatic JS shape
(concurrent promises on one connection, auto-pipelined/coalesced
writes). Sequential and deep-pipeline shapes trail a prebuilt-line
raw client by 3–16% against the in-process mock. Earlier run before
hot-path work: 1/8 (seq GET 0.67×, pipeline 100 0.79×).
