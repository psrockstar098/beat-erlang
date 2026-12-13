# Bench results — REAL server (beat-zig, protocol-extensions build)

2026-12-13, Python 3.12, shared VM under extreme contention from other
SDK lanes (load average 10–280 during the session; absolute ops/s are
depressed 5–20× and ratios swing between runs — treat single-run
ratios as indicative, not verdicts). Server: epoll multi-core default
workers, `--no-wal`, loopback. Raw baselines: sync socket +
`TCP_NODELAY` + buffered reader (`makefile`), prebuilt lines, prefix
parse, pipeline replies discarded after prefix check (SDK parses
every reply into typed results — raw does less work there); asyncio
streams (`open_connection` + `readline`), prebuilt lines, serialized
per connection. Median of 3 interleaved rounds per side, same op
counts. Two post-optimization runs, reported as-is:

| Shape | Run 1 SDK | Run 1 raw | ratio | Run 2 SDK | Run 2 raw | ratio |
|---|---:|---:|---:|---:|---:|---:|
| seq PING | 2,597 | 1,700 | 1.53× | 2,464 | 2,236 | 1.10× |
| seq GET hit | 1,969 | 2,420 | 0.81× | 2,533 | 3,301 | 0.77× |
| seq GET miss | 2,029 | 2,115 | 0.96× | 2,032 | 3,023 | 0.67× |
| seq SET | 1,876 | 2,548 | 0.74× | 1,504 | 1,414 | 1.06× |
| seq INCR | 3,103 | 3,691 | 0.84× | 1,376 | 2,134 | 0.64× |
| pipeline 20 mixed | 61,668 | 29,692 | 2.08× | 49,200 | 38,067 | 1.29× |
| pipeline 200 mixed | 232,095 | 293,476 | 0.79× | 38,250 | 99,354 | 0.38× |
| pool32 threads mixed | 4,285 | 6,194 | 0.69× | 4,224 | 6,043 | 0.70× |
| async seq GET | 1,240 | 1,062 | 1.17× | 493 | 786 | 0.63× |
| async seq SET | 976 | 851 | 1.15× | 548 | 493 | 1.11× |
| async 1conn 256-concurrent GET | 12,932 | 897 | **14.42×** | 16,946 | 664 | **25.53×** |

Honest split:

- **The stable, large win is the idiomatic asyncio shape** —
  concurrent tasks on one connection, where write coalescing turns
  256 socket writes into ~2 (14–26× both runs; 18–23× in earlier
  runs too). Raw asyncio streams cannot do this without building
  the same FIFO/coalescing layer the SDK is.
- Sequential single-op and async-sequential are near parity within
  this VM's noise (SDK took PING and async SET in both runs, raw
  took GET/INCR in both). The SDK hot path is inlined
  (cache-check → send → recv → parse, no helper calls) after the
  first bench showed helper-call overhead; a quiet box is needed
  for a tighter verdict.
- Pipeline 20 went to the SDK in both post-optimization runs
  (C-speed split + list-comprehension parse vs per-reply
  `readline`); pipeline 200 trails raw, which discards replies
  while the SDK builds the typed results list.
- Pool32 threads trails raw sockets (~0.70× both runs): GIL-bound
  Python on both sides, SDK does strictly more per op (typed
  parse, checkout). Use asyncio concurrency or pipeline instead of
  threads for throughput in Python.

Optimization pass driven by these benches: inlined sync hot path,
single-entry prepared-line cache (no hashing on repeats),
lock-free pool checkout (`SimpleQueue`), async immediate write when
idle (sequential calls don't pay a loop iteration; concurrent calls
still coalesce), joined single-write async pipeline,
list-comprehension pipeline parse for status/bulk mixes.

## Connection ramp (SDK asyncio, one client per connection)

Each client: 5× (PING + GET) concurrently. Same contended VM.

| Conns | Held | Errors | Ops/s | Connect s |
|---:|---:|---:|---:|---:|
| 100 | 100 | 0 | 2,620 | 0.12 |
| 500 | 500 | 0 | 2,488 | 0.37 |
| 1,000 | 1,000 | 0 | 2,851 | 1.20 |
| 2,000 | 2,000 | 0 | 2,388 | 3.86 |
| 3,000 | 3,000 | 0 | 4,455 | 2.88 |

Held every level to 3,000 with zero errors. 10k–50k was **not**
attempted: this VM's hard `RLIMIT_NOFILE` is 4,096 per process and
client+server share the box, so ~3,000 is the honest ceiling here —
not a client limit. Re-run `--ramp` on a host with a raised fd limit
for the 10k+ levels.

Reproduce: build/start the server, then
`BEAT_ADDR=127.0.0.1:5555 python3 bench/bench.py --ramp`
(`--quick` for fewer ops).
