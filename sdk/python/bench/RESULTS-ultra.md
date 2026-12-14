# BEAT Python SDK ultra bench — 2026-12-14

Target: **mock v2 server** (`bench/mock_v2_server.py`, separate
process), not the real Zig server. Building the real server from
this tree failed before any code ran: `zig build` stops on a
`build.zig.zon` hash mismatch for the zwasm dependency (manifest
hash vs fetched package hash differ), and accepting a different
tarball hash to force the build was not done. So these numbers are
client-overhead comparisons only; the mock is itself the bottleneck
(sequential ~9k ops/s here vs ~17k on the real server in
`RESULTS-opt.md`), which compresses every ratio. Real-server
numbers must be re-measured in CI / on a host where the server
builds — see the ramp bench below.

Method: `bench/bench_opt.py`, sides interleaved in small chunks,
order rotating, median of 5 reps, `BEAT_BENCH_SCALE=0.5`.
Python 3.12.3, shared VM (1.5-CPU quota, load ~2.7–3.0 during the
run; other lanes were running), so absolute ops/s move between
runs and only same-run ratios mean anything. p50/p99 are chunk
latency in us/op. CPU is client-process `process_time`/wall (mock
server is a separate process, not counted). RSS stayed 24–29 MiB
across all shapes (per-shape delta −1.5…+0.5 MiB). Errors: 0 on
every side of every shape.

Baselines (unchanged from `RESULTS-opt.md`): `raw` = competent
per-op hand-written client; `batched` = same-shape architecture
hand-rolled (joined pipeline writes, FIFO multiplex + tick
coalescing, MGET/MSET/BATCH frames, QUIET+barrier, bulk push
parse), skipping validation, error semantics, and message dicts.
SDK vs raw = architecture win. SDK vs batched = implementation
overhead. Both are reported; neither is hidden.

| shape | sdk ops/s | x raw | x batched | sdk p50/p99 us/op | sdk cpu |
|---|---:|---:|---:|---:|---:|
| seq GET | 9,029 | 0.95 | 0.89 | 100.6 / 219.5 | 27% |
| seq SET | 10,506 | 1.01 | 1.06 | 93.9 / 144.1 | 28% |
| seq INCR | 9,244 | 0.92 | 1.00 | 107.0 / 168.4 | 26% |
| seq mixed | 8,416 | 0.93 | 0.97 | 115.2 / 249.6 | 23% |
| pipeline-10 GET | 37,993 | 4.88 | 0.91 | 17.3 / 204.7 | 30% |
| pipeline-100 GET | 68,306 | 7.76 | 0.94 | 9.5 / 89.3 | 18% |
| pipeline-1000 GET | 74,831 | 8.07 | 1.04 | 13.6 / 21.4 | 15% |
| batch-100 envelope | 69,332 | 6.50 | 0.98 | 9.7 / 78.7 | 21% |
| fresh pipeline-100 build+send | 60,353 | 7.36 | 1.22 | 11.1 / 89.6 | 23% |
| get_many-100 MGET | 137,464 | 15.12 | 0.95 | 4.0 / 72.0 | 25% |
| set_many-100 MSET | 126,280 | 15.00 | 1.21 | 3.5 / 96.2 | 18% |
| write_pipeline-100 quiet+barrier | 80,243 | 9.39 | 1.05 | 8.3 / 82.0 | 9% |
| concurrent gather-64 | 45,290 | 13.62 | 0.77 | 16.0 / 144.5 | 40% |
| concurrent gather-256 | 45,690 | 8.69 | 1.01 | 14.9 / 58.6 | 33% |
| concurrent gather-1024 | 52,288 | 8.92 | 0.91 | 18.1 / 27.3 | 36% |
| concurrent-256 mixed | 42,182 | 7.35 | 0.97 | 14.9 / 55.4 | 29% |
| async pool-8 gather-1024 | 46,148 | 6.80 | 0.89 | 19.9 / 41.1 | 37% |
| sync pool-8 threads GET | 6,525 | 0.89 | 0.90 | 154.8 / 190.6 | 33% |
| pubsub sync 100 -> 1 sub | 23,886 | 3.48 | 0.87 | 29.8 / 115.3 | 14% |
| pubsub async 100 -> 1 sub | 14,560 | 3.31 | 1.07 | 37.7 / 366.9 | 28% |

Sequential shapes stay at parity vs both baselines (RTT-bound).
Pubsub vs raw is compressed by the mock: the mock's per-publish
cost dominates the per-op baseline. On the real server the same
shapes measured 9.26x/13.44x vs raw in `RESULTS-opt.md`; do not
compare absolute numbers or ratios across the two targets.

## Connection ramp (new: `bench/bench_ramp.py`)

CI-ready scale bench: holds N asyncio connections, GET rounds on
all of them, one JSON object per scale, nonzero exit on any error
or short hold. Defaults 256/1024/4096 for small CI runners;
big-scale proof is explicit:
`BEAT_RAMP_CONNS=50000,100000,200000 BEAT_ADDR=... python3
bench/bench_ramp.py` (raise `ulimit -n` first).

Local mock run, `BEAT_RAMP_CONNS=256,1024`, 3 rounds, errors 0:

| conns held | connect | ops/s | p50/p99 us/op | cpu | RSS held |
|---:|---:|---:|---:|---:|---:|
| 256 | 1.18s | 4,694 | 184 / 283 | 12% | 21.1 -> 27.4 MiB |
| 1024 | 2.53s | 2,195 | 332 / 738 | 16% | 27.4 -> 45.2 MiB |

~18 KiB RSS per held async connection at 1024. Connect time and
ops/s here are mock-bound (thread-per-connection Python server);
the ramp's job in CI is the real-server hold + error gate, and one
Python client process is itself the ceiling at 50k+ (event loop,
fd limit, ephemeral ports) — a client-side failure there is not
proof about the server.

## What changed (beat_v2.py)

- Frame build: `_fast_frame` is pack+concat (measured ~3x the
  pack_into-into-bytearray shape); MGET/MSET builders are parts
  joins with validation in the loop (~2x / ~3x the per-byte
  bytearray build at 100 keys/pairs, offline profile); large MSET
  values still ride sendmsg borrowed, never copied.
- Sync pipeline/batch borrow the BatchV2 TX buffer as a memoryview
  (sent before returning, plan never cached) instead of a frozen
  copy per fresh batch; few-part sends use sendmsg (no join copy),
  many-part sends still join (iovec build measured ~3x join+send
  at 256 parts).
- Memory per connection: pinned buffers 331 KiB -> 81 KiB sync
  (`_rbuf` 256->64 KiB with grow-in-place for a large single reply
  and shrink-back after, `_rx` 64->16 KiB, `_tx` 4->1 KiB) and
  async `_rx` 64->16 KiB (grows under burst). Clients/pools/
  subscriptions are `__slots__` (no per-instance dict); the async
  client no longer holds a cached bound method, so it is freed by
  refcount instead of waiting for cyclic GC (verified 10/10).
- Allocations: negotiated limits cached instead of a fresh dict
  per hot op; BatchV2 op records shared per name (no dict per op);
  `LazyResults` for all-QUIET+barrier batches skips its two per-op
  lists; pipeline RX buffer sized by reply count (512 B barrier
  ack, not 4 KiB); `get_many`/`set_many` no longer copy list/tuple
  inputs; push payload copied once, not twice, in all three drain
  lanes; sync pool notifies only when a waiter exists.
- Offline alloc profile (tracemalloc peak, 100-op shapes):
  gets-reuse 7.7 KiB, sets-reuse 17.8 KiB, MGET frame 13.5 KiB,
  MSET frame 14.7 KiB, LazyResults borrow 4.1 KiB vs no-borrow
  2.4 KiB.

## Honest limits

- No real-server numbers in this wave (build blocked, above).
  Every ratio here is mock-compressed; re-run `bench_opt.py` and
  `bench_ramp.py` against the real server in CI before quoting.
- Vs the competent same-shape batched baseline the SDK is at
  roughly parity (0.77–1.22x here; gather-64 and sync pool are
  the weakest). The remaining gap is validation, error semantics,
  futures/entries, and message dicts the baseline skips — not a
  missing architecture trick.
- Sequential single-op is RTT-bound at parity vs raw. No 5–10x
  claim is made for it, or vs optimally batched raw anywhere.
- v1 `beat.py` untouched this wave.
