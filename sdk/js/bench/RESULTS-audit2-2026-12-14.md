# JS SDK audit2 results — 2026-12-14

> Older bench variants/results removed 2026-12-16 (git history keeps them); canonical bench now `npm run bench` (`bench/bench-v2.mjs`). Harness names below are the ones used for this run.

Second pass over the known limits left by
`RESULTS-audit-2026-12-14.md`, plus a library-contract pass
(public-surface comments, ownership, lean README). Base: lab
`2a9afb3`, branch `audit2-js` (local commit, not pushed;
coordinator merges). Server for real runs: `beat-zig` built at
`87c5c2b`, `--no-wal --snapshot-secs 0`, epoll multi, 4 workers,
loopback, shared 4-CPU VM with other lanes running — p99 spikes
of 1–19 ms appear on every side including raw, and concurrent
ratios swing run to run (see repeats below). Ratios are
within-run only; errors 0 everywhere.

## Fixed

- **Max-pending backpressure** (both clients): `maxPending`
  in-flight slots, default 16384, `0` = explicit unlimited.
  Pipeline/batch/auto-batch sub-ops and pool-burst ops each count
  one slot; the `PoolV2` burst queue shares the cap; v1 pool
  acquire waiters are bounded by `maxWaiters` (default 1024,
  `pool_exhausted` past it). Excess calls reject immediately and
  send nothing: v1 kind `overloaded`; v2 kind `overloaded`,
  code `OVERLOADED` (11), `executionState: "NOT_EXECUTED"`,
  `retryable: true` — safe to retry even writes after in-flight
  work settles. Control traffic (AUTH/QUIT/SUBSCRIBE/UNSUBSCRIBE)
  bypasses admission so close/auth work while saturated.
  `pendingCount` now reads admitted slots on both clients.
  Slot release is idempotent per holder across settle, abort,
  timeout, quiet-flush, envelope-error, and teardown paths.
- **Unbounded iterator queues**: `maxQueue`, default 1024
  (`0` = unlimited), per client and per v2 subscribe. Overflow
  delivers the buffered messages, then the iterator rejects
  `overloaded` and the subscription closes (visible gap, handler
  notified via `onError`/`onPushError`) instead of growing
  memory. Concurrent `next()` waiters share the cap. v2 iterator
  `return()` (for-await break) now closes the subscription; it
  previously left it subscribed with a queue nobody drained.
  v1 overflow mid-chunk no longer double-reports.
- **Batch-field mutation cache bypass**: cached v1 pipeline
  payloads and v2 batch/pipeline plans are snapshot-compared
  against the current commands/descriptors on every call —
  fields, nested `keys`/`pairs`, `opts`, and `Buffer` contents
  included. Mutating `batch.cmds`, `cmds[i].args`, `ops[i].key`,
  or a value `Buffer` in place is always honored; `version` is
  a change hint, never a cache key. Related bug found by the new
  tests: the v2 hot-frame cache keyed on `Buffer` identity, so a
  direct `set(k, buf)` after mutating `buf` replayed stale
  bytes; hot-frame caching is now string-args only.
- **Concurrent/batch vs batched raw**: auto-batch envelope cap
  512 → 1024 (matches server `max_inflight_frames`; halves
  envelope count at concurrent-1024, measured 0.80x → 0.93x of
  competent in back-to-back runs before host load swung ratios),
  learned-concurrency burst lane (slim entry + lean outbox push,
  idle-streak decay preserved), single-collector flush without
  an array allocation, `collectBatch` hoists.
- **Library contract** (code-comments/libs/readme skills):
  public surface documents ownership, bounds, defaults, and
  error semantics in source headers, `.d.ts`, and README;
  internals keep why-comments only. README 288 lines, stale
  bypass/unbounded claims removed, changelog prose cut.
  Python SDK does not have `maxPending`/`maxQueue` yet — naming
  here is the parity target for that lane.

Known limits left as-is (documented, not silently wrong):

- Sequential RTT shapes cannot beat a competent raw client by
  more than noise; wins come from changing wire work
  (auto-batch, pipeline, pool burst).
- Competent raw resolves bare values; the SDK builds typed
  `{ok, value}` results and per-op promises with errors — that
  work is the remaining concurrent/batch gap when it loses.

## Tests

- Node v24.22.1: `npm test` 86/86 (25 v1 + 35 v2 + 26 audit,
  incl. 8 new audit2 tests). Bun 1.4.4: same 86/86.
- Real server: v1 suite 21 pass / 0 fail / 4 skip;
  `test/real-v2.mjs` PASS.
- Types: `tsc --strict` clean (with `@types/node` resolved).

## Bench vs raw (real server, this VM)

Methodology: existing harnesses. v2 `bench-huge.mjs`: naive =
per-op writes/promises/plain parser; competent = same shape
optimally batched by hand (prebuilt payloads/envelopes,
microtask collect + BATCH envelope, fast parser, bare values —
less work than SDK results). Sides interleave in chunks, median
of 5 reps. v1 `bench.mjs`: raw = prebuilt lines, FIFO queue;
pipeline shapes use one prebuilt payload write (competent
batched), concurrent/seq shapes are per-op; median of 3.

### v2, Node v24.22.1 (sdk ops/s, x naive / x competent, sdk cpu, rssΔ)

| shape | sdk ops/s | x naive | x competent | cpu | rssΔ |
|---|---|---|---|---|---|
| seq GET | 6,903 | 0.71 | 1.07 | 39% | 0.4MB |
| seq SET | 7,206 | 0.85 | 0.98 | 46% | 3.0MB |
| seq INCR | 7,730 | 1.07 | 0.95 | 42% | 0MB |
| mixed seq | 8,939 | 1.02 | 0.96 | 42% | 6.4MB |
| pipeline-10 | 62,064 | 2.54 | 0.73 | 37% | 0.1MB |
| pipeline-100 | 382,195 | 13.39 | 0.94 | 34% | 0.1MB |
| pipeline-1000 | 1,855,486 | 54.32 | 1.01 | 64% | 0MB |
| batch-100 | 650,918 | 23.06 | 0.92 | 79% | 0MB |
| concurrent-64 | 115,906 | 5.51 | 0.73 | 58% | 6.1MB |
| concurrent-256 | 323,121 | 10.21 | 0.50 | 39% | 0.1MB |
| concurrent-1024 | 675,842 | 20.83 | 1.26 | 55% | -1.6MB |
| pool8 256w | 321,392 | 12.51 | 2.90 | 70% | 1.3MB |
| pubsub-100 | 195,260 | 9.17 | 1.12 | 39% | 0.7MB |

Concurrent repeats minutes later (same harness, median of 5):
run A concurrent-64 200,438 (1.12x competent), -256 643,549
(1.26x), -1024 710,584 (0.87x); run B -64 180,780 (0.99x),
-256 408,796 (0.86x), -1024 565,776 (0.60x). The spread is
host/worker-assignment noise (SO_REUSEPORT + other lanes), not
a code change between runs — treat any single concurrent ratio
as ±, and the full-run table as one sample.

### v2, Bun 1.4.4 (sdk ops/s, x naive / x competent)

seq GET 15,555 (0.93/0.92), seq SET 11,941 (1.04/1.01),
seq INCR 11,824 (1.05/0.96), mixed 13,781 (0.98/0.84),
pipeline-10 61,144 (2.37/0.74), pipeline-100 411,245
(11.95/0.53), pipeline-1000 1,552,926 (40.61/1.19),
batch-100 409,991 (12.95/1.31), concurrent-64 168,855
(6.59/0.62), concurrent-256 363,054 (11.40/1.00),
concurrent-1024 508,970 (14.21/0.93), pool8 344,329
(13.35/3.45), pubsub 224,703 (8.59/0.91). Errors 0.

Honest read: vs per-op raw the SDK wins 2.4–54x wherever it
changes wire work (Node) and 2.4–41x (Bun); sequential is
RTT-bound parity within host noise. Vs competent same-shape
batched raw it wins pipeline-1000, concurrent-1024, pool, and
pubsub in the Node full run and pipeline-1000/batch-100/pool
on Bun, and loses pipeline-10/100, batch-100 (Node),
concurrent-64/256 in that sample — per-op entry/promise/result
overhead against a hand-rolled collect that resolves bare
values, plus the host noise shown in the repeats.

### v1, Node (sdk ops/s, x raw; raw pipeline = competent batched)

seq GET 9,677 (1.01), seq SET 9,188 (1.03), seq INCR 9,584
(1.01), seq SET timeout5s 9,838 (1.03), 256-concurrent GET
319,904 (14.25 vs per-op raw), pipeline-10 mixed 83,836
(0.93), pipelineBatch-10 55,493 (0.94), pipeline-100 420,079
(1.09), pipelineBatch-100 347,792 (0.89), pool32 mixed 10,763
(0.98), 128 conns x150 GET 14,073 (1.00). Errors 0. End RSS
49.5MB, heapUsed 12.5MB. SDK faster in 6/11 shapes; pipeline
shapes are parity-class vs bare-value raw (SDK builds
{ok,value} results and snapshot-compares the batch).

## Scale (real server, fd soft limit 4096 both sides)

v2 `scale-v2.mjs` Node, 10 ops/conn, all held, 0 errors:
100 conns 7,142 ops/s rss 71.6MB; 500: 12,470 rss 92.5MB;
1000: 10,765 rss 108.1MB; 2000: 10,742 rss 143.1MB;
3000: 13,353 ops/s p50 221ms rss 162.4MB HELD.
Client RSS grows ~31KB/connection over the 100-conn base;
server RSS 8.1MB after the ladder.

v1 `ramp.mjs --sdk-only`, all held, 0 errors: 100 conns
13,895 ops/s clientRSS 79.2MB serverRSS 6.6MB; 500: 12,892
89.4/6.8MB; 1000: 14,359 97.2/7.0MB; 2000: 14,368 ops/s
116.5/7.3MB, server FDs 2015. Higher levels need raised
`ulimit -n` (CI), per README; local cap is the host, not the SDK.
