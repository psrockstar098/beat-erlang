# JS SDK audit results — 2026-12-14

Full read of `src/index.js` (v1, 1601 lines at audit start) and
`src/v2.js` (2234 lines), plus types, tests, mocks, and benches.
Base: lab main `87c5c2b`. Work on branch `audit/js-sdk-20261214`
(local commit, not pushed; coordinator merges).

## Headline bug

The v1 client's `protocol: 2` mode spoke the interim HELLO 2
verb-frame protocol, which the server no longer serves: it answers
`HELLO 2\n` with a binary v2 HELLO frame, so the v1 client hung
until its connect timeout against the real server (2 failing
real-server tests, mock-only green). The interim framing code
(~255 lines) is removed; `protocol: 2` now rejects immediately
with a pointer to `beat-js/v2`. Real-server v1 suite went from
20 pass / 2 fail / 4 skip to 21 pass / 0 fail / 4 skip.

## Bugs fixed (each pinned by test/audit.test.mjs unless noted)

v1 (`src/index.js`):
- Prepared-line cache stored the caller's `args` array by
  reference: mutating a cmd object in place resent the stale line.
- `get(NaN)` sent `GET NaN`; `incrBy(k, 1e21)` sent `1e+21` and
  desynced/killed the connection. Non-finite tokens and
  non-safe-integer deltas/expire now reject locally.
- `hgetAll` lost a `__proto__` field (prototype assignment).
- Bad `addr`/port surfaced as raw `RangeError` from `net`;
  now `BeatError` `invalid_token`. Same for pool size 0/2.5.
- Subscribe: messages with spaces were misparsed as the whole
  line; a throwing handler crashed the process from the socket
  handler (now routed to `onError`); no line-length cap; partial
  lines pinned chunks; `signal` was ignored.
- Pool acquire `timeoutMs`/`signal` did not bound the dial/ping
  checkout, and a waiter timing out during wake-checkout leaked
  the client as a phantom checkout. Both fixed; landed checkouts
  return to idle.
- Concurrent `reconnect()` raced two dials; concurrent `close()`
  destroyed the socket under the first close. Both share one
  flight now. Backoff sleep is abortable.
- Array replies capped at 1M entries; pipeline payload cache
  capped at 64KiB retained; burst outbox backing store released.

v2 (`src/v2.js`):
- Aborting a signal after the op settled killed the healthy
  connection (listener never removed). Aborting before flush now
  removes the queued op and keeps the connection (v1 semantics);
  pipeline/batch accept `signal` (was silently ignored).
- `timeoutMs` was silently dropped for concurrent hot ops and
  pool bursts (slim entries had no timer). One shared deadline
  timer per client now covers them without losing auto-batch.
  Quiet ops honor timeout/signal and settle on write error /
  connection death instead of hanging.
- Dial failure during auth/resubscribe left the client half-open
  (`closed === false`, pending ops never settled); socket close
  during connect was ignored. Public ops now wait for dial +
  auth + resubscribe instead of racing AUTH. `close()` is bounded
  (1s QUIT race; was unbounded), concurrent close/reconnect share
  one flight, dial honors `signal`, `authAlways` actually reaches
  the dial path (normalizeOpts dropped it), TLS `servername`
  defaults from host.
- Push handler throwing killed the connection and could crash the
  process; routed to `onPushError`, other handlers still run.
  Iterator concurrent `next()` calls overwrote the single waiter
  (first promise hung); waiters queue FIFO now. Closing a pattern
  subscription sent UNSUBSCRIBE with no key = unsubscribe
  everything; it now sends the pattern name (server semantics).
- PoolV2: size 0 accepted and dialed anyway; concurrent `do()`
  with `prewarm:false` dialed past the pool size (10 clients for
  size 2); ops after `close()` resurrected the pool by dialing a
  fresh client. All fixed; prewarm failure closes the clients
  that did connect (both pools).
- Validation: negative cursor / `cancel(-1)` / `id:-1` truncated
  or threw raw `RangeError` (id -1 desynced reply matching);
  `mGet("abc")` iterated the string as keys; `encodeFrame` with a
  70k key silently truncated `key_len`; member/field length not
  capped; `addr` IPv6 brackets unsupported; bad `decode` silently
  meant buffer. All reject as `BeatV2Error` kind `invalid` now.
- BatchV2 plan cache was keyed only by version: a batch planned
  on one client replayed its frames on another client with
  different negotiated limits/features. Keyed by (client, HELLO)
  now. Per-sub-op timeout/signal/meta/id inside pipeline/batch
  and outer pipeline durability/quiet/etc. reject instead of
  being silently ignored. Empty pipeline/batch resolve `[]`
  without sending an empty envelope.
- `members()` looped forever if the server repeated a cursor.
- Large partial frames recopied leftover+chunk per chunk
  (O(frame²/chunk)); chunks now accumulate and join once.
  Retained-memory caps: outbox/queue spares, seq-seen map.
- Types: v1 hash/channels surface, v2 PoolV2 del/publish +
  delegated ops, BatchV2 builders, `addSetEx` return type,
  `signal`/`authAlways`/`onPushError` options. `npm test` now
  runs all three suites (78 tests).

Known limits left as-is (documented, not silently wrong):
- Mutating `Batch.cmds` / `BatchV2.ops[i]` fields directly
  bypasses the version cache key — don't (same rule both).
- No max-pending/backpressure cap: unbounded concurrent calls
  queue unbounded entries (both clients). Iterator queues are
  unbounded if the consumer is slower than the publisher.
- Sequential RTT shapes cannot beat a competent raw client by
  more than noise; wins come from changing wire work
  (auto-batch, pipeline, pool burst).

## Tests

- Node: `npm test` 78/78 (25 v1 + 35 v2 + 18 audit).
- Bun 1.4.4: same 78/78.
- Real server (beat-zig built at 87c5c2b, `--no-wal`, epoll
  multi, 4 workers): v1 suite 21 pass / 0 fail / 4 skip;
  `test/real-v2.mjs` PASS. (Rebuilding the server in this clone
  is blocked by a `build.zig.zon` hash mismatch for zwasm —
  outside JS SDK scope; the binary used was built from the same
  commit in the ultra-server lane.)
- Types: `tsc --strict` clean with `@types/node` present (the
  repo typecheck script assumes it; without it tsc errors on
  `node:tls`/`Buffer` — pre-existing).

## Bench vs raw (real server, this VM)

Methodology: existing harnesses. v2 `bench-huge.mjs`: naive =
per-op writes/promises/plain parser; competent = same shape
optimally batched by hand (prebuilt payloads/envelopes,
microtask collect + BATCH envelope, fast parser, bare values —
less work than SDK results). Sides interleave in chunks, median
of 5 reps. v1 `bench.mjs`: raw = prebuilt lines, FIFO queue;
pipeline shapes use one prebuilt payload write (competent
batched), concurrent/seq shapes are per-op. Host is a shared
4-CPU VM: p99 spikes of ~8–14ms appear on all sides including
raw, and a concurrent-only rerun minutes later measured SDK
concurrent-1024 at 811k ops/s (1.18x competent) vs 451k (0.76x)
in the full run — treat ratios as ±, wins/losses below are the
full-run medians, errors 0 everywhere.

### v2, Node v24.22.1 (sdk ops/s, x naive / x competent, sdk cpu, rssΔ)

| shape | sdk ops/s | x naive | x competent | cpu | rssΔ |
|---|---|---|---|---|---|
| seq GET | 3,438 | 0.83 | 0.90 | 20% | 0.4MB |
| seq SET | 3,487 | 0.95 | 0.87 | 28% | 2.2MB |
| seq INCR | 3,855 | 0.84 | 0.91 | 22% | 0.4MB |
| mixed seq | 4,376 | 1.04 | 0.92 | 24% | 7.1MB |
| pipeline-10 | 52,237 | 3.15 | 1.21 | 34% | 0.1MB |
| pipeline-100 | 284,336 | 12.16 | 1.22 | 28% | 0.1MB |
| pipeline-1000 | 1,726,053 | 58.88 | 0.97 | 64% | 0.1MB |
| batch-100 | 319,897 | 13.09 | 0.80 | 40% | 0.1MB |
| concurrent-64 | 86,145 | 3.79 | 0.72 | 38% | 8.1MB |
| concurrent-256 | 298,358 | 11.01 | 0.74 | 40% | 0.3MB |
| concurrent-1024 | 451,651 | 12.38 | 0.76 | 76% | 49MB |
| pool8 256w | 357,441 | 11.46 | 3.46 | 38% | -0.1MB |
| pubsub-100 | 260,563 | 12.21 | 1.49 | 44% | 1.1MB |

### v2, Bun 1.4.4 (sdk ops/s, x naive / x competent)

seq GET 8,753 (1.23/1.61), seq SET 6,311 (0.81/0.95),
seq INCR 9,838 (1.19/1.20), mixed 7,931 (1.20/1.09),
pipeline-10 67,563 (3.65/1.08), pipeline-100 344,145 (13.53/0.57),
pipeline-1000 1,408,837 (36.81/1.86), batch-100 332,734
(12.28/1.17), concurrent-64 112,990 (4.62/0.62),
concurrent-256 297,710 (8.14/0.97), concurrent-1024 342,871
(8.34/0.63), pool8 258,586 (8.75/1.87), pubsub 190,092
(7.84/0.90). Errors 0.

Honest read: vs per-op raw the SDK wins 3–59x wherever it
changes wire work; vs competent same-shape batched raw it wins
pipeline-10/100, pool, pubsub (Node) and pipeline-1000/batch
(Bun), and loses concurrent-64/256/1024 and batch-100 (Node) —
per-op entry/promise/collector overhead against a hand-rolled
collect that resolves bare values. Sequential is RTT-bound
parity within host noise.

### v1, Node (sdk ops/s, x raw; raw pipeline = competent batched)

seq GET 17,603 (1.02), seq SET 16,577 (1.03), seq INCR 16,931
(1.48), seq SET timeout5s 16,639 (0.95), 256-concurrent GET
427,616 (10.21 vs per-op raw), pipeline-10 mixed 136,454
(0.84), pipelineBatch-10 131,666 (1.03), pipeline-100 656,892
(0.92), pipelineBatch-100 758,777 (0.92), pool32 mixed 18,624
(1.01), 128 conns x150 GET 21,823 (1.02). Errors 0. End RSS
88.2MB, heapUsed 13.7MB. SDK faster in 7/11 shapes; pipeline
shapes lose ~8–16% to bare-value raw (SDK builds {ok,value}
results).

## Scale (real server, fd soft limit 4096 both sides)

v2 `scale-v2.mjs` Node, 10 ops/conn, all held, 0 errors:
100 conns 9,662 ops/s rss 72MB; 500: 14,641 rss 90.6MB;
1000: 12,558 rss 106.7MB; 2000: 15,391 rss 141.1MB;
3000: 16,402 ops/s p50 175ms rss 164.8MB HELD.
Client RSS grows ~32KB/connection over the 100-conn base;
server RSS 8.1MB after the ladder.

v1 `ramp.mjs --sdk-only`, all held, 0 errors: 100 conns
15,507 ops/s clientRSS 79.1MB serverRSS 7.9MB; 500: 16,104
88.7/8.1MB; 1000: 14,300 94.2/8.4MB; 2000: 13,048 ops/s
116.3/8.6MB, server FDs 2015. Higher levels need raised
`ulimit -n` (CI), per README; local cap is the host, not the SDK.
