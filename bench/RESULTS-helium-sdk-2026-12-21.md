# Helium SDK wave — 2026-12-21 (local VM, real server)

Scope: JS + Python SDKs only (single mode; multi/VM untouched).
Server: single worker, epoll, --no-wal, loopback, RSS ~6.9MB
after benches. Shared VM load 3.6-6.3 during runs — before/after
absolute numbers move with load; ratios vs the two raw baselines
inside each interleaved run are the comparison. Do not compare
absolute numbers across runs/days.

## What changed

Bounded queues:
- JS: new `maxPendingBytes` (default 64MiB, 0 = opt-out) bounds
  admitted in-flight frame bytes across single-flight, hot,
  descriptor, quiet, pipeline/batch (payload whole), auto-batch
  collectors, and pool bursts (per sub-op). Excess rejects
  OVERLOADED / NOT_EXECUTED / retryable, nothing sent.
  `pendingBytes` getter added. Ring `clear()` now releases burst
  capacity like `pop()` did.
- Python: async defaults are now bounded like JS —
  `max_pending=16384`, `max_write_buffer=64MiB`,
  `subscribe(max_queue=1024)` (sync + async); `None` is the
  explicit unbounded opt-out. Previously all three defaulted
  unbounded.
- Python bug fixed: pipeline/batch counted as ONE pending slot
  regardless of sub-op count, so `max_pending` could be bypassed
  with a 10k-op pipeline. Sub-ops now each count one slot
  (JS parity); `pending_count` reports slots.

Pending cleanup:
- Python: consumed pending entries drop frame/future refs at
  reply-drain time (not at list compaction), release admitted
  slots exactly once (held zeroed; teardown cannot
  double-release), drained pending list releases burst capacity,
  drained write buffer releases a >256KiB stalled-peer buffer.
- JS: slot/byte release is idempotent per holder across
  settle/timeout/abort/teardown (held/heldBytes zeroed).

Bounded batching:
- JS: auto-batch envelope body capped at 256KiB (was the full
  negotiated frame cap, up to 16MiB); a single larger frame
  still sends alone.
- Python: async flush joins up to 1MiB in one write, then
  256KiB chunks (was one unbounded join copy per flush);
  tuple/parts frames keep gather-write.

## Verification

- JS: 53/53 (protocol + audit, incl. new maxPendingBytes test).
  Typecheck not run: `tsc` not installed on this VM.
- Python: 88/88 (incl. 4 new Helium regressions).
- Real-server smoke: JS + Python PASS vs the bench server.
- Bench errors: 0 on every shape, both languages, before+after.

## JS vs both baselines (scale 0.25, median 3, after)

Sequential GET/SET/INCR/mixed 13.2k-14.9k ops/s, 0.91-0.95x
per-op raw (batched = per-op, RTT-bound), p50 55-58us,
p99 101-276us. Before-run sequential was 6.7k-9.9k under higher
load — load difference, not a claimed speedup.
Won vs optimally-batched raw: pool-8 1.14x (322k), pubsub 1.72x
(508k deliveries/s). Parity: pipeline-10/100/1000 0.99-1.00x
(148k/791k/2.25M), mget-100 0.89x, concurrent-256 0.94x.
Lost vs batched: batch-100 0.80x, concurrent-64 0.86x,
concurrent-1024 0.53x (254k; noisiest shape this run, was
0.90x before). 2.9-52x vs per-op raw on wire-changing shapes.
End RSS 133.8MB, heapUsed 20.7MB (bench process, both baselines
included).

## Python vs both baselines (scale 0.25, median 5, after)

Sequential 18.3k-19.3k ops/s, 0.95-1.03x raw, 0.95-1.01x
batched, p50 46-48us, p99 90-137us — RTT parity.
Won vs batched: fresh pipeline-100 1.11x, get_many-100 1.29x
(818k keys/s), set_many-100 1.72x (1.11M keys/s, prepared-cache
disclosed). Near parity: pipeline-100 0.99x (588k).
Lost vs batched: pipeline-10 0.88x, pipeline-1000 0.82x,
batch-100 0.77x, write_pipeline-100 0.81x, concurrent gather
64/256/1024 0.84/0.80/0.82x, mixed gather-256 0.92x, async
pool-8 0.81x, sync pool-8 threads 0.72x (14.6k, GIL shape,
worst), pubsub sync 0.54x, pubsub async 0.91x.
7.1-60x vs per-op raw on wire-changing shapes except sync pool.
RSS peak 31.0MiB (bench process).

## Honest position

No perf regression attributable to the caps within VM noise;
no speedup claimed either — this wave is bounds + cleanup.
5-10x bar: met vs per-op raw on wire-changing shapes in both
languages; NOT vs optimally-batched raw on most pipeline/batch/
concurrent shapes; sequential is parity. Not 10/10.
Scale ramps (50k-200k) and multi/VM modes run in CI, not here.
