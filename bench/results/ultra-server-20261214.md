# Ultra server pass — 2026-12-14 (local branch `ultra-server`, not pushed)

Base: `d2a5b05`. Method: in-process `frame-bench` (median of 5 reps,
~200k ops/rep, GET/SET/INCR cycle, keyspace 10k, 16 B value) plus a
loopback C client against the real server (`--workers 1`, WAL on
tmpfs), interleaved base/new runs. The dev VM is shared (load ~1.5–3
on a 1.5-CPU cell), so absolutes move between runs; ratios below are
same-session interleaved. Hard fd cap here is 4096/process, so a
single server cannot hold 10k–50k connections locally — held test is
3,500; the 200k+ ramp stays a CI measurement (see root README).

## Changes

- **Zero-alloc SET overwrite** (`kv.zig`): `SmallValue` heap layout
  now records capacity in its spare 3 bytes (u24); an overwrite that
  fits reuses the allocation in place, and `PreparedValuePut` skips
  the up-front dupe. A 16 B value (just past the 15 B inline cap)
  previously duped + freed on every SET.
- **INCR single probe** (`kv.zig`): `incrShard` and v2 `applyBin`
  incrby reuse the counter pointer from the overflow check instead
  of probing the counters map a second time.
- **No WAL record when nobody consumes it** (`kv.zig`): v2
  `applyBin` with no WAL and no replicator no longer builds/copies
  the binary record per write (`SmallBuf.disabled`).
- **Pub/sub publish O(n), not O(n²)** (`pubsub.zig`): exact
  subscribers (already deduped at subscribe) copy in bulk; only
  pattern matches dedupe against the snapshot.
- **Pattern prefix index** (`pubsub.zig`, `protocol_v2.zig`):
  pattern subscriptions bucket by first up-to-4 literal bytes
  (empty bucket = wildcard-led). Publish checks buckets
  `channel[0..k]`, k=0..4, instead of glob-scanning every pattern.
- **Per-connection subscription registry** (`event_loop.zig`):
  reactor subs are a ref → intrusive-list map; SUBSCRIBE /
  UNSUBSCRIBE / disconnect walk only that connection's list
  instead of every subscriber on the reactor. Also fixes the
  idempotent re-SUBSCRIBE count (was position, not total) and
  pattern unsubscribe in `deinit`.
- **WAL checksum** (`wal.zig`): lane carried across parts; no
  `(pos + i) % 4` division per tail byte. On-disk format unchanged.

## Numbers

frame-bench allocs/op: **0.333 → 0.000** in every cycle cell
(pipeline/batch 10/100/1000, WAL on and off); isolated SET
1.000 → 0.000.

frame-bench ns/op, WAL off (median of 5):

| cell | base | new |
|---|---:|---:|
| v1 pipeline1000 | 137.9 | 122.6 |
| v2 pipeline1000 | 328.5 | 226.2 |
| v2 batch1000 | 259.3 | 259.2 |
| iso SET v2 | 341.4 | 288.2 |
| iso INCR v1 | 148.8 | 130.6 |
| iso INCR v2 | 390.9 | 254.3 |

WAL-on frame cells are dominated by the per-round stripe writes to
disk and move ±20% between runs; allocs/op is the stable claim there.

Loopback, interleaved (2 runs each, `--workers 1`, WAL on tmpfs):

| cell | base | new |
|---|---:|---:|
| pubsub 100 subs | ~2.05M deliv/s | ~3.15M deliv/s |
| pubsub 1000 subs | ~0.94M deliv/s | ~1.9M deliv/s |
| psub 1000 patterns, non-matching publish | ~107k pub/s | ~1.19M pub/s |
| churn, 1000 held subs | ~6.9k conn/s | ~7.0k conn/s (parity) |
| pipe100 / pipe1000 cycle | parity within noise (WAL-barrier bound) | parity |
| conc 1000×pipe10 | parity within noise | parity |

Held: 3,500 connections, server RSS 5.77 MB → 6.06 MB (~80 B/conn
server-side, kernel socket memory excluded), connect+ping 0.18 s.
Slow-reader backpressure: 20,000 pipelined GETs of a 4 KiB value
(~80 MB of replies) to a non-reading client — server RSS stayed
~6.3 MB and a second connection answered PING in <1 ms, before and
after (existing pause/resume thresholds already bound this).

## Tests

- Zig unit: **98 passed, 3 skipped** (base 97/3; +1 pattern-index
  test, SmallValue reuse assertions extended).
- `beat-test smoke` PASS, `beat-test multi` PASS.

## Limits / not done

- 10k–50k held locally is blocked by the 4096 fd hard cap, not by
  the server; verify on CI (200k ramp already there).
- v2 BATCH still materializes all reply slots in the out buffer
  before the frame-cap repack: a 10,000-op batch of 1 MiB GETs can
  grow the reply slab far past the 64 KiB backpressure threshold
  inside one feed. Streaming chunked batch replies across
  transport rounds is the real fix; not attempted here.
- Subscribe to one channel is still O(subscribers of that channel)
  for the idempotence check, and pattern-match dedupe is
  O(exact × pattern matches). Both are documented in code.
- WAL flush barrier (4 stripe writes/round) remains the dominant
  per-round cost at pipeline ≤100; parallel stripe flush or
  fewer stripes is a durability-shape decision, not taken here.
