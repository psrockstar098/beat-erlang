# Publish-path benchmark — 2026-12-20

Adapter publish path vs both raw baselines, same payload sizes.
Reproduce: `npm run bench` (spawns `zig/zig-out/bin/beat-zig
--no-wal` on loopback).

## Method

- **adapter**: `Beat.publishUpdate` — envelope + Hocuspocus sync
  framing around the update, BEAT SDK auto-batch on. Wire size
  is larger than the payload: 256 B update → 279 B, 4 KiB
  update → 4119 B (identifier `bench-a`).
- **raw per-op**: beat-js `publish`, `autoBatch: false` — one
  frame and one round trip per op, exactly 256 B / 4096 B.
- **raw batched**: beat-js `BatchV2`, 256 publishes per BATCH
  envelope, batches issued sequentially. This is the competent
  same-shape raw client; its "sequential" row is sequential
  *batches*, so compare its ops/s as batching headroom, not as
  a latency shape (per-op latency = whole-batch latency).
- **sequential**: await each op (6144 ops at 256 B, 4096 at
  4 KiB). **burst-256**: waves of 256 concurrent ops (8192 at
  256 B, 4096 at 4 KiB).
- 5 reps per cell, modes rotated per rep, warmup before reps.
  ops/s is the median rep; p50/p99 pool all reps.
- A raw subscriber on the channel counts deliveries; `lost`
  and subscriber GAPs (slow-consumer overflow) are reported.
- Publish path only — no Yjs apply on the receiving side, and
  the adapter's onChange coalescing (a turn's edits merged into
  one publish) is deliberately not what is measured here.
- Node v24.22.1, 4 CPUs (AMD EPYC 9D64), `beat-zig-2.2.1`,
  loopback, `--no-wal`, 1 subscriber. Client and server share
  one contended VM: absolute numbers moved up to ~2x between
  runs on this machine, and burst p99s of 20–55 ms appear in
  *every* mode including raw. Compare modes within a run only.

## Run 1

| shape | payload | adapter ops/s | raw per-op ops/s | raw batched ops/s | adapter vs per-op | adapter vs batched |
|---|---:|---:|---:|---:|---:|---:|
| sequential | 256B | 12,225 | 13,401 | 253,364 | 0.91x | 0.05x |
| sequential | 4096B | 10,165 | 9,953 | 56,952 | 1.02x | 0.18x |
| burst-256 | 256B | 90,618 | 114,762 | 276,726 | 0.79x | 0.33x |
| burst-256 | 4096B | 33,611 | 49,672 | 54,983 | 0.68x | 0.61x |

| shape | payload | mode | p50 ms | p99 ms | lost | subscriber gaps |
|---|---:|---|---:|---:|---:|---:|
| sequential | 256B | adapter | 0.064 | 0.284 | 0 | 0 |
| sequential | 256B | raw-per-op | 0.059 | 0.188 | 0 | 0 |
| sequential | 256B | raw-batched | 0.694 | 2.364 | 0 | 0 |
| sequential | 4096B | adapter | 0.070 | 0.311 | 0 | 0 |
| sequential | 4096B | raw-per-op | 0.066 | 0.305 | 0 | 0 |
| sequential | 4096B | raw-batched | 2.929 | 40.724 | 0 | 0 |
| burst-256 | 256B | adapter | 1.614 | 39.775 | 0 | 0 |
| burst-256 | 256B | raw-per-op | 1.123 | 23.648 | 0 | 0 |
| burst-256 | 256B | raw-batched | 0.729 | 2.642 | 0 | 0 |
| burst-256 | 4096B | adapter | 5.873 | 38.308 | 0 | 0 |
| burst-256 | 4096B | raw-per-op | 3.983 | 33.334 | 0 | 0 |
| burst-256 | 4096B | raw-batched | 3.199 | 54.375 | 0 | 0 |

## Run 2 (immediately after run 1)

| shape | payload | adapter ops/s | raw per-op ops/s | raw batched ops/s | adapter vs per-op | adapter vs batched |
|---|---:|---:|---:|---:|---:|---:|
| sequential | 256B | 10,823 | 11,875 | 369,316 | 0.91x | 0.03x |
| sequential | 4096B | 10,336 | 10,610 | 67,924 | 0.97x | 0.15x |
| burst-256 | 256B | 117,319 | 230,329 | 401,191 | 0.51x | 0.29x |
| burst-256 | 4096B | 42,793 | 63,581 | 86,525 | 0.67x | 0.49x |

| shape | payload | mode | p50 ms | p99 ms | lost | subscriber gaps |
|---|---:|---|---:|---:|---:|---:|
| sequential | 256B | adapter | 0.060 | 0.271 | 0 | 0 |
| sequential | 256B | raw-per-op | 0.060 | 0.288 | 0 | 0 |
| sequential | 256B | raw-batched | 0.593 | 9.893 | 0 | 0 |
| sequential | 4096B | adapter | 0.065 | 0.215 | 0 | 0 |
| sequential | 4096B | raw-per-op | 0.066 | 0.228 | 0 | 0 |
| sequential | 4096B | raw-batched | 2.556 | 29.922 | 0 | 0 |
| burst-256 | 256B | adapter | 1.511 | 20.034 | 0 | 0 |
| burst-256 | 256B | raw-per-op | 1.012 | 2.519 | 0 | 0 |
| burst-256 | 256B | raw-batched | 0.573 | 2.170 | 0 | 0 |
| burst-256 | 4096B | adapter | 3.878 | 40.448 | 0 | 0 |
| burst-256 | 4096B | raw-per-op | 2.211 | 41.634 | 0 | 0 |
| burst-256 | 4096B | raw-batched | 2.569 | 40.745 | 0 | 0 |

## Reading

- **Sequential is parity.** Round-trip bound; adapter p50
  0.060–0.070 ms vs raw per-op 0.059–0.072 ms. The framing
  cost is inside the noise of one loopback RTT.
- **Burst loses to both baselines.** Adapter 0.51–0.79x of
  raw per-op concurrent and 0.29–0.61x of explicit `BatchV2`.
  The adapter pays envelope allocation + payload copy per op
  and rides SDK auto-batch, which itself measured slower than
  pipelined frames at 4 KiB in a side diagnostic (raw
  auto-batch ≈ raw batched class, raw no-auto-batch fastest).
  Nobody should read a win here; there isn't one on this path.
- **Production shape differs.** Real edits arrive through
  `onChange`, which coalesces one event loop turn of edits
  into a single merged publish — a burst of 256 same-turn
  edits is 1 publish, not 256. The bench measures the
  uncoalesced per-update path on purpose, as the worst case.
- **Losses**: 0 lost, 0 subscriber GAPs in both runs above.
  In an earlier, more contended run the counting subscriber
  fell behind at burst 4 KiB, took a slow-consumer GAP, and
  deliveries were lost until it reconnected — that is the
  designed BEAT behavior, and the adapter's resync path exists
  for exactly it. A real peer also pays Yjs apply per update,
  so a slow instance will GAP and resync rather than buffer
  unboundedly.
