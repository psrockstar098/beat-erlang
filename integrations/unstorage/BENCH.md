# Driver benchmark — 2026-12-20

Adapter vs both raw baselines, same payload sizes, within one run.
Reproduce: `npm run bench` (spawns `zig/zig-out/bin/beat-zig
--no-wal` on loopback).

## Method

- **adapter**: `createStorage` + this driver, defaults — watch on,
  so every set also publishes a watch event (issued same-tick, the
  SDK coalesces it with the write on the wire). Gets pay unstorage
  core's normalize + destr parse, like any driver.
- **adapter-no-watch**: same with `watch: false`; isolates the
  publish cost.
- **raw per-op**: beat-js `set`/`get`, `autoBatch: false` — one
  frame and one round trip per op, no core, no destr. This is the
  naive competent client, not an unstorage driver.
- **raw batched**: beat-js `BatchV2`, 256 sets/gets per BATCH
  envelope, batches issued sequentially. Its "sequential" row is
  sequential *batches*: compare ops/s as batching headroom, not a
  latency shape (per-op latency = whole-batch latency).
- **bulk**: adapter `setItems`/`getItems` (256 items/call) vs raw
  `mSet`/`mGet` vs raw `BatchV2`. ops/s counts items; latency is
  per call.
- Keys rotate over a 4096-key pool so no mode rides the SDK's
  single-key prepared-frame cache. Sequential = await each op;
  burst-256 = waves of 256 concurrent ops.
- 5 reps per cell, modes rotated per rep, warmup before reps.
  ops/s is the median rep; p50/p99 pool all reps.
- Node v24.22.1, `beat-zig-2.2.1`, loopback, `--no-wal`. Client
  and server share one contended VM (other agents were installing
  and building during these runs): p99s of 20–55 ms appear in
  *every* mode including raw, and absolute numbers moved ~2x
  between run 1 and run 2. Compare modes within a run only.

## Run 2

| shape | payload | adapter ops/s | adapter-no-watch | raw per-op | raw batched | adapter vs per-op | adapter vs batched |
|---|---:|---:|---:|---:|---:|---:|---:|
| set sequential | 256B | 9,047 | 13,716 | 12,080 | 256,083 | 0.75x | 0.04x |
| set sequential | 4096B | 7,816 | 11,189 | 12,813 | 64,383 | 0.61x | 0.12x |
| get sequential | 256B | 11,893 | 13,570 | 10,801 | 292,439 | 1.10x | 0.04x |
| get sequential | 4096B | 9,442 | 12,159 | 11,918 | 53,348 | 0.79x | 0.18x |
| set burst-256 | 256B | 85,659 | 138,558 | 168,732 | 167,569 | 0.51x | 0.51x |
| set burst-256 | 4096B | 44,841 | 57,516 | 66,519 | 74,189 | 0.67x | 0.60x |
| get burst-256 | 256B | 107,532 | 114,359 | 286,368 | 285,254 | 0.38x | 0.38x |
| get burst-256 | 4096B | 26,673 | 35,598 | 54,257 | 36,446 | 0.49x | 0.73x |

| shape | payload | mode | p50 ms | p99 ms |
|---|---:|---|---:|---:|
| set sequential | 256B | adapter | 0.085 | 0.308 |
| set sequential | 256B | adapter-no-watch | 0.061 | 0.227 |
| set sequential | 256B | raw-per-op | 0.057 | 0.387 |
| set sequential | 256B | raw-batched | 0.854 | 1.640 |
| set sequential | 4096B | adapter | 0.092 | 0.541 |
| set sequential | 4096B | adapter-no-watch | 0.069 | 0.295 |
| set sequential | 4096B | raw-per-op | 0.066 | 0.213 |
| set sequential | 4096B | raw-batched | 3.220 | 17.792 |
| get sequential | 256B | adapter | 0.065 | 0.503 |
| get sequential | 256B | adapter-no-watch | 0.062 | 0.239 |
| get sequential | 256B | raw-per-op | 0.059 | 0.204 |
| get sequential | 256B | raw-batched | 0.716 | 5.024 |
| get sequential | 4096B | adapter | 0.072 | 0.299 |
| get sequential | 4096B | adapter-no-watch | 0.069 | 0.259 |
| get sequential | 4096B | raw-per-op | 0.067 | 0.256 |
| get sequential | 4096B | raw-batched | 3.785 | 36.557 |
| set burst-256 | 256B | adapter | 2.042 | 21.393 |
| set burst-256 | 256B | adapter-no-watch | 1.340 | 6.622 |
| set burst-256 | 256B | raw-per-op | 1.015 | 5.962 |
| set burst-256 | 256B | raw-batched | 0.965 | 20.638 |
| set burst-256 | 4096B | adapter | 3.893 | 18.399 |
| set burst-256 | 4096B | adapter-no-watch | 3.419 | 9.014 |
| set burst-256 | 4096B | raw-per-op | 2.152 | 35.889 |
| set burst-256 | 4096B | raw-batched | 3.135 | 39.906 |
| get burst-256 | 256B | adapter | 1.126 | 20.359 |
| get burst-256 | 256B | adapter-no-watch | 1.107 | 27.573 |
| get burst-256 | 256B | raw-per-op | 0.637 | 1.463 |
| get burst-256 | 256B | raw-batched | 0.669 | 13.902 |
| get burst-256 | 4096B | adapter | 4.843 | 49.074 |
| get burst-256 | 4096B | adapter-no-watch | 4.819 | 49.546 |
| get burst-256 | 4096B | raw-per-op | 1.443 | 35.096 |
| get burst-256 | 4096B | raw-batched | 4.393 | 53.575 |

Bulk (256 items/call, ops/s = items/s, latency per call):

| shape | payload | adapter items/s | adapter-no-watch | raw mSet/mGet | raw batched | adapter vs mSet/mGet | adapter vs batched |
|---|---:|---:|---:|---:|---:|---:|---:|
| setItems | 256B | 88,905 | 122,418 | 384,339 | 175,705 | 0.23x | 0.51x |
| setItems | 4096B | 26,687 | 31,519 | 44,626 | 46,472 | 0.60x | 0.57x |
| getItems | 256B | 117,903 | 93,221 | 340,941 | 356,246 | 0.35x | 0.33x |
| getItems | 4096B | 35,988 | 32,666 | 42,238 | 40,679 | 0.85x | 0.88x |

## Run 1 (heavily contended, before MGET chunk 128→512)

Absolute numbers roughly half of run 2 in every mode (raw per-op
set sequential 7,087 ops/s, burst get 256B raw 85,085 ops/s, p99s
35–94 ms everywhere). Ratios told the same story: adapter set
sequential 0.62–0.71x of raw per-op, get sequential ~parity
(1.04x/0.94x), burst 0.35–0.75x, bulk getItems 256B 0.14x of raw
mGet (two sequential MGETs per call at the old chunk size; run 2's
single MGET improved it to 0.35x).

## Reading

- **Sequential get is parity** with raw per-op (p50 0.065–0.072 ms
  vs 0.059–0.067 ms; the 1.10x ops/s cell is median-rep noise,
  p50 says slightly behind). Round-trip bound, as expected.
- **Sequential set pays for watch.** Adapter p50 0.085–0.092 ms vs
  raw 0.057–0.066 ms: the extra publish is ~25 µs on loopback.
  `watch: false` returns set to parity (13,716 / 11,189 ops/s).
  That is the price of cross-instance events; the redis driver
  does not offer them at all.
- **Burst loses to both baselines.** Adapter 0.38–0.67x of raw
  per-op concurrent. Two costs stack: unstorage core per-op work
  (normalize, destr, async layers — adapter-no-watch get burst is
  still 0.40x of raw) and the watch publish per set. Any unstorage
  driver pays the core cost; raw beat-js does not. Nobody should
  read a win here; there isn't one on this path.
- **Bulk is the competent shape, still behind raw.** getItems
  4096B reaches 0.85x of raw mGet; at 256B core destr over 256
  items per call dominates (0.35x). setItems with watch publishes
  256 events inside the envelope (0.23–0.60x of raw mSet);
  no-watch closes much of that gap.
- **Raw batched is headroom, not a shape unstorage can take.**
  Sequential-batch ops/s (256k set / 292k get at 256B) shows what
  explicit BATCH envelopes do; unstorage's per-item API cannot
  express that except through setItems/getItems, measured above.
