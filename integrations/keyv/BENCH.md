# Benchmark — 2026-12-20

Adapter vs both raw baselines, same run, same payloads.
Reproduce: `npm run bench` (spawns `zig/zig-out/bin/beat-zig`;
`BEAT_BIN` overrides the binary).

## Method

- **Server mode: single** (`--workers 1`, one epoll reactor)
  + `--no-wal` ephemeral — the light cache-sidecar shape this
  adapter is pitched for. These are **not** BEAT multi-core
  numbers: multi mode (`--workers auto`, SO_REUSEPORT reactors
  over a sharded store) is the scale-up lever for many app
  instances and was not measured here. Single mode still
  serves every shape below from one core while the client
  process shares the same VM.
- **adapter**: real `keyv` 6.2.0 over `KeyvBeat` — serialize
  envelope + namespace prefix + BEAT op. The user path,
  envelope included (256 B value stored as 268 B, 4 KiB as
  4108 B; adapter keys carry the `bench::` prefix). The
  adapter defaults the SDK `autoBatch` off: cache ops are
  independent and pipelined frames measured faster than the
  auto-BATCH envelope under concurrency (adapter-direct burst
  get 192,868 → 343,542 ops/s, set 132,111 → 203,471 in a side
  diagnostic; through Keyv +17–19%).
- **raw per-op**: beat-js `get`/`set`, `autoBatch: false`,
  storing the exact envelope string the adapter stored, so
  wire bytes match. One frame and one round trip per op —
  the naive client shape. For `getMany`/`setMany` rows it is
  256 sequential ops per round.
- **raw batched**: beat-js `BatchV2`, 256 `get`/`set` sub-ops
  per BATCH envelope (sequential rows are sequential
  *batches* — compare ops/s as batching headroom, per-op
  latency is whole-batch latency). For `getMany`/`setMany`
  rows it is one `MGET`/`MSET` gather per round — the
  competent same-shape raw client.
- **sequential**: await each op (6144 ops at 256 B, 4096 at
  4 KiB). **burst-256**: waves of 256 concurrent ops (8192 at
  256 B, 4096 at 4 KiB). **batch-256**: 256-key
  `getMany`/`setMany` rounds (32 rounds at 256 B, 16 at
  4 KiB); ops/s counts keys, latency is per round. Keys
  rotate over 256 keys.
- 5 reps per cell, modes rotated per rep, warmup before reps.
  ops/s is the median rep; p50/p99 pool all reps.
- Node v24.22.1, 4 CPUs (AMD EPYC 9D64), `beat-zig-2.2.1`
  freshly built from HEAD, loopback, single + `--no-wal`.
  Client and server share one contended VM (another build was
  running on it earlier; burst cells moved up to ~2x between
  runs). Compare modes within one run only.

## Run 1

| shape | op | payload | adapter ops/s | raw per-op ops/s | raw batched ops/s | adapter vs per-op | adapter vs batched |
|---|---|---:|---:|---:|---:|---:|---:|
| sequential | get | 256B | 13,318 | 15,922 | 580,992 | 0.84x | 0.02x |
| sequential | set | 256B | 14,276 | 15,792 | 492,973 | 0.90x | 0.03x |
| sequential | get | 4096B | 12,036 | 14,593 | 57,533 | 0.82x | 0.21x |
| sequential | set | 4096B | 9,729 | 13,200 | 104,219 | 0.74x | 0.09x |
| burst-256 | get | 256B | 144,381 | 466,503 | 867,337 | 0.31x | 0.17x |
| burst-256 | set | 256B | 153,961 | 298,309 | 564,956 | 0.52x | 0.27x |
| burst-256 | get | 4096B | 37,188 | 201,715 | 43,190 | 0.18x | 0.86x |
| burst-256 | set | 4096B | 44,405 | 115,037 | 112,831 | 0.39x | 0.39x |
| batch-256 | getMany | 256B | 222,825 | 16,203 | 1,325,519 | 13.75x | 0.17x |
| batch-256 | setMany | 256B | 204,064 | 16,926 | 538,204 | 12.06x | 0.38x |
| batch-256 | getMany | 4096B | 64,904 | 15,456 | 103,733 | 4.20x | 0.63x |
| batch-256 | setMany | 4096B | 37,386 | 13,272 | 87,815 | 2.82x | 0.43x |

| shape | op | payload | mode | p50 ms | p99 ms |
|---|---|---:|---|---:|---:|
| sequential | get | 256B | adapter | 0.064 | 0.239 |
| sequential | get | 256B | raw-per-op | 0.054 | 0.151 |
| sequential | get | 256B | raw-batched | 0.405 | 2.453 |
| sequential | set | 256B | adapter | 0.060 | 0.188 |
| sequential | set | 256B | raw-per-op | 0.054 | 0.161 |
| sequential | set | 256B | raw-batched | 0.491 | 1.442 |
| sequential | get | 4096B | adapter | 0.070 | 0.230 |
| sequential | get | 4096B | raw-per-op | 0.061 | 0.171 |
| sequential | get | 4096B | raw-batched | 3.983 | 11.686 |
| sequential | set | 4096B | adapter | 0.083 | 0.302 |
| sequential | set | 4096B | raw-per-op | 0.066 | 0.176 |
| sequential | set | 4096B | raw-batched | 2.152 | 10.736 |
| burst-256 | get | 256B | adapter | 1.535 | 5.362 |
| burst-256 | get | 256B | raw-per-op | 0.478 | 1.715 |
| burst-256 | get | 256B | raw-batched | 0.270 | 0.597 |
| burst-256 | set | 256B | adapter | 1.591 | 2.211 |
| burst-256 | set | 256B | raw-per-op | 0.818 | 1.332 |
| burst-256 | set | 256B | raw-batched | 0.416 | 0.893 |
| burst-256 | get | 4096B | adapter | 2.758 | 17.710 |
| burst-256 | get | 4096B | raw-per-op | 0.944 | 8.902 |
| burst-256 | get | 4096B | raw-batched | 3.083 | 18.823 |
| burst-256 | set | 4096B | adapter | 5.548 | 9.217 |
| burst-256 | set | 4096B | raw-per-op | 2.106 | 4.439 |
| burst-256 | set | 4096B | raw-batched | 2.202 | 7.229 |
| batch-256 | getMany | 256B | adapter | 0.970 | 3.988 |
| batch-256 | getMany | 256B | raw-per-op | 14.897 | 21.603 |
| batch-256 | getMany | 256B | raw-batched | 0.180 | 0.341 |
| batch-256 | setMany | 256B | adapter | 1.137 | 3.655 |
| batch-256 | setMany | 256B | raw-per-op | 14.504 | 24.285 |
| batch-256 | setMany | 256B | raw-batched | 0.450 | 2.647 |
| batch-256 | getMany | 4096B | adapter | 3.574 | 18.107 |
| batch-256 | getMany | 4096B | raw-per-op | 15.666 | 24.097 |
| batch-256 | getMany | 4096B | raw-batched | 2.233 | 12.679 |
| batch-256 | setMany | 4096B | adapter | 6.417 | 19.053 |
| batch-256 | setMany | 4096B | raw-per-op | 18.293 | 42.074 |
| batch-256 | setMany | 4096B | raw-batched | 2.705 | 14.697 |

## Run 2 (immediately after run 1)

| shape | op | payload | adapter ops/s | raw per-op ops/s | raw batched ops/s | adapter vs per-op | adapter vs batched |
|---|---|---:|---:|---:|---:|---:|---:|
| sequential | get | 256B | 13,395 | 16,257 | 573,958 | 0.82x | 0.02x |
| sequential | set | 256B | 14,247 | 16,374 | 544,952 | 0.87x | 0.03x |
| sequential | get | 4096B | 12,307 | 15,119 | 50,827 | 0.81x | 0.24x |
| sequential | set | 4096B | 10,312 | 13,308 | 111,777 | 0.77x | 0.09x |
| burst-256 | get | 256B | 124,195 | 413,253 | 628,996 | 0.30x | 0.20x |
| burst-256 | set | 256B | 145,007 | 296,651 | 574,807 | 0.49x | 0.25x |
| burst-256 | get | 4096B | 30,246 | 108,237 | 37,480 | 0.28x | 0.81x |
| burst-256 | set | 4096B | 45,736 | 128,450 | 120,663 | 0.36x | 0.38x |
| batch-256 | getMany | 256B | 208,677 | 16,206 | 1,322,151 | 12.88x | 0.16x |
| batch-256 | setMany | 256B | 193,759 | 16,636 | 519,467 | 11.65x | 0.37x |
| batch-256 | getMany | 4096B | 54,309 | 14,921 | 102,490 | 3.64x | 0.53x |
| batch-256 | setMany | 4096B | 38,385 | 14,650 | 84,148 | 2.62x | 0.46x |

| shape | op | payload | mode | p50 ms | p99 ms |
|---|---|---:|---|---:|---:|
| sequential | get | 256B | adapter | 0.064 | 0.186 |
| sequential | get | 256B | raw-per-op | 0.054 | 0.147 |
| sequential | get | 256B | raw-batched | 0.373 | 1.351 |
| sequential | set | 256B | adapter | 0.060 | 0.184 |
| sequential | set | 256B | raw-per-op | 0.054 | 0.147 |
| sequential | set | 256B | raw-batched | 0.417 | 1.229 |
| sequential | get | 4096B | adapter | 0.068 | 0.201 |
| sequential | get | 4096B | raw-per-op | 0.057 | 0.144 |
| sequential | get | 4096B | raw-batched | 4.237 | 15.535 |
| sequential | set | 4096B | adapter | 0.082 | 0.228 |
| sequential | set | 4096B | raw-per-op | 0.065 | 0.196 |
| sequential | set | 4096B | raw-batched | 2.213 | 3.495 |
| burst-256 | get | 256B | adapter | 1.668 | 7.050 |
| burst-256 | get | 256B | raw-per-op | 0.637 | 4.455 |
| burst-256 | get | 256B | raw-batched | 0.394 | 6.587 |
| burst-256 | set | 256B | adapter | 1.666 | 2.736 |
| burst-256 | set | 256B | raw-per-op | 0.812 | 1.261 |
| burst-256 | set | 256B | raw-batched | 0.417 | 1.303 |
| burst-256 | get | 4096B | adapter | 3.097 | 25.833 |
| burst-256 | get | 4096B | raw-per-op | 1.229 | 9.093 |
| burst-256 | get | 4096B | raw-batched | 4.428 | 44.271 |
| burst-256 | set | 4096B | adapter | 5.378 | 12.660 |
| burst-256 | set | 4096B | raw-per-op | 1.933 | 4.080 |
| burst-256 | set | 4096B | raw-batched | 2.054 | 3.565 |
| batch-256 | getMany | 256B | adapter | 0.950 | 4.466 |
| batch-256 | getMany | 256B | raw-per-op | 14.761 | 63.337 |
| batch-256 | getMany | 256B | raw-batched | 0.184 | 0.432 |
| batch-256 | setMany | 256B | adapter | 1.139 | 4.768 |
| batch-256 | setMany | 256B | raw-per-op | 15.189 | 23.596 |
| batch-256 | setMany | 256B | raw-batched | 0.465 | 1.181 |
| batch-256 | getMany | 4096B | adapter | 3.592 | 13.128 |
| batch-256 | getMany | 4096B | raw-per-op | 16.099 | 34.152 |
| batch-256 | getMany | 4096B | raw-batched | 2.161 | 6.554 |
| batch-256 | setMany | 4096B | adapter | 6.158 | 40.924 |
| batch-256 | setMany | 4096B | raw-per-op | 16.594 | 24.636 |
| batch-256 | setMany | 4096B | raw-batched | 2.533 | 11.942 |

## Reading

- **Sequential is near parity.** Adapter 0.74–0.90x of raw
  per-op; p50 0.060–0.083 ms vs raw 0.054–0.066 ms. The
  Keyv envelope/hook cost is a small slice of one loopback
  round trip. This is the shape a cache sidecar mostly sees:
  one app, awaited cache ops, single-mode BEAT.
- **Burst loses to raw, and the loss is mostly Keyv core, not
  BEAT.** Adapter 0.18–0.52x of raw per-op concurrent.
  Adapter-direct (no Keyv wrapper) burst measured 343,542
  get / 203,471 set ops/s in the side diagnostic vs
  124,195–144,381 / 145,007–153,961 through Keyv — per-op
  serialization, envelope decode, and hooks in Keyv core are
  the ceiling, the same ceiling a Redis adapter under Keyv
  pays. Nobody should read a win here; there isn't one.
- **`*Many` is where the adapter earns it.** `getMany`/
  `setMany` at 256 B run 11.65–13.75x the naive sequential
  raw client because they ride one `MGET`/`MSET` gather —
  and still only 0.16–0.38x of raw `MGET`/`MSET`, again
  Keyv-core per-entry decode. At 4 KiB: 2.62–4.20x vs
  sequential raw, 0.43–0.63x vs raw gather.
- **Raw batched is headroom, not the comparison that
  matters for Keyv users.** A hand-rolled BatchV2 client
  does 500k+ small ops/s against the same single-mode
  server; no Keyv adapter on any backend reaches that
  through Keyv core. What the adapter preserves is the
  gather shape (`MGET`/`MSET`/BATCH) inside the Keyv API.
- **Mode honesty.** All of the above is one BEAT core,
  ephemeral. If one app instance saturates it, the lever is
  server-side multi mode (`--workers auto`) or WAL
  durability — both flags, no adapter change. Those shapes
  were not benched here and no number above claims them.
