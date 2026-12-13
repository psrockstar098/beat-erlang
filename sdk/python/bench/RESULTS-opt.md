# BEAT Python SDK optimization bench — 2026-12-13

Real server loopback 127.0.0.1:16661, 2 workers, `--no-wal`
(beat-zig v2.2.1 binary from the beat-v2-server clone at `1da91d4`;
the wave1-server binary SIGILLs on this VM's current CPU and the lab
tree was not built, to keep changes inside `sdk/python/**`).
Python 3.12.3, shared VM (1.5-CPU quota, load 0.5–1.7 during runs),
so absolute ops/s move between runs; ratios are same-run, sides
interleaved in small chunks, median of 5 reps.

Commands:

```
BEAT_ADDR=127.0.0.1:16661 python3 bench/bench_opt.py
BEAT_ADDR=127.0.0.1:16661 python3 bench/bench_focus4.py
python3 -m unittest test_beat test_beat_v2   # 58 tests, 1 skipped
```

## Baselines (bench_opt.py)

- `raw`: competent per-op hand-written client (struct.pack frame,
  send, parse; asyncio lock per connection).
- `batched`: same-shape architecture hand-rolled (joined pipeline
  writes, FIFO multiplex + tick-coalesced writes, MGET/MSET/BATCH
  frames, QUIET+barrier, bulk push parse). SDK vs raw = architecture
  win; SDK vs batched = implementation overhead (dicts, validation,
  lazy results, error semantics the baselines skip).

p50/p99 are chunk latency in us/op. CPU is client-process
process_time/wall (server is a separate process). RSS stayed
24–33 MiB across all shapes (per-shape delta 0.0–0.6 MiB).
Errors: 0 on every side of every shape.

| shape | sdk ops/s | x raw | x batched | sdk p50/p99 us/op | sdk cpu |
|---|---:|---:|---:|---:|---:|
| seq GET | 17,857 | 1.02 | 0.99 | 53.8 / 112.2 | 55% |
| seq SET | 17,032 | 1.03 | 0.98 | 55.4 / 80.9 | 54% |
| seq INCR | 15,806 | 0.99 | 0.98 | 61.5 / 83.6 | 54% |
| seq mixed | 16,673 | 1.07 | 0.97 | 56.2 / 117.1 | 54% |
| pipeline-10 GET | 90,697 | 5.38 | 1.03 | 9.9 / 24.2 | 75% |
| pipeline-100 GET | 238,152 | 13.63 | 1.11 | 4.0 / 6.6 | 73% |
| pipeline-1000 GET | 279,589 | 16.81 | 0.91 | 3.6 / 4.8 | 77% |
| batch-100 envelope | 208,834 | 12.86 | 0.88 | 4.4 / 9.1 | 74% |
| fresh pipeline-100 build+send | 152,595 | 9.47 | 1.27 | 6.2 / 26.0 | 78% |
| get_many-100 MGET | 211,564 | 13.79 | 0.72 | 3.7 / 60.5 | 64% |
| set_many-100 MSET | 192,829 | 11.86 | 0.76 | 4.9 / 30.1 | 74% |
| write_pipeline-100 quiet+barrier | 394,064 | 25.27 | 1.11 | 2.2 / 26.3 | 34% |
| concurrent gather-64 | 59,838 | 15.36 | 0.82 | 14.1 / 49.0 | 85% |
| concurrent gather-256 | 86,957 | 11.27 | 0.85 | 11.2 / 32.4 | 88% |
| concurrent gather-1024 | 93,778 | 11.66 | 0.95 | 10.9 / 39.2 | 85% |
| concurrent-256 mixed | 82,427 | 9.93 | 0.81 | 11.7 / 24.7 | 91% |
| async pool-8 gather-1024 | 94,188 | 6.26 | 0.81 | 10.6 / 18.7 | 100% |
| sync pool-8 threads GET | 11,480 | 0.99 | 1.01 | 85.9 / 107.2 | 111% |
| pubsub sync 100 -> 1 sub | 118,488 | 8.90 | 0.70 | 7.9 / 15.8 | 73% |
| pubsub async 100 -> 1 sub | 116,578 | 13.44 | 0.66 | 8.1 / 15.9 | 78% |

Sequential shapes are RTT-bound and stay at parity vs both
baselines, as physics requires. Pubsub vs batched is the widest
gap: the baseline extracts only the message string, the SDK builds
the full message dict (channel/pattern/seq/epoch/gap), routes to
handlers, and queues for poll/recv_many.

## Before/after (bench_focus4.py, same server, ratio vs per-op raw)

Before = tree at lab `7a52749` (load ~2.4), after = this change
(load ~1.7). Absolute ops/s are not comparable across the two runs;
the same-run ratios are the signal.

| shape | before | after |
|---|---:|---:|
| gather-256 GET | 15.87x | 17.31x |
| gather-256 mixed | 16.82x | 18.68x |
| pipeline-100 | 16.69x | 17.68x |
| batch-100 | 15.33x | 16.03x |
| fresh batch-100 build | 11.64x | 10.86x |
| get_many-100 | 12.97x | 14.94x |
| set_many-100 | 9.42x | 11.99x |
| write_pipeline-100 | 30.12x | 27.80x |
| async pool-8 gather-1024 | 7.68x | 11.63x |
| pubsub 100 -> 1 sub | 6.60x | 9.26x |
| write_pipeline-32x16KiB | 2.84x | 2.67x |
| seq GET/SET/INCR/mixed | 0.93–1.24x | 1.01–1.07x |

Pool and pubsub, the two weakest shapes, gained the most
(+51% / +40% ratio). 10/10 application shapes stay >=5x vs per-op
raw (9.26–27.80x excluding the bandwidth-bound 16KiB shape).

## What changed (beat_v2.py)

- TX: BatchV2 preallocated capacity buffer kept across reset()
  (pack_into at offsets, no zero-extend per op); async writes join
  small frames into one send (measured ~18x cheaper than building
  a sendmsg iovec list in Python for 256 frames), sendmsg parts
  only for large/borrowed args; sync quiet ops pack into a reused
  TX buffer; build_ext/encode_frame pack_into pre-sized buffers.
- RX: cursor buffers with recv_into for async client, sync pubsub
  pump, sync pipeline/batch (no recv(262144) allocation, no body
  copies); lazy results borrow by offset and detach the async RX
  buffer instead of being overwritten. Split push frames now
  complete on the next pump (previously stalled when >=8 bytes of
  the frame were already buffered).
- Coalescing: idle connection writes immediately (seq latency
  unchanged); ops issued while others are in flight coalesce into
  one joined write next tick (gather-256: ~17 writes -> ~2).
  Fast-path entry objects are recycled via a freelist.
- Pool: async dispatch is multiplexed round-robin inline (no
  checkout queue/scan/modulo); sync pool borrow is one condition
  lock + deque pop (was semaphore+lock+lambda+getattr).
- Pubsub: deque + single waiter (one wakeup per burst, was
  asyncio.Queue per-message), batch-drain poll_many/recv_many,
  push fast lane inlined in both drain loops, handler is the bound
  deque append when no callback is given.
- Hot ops: inline get/set/incr/delete/publish frame builders with
  full validation (large values as borrowed sendmsg parts, was a
  joined copy via encode_op); flattened MGET/MSET builders;
  LazyResults.values() inlines hot conversions.
- uvloop: `maybe_install_uvloop()` detects and installs it when
  importable, returns False otherwise; never required. Not
  installed on this VM, so no uvloop numbers here.
