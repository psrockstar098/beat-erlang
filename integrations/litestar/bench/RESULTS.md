# BEAT Litestar adapter benchmark

Server: `beat-zig --no-wal` loopback at 127.0.0.1:52057, one `AsyncClientV2` connection, 128-byte values, 256 rotating keys, 3 interleaved rounds, median ops/s, pooled p50/p99 latency in microseconds (per op; per 100-op batch for the batched baseline). 84600/84600 published messages received by subscriber.

Caveats: shared VM CPU, loopback only, no WAL durability, Python client overhead dominates at these sizes. Numbers are relative adapter-vs-raw on this box, not BEAT server capacity. The batched baseline is what hand-written BEAT code that can batch 100 ops per round trip achieves; single-op Litestar store/channel calls structurally cannot match it, and the adapter does not hide that.

## Sequential set

| shape | ops/s | p50 us | p99 us | vs baselines |
|---|---:|---:|---:|---|
| seq adapter set | 11,270 | 75.1 | 191.7 | 0.97x raw, 0.08x batched |
| seq raw set | 11,642 | 73.3 | 214.8 | 0.08x batched |
| seq batched set (100/batch) | 147,089 | 466.4 | 728.4 | - |

## Sequential get

| shape | ops/s | p50 us | p99 us | vs baselines |
|---|---:|---:|---:|---|
| seq adapter get | 13,306 | 66.9 | 163.8 | 1.24x raw, 0.05x batched |
| seq raw get | 10,754 | 68.0 | 282.4 | 0.04x batched |
| seq batched get (100/batch) | 247,064 | 278.8 | 495.5 | - |

## Concurrent set (64 tasks; batched 32x100)

| shape | ops/s | p50 us | p99 us | vs baselines |
|---|---:|---:|---:|---|
| conc64 adapter set | 89,439 | 676.9 | 1,442.7 | 0.89x raw, 0.49x batched |
| conc64 raw set | 101,013 | 616.6 | 871.4 | 0.55x batched |
| conc32 batched set (100/batch) | 183,707 | 16,417.2 | 20,493.6 | - |

## Concurrent get (64 tasks; batched 32x100)

| shape | ops/s | p50 us | p99 us | vs baselines |
|---|---:|---:|---:|---|
| conc64 adapter get | 103,253 | 601.3 | 1,046.5 | 0.98x raw, 0.37x batched |
| conc64 raw get | 105,641 | 576.9 | 1,360.0 | 0.37x batched |
| conc32 batched get (100/batch) | 282,859 | 9,655.6 | 18,916.1 | - |

## Publish (1 subscriber draining)

| shape | ops/s | p50 us | p99 us | vs baselines |
|---|---:|---:|---:|---|
| seq adapter publish | 10,905 | 72.4 | 231.6 | 0.93x raw |
| seq raw publish | 11,777 | 70.0 | 271.8 | - |
| seq adapter publish+history | 3,575 | 256.5 | 734.8 | 0.30x raw |
| conc64 adapter publish | 69,265 | 878.7 | 1,418.6 | 0.89x raw |
| conc64 raw publish | 77,949 | 780.0 | 3,374.9 | - |
| conc64 adapter publish+history | 14,054 | 4,359.7 | 16,828.3 | 0.18x raw |

## Reading the numbers

- Adapter overhead vs raw per-op BEAT is small (about 0.85-1.0x sequential/concurrent set/get/publish across repeated runs on this VM; a shape landing above 1.0x raw is VM noise, not an adapter speedup -- the adapter only adds key prefixing and argument checks on top of the same SDK call).
- Batched raw wins big where batching is possible: roughly 13-23x sequential throughput at 100 ops/batch, and 1.8-2.9x concurrent. Litestar's Store/Channels ABCs are single-op, so the adapter structurally cannot use that lane; code that can batch should call the BEAT SDK directly.
- Concurrent batched throughput comes with very high per-batch latency (tens of ms p50 here): 32 batches of 100 queue FIFO on one connection. Throughput and latency trade off; the table shows both.
- History publish is the expensive shape: two round trips (counter INCR, then store+prune+publish BATCH) cost about 3x sequential vs raw publish, and concurrent publishers contend on the single per-channel counter key (about 5x). Enable history only where replay is needed, and prefer fewer publishers per channel.

