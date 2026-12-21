# Helium wave verification — 2026-12-21 (local VM)

Audit result: Helium P0 items were already implemented in prior
waves — generation-tagged (slot, generation) refs in epoll and
io_uring user_data with stale-CQE drop + provided-buffer return,
bounded queues everywhere (push per-conn 16 MiB / global 256 MiB
with GAP+close, read-pause 64 KiB, frame/batch/inflight caps,
actor mailbox 256, JS maxPending 16384, Python equivalents),
per-connection quantum 32 commands/round, executor round cap
1024 visits/commands + 2 ms wall clock, timeout/abort kills the
desynced connection in both SDKs, deterministic protocol fuzz
(2000 mutations) in the unit suite. This wave adds the missing
CI gate: `zig build test -Doptimize=ReleaseSafe` in bench.yml
(CI previously tested ReleaseFast only).

## Verification (local)
- Zig unit suite ReleaseSafe: 102/102 passed. Local build used a
  /tmp-style copy with vm.zig stubbed because the VM proxy mangles
  the zwasm tarball (hash mismatch); CI builds the real tree.
- JS SDK: 52/52. Python SDK: 84 passed, 1 needs a live server
  (test_real_protocol import connects at module load).
- Server: single worker, epoll, --no-wal, loopback, shared VM
  (load ~5). RSS 12 MB after both benches. Numbers are this run
  only; do not compare across runs.

## JS SDK vs both raw baselines (scale 0.5, median 3)
Sequential GET/SET/INCR/mixed: 13.4k-16.3k ops/s, 0.98-1.02x
per-op raw — RTT parity, batched = per-op there. p50 56-67us,
p99 130-298us.
Won vs optimally-batched raw: gather mget-100 1.03x (1.12M
keys/s), concurrent 64/256/1024 in-flight 1.05x/1.11x/1.02x
(481k/734k/735k ops/s), pool-8 1.81x (466k), pubsub 1.20x
(369k deliveries/s). All 8.5-38x vs per-op raw.
Lost vs optimally-batched raw: pipeline-10 0.90x, pipeline-100
0.78x, pipeline-1000 0.94x (2.04M ops/s), batch-100 envelope
0.87x. Raw batched does less work (bare values, no typed
results); the gap is the SDK result shape, disclosed.

## Python SDK vs both raw baselines (scale 0.25, median 5)
Sequential: 17.5k-19.2k ops/s, 0.98-1.05x raw, 0.93-1.02x
batched — RTT parity. p50 46-53us, p99 102-145us.
Won vs batched: fresh pipeline-100 varying keys 1.08x,
get_many-100 1.27x (835k keys/s), set_many-100 1.72x (1.19M
keys/s; prepared-cache disclosed in bench output).
Lost vs batched: pipeline-10/100/1000 0.91x/0.79x/0.85x,
batch-100 0.75x, write_pipeline-100 0.71x, concurrent gather
0.88-0.91x, async pool 0.83x, sync pool-8 threads 0.70x raw /
0.75x batched (12.6k ops/s — GIL-bound shape, worst result),
pubsub sync 0.48x batched, pubsub async 0.90x.
All non-sequential shapes 7.9-63x vs per-op raw except sync
pool threads.

## Honest position
5-10x bar: met vs per-op raw on wire-changing shapes in both
languages; NOT met vs optimally-batched raw on pipeline/batch
shapes, sequential is parity. Not 10/10. Mode: single worker
(light cache/sidecar shape); multi/VM not benched this wave.
Scale ramps (50k-200k) run in CI on push, not locally.
