# Celery on BEAT — Kombu transport + result backend (integration bench)

External integration, no Celery/Kombu fork: `celery_beat/` registers a
`beat` Kombu transport alias and a Celery result backend, built only on
the BEAT Python SDK v2 primitives (GET/SET/DEL/INCR, ADDSET/DELSET,
SETEX leases, PUBLISH/PSUBSCRIBE, MGET, SCAN). Usage:

```python
import celery_beat  # registers the 'beat' transport alias
app.conf.broker_url = 'beat://127.0.0.1:5555/0'
app.conf.result_backend = 'beat://127.0.0.1:5555/0'  # entry point,
# or 'celery_beat.backend:BeatBackend+beat://127.0.0.1:5555/0' unpackaged
```

This PR adds the integration under `integrations/celery/` plus a CI
bench lane (`ci/run-ci.sh`) so the numbers below can be reproduced on a
quiet GitHub runner instead of the shared, contended VM they were first
measured on. **No upstream Celery/Kombu contact is implied by this PR.**

## Design

- `celery_beat/backend.py` — result backend first.
  `BaseKeyValueStoreBackend` + `AsyncBackendMixin`: SETEX+PUBLISH task
  meta, native join via one pattern subscription
  (`PSUBSCRIBE celery-task-meta-*`, no per-task SUBSCRIBE round-trip on
  the producer path), auto-expire, chord completion via atomic INCR
  (`implements_incr`), group save/restore, values >700 KB chunked.
- `celery_beat/transport.py` — Kombu virtual transport. Direct/topic/
  fanout exchanges with bindings persisted in BEAT (cross-process
  routing), priority steps [0, 3, 6, 9], prefetch/QoS, ack/reject/
  requeue, visibility lease + reaper, wake subscriptions (no polling
  sleep on the hot path).
- `celery_beat/client.py` — pooled, fork-safe BEAT access; chunked
  blobs over the 1 MiB value cap; retry-once only for provably
  not-executed connection errors; per-op WAL durability policy (below),
  clamped to the server's HELLO `max_durability` so a `--no-wal`
  ephemeral server (max 0) degrades to no durability opt instead of
  rejecting writes with `DURABILITY_UNSUPPORTED`.
- `celery_beat/_beat_v2.py` — vendored SDK (lab `sdk/python/beat_v2.py`
  at 03d36b8 + a TCP_QUICKACK tweak the fixed server made
  non-load-bearing). In CI, `run-ci.sh` syncs the lab repo's current
  `sdk/python/beat_v2.py` over it for the run (preflight-checked,
  restored after), because `client.py` imports it relatively and
  PYTHONPATH cannot redirect that; the vendored copy stays as the
  import target/fallback.

## Queue semantics on BEAT primitives

BEAT has no lists, sorted sets, blocking pop, CAS or SET NX. The atomic
gates used: INCR (sequence, chord counter), ADDSET returning 1 only for
the caller that added the member (atomic claim), DEL/DELSET returning 1
only for the remover, SETEX/EXPIRE leases.

- **Enqueue**: INCR seq → pipelined SET msg + ADDSET ready:<priority> +
  PUBLISH wake (2 RTT). `seq_mode='time'` drops the INCR RTT at the
  cost of clock-based ordering.
- **Blocking consume**: shared `SUBSCRIBE wake:<queue>` + claim loop,
  0.5 s safety recheck (wake+claim emulates blocking pop).
- **Atomic claim**: one pipelined RTT SETEX lease + ADDSET claimed +
  GET msg; ADDSET=1 is the winner gate. Verified: 8 consumers × 200
  messages, zero duplicates/loss.
- **Ack**: pipelined DELSET claimed/ready + DEL lease/msg.
  **Reject(requeue)**: ADDSET ready first (crash-safe), then release
  claim/lease, publish wake.
- **Visibility lease**: lease key SETEX at claim; throttled reaper (1 s)
  requeues claimed entries with expired leases, gated atomically on
  DELSET claimed so exactly one reaper wins. Claim refill filters
  already-claimed seqs (otherwise idle pollers would refresh a dead
  worker's lease and block redelivery).
- **Priority**: separate ready sets per priority step [0, 3, 6, 9],
  drained high-to-low.
- **Fanout/topic**: bindings persisted in BEAT; fanout writes one queue
  copy per bound queue with a TTL (default 30 s) instead of Redis
  pub/sub drop-if-offline — control messages for a briefly-offline
  worker survive up to the TTL (documented difference; inspect
  ping/active_queues verified live).
- **Chord/group**: group save/restore in the backend; chord counter via
  atomic INCR, last finisher fires the callback.
- **ETA/countdown**: worker-side in Celery, same as the Redis broker
  (verified 2 s countdown). Visibility timeout must exceed ETA+runtime,
  same rule as Redis.
- **Exactly-once is impossible** (same as Redis/RabbitMQ acks-late):
  worker kill -9 mid-task → starts=2, dones=1, duplicates=1 on both
  BEAT and Redis. Idempotent tasks required.

## Durability policy and comparison fairness

Per-op WAL levels in the client: **L2** (ack only after the WAL record
is written to the kernel; survives SIGKILL) for enqueue seq+msg+ready,
bindings, result set, chord INCR — loss would lose work. **L1** (ack
without the kernel write; ~2 ms sync tick flushes) for lease/claim/
ack/requeue/reaper and result delete/expire — loss only redelivers or
lingers a key. Kill-9 verified: 50/50 L2 enqueues + result survive
immediate SIGKILL; all 40 unacked redelivered, 0 acked redelivered.

Fairness note for the durable bench: Redis AOF `everysec` can lose ~1 s
of *acked* writes on crash; BEAT L2 cannot, and BEAT L1 loss is
semantically harmless (redelivery). So the durable comparison is
BEAT-stronger-ack-durability vs Redis-everysec — if BEAT merely ties,
it is doing so with a stronger guarantee; the ephemeral comparison
(BEAT `--no-wal` vs Redis no persistence) is the apples-to-apples one.
The L1 lease/ack split is new since the last local bench; the CI rerun
is the first durable measurement with it.

## Correctness evidence (local, pre-CI)

- Unit: **15/15** (`BEAT_TEST_ADDR=127.0.0.1:15555 python -m unittest
  discover tests -v`) — backend store/mget/group/chord-counter/
  chunked/expire/native-join-push; transport put-get-ack, reject,
  priority, fanout, topic, visibility redelivery, concurrent claim
  8×200, 1.2 MB chunked payload, purge.
- Live: **7/7 on both brokers** (`bench/integration.py`) — basic,
  group_10, chord_10, countdown_2s, inspect fanout control,
  worker kill-9 redelivery (starts 2/dones 1), broker kill-9 queued
  survival 20/20 (BEAT WAL; Redis AOF everysec with tuned unacked
  restore 1 s/1 — with Redis defaults 10 s×throttle 10, redelivery
  timed out at 30 s in 2/3 local runs; BEAT reaper default is 1 s).
- Kill durability: `bench/kill_durability.py` ok (above).
- CI smoke of `ci/run-ci.sh --smoke` on the contended VM: unit 15/15,
  kill-durability ok, ephemeral w1/w4 100 B cells for both brokers,
  0 errors, ~2 min wall. Smoke numbers are not results.

## Prior local numbers (contended VM — context only, not the claim)

Shared/throttled 4 vCPU VM, load 3–9 from other lanes; absolute numbers
depressed/noisy, ratios from back-to-back alternating runs are the
signal. 4 thread workers, 2000×100 B unless noted:

| shape | BEAT | Redis | ratio |
|---|---|---|---|
| ephemeral w4 100 B (first run) | 168 t/s | 181 t/s | 0.93× |
| ephemeral w4 100 B (rerun, heavier load) | ~76 t/s | ~96 t/s | ~0.80× |
| durable WAL vs AOF everysec (pre-L1 client) | 131 t/s | 166 t/s | 0.79× |
| ephemeral w16 100 B | 193 t/s | 188 t/s | 1.03× |
| ephemeral w4 10 KB | 112 t/s | 149 t/s | 0.75× |
| ephemeral w4 1 MiB | 13 t/s | 16 t/s | 0.81× |
| submit rate w4 100 B ephemeral | 448/s | 364/s | BEAT faster producer |
| broker RSS 100 B | ~12 MB | ~16 MB | BEAT smaller |
| worker RSS (threads) | ~48 MB | ~54 MB | BEAT smaller |

This is **not** a 5–10× win over Redis: parity-ish ephemeral, ~0.8×
durable (pre-L1) with stronger ack durability, faster producer path.
Known server-side items since fixed: large-GET stall (700 KiB GET
340 ms → 2–8.2 ms) and WAL L0–L3 achieved=requested (kill-9 verified).

## CI numbers — TO FILL from the quiet-host rerun

<!-- TO FILL: paste celery-summary.md table from the CI run here. -->

| mode | workers | payload | BEAT tasks/s | Redis tasks/s | ratio | enq→start p50/p99 BEAT | enq→start p50/p99 Redis | broker RSS BEAT/Redis | errors |
|---|---|---|---|---|---|---|---|---|---|
| ephemeral | 4 | 100 B | TO FILL | TO FILL | TO FILL | TO FILL | TO FILL | TO FILL | TO FILL |
| durable (L1/L2 vs AOF everysec) | 4 | 100 B | TO FILL | TO FILL | TO FILL | TO FILL | TO FILL | TO FILL | TO FILL |
| ephemeral | 1 | 100 B | TO FILL | TO FILL | TO FILL | TO FILL | TO FILL | TO FILL | TO FILL |
| ephemeral | 16 | 100 B | TO FILL | TO FILL | TO FILL | TO FILL | TO FILL | TO FILL | TO FILL |
| ephemeral | 4 | 10 KB | TO FILL | TO FILL | TO FILL | TO FILL | TO FILL | TO FILL | TO FILL |
| ephemeral | 4 | 1 MiB | TO FILL | TO FILL | TO FILL | TO FILL | TO FILL | TO FILL | TO FILL |
| durable | 1/16, 10 KB, 1 MiB | — | TO FILL | TO FILL | TO FILL | TO FILL | TO FILL | TO FILL | TO FILL |

Runner specs, per-rep records, latency p50/p99, broker+worker CPU:
TO FILL (from `celery-results.json` / `celery-summary.md` artifacts).

## Honest limits

- No exactly-once; duplicates on redelivery (both brokers).
- FIFO is approximate within an 8-candidate claim window (contention
  spreading); strict FIFO would serialize claimants on the head seq.
- Payloads/results >700 KB are chunked (BEAT 1 MiB value cap vs Redis
  512 MB strings); a 1 MiB task envelope is ~1.4 MB after base64.
  Broker RSS at 1 MiB payload was worse than Redis locally
  (147–158 MB vs 63–99 MB; chunked values + WAL copies).
- No batch publish (Kombu's Redis transport has PublishBatch); the
  producer is RTT-bound per task. No async/event-loop transport
  registration (`asynchronous=False`); synloop drain only.
- Headers exchange, exchange_bind, queue TTL/expires arguments,
  per-message TTL (except fanout copies), and dead-letter routing are
  not implemented. No DLQ.
- Auth/TLS not wired (BEAT AUTH needs TLS or an insecure flag; the URL
  has no credential handling).
- Single BEAT node only; no cluster/failover semantics tested.

## Reproduce

From the lab repo root, with the server built (`zig/zig-out/bin/beat-zig`)
and this bundle at `integrations/celery/`:

```sh
RESULTS_DIR="$PWD/celery-ci-results" bash integrations/celery/ci/run-ci.sh
# writes celery-ci-results/celery-results.json + celery-summary.md
bash integrations/celery/ci/run-ci.sh --smoke   # ~2 min validation, not results
```

The script pip-installs pinned celery==5.7.0 / kombu==5.7.0 /
redis==8.2.0 / psutil==7.2.2 into a throwaway venv, apt-installs
redis-server if missing, runs unit + live correctness (incl. worker and
broker kill-9) and the L1/L2 kill-durability check, then the bench
matrix (workers 1/4/16 × payload 100 B/10 KB/1 MiB × ephemeral/durable;
headline w4/100 B interleaved A/B ×3 reps; low-load latency p50/p99;
broker+worker RSS/CPU per cell). Target <12 min on a GitHub runner;
optional cells are skipped past a soft 660 s budget. Env overrides:
`BEAT_BIN`, `RESULTS_DIR`, `REPO_ROOT`, `PYTHON`.
