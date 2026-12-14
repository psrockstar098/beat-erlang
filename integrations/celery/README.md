# celery-beat

Celery broker (Kombu transport) + result backend on
[BEAT](https://github.com/psrockstar098) — external package, no Celery
or Kombu fork. BEAT has no lists, sorted sets, blocking pop, CAS or
SET NX; queue semantics are emulated on its atomic primitives
(INCR sequence, ADDSET atomic claim, SETEX visibility lease,
PUBLISH/SUBSCRIBE wakeup), the same way Kombu's Redis transport
emulates AMQP on Redis structures.

## Use

```python
import celery_beat  # registers the 'beat' broker transport alias

app.conf.broker_url = 'beat://127.0.0.1:5555/0'
app.conf.result_backend = 'beat://127.0.0.1:5555/0'
app.conf.broker_transport_options = {'visibility_timeout': 3600}
```

Workers need the package importable and imported (for the transport
alias): `celery -A myapp worker --include=celery_beat`, or import
`celery_beat` in the app module. Without installing, the backend URL
form `celery_beat.backend:BeatBackend+beat://127.0.0.1:5555/0` also
works; installed, `beat://` resolves via the `celery.result_backends`
entry point.

## Semantics

- **Claim**: `ADDSET claimed <pri>:<seq>` returns 1 only for the
  winner — atomic, no double delivery from concurrent consumers.
- **Ack / reject**: pipelined claimed/ready/lease/payload cleanup;
  reject(requeue) restores ready before releasing the claim.
- **Visibility timeout**: lease key per claimed message; a throttled
  reaper requeues expired leases, gated atomically on
  `DELSET claimed` so exactly one reaper wins. Set
  `visibility_timeout` above your longest task + ETA/countdown, same
  rule as the Redis broker.
- **Exactly-once is impossible** (same as Redis/RabbitMQ acks-late):
  kill a worker after execution but before ack and the task is
  redelivered and executed again. Use idempotent tasks.
- **Priority**: steps [0, 3, 6, 9], highest first (Kombu Redis steps).
- **Exchanges**: direct, topic, fanout. Bindings persist in BEAT, so
  routing works across processes. Fanout delivers one queue copy per
  bound queue with a TTL (`fanout_ttl`, default 30 s) instead of
  Redis pub/sub drop-if-offline.
- **ETA/countdown**: worker-side in Celery, same as Redis.
- **Chords**: atomic INCR counter (`implements_incr` backend path).
- **Results**: SETEX + PUBLISH, native join via SUBSCRIBE (no polling
  tail), auto-expire, failure expiry.
- **Durability**: per-op WAL levels. Enqueue, bindings, result
  set and chord INCR are L2 (barriered to WAL-written before
  ack, survive SIGKILL — stronger per-ack than Redis AOF
  `everysec`). Lease/claim/ack/requeue and result delete/expire
  are L1 (ack without the kernel write, ~2 ms sync tick
  flushes; losing one in an immediate crash only redelivers).
  `--no-wal` is the ephemeral mode comparable to Redis with no
  persistence. Kill semantics: `bench/kill_durability.py`.
- **Large payloads**: BEAT values cap at 1 MiB; payloads/results over
  700 KB are chunked transparently (Redis allows 512 MB strings —
  chunking is the honest BEAT-side cost).

## Develop / verify

```sh
python3 -m venv .venv && .venv/bin/pip install 'celery[redis]' psutil
# build BEAT server from the vendored lab clone (see REPORT.md)
BEAT_TEST_ADDR=127.0.0.1:15555 .venv/bin/python -m unittest discover tests -v
.venv/bin/python bench/integration.py --broker beat --backend beat
.venv/bin/python bench/integration.py --broker redis --backend redis
.venv/bin/python bench/bench.py --broker beat --backend beat --workers 4 --tasks 2000 --payload 100
.venv/bin/python bench/bench.py --broker redis --backend redis --workers 4 --tasks 2000 --payload 100
```

See `REPORT.md` for measured numbers, wins/losses and limits.
