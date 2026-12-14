# BEAT Python SDK

Zero-dependency Python ≥ 3.9 client, sync + asyncio, in lockstep with
[`sdk/js`](../js) (design:
[`docs/sdk.md`](../../docs/sdk.md), wire protocol:
[`docs/protocol.md`](../../docs/protocol.md)).

One connection per client. Sync `Client` is not thread-safe —
concurrency goes through `Pool` (exclusive checkout). `AsyncClient`
is safe for concurrent tasks on one connection: calls queue FIFO and
writes coalesce per event-loop tick into one socket write
(auto-pipeline, like the JS SDK). `AsyncPool` bounds connections.

No hidden retries: a failed write may or may not have applied.
Reconnect is explicit and retries dialing only, never an operation.

```python
import beat

c = beat.connect("127.0.0.1", 5555, timeout=5.0)
c.set(b"greeting", b"hello")
v = c.get(b"greeting")            # b"hello" | None
total = c.incr(b"visits")         # int
results = c.pipeline(beat.Batch().set(b"a", b"1").get(b"a").incr(b"visits"))
# [True, b"1", 2]
c.close()

pool = beat.Pool("127.0.0.1", 5555, size=16)
pool.do(lambda client: client.set(b"k", b"v"))
pool.close()
```

```python
import asyncio, beat

async def main():
    c = await beat.aconnect("127.0.0.1", 5555)
    await c.set(b"greeting", b"hello")
    # Concurrent calls on one connection coalesce into one write.
    values = await asyncio.gather(*[c.get(b"greeting") for _ in range(256)])
    c.close()

asyncio.run(main())
```

Keys/values/members/channels accept `bytes` (fast path) or `str`.
`get`/`members` return `bytes` (`None` for a missing key); pass
`decode_responses=True` for `str`.

## API at a glance

Same patterns and `kind` strings as the JS/TS SDK
([`sdk/js`](../js)); design: [`docs/sdk.md`](../../docs/sdk.md).

| Pattern | Python |
|---|---|
| Connect | `beat.connect(host, port, timeout=, tls_ca=, tls_cert=, tls_key=)` / `await beat.aconnect(...)`; `addr="host:port"` also accepted |
| Ops | `ping/get/set/delete/incr/incrby/decr/addset/hasset/delset/card/members/expire/ttl/publish/subscribe` (`get` → `bytes\|None`, `delete` → `bool`) |
| Generic | `client.command(name, *args)` sends any protocol verb; `-ERR` surfaces as `ServerError`, never faked locally |
| Pool | `Pool(size=, prewarm=, ping_on_acquire=)`, `pool.do(fn)`, `pool.checkout()`, `acquire(timeout=)` (`0` → `PoolExhausted`), `try_acquire()`; `AsyncPool` twin |
| Reconnect | `connect_with_backoff(...)`, `client.reconnect(backoff)` — dial-only, never replays writes |
| Deadlines | `timeout` bounds connect + each operation; expiry kills the connection (reply stream desync) |
| Pipeline | `client.pipeline([(name, *args), ...])` or reusable `Batch` + `pipeline_batch`; invalid token anywhere ⇒ nothing sent; per-command results, `-ERR` as `ServerError` in place, IO failure raises `PipelineError` with `.results` received so far |
| mTLS | `tls_ca=/tls_cert=/tls_key=/server_hostname=` (or your own `ssl_context=`) for a server started with `--tls-cert/--tls-key/--tls-ca`; TLS ≥ 1.2, verify on by default |
| Errors | `BeatError.kind`: `invalid_token`, `server` (`ServerError.server_message`), `io`, `timeout`, `closed`, `protocol`, `pool_exhausted`, `tls`, `canceled`; classify with `beat.kind(err)`, redial decision with `beat.dial_retryable(err)` |

Tokens (key/member/channel): printable ASCII `0x21..0x7e`, 1–256
bytes; values (`SET` value, `PUBLISH` message) 1–4096 bytes.
Validated client-side before sending.

Pub/sub uses a dedicated connection (pushes would desync a
request/response client):

```python
sub = beat.subscribe(b"news", "127.0.0.1", 5555)
c.publish(b"news", b"hello")
channel, message = sub.recv(timeout=5.0)
sub.close()
# asyncio: sub = await beat.asubscribe(b"news", ...); await sub.recv()
```

## Performance shape

Prepared-line cache (repeated commands skip validation/building),
`TCP_NODELAY`, `recv_into` a reused buffer with in-place scan,
C-speed pipeline reply splitting with an all-`+OK` fast path, async
write coalescing with one deadline timer for the queue head (not one
per call). Benchmark vs competent hand-written raw clients (sync
socket + buffered reader; asyncio streams): `bench/bench.py`, results
in `bench/RESULTS.md`.

## Test

```sh
python3 -m unittest test_beat -v                          # mock protocol server
BEAT_ADDR=127.0.0.1:5555 python3 -m unittest test_beat -v # real server
BEAT_TLS_ADDR=... BEAT_TLS_CA=... BEAT_TLS_CERT=... BEAT_TLS_KEY=... \
  python3 -m unittest test_beat -v                        # + mTLS
BEAT_ADDR=127.0.0.1:5555 python3 bench/bench.py --ramp    # bench + conn ramp
```

Install: copy `beat.py` onto your path, or `pip install .`
(`pyproject.toml`, no dependencies).

## Protocol v2.2.1 (`beat_v2`)

Binary framing per the v2.2.1 spec (8-byte header, HELLO negotiation with
directional limits, BATCH envelope, QUIET, PUSH with per-channel seq/epoch,
extension TLVs for durability L0–L3 / deadline / idempotency, structured
errors). Stdlib only, sync `ClientV2`/`PoolV2` and asyncio
`AsyncClientV2`/`AsyncPoolV2`. The v1 client above is unchanged;
`connect_auto` falls back to it only with `allow_v1_fallback=True` (never
silently with an auth token).

```python
from beat_v2 import ClientV2, BatchV2, idempotency_key

c = ClientV2.connect(addr="127.0.0.1:5555", decode="utf8")
c.set("greeting", "hello")                 # binary-safe, up to 1MiB
v = c.get("greeting")                      # "hello" | None (bytes by default)
c.set("k", "v", durability=3)              # L3 WAL_FSYNCED ack
c.incrby("visits", 1, idempotency_key=idempotency_key())
results = c.batch(BatchV2().get("greeting").incr("visits"))
sub = c.subscribe("news")
msg = sub.poll(timeout=5)                  # {channel, seq, epoch, message, gap}
```

Errors are `BeatV2Error`/`ServerErrorV2` with `code`, `code_name`,
`execution_state`, `maybe_committed`, `retryable`, `details`. Mutations are
never auto-retried; reconnect redials + HELLO + resubscribes only. BATCH is
an envelope with one WAL barrier, **not** a transaction. AUTH is refused
over plaintext unless `allow_insecure_auth=True` (loopback dev); mTLS via
`tls_ca`/`tls_cert`/`tls_key`.

Performance architecture: `BatchV2` encodes ops as they are added
(`Struct.pack_into` headers into one growing buffer; bulk builders
`gets`/`sets`/`incrs`; args ≥8KiB ride `sendmsg` as borrowed parts,
never joined), hot GET/INCR/DEL frames are cached by key, MGET/MSET
frames are parts joins, sync pipeline/batch borrow the builder TX
buffer instead of copying it, sync replies land via `recv_into`
and pipeline/batch results are lazy — `(ok, value)` entries
materialize on first access from borrowed reply bytes
(`results.values()` for one-pass bulk values). Asyncio plain-TCP
uses a raw nonblocking socket (`add_reader`/`sendmsg`,
backpressure via `add_writer`; TLS keeps streams), multiplexes
concurrent calls FIFO on one connection and coalesces writes per
tick under real concurrency; async pool hot ops round-robin.
Pinned buffers are 33 KiB per sync connection and 8 KiB RX per
async connection (both grow under burst and shrink back), and
clients/pools are `__slots__` with no reference cycles, so pooled
connections free by refcount.

Round-trip elimination APIs (sync + async, pool delegates):
`get_many(keys)` / `set_many(pairs)` — one MGET/MSET frame;
`write_pipeline(BatchV2().sets(pairs, quiet=True))` — QUIET writes
plus a barrier PING ack in the same write, one RTT per write batch
with the ack proving the writes landed; `set_quiet`/`publish_quiet`
fire-and-forget; `sub.poll_many(n)` / `await sub.recv_many(n)` bulk
pub/sub delivery.

Measured vs competent hand-written raw Python (per-op frames,
serialized asyncio pairing) on the real server, interleaved median:
10/10 application shapes 6.9–25.9x (concurrent gather, pipeline,
batch, fresh-batch build, MGET/MSET, quiet+barrier writes, pool,
pub/sub); sequential single-op at parity (RTT-bound physics);
16KiB-value writes 2.3x (bandwidth-bound). Full method, raw
definition, ultra-raw secondary column and ramp:
`bench/RESULTS-focus4.md`, reproduce with
`BEAT_ADDR=127.0.0.1:5555 python3 bench/bench_focus4.py --ramp`.
`bench/bench_v2.py` / `bench/RESULTS-v2.md` keep the older
comparison against raw that reimplements the same architecture.
Ultra pass (join builders, borrowed TX, small pinned buffers):
`bench/RESULTS-ultra.md` — mock-target numbers only, because the
real server did not build from that tree (dependency hash
mismatch); re-measure against the real server before quoting.
Connection ramp / scale proof, CI-gated on errors:
`BEAT_ADDR=127.0.0.1:5555 python3 bench/bench_ramp.py`
(default 256/1024/4096 connections; big proof:
`BEAT_RAMP_CONNS=50000,100000,200000`, raise `ulimit -n` first).
One Python client process is itself the ceiling at 50k+
connections — see the limits in `bench/bench_ramp.py`.

Backpressure is opt-in: `AsyncClientV2(max_pending=, max_write_buffer=)`
bounds queued ops / unsent bytes (overload raises
`BeatV2Error(kind="overloaded")`), and
`subscribe(..., max_queue=)` bounds a subscription queue (oldest
dropped, counted on `sub.dropped`); defaults are unbounded.
Channels may be `str` or UTF-8 `bytes`. A sync push-handler
exception propagates to the poll/op caller with the stream kept
aligned; an async handler exception tears the connection down and
names the handler in the error. A `write_pipeline` whose barrier
ack never arrives raises instead of reporting QUIET success.
Repeated identical `get_many`/`set_many` key/pair sets reuse a
snapshot-validated prepared frame (cleared on HELLO renegotiation).

Tests: `python3 -m unittest test_beat_v2 test_audit_regressions
test_audit2_regressions`.
Real server: `BEAT_ADDR=127.0.0.1:5555 python3 test_real_v2.py`.
Full-SDK audits (2026-12-14) with both raw baselines, ramp and
memory numbers: `bench/RESULTS-audit-2026-12-14.md`,
`bench/RESULTS-audit2-2026-12-14.md`.
