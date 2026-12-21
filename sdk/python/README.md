# BEAT Python SDK

Zero-dependency BEAT Protocol v2.2.1 client, Python ≥ 3.9, sync +
asyncio, in lockstep with [`sdk/js`](../js) (design:
[`docs/sdk.md`](../../docs/sdk.md)). One connection per client. Sync
`ClientV2` is not thread-safe — concurrency goes through `PoolV2`.
`AsyncClientV2` is safe for concurrent tasks on one connection. No
hidden retries: a failed write may or may not have applied; reconnect
is explicit and retries dialing only, never an operation.

Install: `pip install .` (`pyproject.toml`, no dependencies), or copy
`beat_protocol.py` onto your path.

## Use

Binary framing per the v2.2.1 spec (8-byte header, HELLO negotiation with
directional limits, BATCH envelope, QUIET, PUSH with per-channel seq/epoch,
extension TLVs for durability L0–L3 / deadline / idempotency, structured
errors). Stdlib only, sync `ClientV2`/`PoolV2` and asyncio
`AsyncClientV2`/`AsyncPoolV2`. One client only: the binary protocol.
(The server still serves the v1 line protocol for other clients; this
SDK no longer ships it.) `beat_protocol` is the module; `beat_v2` is a
compat alias.

```python
from beat_protocol import ClientV2, BatchV2, idempotency_key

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
async connection (both grow under burst and shrink back; the async
entry free-list additionally pins up to ~147 KiB after a
1024-wide gather burst), and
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
16KiB-value writes 2.3x (bandwidth-bound). Full method and both baselines:
`bench/RESULTS-audit2-2026-12-14.md`, reproduce with
`BEAT_ADDR=127.0.0.1:5555 python3 bench/bench_protocol.py`.
Connection scale proof lives in the lab repo CI server ramp.

Backpressure is bounded by default (JS parity):
`AsyncClientV2(max_pending=16384, max_write_buffer=64MiB)` bounds
queued+in-flight op slots (pipeline/batch sub-ops each count one)
and unsent bytes; overload raises
`BeatV2Error(kind="overloaded")` before anything is sent.
`subscribe(..., max_queue=1024)` bounds a subscription queue
(oldest dropped, counted on `sub.dropped`). Pass `None` to any
cap for the explicit unbounded opt-out.
Channels may be `str` or UTF-8 `bytes`. A sync push-handler
exception propagates to the poll/op caller with the stream kept
aligned; an async handler exception tears the connection down and
names the handler in the error. A `write_pipeline` whose barrier
ack never arrives raises instead of reporting QUIET success.
Repeated identical `get_many`/`set_many` key/pair sets reuse a
snapshot-validated prepared frame (cleared on HELLO renegotiation).

Tests: `python3 -m unittest test_beat_protocol test_audit_regressions
test_audit2_regressions test_wave1219_regressions
test_helium_regressions`.
Real server: `BEAT_ADDR=127.0.0.1:5555 python3 test_real_protocol.py`.
Full-SDK audit (2026-12-14) with both raw baselines and memory
numbers: `bench/RESULTS-audit2-2026-12-14.md`.

## Test

```sh
python3 -m unittest test_beat_protocol test_audit_regressions test_audit2_regressions test_wave1219_regressions
test_helium_regressions
BEAT_ADDR=127.0.0.1:5555 python3 bench/bench_protocol.py  # bench vs raw
python3 bench/bench_both.py  # sdk vs per-op raw AND batched raw (mock if no BEAT_ADDR)
```

Latest numbers: `bench/RESULTS-audit2-2026-12-14.md`.
