# BEAT adapter for Litestar

`BeatStore` and `BeatChannelsBackend` plug [BEAT](../../README.md) — a Zig
realtime library, protocol v2.2.1 — into Litestar's two documented adapter
seams:

- **`BeatStore`** (`litestar.stores.base.NamespacedStore`) — server-side
  sessions, response cache, rate limiting, on BEAT's KV + TTL.
- **`BeatChannelsBackend`** (`litestar.channels.backends.base.ChannelsBackend`)
  — websocket pub/sub via `ChannelsPlugin`, with optional per-channel
  history replay.

Both run over the zero-dependency `beat_protocol` Python SDK
(`AsyncClientV2`): one multiplexed connection, safe for concurrent tasks.
Verified against Litestar 2.25.0's real ABCs and a real `beat-zig` server
(see Tests).

## Install

The BEAT Python SDK is not on PyPI yet, so install it from this repo
first, then the adapter:

```bash
pip install ../../sdk/python   # beat_protocol
pip install .                  # beat-litestar (depends on litestar>=2)
```

Run a BEAT server:

```bash
../../zig/zig-out/bin/beat-zig --port 5555   # add --no-wal for ephemeral dev
```

## Use

Store only (sessions/cache/rate-limit pick it up from `stores=`):

```python
from litestar import Litestar
from beat_litestar import BeatStore

app = Litestar(
    route_handlers=[...],
    stores={"default": BeatStore.with_client(addr="127.0.0.1:5555")},
)
```

Channels only:

```python
from litestar import Litestar
from litestar.channels import ChannelsPlugin
from beat_litestar import BeatChannelsBackend

app = Litestar(
    route_handlers=[...],
    plugins=[
        ChannelsPlugin(
            BeatChannelsBackend.with_client(addr="127.0.0.1:5555", history=100),
            channels=["news"],
            create_ws_route_handlers=True,
            ws_handler_base_path="/ws/",
            ws_handler_send_history=100,
        )
    ],
)
```

Share one BEAT connection between store and channels by passing an
already-connected client to both (neither closes it by default; you own
its shutdown):

```python
from beat_protocol import AsyncClientV2
from beat_litestar import BeatChannelsBackend, BeatStore

client = await AsyncClientV2.connect(addr="127.0.0.1:5555")
store = BeatStore(client)                       # namespace "LITESTAR"
sessions = store.with_namespace("sessions")     # "LITESTAR:sessions:<key>"
backend = BeatChannelsBackend(client, history=100)
```

A store/backend created with `with_client()` (or `addr=`) owns its
client, connects lazily on first use / `on_startup` — Litestar apps are
usually built outside an event loop — and closes it on shutdown.
Extra keyword arguments (`timeout`, TLS options, `auth_token`, …) are
forwarded to `AsyncClientV2`. See `example.py` for a runnable app.

## Semantics

### BeatStore

- Keys are stored as `"<namespace>:<key>"` (default namespace
  `"LITESTAR"`, mirroring `RedisStore`). `with_namespace()` nests with
  `":"`, so a parent `delete_all()` removes child namespaces too while
  siblings stay isolated. `namespace=None` disables prefixing and makes
  `delete_all()` raise `ImproperlyConfiguredException`, like `RedisStore`.
  Prefix-store aliasing applies: a parent key literally named
  `"sessions:x"` is the same BEAT key as `"x"` in the `sessions` child.
- `set(key, value, expires_in=...)` accepts `str`/`bytes` values and
  `int` seconds or `timedelta` expiry (sub-second timedeltas round up
  to whole milliseconds; BEAT TTLs are millisecond-granular).
  `expires_in=0` means no expiry, matching `MemoryStore`; negative
  values raise `ValueError`. A plain set clears any previous expiry.
- `get(key, renew_for=...)` renews only keys that actually had an
  expiry (value+TTL fetched in one BATCH, then `EXPIRE`). BEAT has no
  Lua/CAS, so unlike `RedisStore` this is not atomic: a concurrent
  overwrite between the two steps could receive the renewed TTL.
- `exists()` / `expires_in()` use BEAT's `TTL` op, so they never
  transfer the value. `expires_in()` returns whole seconds rounded up,
  or `None` for a missing key or a key with no expiry, per the `Store`
  ABC (Litestar's Redis/Memory stores return `-1` for no-expiry).
- `delete_all()` is `SCAN` by namespace prefix plus batched deletes
  (512 keys per BATCH). Not atomic: keys written after the scan
  survive, and the matching key list is held in memory.

### BeatChannelsBackend

- Channel names go to BEAT verbatim by default, so raw BEAT
  publishers/subscribers interoperate. Set `channel_prefix` to isolate
  several apps sharing one BEAT server; it is stripped before events
  reach `stream_events()`. Publishing to duplicate channel names is
  deduplicated (like the Redis backend).
- Delivery is BEAT pub/sub: at-most-once to currently connected
  subscribers, per-channel ordered. Server push-queue overflow is
  reported by BEAT as a gap and logged as a warning here, not silently
  dropped. Payload limit is the server's `max_push_payload`
  (256 KiB by default).
- History: BEAT has no list/stream type, so `history=N` emulates a
  capped list in the KV store — a per-channel `INCR` counter assigns
  sequence numbers, payloads live under sequence keys, and the entry
  leaving the window is deleted in the same BATCH as the publish.
  `get_history()` returns oldest-first, `limit=0` returns `[]`, and
  `history_ttl` can expire entries. With `history=0` (default) nothing
  is stored and `get_history()` raises `NotImplementedError`, like
  Litestar's Redis pub/sub backend. Honest caveats:
  - a history publish costs two round trips instead of one, and
    concurrent publishers contend on the single counter key
    (benchmark below);
  - with concurrent publishers, history order is counter order, which
    can differ from live delivery order;
  - a crash between counter increment and publish leaves a gap that
    `get_history()` skips; a crash after storing can leave one extra
    entry until the next publish;
  - history keys count against BEAT's max key length (1024 bytes by
    default), so very long channel names cannot use history.

### Limits that apply to both

BEAT server limits (defaults): full prefixed key ≤ 1024 bytes, value
≤ 1 MiB, push payload ≤ 256 KiB. Violations raise
`beat_protocol.BeatV2Error`. One adapter instance = one connection;
for more connections, pass clients from `AsyncPoolV2`-managed code or
run several app workers — BEAT pub/sub and KV are shared server-side,
so store/channel state is consistent across instances.

## Benchmark

`bench/bench_litestar.py` measures adapter ops against both honest
baselines — raw per-op BEAT (`AsyncClientV2` on the same prefixed
keys) and competent batched raw (`BatchV2` bulk builders, 100 ops per
batch) — sequential and concurrent, ops/s + p50/p99, publish delivery
verified by a draining subscriber. Full method, caveats (shared VM,
loopback, `--no-wal`), and numbers: [bench/RESULTS.md](bench/RESULTS.md).

Headline from the recorded run: adapter overhead vs raw per-op is
small (about 0.85–1.0× across shapes/runs; anything above 1.0× is VM
noise). Batched raw is roughly 13–23× sequential throughput — Litestar's
single-op ABCs structurally cannot use that lane, so code that can
batch should call the BEAT SDK directly. History publish is the
expensive shape (~0.30× raw sequential, ~0.18× concurrent) because of
the counter round trip and per-channel counter contention; enable
history only where replay is needed.

## Tests

```bash
pip install litestar httpx   # httpx only for the Litestar TestClient tests
python -m unittest discover -s tests -v
```

The suite spawns `../../zig/zig-out/bin/beat-zig --no-wal` on a free
port (or uses `BEAT_ADDR` / `BEAT_BIN` if set) and covers: store CRUD
(binary/empty values), TTL expiry and `expires_in`, `get(renew_for=)`,
namespace isolation and parent/child `delete_all`, owned vs shared
client shutdown, concurrent ops on one connection, channels
publish/subscribe across two backend instances, multi-channel +
dedup, unsubscribe, history window/limit/TTL across instances,
shutdown ending the event stream, and a real Litestar app (store
round-trip through an HTTP handler; websocket route handler receiving
history then live messages through `ChannelsPlugin`).
