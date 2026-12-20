# beat-keyv

A [Keyv](https://keyv.org) v6 storage adapter on
[BEAT](../../README.md) instead of Redis — the `@keyv/redis`
seam, backed by one BEAT server. NestJS cache, cacheable, and
anything else sitting on Keyv inherits it unchanged.

Verified against `keyv` 6.2.0, `@keyv/test-suite` 6.2.0, and
BEAT protocol v2.2.1 (`beat-zig-2.2.1`). Node >= 22.19.

## Usage

```sh
# BEAT in single mode — the light cache-sidecar shape (from
# the lab repo root). --no-wal = ephemeral cache, state dies
# with the process, like Redis with persistence off.
./zig/zig-out/bin/beat-zig --port 5555 --workers 1 --no-wal \
  --data-dir /tmp/beat-data
```

BEAT has modes; Keyv wants the light one. **Single**
(`--workers 1`, one epoll reactor) is the documented,
measured default and the right size for a cache sidecar next
to one app. **Multi** (`--workers auto` or `N`, SO_REUSEPORT
reactors over a key-sharded store) is for many app instances
hammering one BEAT at high throughput — the adapter works
unchanged, it is a server flag, not a client setting. Other
modes exist for other jobs and are not needed here: `--uring`
(io_uring reactors), `--threaded`, `--vm` (WASM actors),
gossip `--peers`, mTLS, `--lsm`. Durability is orthogonal:
drop `--no-wal` and the same single-mode server persists to
its WAL/snapshots if the cache must survive restarts. Tests
and bench below run single + `--no-wal`.

```js
import { createKeyv } from "beat-keyv";

const keyv = createKeyv({ port: 5555 }, { namespace: "cache" });
keyv.on("error", (err) => console.error(err));

await keyv.set("user:1", { name: "ada" }, 60_000); // native BEAT TTL
await keyv.get("user:1"); // { name: "ada" }
await keyv.setMany([{ key: "a", value: 1 }, { key: "b", value: 2 }]);
await keyv.getMany(["a", "b", "missing"]); // [1, 2, undefined]
await keyv.clear(); // only the cache:: namespace
```

Or wire the adapter into Keyv yourself — same thing:

```js
import { Keyv } from "keyv";
import KeyvBeat from "beat-keyv";

const keyv = new Keyv({
  store: new KeyvBeat("beat://127.0.0.1:5555"),
  namespace: "sessions",
});
```

`example/example.mjs` is a runnable version
(`npm run example` with BEAT on 5555).

### Options

First argument: `"beat://host:port"` / `"host:port"`, beat-js
`connectV2` options (`{host, port, addr, tls, authToken,
timeoutMs, ...}`), or an already-connected beat-js client.
Default `127.0.0.1:5555`.

| Option | Default | Meaning |
|---|---|---|
| `namespace` | — | Key prefix namespace; Keyv core overwrites it with its own when set |
| `namespaceSeparator` | `"::"` | Between namespace and key (`cache::user:1`) |
| `clearBatchSize` | `1000` | SCAN page size for `clear()` / `iterator()` (max 10000) |
| `batchSize` | `1000` | Max keys per MGET/MSET/BATCH chunk in the `*Many` methods |
| `noNamespaceAffectsAll` | `false` | Namespace-less `clear()`/`iterator()` touch every key, not only un-prefixed ones |
| `throwOnErrors` | `true` | `false` = emit `"error"` and return `undefined`/`false`, `@keyv/redis`-style |
| `durability` | server default | BEAT durability level 0–3 for writes |
| `createClient` | — | Client factory override returning a connected beat-js client |

## How it works

The adapter implements the Keyv v6 storage contract directly
(`capabilities.expires = true`, so Keyv core uses it without the
legacy bridge): `set`/`setMany` take an absolute `expires`
timestamp and expiry is enforced by the server.

| Keyv operation | BEAT |
|---|---|
| `get` / `set` | `GET` / `SET` |
| `set` with `expires` | `SETEX`, ttl = expires − now |
| `getMany` | `MGET` gather, chunked by `batchSize` |
| `setMany` (no expiry) | `MSET`, chunked by count and bytes |
| `setMany` (any expiry) | one `BATCH` envelope of `SET`/`SETEX` |
| `has` / `hasMany` | `TTL` (`!== -2`) — existence without transferring the value |
| `deleteMany` | one `BATCH` of `DEL`, per-key results |
| `clear` / `iterator` | `SCAN` by literal namespace prefix, offset-paged |

Namespace handling mirrors `@keyv/redis`: the adapter prefixes
keys itself, and with no namespace `clear()`/`iterator()` only
touch keys without the separator unless
`noNamespaceAffectsAll` is set — a shared BEAT server's other
tenants are never wiped by a namespace-less clear. `clear()`
collects every matching key before deleting, because BEAT's
SCAN cursor is an offset into a snapshot and deleting while
paging would shift it and skip keys.

An already-elapsed `expires` deletes the key and resolves
`true`, like Redis `PXAT` in the past. `disconnect()` closes
the BEAT client; the next operation reconnects (auto-reconnect
is on by default, as in the Hocuspocus adapter).

Errors throw by default. Through a Keyv instance that is still
non-fatal — Keyv core catches store errors, emits `"error"`,
and returns `undefined`/`false` — so attach an `error` listener
either way. Direct adapter users who want the Redis-style
fallback set `throwOnErrors: false`.

## Honest limits

- **TTL cap ~24.8 days.** BEAT `ttl_ms` maxes at 2^31−1
  (spec §23). A deadline further out is stored with **no native
  expiry** rather than expiring 24.8 days early; Keyv core's
  envelope check (`checkExpired`, on by default) still hides
  the value after the real deadline, but the bytes stay in BEAT
  until deleted or cleared, and direct adapter reads past the
  deadline would still see them. Refresh long-lived entries or
  omit expiry for longer retention.
- **Value cap 1 MiB, key cap 1024 bytes** (namespace prefix
  included), vs Redis's 512 MB / 512 MB. Oversize writes reject
  (`TOO_LARGE`); through Keyv they resolve `false` with an
  `error` event. There is no chunking — cache values that big
  belong in object storage, and Keyv compression adapters work
  on top unchanged.
- **`clear()`/`iterator()` are SCAN-bound.** BEAT SCAN collects
  at most 100,000 keys per prefix and errors `TOO_LARGE` past
  that, so a namespace with more than 100k keys cannot be
  cleared or iterated through this adapter (single-key ops are
  unaffected). The offset cursor is a snapshot position:
  concurrent inserts/deletes during iteration can skip or
  repeat keys. `clear()` holds the matching key list in memory.
  This is the same "not recommended in production" class as
  Redis `SCAN`-based clear, with a hard ceiling Redis lacks.
- **One BEAT server is the scaling point.** This replaces
  Redis, it does not remove the central broker. Single mode
  uses one core by design; multi mode (`--workers auto`) is
  the scale-up lever on the same box, and BEAT clustering
  beyond that is BEAT's story, not verified here. Bench
  numbers are single-mode — do not read them as BEAT's
  multi-core ceiling.
- **Batch is not a transaction.** `setMany`/`deleteMany` ride
  one BATCH envelope (one WAL barrier), but sub-ops apply
  independently; a mid-batch failure can leave earlier entries
  written. Same class as Redis `MULTI` without `WATCH`, minus
  the atomicity.
- **`getMany` replies must fit one frame** (16 MiB). 1000 keys
  × 1 MiB values will not; lower `batchSize` for large values.
- **Values are strings at the storage boundary** (Keyv core
  serializes). Direct adapter use with non-UTF8 Buffers stores
  the bytes but reads them back as UTF-8 text.
- **No auth of its own.** Anyone who can write to the BEAT
  server can read/write the cache namespace. Private network
  and/or BEAT auth + TLS via the connect options.
- **Tested versions only.** Keyv 6.2's storage contract;
  Keyv v5 adapters used a relative-`ttl` contract this does
  not implement.

## Tests and benchmark

```sh
npm install   # links beat-js from ../../sdk/js
npm test      # vitest; spawns zig/zig-out/bin/beat-zig --no-wal
npm run bench # adapter vs raw per-op and raw batched
```

`BEAT_BIN=/path/to/beat-zig` overrides the server binary for
both. Tests run the official `@keyv/test-suite` compliance
suites (`keyvTestSuite`, `keyvIteratorTests`,
`storageTestSuite`) against the real server, plus
adapter-specific checks: native TTL visible in raw BEAT, the
past-cap deadline behaviour, namespace scope, SCAN paging past
`clearBatchSize`, value/key caps, disconnect/reconnect, and
both error modes. Numbers: [BENCH.md](BENCH.md).
