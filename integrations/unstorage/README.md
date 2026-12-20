# beat-unstorage

An [unstorage](https://unstorage.unjs.io) driver that stores items
in one [BEAT](../../README.md) server instead of Redis — the
storage layer under Nitro/Nuxt, backed by BEAT KV + TTL + pub/sub.

Verified against `unstorage` 1.17.6 and `2.0.0-beta.0` (the test
suite runs both cores) and BEAT protocol v2.2.1
(`beat-zig-2.2.1`). Node >= 22.

| Driver method | BEAT |
|---|---|
| `hasItem` | `TTL` (-2 missing / -1 no expiry / ms left) — no value transfer |
| `getItem` / `getItemRaw` | `GET` (UTF-8 string / `Buffer`) |
| `getItems` | `MGET`, chunked, split-and-retry past the frame cap |
| `setItem` / `setItemRaw` | `SET`, or `SETEX` when a TTL applies |
| `setItems` | `MSET`, or one `BATCH` envelope when TTLs/watch events ride along |
| `removeItem` | `DEL` |
| `getKeys` | `SCAN` by literal prefix, cursor-paged |
| `clear` | `SCAN` + `DEL` in `BATCH` envelopes, meta keys included |
| `getMeta` | native `ttl` (seconds remaining); core merges `setMeta` data on top |
| `watch` | pub/sub on `<base>:$watch` — cross-instance, unlike the redis driver |

## Usage

```sh
# BEAT (from the lab repo root)
./zig/zig-out/bin/beat-zig --port 5555 --data-dir /tmp/beat-data
```

```js
import { createStorage } from "unstorage";
import beatDriver from "beat-unstorage";

const storage = createStorage({
  driver: beatDriver({ host: "127.0.0.1", port: 5555 }),
});

await storage.setItem("user:1", { name: "Dominic" });
await storage.setItem("session:abc", "token", { ttl: 60 }); // seconds
const user = await storage.getItem("user:1");
const unwatch = await storage.watch((event, key) => {
  // "update" | "remove", including writes from other instances
  // sharing the same base on the same BEAT server.
});
```

In Nitro, mount it like any driver:

```ts
// nitro.config.ts — driver resolved by your bundler from this package
storage: {
  cache: { driver: "beat-unstorage", port: 5555 },
}
```

(That config form needs Nitro to resolve the driver name to this
package; the direct `createStorage` form above is what the tests
exercise. `example/usage.mjs` is runnable: `npm run example` with
BEAT on 5555.)

### Options

| Option | Default | Meaning |
|---|---|---|
| `host` / `port` | `127.0.0.1` / `5555` | BEAT address (`addr: "host:port"` also works) |
| `base` | `"unstorage"` | Key namespace (`<base>:<key>`); `""` opts out |
| `ttl` | — | Default TTL in seconds for writes without their own |
| `durability` | server default | BEAT durability 0–3 for writes |
| `watch` | `true` | Cross-instance watch; `false` = local-only core events, no publishes |
| `scanCount` | `1000` | Keys per SCAN page in `getKeys`/`clear` |
| `preConnect` | `false` | Dial immediately instead of on first operation |
| `beat` | `{}` | Extra beat-js `connectV2` options (TLS, auth token, timeouts) |
| `client` | — | Existing beat-js client; `dispose()` does not close it |
| `createClient` | — | Client factory override, called once lazily |
| `onWatchGap` / `onError` | — | Watch GAP / watch-callback error sinks |

## How it works

**Keys and values.** Items live at `<base>:<key>`; the default base
means `clear()` is scoped and can never wipe a shared BEAT server
(the redis driver defaults to no namespace — pass `base: ""` for
that behaviour, and own the consequences). Values are exactly what
unstorage core hands the driver: strings, destr-parsed on read.
`setItemRaw` accepts `Buffer`/`Uint8Array`/`ArrayBuffer`/string/
number (anything else is JSON-stringified, mirroring unstorage
2.0's redis driver) and stores the bytes as-is; `getItemRaw`
returns a `Buffer`. Reading a binary raw value back through
`getItem` decodes UTF-8 lossily — same caveat as redis.

**TTL.** Per-call `ttl` (seconds, fractional allowed — BEAT TTLs
are milliseconds) beats the driver default; `ttl: 0` means no
expiry and falls back to the default, the same falsy chain as the
redis/upstash drivers. A plain overwrite clears a previous expiry
(verified against `beat-zig`; Redis `SET` semantics). BEAT caps
TTL at 2,147,483,647 ms (~24.8 days): a larger `ttl` throws a
`RangeError` instead of silently clamping or dropping expiry.
`getMeta` reports remaining `ttl` in seconds; BEAT stores no
mtime, so native meta is ttl only and core merges your `setMeta`
object (the `<key>$` item) on top. Meta keys never appear in
`getKeys`, and `clear` removes them with their items.

**Watch.** Every mutation through any driver instance sharing the
base publishes `{e, k}` on `<base>:$watch`; `watch()` subscribes
once per instance and fans out. Because the driver exposes
`watch`, unstorage core does not synthesize local events — your
own writes arrive through the subscription round trip, same as a
peer's. Meta writes (`setMeta`) do not emit item events. The
publish is issued in the same tick as the write so the SDK
coalesces both on the wire, and `setItem` rejects if the publish
fails after the write landed (stored but unannounced is reported,
not hidden). The cost is real: ~25 µs per sequential set on
loopback, measured in [BENCH.md](BENCH.md). `watch: false` omits
the method entirely — core then synthesizes local-only events and
mutations publish nothing, at raw-client set speed.

**Batches.** `getItems` is `MGET` in 512-key chunks; a chunk whose
reply would exceed the negotiated frame cap (many large values)
is split and retried instead of failing the call — the suite
covers 18 × 1 MiB values. `setItems` is `MSET` when nothing else
rides along, else one `BATCH` envelope per 512 items (writes,
then their watch events, so a watcher that re-reads sees new
values). `BATCH` is one WAL barrier, **not a transaction**: a
mid-batch failure can leave a prefix applied, and the first
sub-op error is what rejects.

**Connection.** Lazy single-flight dial; a failed dial is not
cached, the next operation retries. `autoReconnect` is on by
default (override via `beat`), so watch resubscribes after a drop;
the SDK never replays writes. `getInstance()` resolves to the
connected beat-js `ClientV2`. `dispose()` closes the owned client
(not one passed via `client`) and the driver redials on next use.

**defineDriver.** There is no `defineDriver` wrapper: in
unstorage 1.x it is the identity function, and `2.0.0-beta.0`
removed the export (its builtin drivers export plain factories).
A plain factory is the one shape that loads under both cores; the
returned `Driver` object is identical either way, and the suite
runs it under both.

## Honest limits

- **One BEAT server is the scaling point.** This replaces Redis,
  it does not remove the central store. Locking/clustering
  semantics are BEAT's story, not this driver's; nothing here is
  verified against a BEAT cluster.
- **Watch is at-most-once.** BEAT pub/sub keeps no backlog: events
  published while an instance is disconnected (or dropped as a
  slow consumer, surfaced via `onWatchGap`) are lost, and TTL
  expiry emits no `remove` event. Treat events as hints and
  re-read; do not build correctness on never missing one. An
  event can also fire for a write that then fails server-side
  (publish is queued behind the write on the wire) — again,
  re-read is truth.
- **Value cap 1 MiB, key cap 1024 bytes** (including the base
  prefix). Oversize writes reject with the BEAT error; nothing is
  chunked or truncated silently. Nitro cache entries above 1 MiB
  need a different driver or a smaller payload.
- **TTL cap ~24.8 days** per write (see above). Longer retention
  means refreshing the key or omitting TTL.
- **`storage.clear("sub")` on a root-mounted driver is a no-op in
  unstorage core** (1.17.6 and 2.0.0-beta.0 alike): core only
  dispatches `clear(base)` to mounts at/under `base`. Use
  `storage.clear()` for the namespace, mount the driver and clear
  the mountpoint, or call `driver.clear("sub")` directly — all
  three are tested. `getKeys("sub")` works normally.
- **No `maxDepth` flag**: core filters depth itself, which is
  correct under mounts; `getKeys` still scans the full subtree.
  `SCAN` collects at most 100,000 keys per prefix server-side —
  narrow the base past that.
- **Performance**: sequential get is parity with raw beat-js;
  sequential set pays the watch publish; concurrent bursts and
  bulk calls trail raw per-op/batched clients, mostly unstorage
  core per-op cost every driver pays. Full numbers, both
  baselines, losses kept in: [BENCH.md](BENCH.md).
- **No auth of its own.** Anyone who can write the BEAT namespace
  or publish to the watch channel can forge items/events. Put
  BEAT on a private network and/or use BEAT auth + TLS via the
  `beat` option.
- `hasItem` is a `TTL` probe: a key that exists only in BEAT's
  hash/set/counter namespaces (written by a non-unstorage client
  under the same name) reports `true` while `getItem` returns the
  counter decimal or `null`. Don't share key names across models.

## Tests and benchmark

```sh
npm install   # links beat-js from ../../sdk/js
npm test      # spawns zig/zig-out/bin/beat-zig --no-wal
npm run bench # adapter vs raw per-op and raw batched
```

20 tests against a real `beat-zig` through the real unstorage
core (unstorage does not publish its driver test utils, so the
suite covers the contract itself): CRUD and value types,
namespacing, `getKeys` base/depth/pagination, `getItems`/
`setItems` with per-item TTL, TTL expiry/default/overwrite-clears/
bounds, meta merge, scoped `clear`, binary raw roundtrip,
cross-instance watch (update/remove/own-writes/unwatch/meta
silence/clear removes), `watch: false` local synthesis, mount +
`prefixStorage`, snapshot/restore, 256-op concurrent burst,
oversize value/key rejection, frame-cap `MGET` splitting,
dispose/redial, external-client ownership, and the same driver
under unstorage `2.0.0-beta.0`.
