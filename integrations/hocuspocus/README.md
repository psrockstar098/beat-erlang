# beat-hocuspocus

A [Hocuspocus](https://hocuspocus.dev) extension that scales a
Hocuspocus server with one [BEAT](../../README.md) server instead
of Redis + a database. It replaces two official extensions:

| Job | Official extension | Here |
|---|---|---|
| Cross-instance document/awareness relay | `@hocuspocus/extension-redis` | BEAT pub/sub, one channel per document |
| Store lock (one instance persists at a time) | Redis + Redlock | BEAT `ADDSETEX` + TTL + owner token |
| Persistence fetch/store | `@hocuspocus/extension-database` | BEAT KV, chunked under a manifest |

Verified against `@hocuspocus/server` 4.11.0, `yjs` 13.6.x, and
BEAT protocol v2.2.1 (`beat-zig-2.2.1`). Node >= 22.

## Usage

```sh
# BEAT (from the lab repo root)
./zig/zig-out/bin/beat-zig --port 5555 --data-dir /tmp/beat-data
```

```js
import { Server } from "@hocuspocus/server";
import { Beat } from "beat-hocuspocus";

const server = new Server({
  port: 1234,
  extensions: [
    new Beat({ host: "127.0.0.1", port: 5555 }),
  ],
});
await server.listen();
```

Run as many Hocuspocus instances as you like against the same
BEAT; clients on different instances sync through it, and
document state persists in BEAT KV. `example/server.mjs` is a
runnable version (`PORT=1234 npm run example`, second instance
on another port).

Relay + lock only, with your own persistence extension:

```js
new Beat({ port: 5555, persistence: false })
```

The lock still guards the store chain: losing it throws
`SkipFurtherHooksError`, exactly like the Redis extension, so
downstream persistence hooks are skipped for that store.

### Options

| Option | Default | Meaning |
|---|---|---|
| `host` / `port` | `127.0.0.1` / `5555` | BEAT address |
| `beat` | `{}` | Extra beat-js `connectV2` options (TLS, auth token, timeouts) |
| `createClient` | — | Client factory override, called twice (pub + sub) |
| `prefix` | `"hocuspocus"` | Key/channel namespace |
| `identifier` | generated | Unique per instance; drops own relayed messages |
| `lockTimeout` | `1000` ms | Store lock TTL; `0` stores without a lock |
| `disconnectDelay` | `1000` ms | Grace period before unload while peers are subscribed |
| `awaitInitialSyncTimeout` | `1000` ms | Max wait for a peer's state on load; `0` disables |
| `persistence` | `true` | Fetch/store state in BEAT KV |
| `chunkBytes` | `512 KiB` | Persistence chunk size (max 1 MiB, the BEAT value cap) |
| `durability` | server default | BEAT durability level 0–3 for persistence writes |
| `resyncCheckMs` | `5000` | Reconnect detection / resync interval; `0` disables |
| `onError` | `console.error` | Sink for relay-path failures that cannot reject a hook |

## How it works

**Relay.** Each document gets a BEAT channel
(`<prefix>:chan:<name>`); each instance also subscribes to a
reply channel (`<prefix>#reply:<identifier>`). Local changes
publish the Yjs update itself, coalesced per event loop turn
(updates merged with `Y.mergeUpdates`, awareness collapsed to
the latest state per client). Peers apply relayed messages with
the `{ source: "redis" }` transaction origin — Hocuspocus's name
for "came from another instance", which is what makes it skip
store hooks on the receiving side and accept relayed awareness.
Awareness updates and stateless broadcasts ride the same
channel. On load, an instance publishes SyncStep1 +
QueryAwareness; peers answer on the requester's reply channel
only, because a SyncStep2 delete set applied by an instance it
was not computed for can delete content whose replacement it
never received. When a peer already has the document open, the
load waits (bounded by `awaitInitialSyncTimeout`) for that
reply, so it observes current collaborative state, not just
what storage had. Peer presence is read from the BEAT publish
receiver count — no extra round trip.

BEAT push payloads cap at 256 KiB (negotiated
`maxPushPayload`), so larger relay messages are split into
envelope chunks and reassembled by receivers (64 MiB cap, 30 s
timeout per partial message). A 300 KB single update relays
fine; the test suite covers it.

**Store lock.** BEAT protocol v2.2.1 has no `SET NX` and no CAS.
The atomic set-if-absent it does have is `ADDSETEX`: adding a
member to a set returns `1` to the first caller and `0` to
everyone else, with a TTL on the key. With a fixed member that
is the lock, serialised by the server. Two traps, both verified
against `beat-zig`:

- A duplicate `ADDSETEX` returns `0` but **still resets the key
  TTL**. Contenders therefore check `HASSET` first and only
  reach `ADDSETEX` when the lock looks free; the loser of that
  small race extends the TTL by at most the race window. A test
  proves contention does not keep a lock alive.
- There is **no compare-and-delete**. Release/renew check an
  owner token in a sibling key first, which narrows but does
  not close the expiry race: if the TTL lapses between the
  owner check and the delete and a peer acquires in between,
  the late release deletes the peer's lock. The store path
  auto-renews at TTL/3, so the locked section should finish
  well inside the TTL — the same caveat as a single-node Redis
  lock without fencing tokens. If BEAT ever grows `SET NX` or
  CAS, this gets strictly stronger; the seam is
  `tryAcquireLock`/`releaseLock`/`renewLock`.

**Persistence.** State is `Y.encodeStateAsUpdate(document)`,
split into `chunkBytes` chunks under generation-suffixed keys
(`<prefix>:doc:<name>:<gen>:<i>`) with a JSON manifest at
`<prefix>:doc:<name>` holding generation, byte length, chunk
count, and SHA-256. A store writes a fresh generation, swaps
the manifest last, then deletes the old generation
best-effort — readers always get one complete generation.
Fetch verifies length and hash and **throws** on missing or
corrupt chunks instead of loading an empty document that the
next store would persist over the real one. Documents larger
than BEAT's 1 MiB value cap work via chunking.

**Reconnect.** BEAT pub/sub keeps no backlog and the JS SDK has
no reconnect event (auto-reconnect redials lazily). A periodic
ping (default 5 s) drives reconnection and detects the
down→up transition, a changed server epoch, and GAP pushes
(slow-consumer overflow); each schedules a resync — SyncStep1 +
QueryAwareness for every loaded document.

## Honest limits

- **One BEAT server is the scaling point.** This replaces Redis,
  it does not remove the central broker. BEAT's own clustering
  (gossip replication) is BEAT's story, not this adapter's;
  lock correctness assumes all instances talk to one BEAT
  server (or a BEAT cluster that serialises `ADDSETEX` — not
  verified here).
- **Lock is not fenced.** See the release race above. A store
  that stalls past `lockTimeout` despite auto-renew (process
  pause, BEAT outage) can race another instance's store. Yjs
  state overwrites are last-writer-wins at the manifest, so the
  failure mode is a stale state winning, not corruption —
  chunk generations are never mixed.
- **Relay is at-most-once per publish.** A BEAT outage or a
  dropped subscription loses relay messages published during
  it; convergence relies on the resync exchange and on Yjs
  idempotence, not on replay. Awareness is ephemeral by design.
- **Publish-path overhead is real.** The adapter frames every
  update (identifier + Hocuspocus sync header, +23 B on a 256 B
  update) and copies payloads; under a concurrent burst it is
  slower than raw BEAT publish. Numbers, both baselines, and
  losses: [BENCH.md](BENCH.md). In production the onChange path
  coalesces a turn's edits into one publish, which the bench's
  per-op publish path deliberately does not.
- **No auth of its own.** Anyone who can publish to the BEAT
  channels can inject document updates. Put BEAT on a private
  network and/or use BEAT auth + TLS via the `beat` option;
  Hocuspocus client auth stays your `onAuthenticate` hook.
- **Tested versions only.** `@hocuspocus/server` 4.11.0's hook
  surface, including its `{ source: "redis" }` origin semantics.
  Older Hocuspocus majors (2.x/3.x) have a different extension
  surface and are not supported.
- Long document names are hashed into keys/channels past
  BEAT's 1024-byte key cap; readable names stay readable in
  BEAT (`hocuspocus:doc:<name>`, `hocuspocus:chan:<name>`,
  `hocuspocus:lock:<name>`).

## Tests and benchmark

```sh
npm install   # links beat-js from ../../sdk/js
npm test      # spawns zig/zig-out/bin/beat-zig --no-wal
npm run bench # publish path vs raw per-op and raw batched
```

Tests run two real Hocuspocus instances (plus a websocket
end-to-end with `@hocuspocus/provider` clients on different
servers) against a real `beat-zig`: update/awareness relay both
ways, no relay loops, initial sync without persistence,
>256 KiB chunked update, lock contention (exactly one winner),
TTL expiry under contention, store skipping under a held lock,
and persistence roundtrips including chunked state.
