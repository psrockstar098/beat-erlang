# @beat/socket.io-adapter — community adapter report

A Socket.IO cluster adapter backed by [BEAT](https://github.com/psrockstar098/BEAT)
(a small Zig KV/pubsub server) instead of Redis. It is a drop-in
replacement for `@socket.io/redis-adapter` for the standard
multi-node features, with the same known limits as the Redis
adapter (below). This report is written for a community-adapter
listing; benchmark numbers from a quiet CI host are marked
**TO FILL FROM CI RUN** and are not claimed until that run exists.

```js
import { Server } from "socket.io";
import { createAdapter } from "@beat/socket.io-adapter";

const io = new Server(httpServer);
io.adapter(createAdapter({ addr: "127.0.0.1:5555" }));
```

## What it is

- One BEAT connection per namespace (beat-js v2 client, vendored
  in `vendor/beat-js`), no other broker-side setup: no modules,
  no keyspace notifications, no separate pub/sub clients.
- Cluster semantics come from `socket.io-adapter`'s
  `ClusterAdapterWithHeartbeat` — the same base class other
  community adapters use. This package only moves bytes:
  - broadcasts → BEAT `PUBLISH <key>#<nsp>#`
  - inter-server responses → `PUBLISH <key>-response#<nsp>#<uid>#`
    (only the requesting node receives them, unlike a shared
    response channel)
  - presence → BEAT set `<key>:presence#<nsp>`, member = node uid,
    refreshed with a TTL, so a killed node disappears on its own
  - payloads are msgpack (same family as the Redis adapter);
    BEAT frames are binary, so binary Socket.IO payloads survive
    with no base64 tax
- Publish is fire-and-forget by default, matching the Redis
  adapter. Options: `addr`/`host`/`port`, `key` (channel prefix),
  `heartbeatInterval`/`heartbeatTimeout`, `presence` /
  `presenceTtlMs`, `awaitPublish` (await the broker ack =
  backpressure at one broker RTT), `publishPacing: { maxInFlight }`
  (bound unacked publishes), `onError`, or a pre-connected client.
- Extra API: `ready()` (connected + subscribed), `presence()`
  (node uids alive, TTL-based), `stats` (published /
  publishErrors / received / decodeErrors / responses / gaps /
  gapLost — errors are counted and reported via `onError`, never
  silently dropped), plus standard `serverCount()`.

## Semantics implemented

All of `ClusterAdapterWithHeartbeat`: `broadcast`,
`broadcastWithAck`, `fetchSockets`, `serverSideEmit` (with ack),
`socketsJoin` / `socketsLeave`, `disconnectSockets`, heartbeat
`serverCount()`. Rooms, `except`, and binary payloads included.

## Correctness evidence

`test/adapter.test.mjs` runs the **same assertions against both
adapters** (this one and `@socket.io/redis-adapter` 8.3.0), 3
Socket.IO nodes, real brokers, socket.io 4.8.4:

- cross-node room broadcast exactly-once, including `except` and
  a binary payload
- `broadcastWithAck` (3/3 acks), `fetchSockets` (3)
- remote `socketsJoin` / `socketsLeave` / `disconnectSockets`
- `serverSideEmit` with ack (2 replies)
- BEAT-only: `serverCount` 3→2 and `presence()` 3→2 after a node
  closes; broker SIGKILL + restart → adapter auto-reconnects,
  broadcast resumes, the 1 publish error during the outage is
  counted in `stats`, not silent

Result: **8/8 tests pass for both adapters** (local, 2026-12-14;
rerun in CI — see table). Node-kill mid-broadcast in the bench:
survivors keep receiving, 0 duplicates, `serverCount` → 2, both
adapters.

## Benchmarks — TO FILL FROM CI RUN

Method: same app, same load, both adapters, interleaved A/B
(3 reps each, order alternated), medians reported, delivery %
is the worst rep. 3 nodes, 1000 clients, 100 B payload, 5 s
phases. Fanout phases are usually Socket.IO app-CPU-bound
(per-client encode); small-room phases are broker/adapter-bound.
Ratios are within-run only.

| phase | BEAT | Redis | ratio | BEAT p50/p99 | Redis p50/p99 | delivery % (B/R) | dups (B/R) |
|---|---|---|---|---|---|---|---|
| correctness tests | TO FILL | TO FILL | — | — | — | — | — |
| fanout 10 bcast/s, deliv/s | TO FILL | TO FILL | TO FILL | TO FILL | TO FILL | TO FILL | TO FILL |
| fanout 25 bcast/s, deliv/s | TO FILL | TO FILL | TO FILL | TO FILL | TO FILL | TO FILL | TO FILL |
| fanout 50 bcast/s, deliv/s | TO FILL | TO FILL | TO FILL | TO FILL | TO FILL | TO FILL | TO FILL |
| small room 500/s, bcast/s | TO FILL | TO FILL | TO FILL | TO FILL | TO FILL | TO FILL | TO FILL |
| small room 2,000/s, bcast/s | TO FILL | TO FILL | TO FILL | TO FILL | TO FILL | TO FILL | TO FILL |
| small room 5,000/s, bcast/s | TO FILL | TO FILL | TO FILL | TO FILL | TO FILL | TO FILL | TO FILL |
| ack latency, small room (12) | TO FILL | TO FILL | — | TO FILL | TO FILL | — | — |
| ack latency, full room (1000) | TO FILL | TO FILL | — | TO FILL | TO FILL | — | — |
| reconnect storm, 1000 clients | TO FILL | TO FILL | TO FILL | — | — | — | — |
| broker RSS / CPU | TO FILL | TO FILL | TO FILL | — | — | — | — |
| burst push 50k × 100 B → 3 subs | TO FILL | TO FILL | — | — | — | TO FILL | gaps TO FILL |
| broker publish-accept rate | TO FILL | TO FILL | TO FILL | — | — | — | — |

Runner specs, raw JSON, and the generated summary come from the
CI run (`socketio-results.json` / `socketio-summary.md`).

### Preliminary local numbers (contended VM — context, not claims)

Measured 2026-12-14 on a shared, heavily contended VM (load avg
4–11 on 4 cores); absolute values are floor values and are
**not** quoted as results. Directionally, across three runs:
app-level fanout/small-room/ack/reconnect were parity within
noise (app CPU is the wall; delivery 100%, 0 duplicates, both
adapters, every phase); broker RSS was roughly half of Redis
(BEAT 4.2–8.5 MB vs Redis 9.5–12.9 MB); broker publish-accept
rate was 1.6–2.9× Redis. The CI run above replaces all of this.

One real loss was found and fixed during this work: under a
50k-publish burst, BEAT's old slow-consumer cap disconnected
subscriber nodes and pushes were lost. The server now buffers
16 MiB per connection within a 256 MiB global push budget, and
on overflow queues a GAP marker before closing, so loss is
visible and countable (`stats.gaps` / `gapLost`, `onError`)
rather than silent. After the fix the same burst delivered
150,000/150,000 with 0 gaps locally, matching Redis; the CI
burst row above is the quiet-host check. A subscriber lagging
past the budget still disconnects (with a GAP first) and loses
pushes until auto-reconnect — Redis instead buffers in broker
memory up to its own output-buffer limits. `publishPacing` is
available if you want a tighter bound.

## Honest limits

- **Sticky sessions are still required** for the polling
  transport, same as every Socket.IO cluster adapter.
- **No connection-state-recovery offsets** — BEAT publish replies
  with a receiver count, not a stream offset. Same limit as the
  Redis adapter; use the Postgres/MongoDB adapters if you need
  recovery.
- One BEAT connection per namespace; namespaces do not share.
- Slow-consumer overflow: see burst paragraph above. Bounded
  broker memory is the trade; loss is signalled, not silent.
- BEAT is a young, single-binary server (no clustering/HA story
  claimed here); if the broker dies, cross-node broadcast stops
  until it restarts and adapters reconnect (tested). Redis has
  the mature HA ecosystem; this adapter does not change that.
- Versions tested: socket.io 4.8.4, @socket.io/redis-adapter
  8.3.0, redis client 4.7.1, Node ≥18 (CI: Node 20), Redis
  server 7.0.x for comparison.

## Reproduce

```bash
# BEAT server + Redis running (or let the CI script do it):
npm install
npm test                                   # correctness, both adapters
node bench/run.mjs --adapter beat          # full bench, one adapter
node bench/run.mjs --adapter redis
node bench/push-probe-separate.mjs         # 50k burst, 3 sub processes
node bench/broker-pub.mjs                  # broker-path, both brokers

# Whole lane (installs redis if missing, tests, interleaved A/B
# bench x3, burst, writes socketio-results.json + summary.md):
bash ci/run-ci.sh            # full, ~10 min on a GitHub runner
bash ci/run-ci.sh --smoke    # tiny pipeline check, <2 min
```

`BEAT_BIN` overrides the server binary path; `RESULTS_DIR`
chooses where results land.
