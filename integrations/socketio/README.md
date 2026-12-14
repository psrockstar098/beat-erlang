# @beat/socket.io-adapter

Socket.IO cluster adapter backed by [BEAT](https://github.com/psrockstar098/BEAT)
instead of Redis. Drop-in replacement for `@socket.io/redis-adapter`:
rooms, broadcasts, acks and socket management work across nodes,
with BEAT pub/sub as the transport and a BEAT TTL set for presence.

## Usage

```js
import { Server } from "socket.io";
import { createAdapter } from "@beat/socket.io-adapter";

const io = new Server(httpServer);
io.adapter(createAdapter({ addr: "127.0.0.1:5555" }));
```

Options: `addr`/`host`/`port`, `key` (channel prefix, default
`"socket.io"`), `heartbeatInterval`/`heartbeatTimeout`,
`presence` (default on), `presenceTtlMs`, `awaitPublish`,
`publishPacing: { maxInFlight: N }` (bound unacked publishes
so a burst cannot overflow subscriber push queues; off by
default), `onError`, or pass a pre-connected beat-js v2
`client`.

Extra API on the adapter instance: `ready()` (connected +
subscribed), `presence()` (node uids alive in BEAT, TTL-based),
`stats` (published / publishErrors / received / decodeErrors /
responses / gaps / gapLost — gaps count broker slow-consumer
overflows where broadcasts were lost for this node, reported
via `onError`, never silent), plus the standard
`serverCount()`.

## How it works

Cluster semantics come from `socket.io-adapter`'s
`ClusterAdapterWithHeartbeat` (broadcast, broadcastWithAck,
fetchSockets, serverSideEmit, socketsJoin/Leave,
disconnectSockets, heartbeat serverCount). This package only moves
bytes over one beat-js v2 connection per namespace:

- broadcasts → `PUBLISH <key>#<nsp>#`
- inter-server responses → `PUBLISH <key>-response#<nsp>#<uid>#`
  (only the requesting node receives them)
- presence → set `<key>:presence#<nsp>`, member = node uid,
  refreshed with TTL (`addSetEx`), so a killed node disappears
  on its own
- payloads are msgpack; BEAT v2 frames are binary, so binary
  Socket.IO payloads survive with no base64 tax

Publish is fire-and-forget by default, matching the Redis adapter.
`awaitPublish: true` awaits the BEAT ack instead (backpressure,
at one broker RTT before local delivery).

## Limits

- No connection-state-recovery offsets (same as the Redis adapter).
- Sticky sessions still required for polling transport.
- One BEAT connection per namespace.
- A subscriber lagging past the BEAT server's push budget
  (16 MiB/connection, 256 MiB global) is disconnected as a slow
  consumer, with a GAP marker queued before close so the loss is
  visible in `stats.gaps`/`gapLost` and via `onError`, never
  silent; the adapter reconnects and resubscribes automatically,
  but pushes in the gap are lost. A 50k-publish burst delivered
  150,000/150,000 locally after this fix. See
  REPORT-2026-12-14.md and ci/PR-REPORT.md.

## Develop

```
npm install
npm test                                  # correctness, BEAT vs Redis
node bench/run.mjs --adapter beat         # full bench
node bench/run.mjs --adapter redis
node bench/run.mjs --adapter beat --scale 10000
node bench/broker-pub.mjs                 # broker-path isolation
```

Requires a running BEAT server (`beat-zig --port 5555`) for the
adapter and Redis for the comparison tests/bench. `BEAT_BIN`
overrides the server binary path used by tests/bench.
