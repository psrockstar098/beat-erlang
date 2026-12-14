# BEAT JS/TS SDK

Zero-dependency client for Node ≥ 18 and Bun, in lockstep with
[`sdk/python`](../python) (design: [`docs/sdk.md`](../../docs/sdk.md)).
One connection per `Client`; concurrent calls on a client queue FIFO
and writes coalesce per tick into one socket write (auto-pipeline).
Use `Pool` to bound connections. No hidden retries: a failed write
may or may not have applied; reconnect is explicit and retries
dialing only, never an operation.

```js
import { connect, Pool, Batch } from "beat-js";

const c = await connect({ addr: "127.0.0.1:5555", timeoutMs: 5000 });
await c.set("greeting", "hello");
const v = await c.get("greeting");        // "hello" | null
const total = await c.incr("visits");     // number
const results = await c.pipelineBatch(
  new Batch().set("a", "1").get("a").incr("visits"));
// [{ok:true,value:"OK"}, {ok:true,value:"1"}, {ok:true,value:2}]
await c.close();

const pool = await Pool.create({ addr: "127.0.0.1:5555", size: 16 });
await pool.do((client) => client.set("k", "v"));
await pool.close();
```

## API at a glance

Same patterns and `kind` strings as the Python SDK
([`sdk/python`](../python)); design: [`docs/sdk.md`](../../docs/sdk.md).

| Pattern | JS |
|---|---|
| Connect | `connect({addr \| host, port, timeoutMs, tls, signal, localAddress})` |
| Ops | `ping/get/set/del/incr/addSet/hasSet` (Promise; `get` → `string\|null`) |
| Pool | `Pool.create({size, prewarm, pingOnAcquire})`, `pool.do(fn)`, `acquire/release`, `tryAcquire` → `pool_exhausted` |
| Reconnect | `connectWithBackoff(opts, defaultBackoff())`, `client.reconnect(backoff)` — dial-only, never replays writes |
| Deadlines | `timeoutMs` (connect + per-op) and per-op `{signal, timeoutMs}`; pre-aborted sends nothing, mid-op abort/timeout kills the connection (stream desync) |
| Pipeline | `client.pipeline([setCmd(...), getCmd(...)])`, reusable `Batch` + `pipelineBatch`; invalid token anywhere ⇒ nothing sent; per-command `{ok, value\|error}` |
| mTLS | `connect({tls: {ca, cert, key, servername}})` for a server started with `--tls-cert/--tls-key/--tls-ca` |
| Errors | `BeatError.kind`: `invalid_token`, `server` (`ServerError.serverMessage`), `io`, `timeout`, `closed`, `protocol`, `pool_exhausted`, `overloaded`, `tls`, `canceled`; classify with `kind(err)`, redial decision with `dialRetryable(err)` |
| Bounds | `maxPending` in-flight slots (default 16384, pipeline sub-commands count each; excess rejects `overloaded`, nothing sent; `0` = unlimited), `maxQueue` iterator messages (default 1024), pool `maxWaiters` (default 1024); `client.pendingCount` reads current slots |

Tokens (key/member/channel): printable ASCII `0x21..0x7e`, 1–256
bytes; values (`SET` value, `PUBLISH` message) 1–4096 bytes.
Validated client-side before sending.
Counters are JS numbers (exact to 2^53).

The v1 client speaks the line protocol only: `protocol: 2` (the
interim HELLO 2 verb-frame protocol) is superseded, not served by
the server, and rejects immediately — binary values live in
`beat-js/v2` below. A throwing pub/sub handler never kills the
subscription; it is routed to `onError` in the subscribe options.

**Ownership.** Command and `Batch`/`BatchV2` objects are
caller-owned and may be mutated between calls — fields, nested
arrays, opts, even `Buffer` contents. Cached payloads/plans are
snapshot-compared on every call, so a mutation is always honored
and a stale payload is never replayed. Returned `Buffer`s are
caller-owned copies, never views into a receive chunk.

**Backpressure.** In-flight work is bounded, never queued without
limit: `maxPending` slots per client (default 16384; a pipeline,
batch, or auto-batch counts one slot per sub-op, and the `PoolV2`
burst queue shares the cap). Excess calls reject immediately —
v1 kind `overloaded`; v2 kind `overloaded`, code `OVERLOADED`,
`executionState: "NOT_EXECUTED"`, `retryable: true` — and send
nothing, so retrying after in-flight work settles is safe even
for writes. `maxPending: 0` opts out explicitly. Subscription
iterator queues are bounded by `maxQueue` (default 1024): a
consumer slower than the publisher gets its buffered messages,
then an `overloaded` rejection, and the subscription closes —
a visible gap instead of unbounded memory. Pool acquire waiters
(v1 `maxWaiters`, default 1024) reject `pool_exhausted` past
the cap.

## Extensible commands

`client.command(name, ...args)` sends any protocol verb and parses
`+`/`$`/`:`/`*n` replies generically, so new server commands work
without an SDK update. Typed helpers for the newer commands:
`delSet`, `expire(key, seconds)`, `publish(channel, message)` →
receiver count, `card(key)`, `members(key)` → `string[]` (accepts
`*n` array or joined `$` reply), `incrBy(key, delta)`, `decr(key)`. If a server
build lacks a command it replies `-ERR`, surfaced as `ServerError` —
never faked locally.

Pub/sub uses a dedicated connection (pushes would desync a
request/response client):

```js
import { subscribe } from "beat-js";
const sub = await subscribe({ addr }, "chan", (msg, channel) => console.log(channel, msg));
await c.publish("chan", "hello");
for await (const { channel, message } of sub) { /* ... */ break; }
await sub.close();
```

## Performance shape

Prepared-line cache (repeated commands skip validation/building;
hot GET/SET/INCR lines are shared across clients, so
many-connection clients repeating one op retain one line string),
write coalescing for concurrent calls, circular-FIFO pending
queue, replies parsed in place by
range (no line slice, manual integer parse, interned `+OK`/`+PONG`),
hoisted reply mappers, `setNoDelay`. Two fast paths on an idle
connection: a sequential op is one write with no queue/outbox/entry
allocation, and a pipeline is one bulk collector that parses
replies straight into the results array (no per-command
entry/closure/promise). Pipelines queued behind in-flight ops or
with an abort `signal` are still one pending entry filling
results in place. Repeated pipeline shapes reuse the prebuilt
payload only after a flat snapshot compare against the current
commands (plain loop, no closures — snapshot, never identity or
version, so in-place `Batch` mutation can't resend stale lines).
One shared deadline timer per
client covers every in-flight op (single, bulk, pending entries):
no `setTimeout`/`clearTimeout` pair per operation, so sequential
ops with `timeoutMs` armed pay no timer syscalls in the common
case. `connect({localAddress})` binds the source IP (its own
ephemeral-port pool per IP) for many-connection clients.

Benchmark vs a competent hand-written raw `net` client (prebuilt
lines, FIFO queue) — ops/s, CPU, memory, errors per shape,
including a sequential shape with a per-op deadline armed:
`node bench/bench.mjs` with `BEAT_ADDR` set for a real server, or
`--mock` for client-overhead numbers against the test mock (not a
server ceiling). Results: `bench/RESULTS-real.md`.

Connection ramp, two modes in `bench/ramp.mjs`. SDK vs raw
(10k/20k/30k/50k, ops/latency/CPU/memory/errors per level, all
levels attempted): `BEAT_ADDR=127.0.0.1:5555 node bench/ramp.mjs`.
SDK-only ladder (all sockets held open at once, sequential
SET/GET/INCR per connection, per-level ops/latency/client+server
RSS/CPU/FDs; stops at the first level connecting <90% of target
unless `--force-all`):

```sh
node bench/ramp.mjs --sdk-only --addr 127.0.0.1:5555 \
  --levels 100,500,1000,2000,3000,5000,10000,20000,30000,50000 \
  --server-pid <beat-zig pid> --out /tmp/ramp.json
```

Connections shard across worker processes (≤2500 each vs-raw,
≤2000 sdk-only, under a 4096 fd limit) with source addresses
rotating over `127.0.0.1..8`. The server needs matching headroom —
a raised `ulimit -n`, or several instances on loopback aliases
passed as `BEAT_ADDRS=127.0.0.1:5555,127.0.0.2:5555,...`. A level
counts as held only with every connection up and zero errors;
otherwise the ramp reports the cap and the errors that stopped it.
Past ~3k on the dev VM the cap is the host (server `RLIMIT_NOFILE`
hard-capped at 4096, ephemeral ports), not the SDK; the true 50k
single-server run belongs in CI, where the limits can be raised.
CI step (paste into a `workflow_dispatch` job on `ubuntu-24.04`,
after checkout + Node 24 + Zig 0.17.1 install; kept here, not in
`.github/workflows/`, because the pushing token lacks the
`workflow` scope):

```yaml
- name: Build Zig server
  working-directory: zig
  run: zig build -Dcpu=baseline -j2
- name: Raise connection limits
  run: |
    sudo sysctl -w net.ipv4.ip_local_port_range="1024 65535"
    sudo sysctl -w net.ipv4.tcp_tw_reuse=1
    sudo sysctl -w net.core.somaxconn=65535
    sudo sysctl -w fs.file-max=2097152
- name: SDK tests + bench + ramp vs real server
  run: |
    ulimit -n 1048576 || ulimit -n 65536 || true
    echo "RLIMIT_NOFILE soft=$(ulimit -n) hard=$(ulimit -Hn)"
    mkdir -p /tmp/beat-data
    ./zig/zig-out/bin/beat-zig --port 18102 --data-dir /tmp/beat-data \
      --no-wal --snapshot-secs 0 > /tmp/beat-server.log 2>&1 &
    SERVER_PID=$!
    for i in $(seq 1 50); do
      if (exec 3<>/dev/tcp/127.0.0.1/18102) 2>/dev/null; then break; fi
      sleep 0.2
    done
    cd sdk/js
    BEAT_ADDR=127.0.0.1:18102 node --test test/sdk.test.mjs
    BEAT_ADDR=127.0.0.1:18102 node bench/bench.mjs | tee /tmp/bench.txt
    node bench/ramp.mjs --sdk-only --addr 127.0.0.1:18102 \
      --levels 100,500,1000,2000,3000,5000,10000,20000,30000,50000 \
      --shard-size 5000 --server-pid "$SERVER_PID" \
      --out /tmp/ramp.json | tee /tmp/ramp.txt
    kill "$SERVER_PID" || true
```

## Test

```sh
npm test                                            # v1 + v2 + audit suites (mocks)
node --test test/sdk.test.mjs                       # v1 mock protocol server
BEAT_ADDR=127.0.0.1:5555 node --test test/sdk.test.mjs   # real server
BEAT_TLS_ADDR=... BEAT_TLS_CA=... BEAT_TLS_CERT=... BEAT_TLS_KEY=... \
  node --test test/sdk.test.mjs                     # + mTLS
bun test test/sdk.test.mjs                          # Bun
npx -p typescript tsc --noEmit --strict --target es2022 \
  --module nodenext --moduleResolution nodenext test/types.ts  # TS types
```

New-command and pub/sub tests skip themselves against a real server
that replies `-ERR` for them.

## Protocol v2.2.1 (`beat-js/v2`)

Binary framing per the v2.2.1 spec (8-byte header, HELLO negotiation with
directional limits, BATCH envelope, QUIET, PUSH with per-channel seq/epoch,
extension TLVs for durability L0–L3 / deadline / idempotency, structured
errors). Zero dependencies, Node ≥ 18 and Bun, TS types in `src/v2.d.ts`.
The v1 client above is unchanged; `connectAuto` falls back to it only with
`allowV1Fallback: true` (never silently with an auth token).

```js
import { ClientV2, connectV2, connectAuto, PoolV2, BatchV2 } from "beat-js/v2";

const c = await connectV2({ addr: "127.0.0.1:5555", decode: "utf8" });
await c.set("greeting", "hello");            // binary-safe, up to 1MiB
const v = await c.get("greeting");           // "hello" | null (Buffer by default)
await c.set("k", "v", { durability: 3 });    // L3 WAL_FSYNCED ack
await c.incrBy("visits", 1, { idempotencyKey: ClientV2.idempotencyKey() });
const results = await c.batch(new BatchV2().get("greeting").incr("visits"));
const sub = await c.subscribe("news", (m) => console.log(m.seq, m.message));
```

Per-op `signal`/`timeoutMs` are honored on every path, including
concurrent auto-batched and pool-burst ops (one shared deadline
timer per client) and pipeline/batch (outer opts; per-sub-op
timeout/signal/meta/id inside a pipeline/batch reject instead of
being silently ignored). Aborting before an op is flushed removes
it and keeps the connection; aborting after flush, or a timeout,
kills the connection (stream desync) — but an abort that fires
after the op settled is a no-op. A throwing push/gap handler is
routed to `onPushError` and never kills the connection.

Errors are `BeatV2Error`/`ServerErrorV2` with `code`, `codeName`,
`executionState` (`NOT_EXECUTED` / `MAYBE_COMMITTED` / `EXECUTED_PARTIAL` /
`EXECUTED_FAILED`), `maybeCommitted`, `retryable`, `details`. Mutations are
never auto-retried; reconnect redials + HELLO + resubscribes only. BATCH is
an envelope with one WAL barrier, **not** a transaction. AUTH is refused
over plaintext unless `allowInsecureAuth` (loopback dev); mTLS via
`tls: {ca, cert, key, servername}`.

Performance — the multiplier is auto-batching, not per-op shaving.
A sequential awaited op is one RTT and no client can beat a
competent raw client there by more than noise (prepared frames +
eager write on an idle connection keep it at parity). The wins are
where the SDK changes the wire work: concurrent calls on one
client coalesce per microtask tick, and a burst of ≥16 eligible
ops (plain get/set/del/incr/publish and other descriptor ops with
no per-op timer/meta/id/quiet/signal) is sent as ONE BATCH
envelope with one combined write; `PoolV2` hot ops collect the
same way and dispatch a same-tick burst as one collector on one
(sticky-while-idle) connection instead of spreading per-op writes
over the pool. Per-op promises, ordering, and per-op errors are
preserved; a lone pool op dispatches alone. Opt out with
`autoBatch: false` on the client or pool. Hot ops reuse prepared
frames (shared across clients, gated on negotiated limits);
pending replies ride a circular FIFO; word reads are
runtime-adaptive (manual bytes on Node, native `readUInt32LE` on
Bun — each measured faster on its runtime). Pipeline/batch
results are a plain array of plain `{ok, value}` entries converted
as replies arrive. A handler-only subscription does not queue
messages; an async iterator receives messages from its creation
onward (create it before publishing if you need every message),
bounded by `maxQueue`; breaking out of `for await` closes the
subscription.

Numbers vs both raw baselines (per-op and competent same-shape
batched), Node + Bun, with memory/CPU/scale and the losses kept
in: `bench/RESULTS-audit2-2026-12-14.md` (latest),
`bench/RESULTS-audit-2026-12-14.md`, `bench/RESULTS-ultra.md`.

Scale proof is a CI job against the real server, not a laptop
number: with limits raised (`ulimit -n`, `ip_local_port_range`,
`somaxconn`), run
`BEAT_ADDR=127.0.0.1:5555 node bench/scale-v2.mjs --levels 100,500,1000,2000,5000,10000,20000,50000 --out scale.json`.
Every level holds all connections open at once; the bench exits
nonzero if any level is not fully held with zero errors.

Tests: `npm test` (86 tests: v1 + v2 + audit regressions, mocks) or
`npm run test:v2` (golden vectors + mock). Real server:
`BEAT_ADDR=127.0.0.1:5555 node test/real-v2.mjs`. Bench vs raw:
`npm run bench:v2` (see `bench/RESULTS-v2.md`).
