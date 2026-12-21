# BEAT JS/TS SDK

Zero-dependency BEAT Protocol v2.2.1 client for Node ≥ 18 and Bun, in
lockstep with [`sdk/python`](../python) (design:
[`docs/sdk.md`](../../docs/sdk.md)). One connection per `ClientV2`;
concurrent calls queue FIFO and writes coalesce per tick. Use `PoolV2`
to bound connections. No hidden retries: a failed write may or may not
have applied; reconnect is explicit and retries dialing only, never an
operation.

## Use

Binary framing per the v2.2.1 spec (8-byte header, HELLO negotiation with
directional limits, BATCH envelope, QUIET, PUSH with per-channel seq/epoch,
extension TLVs for durability L0–L3 / deadline / idempotency, structured
errors). Zero dependencies, Node ≥ 18 and Bun, TS types in `src/protocol.d.ts`.
One client only: the binary protocol. (The server still serves the v1
line protocol for other clients; this SDK no longer ships it.)
`beat-js`, `beat-js/protocol` and `beat-js/v2` all resolve to it.

```js
import { ClientV2, connectV2, connectAuto, PoolV2, BatchV2 } from "beat-js";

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
subscription. In-flight work is bounded by `maxPending` slots
(default 16384; pipeline/batch/auto-batch sub-ops each count one)
and `maxPendingBytes` of admitted frame bytes (default 64MiB);
excess calls reject OVERLOADED / NOT_EXECUTED / retryable with
nothing sent. Pass `0` to either cap for the explicit unbounded
opt-out. `pendingCount` / `pendingBytes` expose current admission.

Numbers vs both raw baselines (per-op and competent same-shape
batched), Node + Bun, with memory/CPU/scale and the losses kept
in: `bench/RESULTS-wave1219-2026-12-19.md`.

Tests: `npm test` (protocol + audit regressions, mocks; Node and
Bun). Real server:
`BEAT_ADDR=127.0.0.1:5555 node test/real-protocol.mjs`. Bench vs raw:
`npm run bench` (see `bench/RESULTS-wave1219-2026-12-19.md`).

## Test

```sh
npm test                 # protocol + audit suites (mocks)
npm run bench            # bench vs raw baselines (mock; BEAT_ADDR=... for real)
```

Latest numbers: `bench/RESULTS-wave1219-2026-12-19.md`.
