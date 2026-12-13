# BEAT JS/TS SDK

Zero-dependency client for Node ≥ 18 and Bun, in lockstep with
[`sdk/go`](../go) and [`sdk/c`](../c) (design: [`docs/sdk.md`](../../docs/sdk.md)).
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

## API parity with Go/C

| Pattern | JS |
|---|---|
| Connect | `connect({addr \| host, port, timeoutMs, tls, signal, localAddress})` |
| Ops | `ping/get/set/del/incr/addSet/hasSet` (Promise; `get` → `string\|null`) |
| Pool | `Pool.create({size, prewarm, pingOnAcquire})`, `pool.do(fn)`, `acquire/release`, `tryAcquire` → `pool_exhausted` |
| Reconnect | `connectWithBackoff(opts, defaultBackoff())`, `client.reconnect(backoff)` — dial-only, never replays writes |
| Deadlines | `timeoutMs` (connect + per-op) and per-op `{signal, timeoutMs}`; pre-aborted sends nothing, mid-op abort/timeout kills the connection (stream desync) |
| Pipeline | `client.pipeline([setCmd(...), getCmd(...)])`, reusable `Batch` + `pipelineBatch`; invalid token anywhere ⇒ nothing sent; per-command `{ok, value\|error}` |
| mTLS | `connect({tls: {ca, cert, key, servername}})` for a server started with `--tls-cert/--tls-key/--tls-ca` |
| Errors | `BeatError.kind`: `invalid_token`, `server` (`ServerError.serverMessage`), `io`, `timeout`, `closed`, `protocol`, `pool_exhausted`, `tls`, `canceled`; classify with `kind(err)`, redial decision with `dialRetryable(err)` |

Tokens (key/member/channel): printable ASCII `0x21..0x7e`, 1–256
bytes; values (`SET` value, `PUBLISH` message) 1–4096 bytes.
Validated client-side before sending.
Counters are JS numbers (exact to 2^53).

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

Prepared-line cache (repeated commands skip validation/building),
write coalescing for concurrent calls, in-place reply parser (no
line slice, manual integer parse), `setNoDelay`. Two fast paths on
an idle connection: a sequential op is one entry + one write (no
queue/outbox machinery), and a pipeline is one bulk collector that
parses replies straight into the results array (no per-command
entry/closure/promise). A reused `Batch` skips even the payload
compare (`batch.version` bumps on `add`/`reset`; mutating
`batch.cmds` directly bypasses it — don't). Ops queued behind an
in-flight single/pipeline, and ops with an abort `signal`, take the
general FIFO path with identical semantics.

Benchmark vs a competent hand-written raw `net` client (prebuilt
lines, FIFO queue) — ops/s, CPU, memory, errors per shape:
`node bench/bench.mjs` with `BEAT_ADDR` set for a real server, or
`--mock` for client-overhead numbers against the test mock (not a
server ceiling). Results: `bench/RESULTS-real.md`.

Connection ramp (10k/20k/30k/50k, SDK vs raw, ops/CPU/memory/errors
per level): `BEAT_ADDR=127.0.0.1:5555 node bench/ramp.mjs`.
Connections shard across worker processes (≤2500 each, under a 4096
fd limit) with source addresses rotating over `127.0.0.1..8`. The
server needs matching headroom — a raised `ulimit -n`, or several
instances on loopback aliases passed as
`BEAT_ADDRS=127.0.0.1:5555,127.0.0.2:5555,...`. A level counts as
held only with every connection up and zero errors; otherwise the
ramp reports the cap and the errors that stopped it.

## Test

```sh
node --test test/sdk.test.mjs                       # mock protocol server
BEAT_ADDR=127.0.0.1:5555 node --test test/sdk.test.mjs   # real server
BEAT_TLS_ADDR=... BEAT_TLS_CA=... BEAT_TLS_CERT=... BEAT_TLS_KEY=... \
  node --test test/sdk.test.mjs                     # + mTLS
bun test test/sdk.test.mjs                          # Bun
npx -p typescript tsc --noEmit --strict --target es2022 \
  --module nodenext --moduleResolution nodenext test/types.ts  # TS types
```

New-command and pub/sub tests skip themselves against a real server
that replies `-ERR` for them.
