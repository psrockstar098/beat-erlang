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
write coalescing for concurrent calls, replies parsed in place by
range (no per-line slicing), one pending entry per pipeline (not
one entry + two closures per command), one shared deadline timer
per client (no `setTimeout` per op), direct write on an idle
connection, `setNoDelay`. Benchmark vs a competent hand-written
raw `net` client (prebuilt lines, FIFO queue):
`node bench/bench.mjs` with `BEAT_ADDR` set for a real server, or
`--mock` for client-overhead numbers against the test mock (not a
server ceiling). Connection ramp (sharded client processes, all
sockets held open at once, per-level ops/latency/memory/CPU/errors):

```sh
node bench/ramp.mjs --addr 127.0.0.1:5555 \
  --levels 100,500,1000,2000,3000,5000,10000,20000,30000,50000 \
  --server-pid <beat-zig pid>
```

The ramp stops at the first level that connects <90% of target
and says so: past that point the cap is the host (server
`RLIMIT_NOFILE`, ephemeral ports — `localAddress` rotation across
`127.0.0.1..8` widens that pool), not the SDK. On the dev VM
`RLIMIT_NOFILE` is hard-capped at 4096, so the ladder proves out
to ~3k there; the true 50k run belongs in CI, where the limits
can be raised. CI step (paste into a `workflow_dispatch` job on
`ubuntu-24.04`, after checkout + Node 24 + Zig 0.17.1 install;
kept here, not in `.github/workflows/`, because the pushing
token lacks the `workflow` scope):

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
    node bench/ramp.mjs --addr 127.0.0.1:18102 \
      --levels 100,500,1000,2000,3000,5000,10000,20000,30000,50000 \
      --shard-size 5000 --server-pid "$SERVER_PID" \
      --out /tmp/ramp.json | tee /tmp/ramp.txt
    kill "$SERVER_PID" || true
```

## Test

```sh
node --test test/sdk.test.mjs                       # mock protocol server
BEAT_ADDR=127.0.0.1:5555 node --test test/sdk.test.mjs   # real server
BEAT_TLS_ADDR=... BEAT_TLS_CA=... BEAT_TLS_CERT=... BEAT_TLS_KEY=... \
  node --test test/sdk.test.mjs                     # + mTLS
bun test test/sdk.test.mjs                          # Bun
```

New-command and pub/sub tests skip themselves against a real server
that replies `-ERR` for them.
