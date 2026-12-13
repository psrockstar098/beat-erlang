# BEAT Java SDK

Zero-dependency client for Java 21+ (`java.net` / `javax.net.ssl`
only), in lockstep with [`sdk/go`](../go) and
[`sdk/js`](../js) (design: [`docs/sdk.md`](../../docs/sdk.md),
protocol: [`docs/protocol.md`](../../docs/protocol.md)). One
connection per `Client`; operations on a client are serialized
(thread-safe, FIFO). Use `Pool` for parallel throughput and
`Batch` pipelines for depth on one connection. No hidden retries:
a failed write may or may not have applied; reconnect is explicit
and retries dialing only, never an operation.

```java
import beat.*;

Options opts = Options.builder("127.0.0.1", 5555).timeoutMs(5_000).build();
try (Client c = Client.connect(opts)) {
    c.set("greeting", "hello");
    String v = c.get("greeting");          // "hello" | null
    long total = c.incr("visits");
    List<Result> r = c.pipelineBatch(new Batch()
        .set("a", "1").get("a").incr("visits"));
    // [+OK, $1, :2]
}

try (Pool pool = new Pool(opts, 16)) {
    pool.doWith(c -> { c.set("k", "v"); return null; });
}
```

Build (no Maven/Gradle needed; drop `beat.jar` or the sources into
any build):

```sh
./build.sh        # javac -> out/ + beat.jar
./test.sh         # real-server integration tests (spawns zig build if present)
BEAT_ADDR=127.0.0.1:5555 java -cp out beat.Example
```

## API parity with Go/JS

| Pattern | Java |
|---|---|
| Connect | `Client.connect(Options)`, `Options.addr("host:port")` |
| Ops | `ping/get/set/del/incr/incrBy/decr/addSet/hasSet/delSet/card/members/expire/ttl/publish` |
| Pool | `new Pool(opts, size[, prewarm, pingOnAcquire])`, `pool.doWith(task)`, `acquire([waitMs])`, `tryAcquire()` → `pool_exhausted` |
| Reconnect | `Client.connectWithBackoff(opts, Backoff.defaults())`, `client.reconnect(backoff)` — dial-only, never replays writes |
| Deadlines | `Options.timeoutMs` bounds connect + each operation; mid-op timeout kills the connection (stream desync) |
| Pipeline | `pipelineBatch(new Batch()...)`, `pipelineInto(batch, Result[])` caller-owned; invalid token anywhere ⇒ nothing sent; per-command `Result` |
| Pub/sub | `Subscription.subscribe(opts, chan...)` dedicated connection, `next(timeoutMs)` or `onMessage(...)`; `client.publish(chan, msg)` |
| mTLS | `Options.builder(...).mtls(trustStore, pw, keyStore, pw)` (PKCS12/JKS) or `.tls(SSLContext)`; CA + hostname/SNI verified, TLS 1.2+ |
| Errors | `BeatException.kind()`: `invalid_token`, `server` (`ServerError.serverMessage()`), `io`, `timeout`, `closed`, `protocol`, `pool_exhausted`, `tls`, `canceled`; `BeatException.dialRetryable(e)` |

Tokens (key/member/channel): printable ASCII `0x21..0x7e`, 1–256
bytes; values (`SET` value, `PUBLISH` message) 1–4096 bytes.
Validated client-side before sending. Counters are Java `long`
(full signed 64-bit, matching the protocol).

`client.command(name, args...)` sends any protocol verb generically
and parses `+`/`$`/`:`/`*n` replies, so new server commands work
without an SDK update; a server without the command replies `-ERR`,
surfaced as `ServerError` — never faked locally.

Notes: timeouts are enforced as a per-operation deadline
(`SO_TIMEOUT` tightened to the remaining budget before each read).
A subscribed connection's channels are fixed at subscribe time
(protocol has no unsubscribe; open another `Subscription` for more).
Deliveries interleaved on a normal client are queued for
`client.pollDelivery()`.

## Performance shape

Prepared-line cache (repeated commands skip validation/building),
prepared-pipeline cache (same unmodified `Batch` reuses built
bytes), reused write/read buffers, in-place reply parsing,
zero-allocation single-op path, `getBytes(key, dst)` for
allocation-free reads, `pipelineInto` with caller-owned results,
`TCP_NODELAY`, one write syscall per operation or pipeline.
Virtual threads (Java 21) make pool waiters and many-connection
clients cheap; pool size bounds connections, not threads.

Benchmark vs a competent hand-written raw socket client (prebuilt
lines/blob, own scan buffer, prefix-only parse):
`./bench.sh` with `BEAT_ADDR` set, `-ramp` for the
connection ramp. Results: [`bench/RESULTS.md`](bench/RESULTS.md).

## Test

```sh
./test.sh                                            # spawns local zig server
BEAT_ADDR=127.0.0.1:5555 ./test.sh                   # real server
BEAT_TLS_ADDR=127.0.0.1:5556 BEAT_TLS_TRUSTSTORE=ca.p12 \
  BEAT_TLS_KEYSTORE=client.p12 BEAT_TLS_TRUSTSTORE_PASSWORD=... \
  BEAT_TLS_KEYSTORE_PASSWORD=... ./test.sh           # + mTLS
```

Mock-socket sections cover read timeout, partial pipeline and
protocol garbage — paths a healthy server won't produce.

## Protocol v2.2.1 (`beat.v2`)

Binary framing per the v2.2.1 spec: 8-byte header
(`HAS_ID`/`HAS_EXT`/`QUIET`/`BATCH`/`PUSH`), HELLO negotiation
(40-byte request / 50-byte reply, directional limits, feature
intersection), extension TLVs (durability L0-L3, deadline,
idempotency key, trace id), structured errors carrying
`execution_state` (`NOT_EXECUTED` / `MAYBE_COMMITTED` /
`EXECUTED_PARTIAL` / `EXECUTED_FAILED`). Mutations are never
auto-retried. BATCH is an envelope with per-op results in place,
**not** a transaction. AUTH is refused over plaintext by default.
v1 fallback happens only when explicitly enabled, never silently
and never with an auth token. No spec-v2.2.1 server exists on
`origin/main` yet: tests/bench run against a spec-faithful mock
plus v1-fallback mocks; real-server proof is pending the server.
Repeated identical hot ops (get/set/incr/del/publish, pipeline and
batch command lists) reuse prepared frames/wire and decode simple
replies in place; anything else takes the generic spec path.

```java
try (Client c = Client.connect(Options.builderAddr("127.0.0.1:5555")
        .fallbackV1(true).build())) {
    c.set("greeting", "hello".getBytes(StandardCharsets.UTF_8));
    String v = c.getString("greeting");
    List<Object> results = c.batch(List.of(
        new Client.Cmd("set", "a", "1".getBytes(StandardCharsets.UTF_8)),
        new Client.Cmd("get", "a"),
        new Client.Cmd("incr", "visits")));
}
```

Errors are `BeatException` with code, execution state and
retryable flag. Fast-path timeout is a socket timeout per read.

Tests: `./test-v2.sh` (golden vectors + mock; real server via
`BEAT_V2_ADDR=host:port`). Bench vs raw (10 workloads):
`./bench-v2.sh 10000` — see `bench/RESULTS-v2.md`.
