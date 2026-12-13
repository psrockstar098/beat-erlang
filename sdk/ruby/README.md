# BEAT Ruby SDK

Zero-dependency client for Ruby ≥ 3.0 (stdlib `socket`/`openssl` only),
in lockstep with [`sdk/go`](../go) and
[`sdk/js`](../js) (design: [`docs/sdk.md`](../../docs/sdk.md),
protocol: [`docs/protocol.md`](../../docs/protocol.md)).

One connection per `Beat::Client`; a client is **not thread-safe**.
Concurrency goes through `Beat::Pool` (exclusive checkout). No hidden
retries: a failed write may or may not have applied. Reconnect is
explicit and retries dialing only, never an operation.

```ruby
require "beat"

client = Beat.connect(addr: "127.0.0.1:5555", timeout: 5)
client.set("greeting", "hello")
client.get("greeting")            # "hello" | nil
client.incr("visits")             # Integer
results = client.pipeline_batch(
  Beat::Batch.new.set("a", "1").get("a").incr("visits"))
# [true, "1", 2]
client.close

pool = Beat::Pool.new(addr: "127.0.0.1:5555", size: 16)
pool.with { |c| c.set("k", "v") }
pool.close
```

## API parity with Go/JS

| Pattern | Ruby |
|---|---|
| Connect | `Beat.connect(host:, port: 5555, addr:, timeout: 5, tls:)` |
| Ops | `ping/get/set/del/incr/incr_by/decr/add_set/has_set/del_set/card/members/expire/ttl/publish/subscribe`; `get` → `String\|nil`, `del/has_set/del_set/expire` → bool, counters/`card`/`ttl`/`publish` → Integer, `members` → `Array<String>` |
| Generic | `client.command("GET", key)` sends any verb, parses `+`/`$`/`:`/`*n`; `value: true` for a 4096-byte last arg |
| Pool | `Beat::Pool.new(size:, prewarm:, ping_on_acquire:)`, `pool.with { }`, `acquire(timeout:)`, `try_acquire` → `PoolExhaustedError`, `release`, `close` (idle close now, checked-out close on release); broken clients discarded, never retried |
| Reconnect | `Beat.connect_with_backoff(backoff, **opts)`, `client.reconnect(backoff)` — dial-only, never replays writes; default 5 attempts, 100 ms doubling to 5 s, ±25% jitter |
| Deadlines | `timeout:` (connect + per-operation socket timeout via `SO_RCVTIMEO`/`SO_SNDTIMEO`); a timeout kills the connection (reply stream desync) — reconnect or release to the pool |
| Pipeline | `client.pipeline([[:set, k, v], [:get, k]])`, reusable `Beat::Batch` + `pipeline_batch` (cached wire bytes); invalid token anywhere ⇒ nothing sent; per-command server errors are `ServerError` entries in the results; transport failure raises `PipelineError` with `#results` received so far |
| mTLS | `Beat.connect(tls: { ca_file:, cert_file:, key_file:, server_name:, insecure_skip_verify: false })` for a server started with `--tls-cert/--tls-key/--tls-ca`; OpenSSL, TLS ≥ 1.2, peer + hostname verified by default |
| Errors | `Beat::Error#kind`: `:invalid_token`, `:server` (`ServerError#server_message`), `:io`, `:timeout`, `:closed`, `:protocol`, `:pool_exhausted`, `:tls`; classify with `Beat.kind(err)`, redial decision with `Beat.dial_retryable?(err)` (io/timeout only) |

Tokens (key/member/channel): printable ASCII `0x21..0x7e`, 1–256
bytes; values (`SET` value, `PUBLISH` message) 1–4096 bytes.
Validated client-side before sending; nothing is sent on failure.

Pub/sub uses a dedicated connection (pushes would desync a
request/response client):

```ruby
sub = Beat.subscribe("news", addr: "127.0.0.1:5555")
client.publish("news", "hello")   # => receiver count
channel, message = sub.next_message(timeout: 5)
sub.each { |channel, message| puts message }
sub.close
```

## Performance shape

Prepared-line cache (repeated identical commands skip validation and
line building, single entry per verb), reused read buffer with
in-place reply parsing (status/int/bool replies allocate no line
string; `GET` allocates only the returned value), offset buffer for
pipelined/coalesced replies (no per-line copy of the remainder),
inline pipeline reply parsing, `TCP_NODELAY`, one write per pipeline
with cached `Batch` bytes.

Benchmark vs a competent hand-written raw `TCPSocket` client
(prebuilt lines, `gets` + first-byte check): `bench/bench.rb`, paired
interleaved bursts plus concurrent and connection-ramp sections.
Measured numbers: `bench/RESULTS.md`.

## Test

```sh
ruby -Ilib test/sdk_test.rb                                   # mock/unit only
BEAT_ADDR=127.0.0.1:5555 ruby -Ilib test/sdk_test.rb          # + real server
BEAT_ADDR=127.0.0.1:5555 BEAT_TLS_ADDR=127.0.0.1:5556 \
  BEAT_TLS_CA=ca.pem BEAT_TLS_CERT=client.pem BEAT_TLS_KEY=client-key.pem \
  ruby -Ilib test/sdk_test.rb                                 # + mTLS
BEAT_ADDR=127.0.0.1:5555 ruby -Ilib bench/bench.rb            # raw vs SDK
BEAT_ADDR=127.0.0.1:5555 ruby -Ilib example/example.rb
```

## Limits

- `timeout:` is a socket timeout per read/write, not a total
  operation deadline across many packets (same shape as the Go SDK's
  `SO_RCVTIMEO` fast path). Expiry still kills the connection.
- Ruby threads release the GVL on socket IO, so pool/thread
  concurrency is real, but CPU-bound parsing is GVL-bound; size the
  pool to the concurrency you want against the server.
- With TLS 1.3 a missing client certificate can surface as failure
  on the first operation rather than at connect (observed against
  the real server, same as Go/JS); the test asserts the no-cert
  client cannot run commands, not where the failure lands.

## Protocol v2.2.1 (`Beat::V2`)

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

```ruby
require_relative "lib/beat/v2" # or require "beat/v2"

c = Beat::V2.connect(addr: "127.0.0.1:5555", fallback_v1: true)
c.set("greeting", "hello")
v = c.get("greeting")
results = c.batch do |b|
  b.set("a", "1")
  b.get("a")
  b.incr("visits")
end
```

Errors are `Beat::V2::Error` subclasses with code, execution
state and retryable flag. `timeout:` is a socket timeout per read.

Tests: `ruby -Ilib test/v2_test.rb` (golden vectors + mock; real
server via `BEAT_V2_ADDR=host:port`). Bench vs raw (10 workloads,
mock forked to its own process): `ruby -Ilib bench/bench_v2.rb
10000` — see `bench/RESULTS-v2.md`.
