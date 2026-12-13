# BEAT C#/.NET SDK

Zero-dependency client for .NET 8 and netstandard2.1 (BCL only:
`Socket`/`TcpClient` + `SslStream`), in lockstep with
[`sdk/go`](../go) and [`sdk/js`](../js)
(design: [`docs/sdk.md`](../../docs/sdk.md)). One connection per
`BeatClient`; a client is **not** thread-safe — concurrency goes
through the bounded `BeatPool` (exclusive checkout). No hidden
retries: a failed write may or may not have applied; reconnect is
explicit and retries dialing only, never an operation.

```csharp
using Beat;

var options = new BeatOptions { Addr = "127.0.0.1:5555", Timeout = TimeSpan.FromSeconds(5) };
await using var client = await BeatClient.ConnectWithBackoffAsync(options);

await client.SetAsync("greeting", "hello");
string? v = await client.GetAsync("greeting");   // "hello" | null
long total = await client.IncrAsync("visits");

var batch = new BeatBatch().Set("a", "1").Get("a").Incr("visits");
BeatResult[] results = await client.PipelineAsync(batch);
// results[0].Ok, results[1].Value == "1", results[2].Int == total

await using var pool = await BeatPool.CreateAsync(
    new BeatPoolOptions { ClientOptions = options, Size = 16 });
await pool.DoAsync(async c => await c.SetAsync("k", "v"));
```

## API parity with Go/JS

| Pattern | C# |
|---|---|
| Connect | `BeatClient.ConnectAsync(BeatOptions{Addr \| Host, Port, Timeout, Tls, AsyncIo})`, `ConnectWithBackoffAsync` |
| Ops | `Ping/Get/Set/Del/Incr/IncrBy/Decr/AddSet/HasSet/DelSet/Card/Members/Expire/Ttl/PublishAsync` (`Get` → `string?`, counters `long`) |
| Generic | `client.CommandAsync(name, args)` — any verb, `+`/`$`/`:`/`*n` parsed generically; unknown verbs surface the server `-ERR` |
| Pool | `BeatPool.CreateAsync({Size, Prewarm, PingOnAcquire})`, `pool.DoAsync(fn)`, `AcquireAsync/Release`, `TryAcquireAsync` → `pool_exhausted` |
| Reconnect | `ConnectWithBackoffAsync(opts, BeatBackoff.Default)`, `client.ReconnectAsync(backoff)` — dial-only, never replays writes |
| Deadlines | `BeatOptions.Timeout` (connect + per-op) and per-op `CancellationToken`; pre-canceled sends nothing, mid-op cancel/timeout kills the connection (stream desync) |
| Pipeline | reusable `BeatBatch` + `PipelineAsync`, `PipelineIntoAsync(batch, results)` caller-owned results; per-command `BeatResult{Ok, Int, Value, Members, Error}`; a server `-ERR` fails one command, IO fails the unanswered tail |
| Pub/sub | `BeatSubscription.SubscribeAsync(options, channel)` dedicated connection, `ReadAsync()` / `MessagesAsync()` async stream |
| mTLS | `BeatOptions.Tls = new BeatTlsOptions{CaFile, CertFile, KeyFile, ServerName}` for a server started with `--tls-cert/--tls-key/--tls-ca`; TLS 1.2+, CA + hostname verified by default |
| Errors | `BeatException.Kind`: `invalid_token`, `server` (`BeatServerException.ServerMessage`), `io`, `timeout`, `closed`, `protocol`, `pool_exhausted`, `tls`, `canceled`; classify with `BeatErrors.KindOf`, redial decision with `BeatErrors.DialRetryable` |

Tokens (key/member/channel): printable ASCII `0x21..0x7e`, 1–256
bytes; values (`SET` value, `PUBLISH` message) 1–4096 bytes.
Validated client-side before sending — an invalid token sends
nothing.

## Performance shape

Goal (Dominic's order): beat competent raw C# `Socket` code, not
just match it. The tricks, mirroring the Go SDK's fast path:

- **Blocking transport by default**: `Socket.Send/Receive` inline,
  `ValueTask` completes synchronously — no async state machine, no
  thread-pool hop per operation. Trade-off: the calling thread
  blocks on the reply, so bound concurrency with the pool (each
  in-flight op holds a thread). `BeatOptions.AsyncIo = true`
  switches to true async IO for thousands of mostly-idle clients
  (the Go `NoFastPath` twin).
- **Prepared-line cache**: a repeated command skips validation and
  building (strings are immutable, so an equal repeat is known
  valid).
- **Reused buffers, in-place parse**: single ops allocate only the
  returned string (`GET`); pipelines reuse the encoded `BeatBatch`
  and caller-owned `BeatResult[]`.
- `TCP_NODELAY` always.

Benchmark vs a competent hand-written raw client (prebuilt lines,
reused buffer, prefix check only — the SDK additionally parses
typed results): paired interleaved bursts, alternating order.

```sh
BEAT_ADDR=127.0.0.1:5555 dotnet run --project bench -c Release
BEAT_ADDR=127.0.0.1:5555 dotnet run --project bench -c Release -- --ramp 100,500,1000,2000
```

Results: see `bench/RESULTS.md` (measured on the shared dev VM —
compare raw vs SDK within a run; absolute ops/s move with load).

## Test

```sh
dotnet run --project test -c Release                       # mock protocol server
BEAT_ADDR=127.0.0.1:5555 dotnet run --project test -c Release   # real server
BEAT_TLS_ADDR=127.0.0.1:5556 BEAT_TLS_CA=ca.pem \
  BEAT_TLS_CERT=client.pem BEAT_TLS_KEY=client-key.pem \
  dotnet run --project test -c Release                     # + mTLS
dotnet run --project example -c Release -- 127.0.0.1:5555
```

No NuGet packages anywhere: library, tests, bench and example build
offline from the BCL alone.

## Protocol v2.2.1 (`Beat.V2`)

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

```csharp
var opts = Options.Addr("127.0.0.1:5555");
opts.FallbackV1 = true;
using (var c = Client.Connect(opts))
{
    c.Set("greeting", Encoding.UTF8.GetBytes("hello"));
    string v = c.GetString("greeting");
    var results = c.Batch(new List<Client.Cmd>
    {
        new Client.Cmd("set", "a", Encoding.UTF8.GetBytes("1")),
        new Client.Cmd("get", "a"),
        new Client.Cmd("incr", "visits"),
    });
}
```

Errors are `BeatV2Exception` with code, execution state and
retryable flag. Fast-path timeout is a socket timeout per read.
No NuGet packages: BCL only.

Tests: `dotnet run --project test-v2 -c Release` (golden vectors
+ mock; real server via `BEAT_V2_ADDR=host:port`). Bench vs raw
(10 workloads): `dotnet run --project bench-v2 -c Release --
10000` — see `bench-v2/RESULTS-v2.md`.
