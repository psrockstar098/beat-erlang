# BEAT C#/.NET SDK

Zero-dependency client for .NET 8 and netstandard2.1 (BCL only:
`Socket`/`TcpClient` + `SslStream`), in lockstep with
[`sdk/go`](../go), [`sdk/c`](../c) and [`sdk/js`](../js)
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

## API parity with Go/C/JS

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
