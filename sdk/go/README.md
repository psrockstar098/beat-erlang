# beat-erlang Go SDK

Pure-Go client (no cgo) for the beat-erlang protocol
([design + patterns](../../docs/sdk.md)). One connection per
`Client`, not safe for concurrent use — use a `Pool` for concurrent
callers. No hidden retries: a failed write may or may not have
applied; reconnect is explicit and retries dialing only.

```go
c, err := beat.Connect("127.0.0.1:5555", 5*time.Second)
defer c.Close()
c.Set("greeting", "hello")
v, found, err := c.Get("greeting")
total, err := c.Incr("visits")
```

Patterns:

- **Pool**: `beat.NewPool(beat.PoolOptions{Addr: ..., Size: 16})`,
  then `pool.Do(ctx, func(c *beat.Client) error { ... })` or
  `Acquire`/`Release` (`TryAcquire` → `ErrPoolExhausted`). Broken
  clients are discarded and replaced lazily.
- **Reconnect**: `beat.DialWithBackoff(ctx, addr, opts,
  beat.DefaultBackoff())` and `c.Reconnect(ctx, policy)` — bounded
  exponential backoff on dial failures only, never on writes.
- **Context/deadlines**: every op has a `*Context` twin
  (`GetContext`, `PipelineIntoContext`, `ConnectContext`, ...).
  Mid-operation cancellation closes the connection (reply stream
  desync); pre-canceled contexts send nothing.
- **Pipelining**: `c.Pipeline([]beat.Cmd{beat.Set(...), beat.Get(...)})`,
  `PipelineInto` (caller-owned results), or the reusable `Batch`
  builder + `PipelineBatch`. One write, per-command results in order.
- **mTLS**: `beat.ConnectOptions(addr, beat.Options{TLS: &tls.Config{...}})`
  with a client certificate + `RootCAs` for a server started with
  `--tls-cert/--tls-key/--tls-ca`. TLS uses the net.Conn path.
- **Errors**: typed taxonomy in lockstep with C — `ErrInvalidToken`,
  `*ServerError`, `ErrIO`, `ErrTimeout`, `ErrClosed`, `ErrProtocol`,
  `ErrPoolExhausted`, `ErrTLS`; classify with `beat.Kind(err)`,
  decide redial with `beat.DialRetryable(err)`.

Hot paths avoid allocations: `GetBytes`/`*Bytes` methods, prepared-line
cache, 2 KiB read buffer. On Linux, `Connect` uses a blocking-fd fast
path (direct read/write syscalls, bypassing Go's netpoller) — measured
faster than a hand-written raw Go client on most workloads and leaner
per connection (see [docs/sdk.md](../../docs/sdk.md)). A goroutine
blocked on a reply holds an OS thread, so the fast path is
budgeted: only the first `beat.FastPathBudget()` live clients
(default 2 per core, clamped 4–32) take it; further clients
auto-switch to the netpoller and scale like raw `net.Conn` clients
— no mode to remember at thousands of connections. Pin it with
`Options{NoFastPath: true}` / `Options{ForceFastPath: true}`, or
size it with `beat.SetFastPathBudget(n)` (`0` = off, `-1` =
unlimited). `Options.BusyPollMicros` is opt-in busy polling.
Non-Linux uses the net.Conn path automatically.

Full verb parity with the JS/C SDKs: hash (`HSet`/`HGet`/`HDel`/
`HGetAll`/`HLen`/`HIncrBy`), `Members`, `Expire`/`TTL`, `Publish`,
`Channels`, and pub/sub via `beat.Subscribe(ctx, addr, opts,
channel, pattern)` (dedicated netpoller connection, deliveries on
`Messages()`). `Options{Protocol: 2}` negotiates HELLO 2 binary
framing (values/messages 0..1 MiB arbitrary bytes).

Test (server running): `BEAT_ADDR=127.0.0.1:5555 go test ./...`
(mTLS test also needs `BEAT_TLS_ADDR/CA/CERT/KEY`).
Example: `go run ./example 127.0.0.1:5555`
