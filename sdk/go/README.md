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
  then `pool.Do(ctx, func(c *beat.Client) error { ... })`,
  `Acquire`/`Release` (`TryAcquire` → `ErrPoolExhausted`), or the
  typed `pool.Get/Set/Incr/Ping(ctx, ...)`. Broken clients are
  discarded and replaced lazily. Pooled clients use the netpoller
  by default (measured faster than the blocking-fd path under
  many-goroutine contention); `Options.ForceFastPath` opts back in.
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
  A repeated sequence reuses its prepared encoding automatically;
  `c.PreparePipeline(cmds)` / `c.PrepareBatch(cmds)` encode once
  explicitly (the prebuilt-frames shape) for `ExecPrepared`.
  Borrowed results (`ExecPreparedBorrowed`, `PipelineIntoBorrowed`,
  `GetView`) alias client scratch — zero-copy, valid only until
  the next operation on that Client; copy anything you keep.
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

Full verb parity with the JS SDK: hash (`HSet`/`HGet`/`HDel`/
`HGetAll`/`HLen`/`HIncrBy`), `Members`, `Expire`/`TTL`, `Publish`,
`Channels`, and pub/sub via `beat.Subscribe(ctx, addr, opts,
channel, pattern)` (dedicated netpoller connection, deliveries on
`Messages()`). `Options{Protocol: 2}` negotiates HELLO 2 binary
framing (values/messages 0..1 MiB arbitrary bytes).

Test (server running): `BEAT_ADDR=127.0.0.1:5555 go test ./...`
(mTLS test also needs `BEAT_TLS_ADDR/CA/CERT/KEY`).
Example: `go run ./example 127.0.0.1:5555`

## Protocol v2.2.1

`Connect`/`ConnectOptions` negotiate BEAT v2 (binary frames, HELLO
with directional limits) by default and fall back to v1 against a
v1-only server. `Options.Protocol` selects `ProtocolAuto` (default),
`ProtocolV2`, or `ProtocolV1`. Fallback never happens when
`Options.AuthToken` is set (downgrade protection). `c.Proto()` and
`c.Hello()` report the negotiated session.

v2 surface: binary-safe values (up to the negotiated 1MiB
`max_value`), full command set (sets, hashes, MGET/MSET, SCAN,
STATS, EXPIRE/TTL in ms), `Pipeline` (one write, FIFO replies),
`BatchEnvelope` (one BATCH frame, one WAL barrier, **not** a
transaction — per-slot results report partial failure), QUIET
fire-and-forget writes (`SetQuiet`, `PublishQuiet`, `Cmd.Quiet()` —
success means flushed, never applied/durable), pub/sub on the same
connection with PUSH demux (`Subscribe`/`PSubscribe`, `Options.OnPush`),
per-op extensions via `Cmd.WithOptions(OpOptions{...})` (durability
L0-L3, server deadline, 16-byte idempotency key, trace id), and
`MuxClient` for concurrent auto-batching over one connection
(same-tick coalescing, correlation-id demux, no artificial delay).

Errors are structured: `*beat.Error` carries `Code`,
`ExecutionState` (`NotExecuted` / `MaybeCommitted` /
`ExecutedPartial` / `ExecutedFailed`), `Retryable`, and partial
outcome detail (`AppliedCount`, `Bitmap`). `SafeToRetry(err)` is
true only for `NotExecuted`; `MaybeCommittedErr(err)` marks outcomes
that must never be auto-retried. Timeout/IO after a frame is flushed
maps to `MaybeCommitted`. The SDK never retries a mutation.

Many connections: the Linux blocking-fd fast path is admitted
automatically up to a global cap (sequential clients keep it);
beyond that clients use the netpoller path automatically — no
manual `NoFastPath` workaround needed. `MuxClient` and pooled
clients always use the netpoller (concurrent shapes). For mux,
`Options.Timeout` bounds dial/negotiation only; use
`SubmitContext` for per-operation deadlines.

AUTH: set `Options.AuthToken`; refused over plaintext unless
`AllowInsecureAuth` (loopback dev only). mTLS via `Options.TLS`.

Tests/bench: `go test ./...` (codec golden vectors + integration
against the spec test double in `bench/mockserver`, built on
demand). Real server: `BEAT_V2_ADDR=host:port go test -run
TestV2RealServer .` or `./test-real-server.sh host:port`.
Bench vs raw v1/raw v2: `go run ./bench/v2bench -addr host:port`.
10-workload scorecard vs competent raw Go (prebuilt frames,
zero-copy scan): `go run ./bench/winbench -addr host:port -reps 5`
(block-interleaved reps, median; `-owned` for owned-copy results
instead of borrowed).
