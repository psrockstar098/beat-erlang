# beat-erlang Go SDK

Pure-Go client (no cgo) for the beat-erlang protocol
([design](../../docs/sdk.md)). One connection per `Client`, not safe
for concurrent use (one per goroutine, or pool clients). No hidden
retries: a failed write may or may not have applied.

```go
c, err := beat.Connect("127.0.0.1:5555", 5*time.Second)
defer c.Close()
c.Set("greeting", "hello")
v, found, err := c.Get("greeting")
total, err := c.Incr("visits")
```

Pipelining: `c.Pipeline([]beat.Cmd{beat.Set(...), beat.Get(...)})` —
one write, per-command `Result`s in order. Hot paths can avoid
allocations: `c.PipelineInto(cmds, results)` reuses caller-owned
results storage, `c.GetBytes(key, buf[:0])` appends the value to a
reused buffer instead of copying it into a string, and the `*Bytes`
methods (`SetBytes`, `DelBytes`, `IncrBytes`, `AddSetBytes`,
`HasSetBytes`, `GetKeyBytes`) take `[]byte` keys/values for callers
building keys in a reused buffer. Repeated commands and pipelines
hit a prepared-line cache (no re-validation or rebuild). Errors are
typed: `ErrInvalidToken`, `*ServerError` (message preserved),
`ErrClosed`, `ErrProtocol`, plus net errors.

On Linux, `Connect` uses a blocking-fd fast path (direct read/write
syscalls, `SO_BUSY_POLL`, bypassing Go's netpoller) — measured faster
than a hand-written raw Go client on most workloads and leaner per
connection (see [docs/sdk.md](../../docs/sdk.md)). A goroutine blocked
on a reply holds an OS thread, so for thousands of mostly idle
clients use `beat.ConnectOptions(addr, beat.Options{Timeout: ...,
NoFastPath: true})`. `Options.BusyPollMicros` tunes/disables busy
polling. Non-Linux uses the net.Conn path automatically.

Test (server running): `BEAT_ADDR=127.0.0.1:5555 go test ./...`
Example: `go run ./example 127.0.0.1:5555`
