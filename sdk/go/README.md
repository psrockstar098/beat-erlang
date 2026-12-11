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
results storage, and `c.GetBytes(key, buf[:0])` appends the value to a
reused buffer instead of copying it into a string. Errors are typed:
`ErrInvalidToken`, `*ServerError` (message preserved), `ErrClosed`,
`ErrProtocol`, plus net errors.

Test (server running): `BEAT_ADDR=127.0.0.1:5555 go test ./...`
Example: `go run ./example 127.0.0.1:5555`
