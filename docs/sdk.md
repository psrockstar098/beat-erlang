# SDK design

Client libraries for the beat-erlang protocol. Layout follows the
TigerBeetle client discipline: `sdk/<lang>/`, identical API shape in
every language, per-language README + example + conformance-style
integration tests against the real server.

**v1 languages: C and Go.** Rust / JavaScript / Python later, same spec.

## Protocol (exact)

TCP, line-delimited, one-line replies. Default port 5555.

| Command | Reply |
|---|---|
| `PING` | `+PONG` |
| `SET <key> <value>` | `+OK` |
| `GET <key>` | `$<value>` or `$-1` (missing) |
| `DEL <key>` | `:1` / `:0` |
| `INCR <key>` | `:<total>` |
| `ADDSET <key> <member>` | `+OK` |
| `HASSET <key> <member>` | `:1` / `:0` |
| `QUIT` | `+OK`, then server closes |

Errors: `-ERR <message>`. Tokens (key/value/member): printable ASCII
`0x21..0x7e`, no spaces, max 256 bytes. Max line 8192 bytes
(`-ERR line too long`, connection closed). Counters read via `GET` as
decimal. No auth in protocol; mTLS is a server option (SDK v1 is
plain TCP — see limits).

## API shape (every language)

```
connect(host, port, timeout) -> client
ping()            -> ok
get(key)          -> value | nil
set(key, value)   -> ok
del(key)          -> bool (existed)
incr(key)         -> int64 total
addset(key, member) -> ok
hasset(key, member) -> bool
pipeline(cmds)    -> per-command results, in order
close()
```

## Principles

- **Typed errors**: invalid token (client-side, before sending),
  server `-ERR` (message preserved), connection/IO, timeout, closed.
- **No hidden retries.** A failed write may or may not have applied;
  the SDK says so instead of silently retrying. Reconnect is explicit
  (`connect` again); pipelined results report per-command outcomes.
- **Pipelining first-class**: one write, N replies read in order
  (server guarantees per-connection FIFO). Partial failure mid-pipeline
  returns results received plus an error for the rest.
- **Timeouts** on connect and per operation (deadline, not per-byte).
- **Validation mirrors the server** so bad tokens fail locally with a
  typed error instead of a round trip.
- One connection per client; pooling = multiple clients (documented,
  not hidden). Client is not thread-safe unless the language doc says
  so; use one client per thread/goroutine.

## Why no shared C core under Go

TigerBeetle shares a C core because its protocol and client logic are
complex. Ours is one line in, one line out: pure-Go is cgo-free and
cross-compiles anywhere; the C SDK serves C/C++. This spec plus
identical integration-test vectors keep languages in lockstep.

## Limits (v1)

- Plain TCP only; no mTLS client support yet.
- No automatic reconnect/pooling built in.
- `CRASH`/VM actor commands are test/debug surface, not in the SDK.
