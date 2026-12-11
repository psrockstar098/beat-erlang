# SDK design

Client libraries for the beat-erlang protocol. Layout follows the
TigerBeetle client discipline: `sdk/<lang>/`, identical API shape in
every language, per-language README + example + conformance-style
integration tests against the real server.

**v1 languages: C and Go.** Other languages later, same spec.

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

## Benchmark: raw Go vs SDK Go

Goal: using the SDK should cost ~nothing vs competent hand-written
raw Go (`net.Conn` + `bufio`, prebuilt lines, manual parse). Harness:
`sdk/go/bench` (see its README). Same server (multi-worker default),
same workloads, alternating order, 5 reps, median, 20k ops/run,
shared VM — compare overhead % within a run only; absolute ops/s
moved between runs as machine load changed.

SDK overhead vs raw (positive = SDK slower), before → after the
optimization pass (reused write buffer, `ReadSlice` in-place parse,
direct single-op path, throttled deadline refresh, byte-kind cmds;
C SDK: reused pipeline buffer, memcpy formatting, recv-before-poll,
offset read buffer, `TCP_NODELAY`):

| Workload | Before | After | SDK allocs/op after |
|---|---:|---:|---:|
| PING | +5.8% | +0.3% | 0 |
| GET hit | +2.3% | +8.5% | 1 (value copy) |
| GET miss | +5.5% | −0.9% | 0 |
| SET | +10.2% | +0.6% | 0 |
| DEL existing | +5.9% | +3.5% | 1 |
| INCR same key | +5.6% | −2.6% | 0 |
| INCR distinct keys | +7.0% | +0.3% | 1 |
| ADDSET | +9.0% | +2.0% | 0 |
| HASSET | +1.3% | −2.3% | 0 |
| mixed | −1.2% | +3.0% | 0.2 |
| pipeline depth 1 | −6.1% | −27.5% | 2 |
| pipeline depth 10 | +10.1% | −2.5% | 0.4 |
| pipeline depth 100 | +16.4% | +11.0% | 0.2 |
| mixed 1 conn | +3.6% | +2.5% | 0.2 |
| mixed 10 conns | +0.9% | +6.8% | 0.2 |
| mixed 100 conns | +10.6% | +3.9% | 0.2 |

Before: 4–6 allocs/op (72–186 B/op). After: 0–1 allocs/op on
single ops. Verdict: SDK now matches raw within noise on most parts
and beats it on several. Raw still wins pipeline depth 100 (+11%:
SDK allocates the results slice per batch; raw reuses everything)
and GET hit (SDK copies the value into a string; raw discards it).
ADDSET absolute rate is server-bound (set growth), not client.
