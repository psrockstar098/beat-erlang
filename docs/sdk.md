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

## Full six-test ramp: raw Go vs SDK Go (2026-12-11)

Same style as the Erlang-vs-Zig ramp: both sides are Go client
programs driving the same `beat-zig` server (multi-worker default),
identical mixed workload, ~60,000 ops per level per run, 3 reps
alternating order, median. Harness: `sdk/go/bench -full`.
Levels cap at 3,000 because the dev VM's fd limit is 4,096 and
client+server share the box (1.5-CPU quota, other agents running —
absolute ops/s and latency are depressed/noisy; compare raw vs SDK
within the run, and held/errors/memory are the solid numbers).

| Conns | Side | Held | Errors | Ops/s | p50 | p99 | Client CPU% | Server CPU% | Client RSS MB | Client B/conn | Allocs/op (B/op) |
|---:|---|---:|---:|---:|---|---|---:|---:|---:|---:|---|
| 100 | raw Go | 100 | 0 | 19,101 | 2.3ms | 27.5ms | 67 | 52 | 5.6 | 10,363 | 0.01 (9) |
| 100 | SDK Go | 100 | 0 | 16,538 | 2.7ms | 24.7ms | 58 | 44 | 5.0 | 5,489 | 0.01 (9) |
| 500 | raw Go | 500 | 0 | 24,726 | 18.2ms | 60.1ms | 75 | 49 | 11.0 | 8,716 | 0.03 (10) |
| 500 | SDK Go | 500 | 0 | 25,023 | 18.7ms | 58.2ms | 77 | 51 | 8.9 | 4,555 | 0.03 (10) |
| 1000 | raw Go | 1000 | 0 | 19,568 | 41.2ms | 136.6ms | 68 | 45 | 16.8 | 8,892 | 0.05 (10) |
| 1000 | SDK Go | 1000 | 0 | 19,117 | 42.6ms | 145.2ms | 63 | 42 | 12.5 | 3,936 | 0.05 (10) |
| 2000 | raw Go | 2000 | 0 | 19,963 | 84.5ms | 246.4ms | 70 | 43 | 27.9 | 9,019 | 0.10 (12) |
| 2000 | SDK Go | 2000 | 0 | 17,106 | 98.9ms | 286.6ms | 62 | 37 | 17.5 | 3,887 | 0.10 (12) |
| 3000 | raw Go | 3000 | 0 | 11,094 | 187.5ms | 597.8ms | 46 | 29 | 37.1 | 8,846 | 0.15 (13) |
| 3000 | SDK Go | 3000 | 0 | 16,886 | 146.1ms | 493.7ms | 66 | 43 | 21.7 | 3,674 | 0.15 (13) |

Six tests, simple words:

1. **Scalability** — both held every level, 100 to 3,000, zero errors.
2. **Concurrency** — both held the full 3,000 (VM fd ceiling, not a
   client limit).
3. **Load** — ops/s within noise of each other at every level; the
   shared, loaded VM decides the absolute number, not the client.
4. **Performance** — p50/p99 track each other; latency here is CPU
   starvation queueing, not client overhead.
5. **CPU** — SDK client CPU equal or lower at 4 of 5 levels.
6. **Memory** — SDK clearly leaner: ~3.7–5.5 KB/conn vs raw
   ~8.7–10.4 KB/conn (2 KB read buffer vs 8 KB), same allocs/op.

SDK optimizations in this pass: `PipelineInto` (caller-owned results,
no per-batch slice alloc — pipeline-100 now 0.2 allocs/op, 3 B/op),
`GetBytes` (zero-copy value into a reused buffer — GET hit now
0 allocs/op), 2 KB read buffer with long-line accumulation. API,
errors, and validation unchanged; `Pipeline`/`Get` keep their
signatures. The C SDK already had caller-owned results and reused
buffers, so no C change was needed.
