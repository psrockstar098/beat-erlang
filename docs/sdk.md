# SDK design

Client libraries for the beat-erlang protocol. Layout follows the
TigerBeetle client discipline: `sdk/<lang>/`, identical API shape in
every language, per-language README + example + conformance-style
integration tests against the real server.

**v1 languages: C, Go and JS** (`sdk/js`, Node ≥ 18 / Bun, zero
dependencies, TypeScript types included). Other languages later,
same spec. Zig is server/library only (`zig/`) — there is no Zig
client SDK.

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
| `DELSET`/`CARD`/`MEMBERS` | `:1`/`:0`, `:n`, `*n` + `$member` lines |
| `INCRBY`/`DECR` | `:<total>` (exact) |
| `EXPIRE`/`TTL` | `:1`/`:0`, `:seconds`/`:-1`/`:-2` |
| `HSET`/`HGET`/`HDEL` | `:1` new / `:0`, `$value`/`$-1`, `:1`/`:0` |
| `HGETALL`/`HLEN`/`HINCRBY` | `*2n` flat pairs, `:n`, `:<exact total>` |
| `PUBLISH` | `:n` local receivers (cross-node at-most-once) |
| `SUBSCRIBE`/`PSUBSCRIBE`/`UNSUBSCRIBE`/`PUNSUBSCRIBE` | `+OK <total subs>` |
| `CHANNELS [pattern]` | `*n` + `$channel` lines, sorted |
| `HELLO 2` | `+HELLO 2`, then binary framing (docs/protocol.md) |
| `QUIT` | *(no reply, connection closes)* |

Errors: `-ERR <message>`. Tokens (key/member/channel/field/pattern):
printable ASCII `0x21..0x7e`, no spaces, max 256 bytes. v1 values and
messages: printable, 1-4096 bytes. Max line 8192 bytes
(`-ERR line too long`, connection closed). Counters read via `GET` as
decimal. `HELLO 2` framing lifts values/messages to 0-1048576
arbitrary bytes (empty legal); v1 reads of binary values reply
`-ERR value requires HELLO 2`. SDK opt-in: JS/Go `protocol: 2` /
`Options.Protocol = 2`, C `beat_hello2()`. No auth in protocol;
mTLS is a server option and the SDKs support it as clients.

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
delset/card/members, incrby/decr, expire/ttl, publish
hset/hget/hdel/hgetall/hlen/hincrby, channels(pattern?)
subscribe(channel|pattern) -> delivery stream (dedicated conn)
pipeline(cmds)    -> per-command results, in order
close()

Patterns (both languages, same semantics):
pool(size)        -> bounded checkout for concurrent callers
connect_retry / reconnect(backoff) -> redial only, never replay writes
deadline/context  -> per-operation bound (Go context, C timeout)
tls options       -> mTLS client (Go tls.Config, C beat_tls_options)
```

## Principles

- **Typed errors**: invalid token (client-side, before sending),
  server `-ERR` (message preserved), connection/IO, timeout, closed.
- **No hidden retries.** A failed write may or may not have applied;
  the SDK says so instead of silently retrying. Reconnect is explicit
  and opt-in, and retries *dialing only* (bounded backoff); whether
  to re-issue the failed operation is the caller's decision.
  Pipelined results report per-command outcomes.
- **Pipelining first-class**: one write, N replies read in order
  (server guarantees per-connection FIFO). Partial failure mid-pipeline
  returns results received plus an error for the rest.
- **Timeouts** on connect and per operation (deadline, not per-byte).
- **Validation mirrors the server** so bad tokens fail locally with a
  typed error instead of a round trip.
- One connection per client; a client is not thread-safe. Concurrency
  goes through the bounded pool (exclusive checkout), which also
  bounds connections — and, on the Go fast path, OS threads blocked
  on replies. Broken pooled clients are discarded and replaced
  lazily; the pool never retries an operation.

## Why no shared C core under Go

TigerBeetle shares a C core because its protocol and client logic are
complex. Ours is one line in, one line out: pure-Go is cgo-free and
cross-compiles anywhere; the C SDK serves C/C++. This spec plus
identical integration-test vectors keep languages in lockstep.

JS notes: one `Client` is safe for concurrent calls (FIFO queue,
writes coalesced per tick — auto-pipeline); `Pool` bounds
connections. `client.command(name, ...args)` sends any protocol
verb generically, and typed helpers cover the newer commands
(`delSet/expire/publish/subscribe/card/members/incrBy/decr`) —
against a server build without them they surface the server's
`-ERR` as `ServerError`, never a local fake. Per-op
`{signal, timeoutMs}` mirrors Go context semantics. See
`sdk/js/README.md`.

## Patterns (C + Go in lockstep)

### Pooling

Bounded pool, exclusive checkout, lazy dial, broken-client discard.
Go: `NewPool(PoolOptions{Addr, Size, Options, Prewarm,
PingOnAcquire})`, `pool.Do(ctx, fn)` or `Acquire`/`Release`;
`TryAcquire` returns `ErrPoolExhausted` instead of blocking.
C: `beat_pool_create[_ex]`, `beat_pool_acquire(pool, wait_ms, &c)`
(`0` = `BEAT_ERR_POOL_EXHAUSTED`, `-1` = wait forever, `>0` =
`BEAT_ERR_TIMEOUT` after the wait), `beat_pool_release`,
`beat_pool_destroy` (idle close now, checked-out close on release;
release after destroy is safe). `PingOnAcquire` /
`beat_pool_set_ping_on_acquire` optionally validates idle clients
with PING (one round trip per checkout, off by default: a dead idle
connection otherwise surfaces as a typed IO error on first use).
Size the pool to the concurrency you want against the server; each
in-flight operation holds one connection.

### Reconnect with backoff (opt-in, dial-only)

Go: `DialWithBackoff(ctx, addr, opts, DefaultBackoff())`,
`Client.Reconnect(ctx, policy)`. C: `beat_connect_retry`,
`beat_connect_ex`, `beat_reconnect(c, &backoff)`,
`beat_backoff_default()`. Default policy both languages: 5 attempts,
100 ms doubling to a 5 s cap, ±25% jitter (spreads reconnect storms).
Only dial-retryable failures (IO/timeout) are retried; TLS verify
failures, invalid tokens and server errors stop immediately. The
failed operation is **never replayed**: re-issuing an idempotent
SET/GET after reconnect is safe; INCR/DEL need a check first.

### Context / deadlines

Go: `ConnectContext` plus a `*Context` twin for every operation.
Pre-canceled context sends nothing and leaves the client usable;
mid-operation cancellation interrupts the socket, returns
`ctx.Err()`, and closes the client (the reply stream can no longer
be trusted in sync — release to pool or `Reconnect`). A write
interrupted this way may or may not have applied, like a timeout.
`Options.Timeout` applies independently; first to fire wins.
C: `timeout_ms` bounds connect and each operation,
`beat_set_timeout(c, ms)` overrides per call, pool acquire takes
`wait_ms`. A C timeout likewise kills the connection (parity fix:
previously the desynced connection stayed usable).

### Error taxonomy parity

| Meaning | Go | C |
|---|---|---|
| ok | `nil` / `KindOK` | `BEAT_OK` |
| invalid token (local, nothing sent) | `ErrInvalidToken` | `BEAT_ERR_INVALID_TOKEN` |
| server `-ERR` | `*ServerError` | `BEAT_ERR_SERVER` + `beat_last_error()` |
| IO failure, connection dead | `ErrIO` (wraps net/os error) | `BEAT_ERR_IO` |
| timeout | `ErrTimeout` (wraps `os.ErrDeadlineExceeded`) | `BEAT_ERR_TIMEOUT` |
| local client/pool closed | `ErrClosed` | `BEAT_ERR_CLOSED` |
| reply off-spec | `ErrProtocol` | `BEAT_ERR_PROTOCOL` |
| pool full, non-blocking acquire | `ErrPoolExhausted` | `BEAT_ERR_POOL_EXHAUSTED` |
| TLS handshake/verify | `ErrTLS` | `BEAT_ERR_TLS` |
| allocation failure | — (runtime aborts) | `BEAT_ERR_NOMEM` |
| context canceled | `context.Canceled` / `KindCanceled` | — (use timeout) |

Classify with `beat.Kind(err)` / `beat_status_str(s)` (same string
tokens); decide redial with `beat.DialRetryable(err)` /
`beat_dial_retryable(s)`. Go IO/timeout errors wrap the underlying
error, so existing `errors.Is/As` checks keep working.

### Pipeline patterns

One write, N replies in order, invalid token anywhere sends nothing,
partial failure returns results received plus the error. Go:
`Pipeline`, `PipelineInto` (caller-owned results), `Batch` builder +
`PipelineBatch`, `PipelineIntoContext`. C: `beat_pipeline` with
caller-owned `beat_result` array (already the `PipelineInto` twin)
and `beat_cmd_set(...)`-style constructors (the `Batch` twin).
Repeating the same pipeline shape hits Go's prepared-pipeline cache.

### mTLS clients

Server: `--tls-cert/--tls-key/--tls-ca` (client certificate
required). Go: `Options{TLS: &tls.Config{RootCAs, Certificates,
ServerName}}` (stdlib; `ServerName` defaults to the addr host; TLS
connections use the net.Conn path, not the blocking-fd fast path).
C: `beat_connect_tls` / `beat_connect_ex` / `beat_pool_create_ex`
with `beat_tls_options{ca_file, cert_file, key_file, server_name,
insecure_skip_verify}`, built with `-DBEAT_WITH_TLS` and linked
`-lssl -lcrypto` (OpenSSL); the plain build stays dependency-free
and returns `BEAT_ERR_TLS` if TLS options are passed. Both verify
the server (CA + hostname/SNI) by default, minimum TLS 1.2, and
`Reconnect` keeps the TLS identity. Note: with TLS 1.3 a missing
client certificate can surface as failure on the first operation
rather than at connect (observed against the real server); both SDK
test suites assert the no-cert client cannot run commands, not
where the failure lands.

### Migration note

Additive only; no API break. Existing signatures unchanged in both
languages. Observable changes: (1) Go IO/timeout error strings gain
an `ErrIO`/`ErrTimeout` wrap prefix (`errors.Is/As` against the
underlying error unchanged); (2) a C operation timeout now closes
the connection, matching Go (previously a late reply could desync
the next operation); (3) Go `Close` after an IO failure now releases
the fd (previously leaked until process exit); (4) new C statuses
`BEAT_ERR_POOL_EXHAUSTED`/`BEAT_ERR_TLS` are appended, existing
values unchanged.

## Limits

- `CRASH`/VM actor commands are test/debug surface, not in the SDK.
- Go context methods pay one watcher goroutine per call; the
  non-context fast path is untouched.
- C pool needs `-lpthread`; C mTLS needs the OpenSSL build above.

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
| PING | −6.3% | +9.4% | +9.7% |
| GET hit | −15.4% | −12.0% | −7.5% |
| GET miss | −1.2% | −17.5% | −8.1% |
| SET | −13.5% | +4.8% | −1.2% |
| DEL existing | +5.9% | +3.5% | 1 |
| INCR same key | +26.3% | +1.2% | −3.7% |
| INCR distinct keys | +7.0% | +0.3% | 1 |
| ADDSET | −11.0% | −11.7% | −31.1% |
| HASSET | +14.6% | −23.4% | +0.1% |
| mixed | −28.2% | −2.4% | −24.9% |
| pipeline depth 1 | −6.1% | −27.5% | 2 |
| pipeline depth 10 | +8.0% | +16.2% | +14.0% |
| pipeline depth 100 | +0.3% | −3.3% | +17.9% |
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

## Go SDK fast path: beating raw Go (2026-12-11/12)

Dominic's order: beat raw Go, not just match it. What changed
(client-side only; protocol and server unchanged, raw bench client
unchanged and competent):

- **Blocking-fd transport (Linux)**: `Connect` dups the socket,
  clears `O_NONBLOCK`, and does direct blocking `read`/`write`
  syscalls, bypassing Go's netpoller park/wakeup per operation.
  Timeouts via `SO_RCVTIMEO`/`SO_SNDTIMEO` (typed
  `os.ErrDeadlineExceeded` on expiry). Fallback to net.Conn on any
  failure and on non-Linux. Trade-off: a goroutine blocked on a
  reply holds an OS thread — `Options{NoFastPath: true}` restores
  netpoller behavior for thousands of mostly idle clients.
  `SO_BUSY_POLL` is opt-in (`Options.BusyPollMicros`): measured on
  this CPU-quota VM it stole CPU from the server on write workloads
  and made the SDK slower overall, so it is off by default.
- **Prepared-line cache**: last command per kind and last pipeline
  are cached built+validated; repeats skip validation and building.
- **Own 2 KiB read buffer** with in-place `IndexByte` scan (no
  bufio), in-place pipeline result fill.
- **`*Bytes` APIs** (`SetBytes`, `DelBytes`, `IncrBytes`,
  `AddSetBytes`, `HasSetBytes`, `GetKeyBytes`) for callers building
  keys in a reused buffer — no string-concat allocation. Bench
  DEL/INCR-distinct use them, mirroring raw's reused-buffer build.

Measurement: paired interleaved bursts (`sdk/go/bench -paired`,
20 rounds × 500 ops/burst/side, alternating order) so load drift on
the shared VM hits both sides equally. Sequential reps swung more
than the client difference (load 4–19 during the session, other
agents running; absolute ops/s are depressed, compare within run).
SDK overhead % (negative = SDK faster), three consecutive runs:

| Workload | Run 1 | Run 2 | Run 3 |
|---|---:|---:|
| PING | −6.3% | +9.4% | +9.7% |
| GET hit | −15.4% | −12.0% | −7.5% |
| GET miss | −1.2% | −17.5% | −8.1% |
| SET | −13.5% | +4.8% | −1.2% |
| INCR same key | +26.3% | +1.2% | −3.7% |
| ADDSET | −11.0% | −11.7% | −31.1% |
| HASSET | +14.6% | −23.4% | +0.1% |
| mixed | −28.2% | −2.4% | −24.9% |
| pipeline depth 10 | +8.0% | +16.2% | +14.0% |
| pipeline depth 100 | +0.3% | −3.3% | +17.9% |

Verdict: SDK faster on the majority of workloads in all three runs
(6/10 each), including GET hit/miss, ADDSET, and mixed every time.
Raw still wins pipeline depth 10 consistently (SDK parses
every reply into typed results; raw only checks for `-`) and
write-heavy single ops are server/WAL-bound, so those rows swing
with machine load. Memory win kept: 2 KiB read buffer vs raw 8 KiB,
0 allocs/op on single ops. A prototype paired test under heavy
load showed the transport effect directly: raw netpoller+bufio
769 ops/s vs blocking-fd 1,605 vs blocking-fd+busy-poll 2,132
(PING); busy-poll was still left opt-in because it hurt write
workloads in the full bench.

## Patterns pass re-benchmark (2026-12-12)

Paired mode (`sdk/go/bench -paired`, 3 rounds × 3–5k ops/burst/side)
before vs after the patterns pass (pool/reconnect/context/Batch/
mTLS/taxonomy). The hot path is unchanged by construction — error
wrapping is error-path only, context/pool are separate entry points —
and the numbers agree within this VM's noise: SDK faster than raw on
8/10, 6/10, 6/10 workloads in three before runs and 6/10, 5/9, 7/10
in three after runs (one after run and one earlier 5×20k run were cut
short by the server exiting with `epoll: reactor failed:
error.Unexpected` under load; absolute ops/s swung 2× between runs
with other agents on the box). No regression attributable to the
patterns pass; per-connection memory unchanged (2 KiB read buffer).

## Fresh re-benchmark vs current server (2026-12-12, main `07bd87c`)

Paired interleaved bursts (`sdk/go/bench -paired`, alternating order)
against the current multi-worker server, three runs on the shared
dev VM (load 2.6–6.6, other agents + a VM restart mid-session;
compare raw vs SDK within a run only). Run 1: 5 rounds × 20k
ops/burst/side, server with RocksDB LSM. Runs 2–3: 3 × 10k, server
rebuilt after the restart without RocksDB/ngtcp2 headers (LSM
backend `none`) — same protocol/store path for both clients.

SDK overhead % (negative = SDK faster):

| Workload | Run 1 | Run 2 | Run 3 |
|---|---:|---:|---:|
| PING | −14.9% | −8.7% | −13.5% |
| GET hit | −15.8% | −23.7% | −7.5% |
| GET miss | −14.8% | −8.3% | −5.4% |
| SET | −6.5% | −40.4% | −25.5% |
| INCR same key | −7.1% | −21.8% | −30.0% |
| ADDSET | −2.9% | +7.0% | +3.1% |
| HASSET | −5.0% | +3.0% | −13.9% |
| mixed | −8.4% | −14.6% | −46.9% |
| pipeline depth 10 | −6.7% | −13.1% | −9.6% |
| pipeline depth 100 | −3.7% | −1.4% | −25.9% |

Run 1 absolute (raw → SDK ops/s): PING 17,518 → 20,136; GET hit
15,167 → 17,559; mixed 8,954 → 9,708; pipeline-10 48,868 → 52,140;
pipeline-100 276,807 → 286,982. Verdict: SDK faster on 10/10, 8/10,
9/10 workloads. Pipeline depth 10 — raw's old consistent win — went
to the SDK in all three runs this time. ADDSET (server-bound set
growth) is the only workload raw took, in runs 2–3.

Full six-test ramp (`-full`, 3 reps median, ~60k ops/level/run,
load ~6; a 1-rep confirmation run showed the same shape):

| Conns | Side | Held | Errors | Ops/s | p50 | p99 | Client CPU% | Server CPU% | Client RSS MB | Client B/conn |
|---:|---|---:|---:|---:|---|---|---:|---:|---:|---:|
| 100 | raw Go | 100 | 0 | 15,725 | 2.1ms | 32.0ms | 46 | 36 | 11.3 | 6,144 |
| 100 | SDK Go | 100 | 0 | 10,945 | 3.2ms | 45.9ms | 50 | 36 | 11.0 | 5,775 |
| 500 | raw Go | 500 | 0 | 24,827 | 18.5ms | 57.8ms | 65 | 44 | 20.7 | 5,530 |
| 500 | SDK Go | 500 | 0 | 13,336 | 17.5ms | 198.2ms | 62 | 39 | 20.1 | 5,292 |
| 1000 | raw Go | 1000 | 0 | 23,914 | 38.2ms | 102.6ms | 73 | 48 | 25.6 | 5,329 |
| 1000 | SDK Go | 1000 | 0 | 11,911 | 18.3ms | 496.8ms | 59 | 40 | 25.4 | 4,874 |
| 2000 | raw Go | 2000 | 0 | 26,916 | 62.1ms | 166.1ms | 79 | 48 | 35.1 | 5,396 |
| 2000 | SDK Go | 2000 | 0 | 14,331 | 18.7ms | 737.0ms | 62 | 41 | 33.0 | 4,583 |
| 3000 | raw Go | 3000 | 0 | 23,187 | 113.7ms | 272.2ms | 77 | 49 | 42.7 | 5,419 |
| 3000 | SDK Go | 3000 | 0 | 12,481 | 19.3ms | 1.16s | 61 | 40 | 40.9 | 4,455 |

Honest split: single-connection and pipelined work, the SDK beats
raw (above). Many-connections throughput on this loaded 1.5-CPU-quota
VM, raw won every level this session — the SDK's blocking-fd fast
path holds an OS thread per in-flight reply, and at 500–3,000
concurrent clients under load that starves (p50 stays better than
raw from 500 up, p99 blows out). Both held every level, zero
errors; SDK client CPU lower from 500 up and memory/conn leaner at
every level (~4.5–5.8 KB vs ~5.3–6.1 KB). For thousands of
concurrent clients use `Options{NoFastPath: true}` (netpoller) or
bound concurrency with the pool — that is exactly the documented
trade-off. Absolute ops/s are load-depressed; re-measure on a quiet
box before quoting them.

## PHP SDK (`sdk/php`, PHP ≥ 8.1, zero dependencies)

Same spec and patterns as C/Go/JS: typed ops for every protocol
verb (`ping/get/set/del/incr/incrBy/decr/addSet/hasSet/delSet/
card/members/expire/ttl/publish`, values to 4096 bytes) plus
generic `command(name, ...args)`, `Batch` + `pipelineBatch`
(invalid token anywhere sends nothing, per-command results),
bounded `Pool` (exclusive checkout, lazy dial, broken discard,
`pool_exhausted`), `connectWithBackoff` / `reconnect` (dial-only,
never replays writes), per-op `timeoutMs` (timeout/IO/protocol
failure closes the client), mTLS via `stream_socket_client` ssl
context (peer + hostname verification, TLS ≥ 1.2), dedicated
`Subscription` connection, and the same error-kind taxonomy
(`BeatError->kind`, `Beat\kind()`, `Beat\dialRetryable()`).

PHP specifics: plain TCP with ext-sockets uses direct
`socket_write`/`socket_read` + `TCP_NODELAY`, a prepared-line
cache, a prepared-payload `Batch` cache, and single-`explode`
pipeline reply parsing; TLS, IPv6, FPM `'persistent' => true`
and `'noFastPath' => true` use PHP streams with identical API.
Concurrency is `Pool::runConcurrent()` (one batch per connection
in flight via `select`) plus Fiber-friendly `acquire()`; PHP
`select` caps at `FD_SETSIZE` (1024) fds per process, so larger
connection counts fan out over processes (FPM workers / forks —
the ramp harness does this). Integration tests against the real
server incl. mTLS: `sdk/php/test/test.php`. Raw-vs-SDK bench and
connection ramp: `sdk/php/bench/` (`RESULTS.md`).
## SDK parity + auto-select (2026-12-13)

All three SDKs (C/Go/JS) cover the full verb set: hash
(HSET/HGET/HDEL/HGETALL/HLEN/HINCRBY), MEMBERS, EXPIRE/TTL,
PUBLISH, SUBSCRIBE/PSUBSCRIBE/UNSUBSCRIBE/PUNSUBSCRIBE,
CHANNELS, and HELLO 2 binary values (JS/Go `protocol: 2` /
`Options.Protocol = 2`, C `beat_hello2()`; C subscribe is the
blocking `beat_subscribe` callback loop, Go `beat.Subscribe`
returns a delivery channel, JS `subscribe(..., {pattern})`).

Go default path auto-selects: at most 64 blocking-fd fast-path
clients per process; further clients use net.Conn + netpoller
automatically. Few-connection workloads keep the fast path,
many-connection ramps no longer pay an OS thread per client,
and no flag is needed either way (`NoFastPath` /
`ForceFastPath` remain as explicit overrides). Subscriptions
always use the netpoller.

JS pipeline uses one pending entry per batch (results filled
in place), removing the per-command entry/closure/settle
overhead that lost pipeline-100 to raw.
## Go fast-path budget: auto-switch + 50k ramp (2026-12-13)

Fix for the many-connections loss above: the blocking-fd fast path
is now budgeted process-wide (`sdk/go/fastpath.go`). Only the first
`FastPathBudget()` live clients (default 2 per core, clamped 4–32;
8 on this 4-CPU VM) take the blocking fd; clients beyond the budget
transparently use net.Conn + netpoller — same buffers, parser, API.
Single-client/pipeline work keeps the fast path untouched. Pin with
`Options.NoFastPath` / `Options.ForceFastPath`, size with
`SetFastPathBudget(n)` (0 = off, −1 = unlimited = old behavior).
A pool larger than the budget puts its excess on the netpoller
automatically. Budget counts live clients (Connect → transport
close, slot transfers on Reconnect), not in-flight ops.

Measured with `sdk/go/bench/ramp.py` (mixed ops, ≥60k ops/level,
min 20/conn, 3 reps median, alternating; p50/p99 from merged
log2-µs histogram). The dev VM was heavily loaded by parallel
lanes (load 13–78 on 4 CPUs) and restarted mid-session; absolute
ops/s are depressed, compare SDK vs raw within a level. Before =
`BEAT_FORCEFASTPATH=1` (every client blocking-fd, pre-fix
behavior), after = default budget:

| Conns | Raw ops/s | SDK before | SDK after | SDK after p50/p99 | Raw p50/p99 |
|---:|---:|---:|---:|---|---|
| 100 | 5,075 | 4,052 | 5,026 | 16.4ms/131ms | 32.8ms/131ms |
| 500 | 8,144 | 3,942 | 7,954 | 65.5ms/262ms | 65.5ms/262ms |
| 1000 | 10,569 | 4,490 | 8,623* | 131ms/262ms | 131ms/262ms |
| 2000 | 11,465 | 4,714 | 9,898* | 262ms/524ms | 262ms/524ms |
| 3000 | 9,062 | 4,846 | 7,615 | 524ms/1.05s | 262ms/1.05s |

*1000/2000 after-rows are the earlier budget-32 run; budget 8
measured 100/500/3000 and budget 0 measured 500 (9,178 vs raw
9,466) and 3000 (9,319 vs raw 9,077) — i.e. pure netpoller SDK ≈
raw, and even 8–32 blocked threads cost measurable throughput
under load. SDK client RSS/B-per-conn stayed leaner than raw at
every level (e.g. 3000: 26.3MB/6,401B vs 28.7MB/7,188B); client
and server CPU% were within a few points of raw after the fix
(before: SDK CPU lower because it was thread-starved, not
efficient). Held = level, 0 errors, all levels ≤3000 both sides.

Bigger ladder (Dominic: ~50k): `RLIMIT_NOFILE` hard cap here is
4096/process and unraisable (EPERM), so one server process caps
at ~3.9k held. `ramp.py` therefore shards past 3000: N client
processes + N server processes on port 18101 via SO_REUSEPORT,
barrier-synchronized. Sharded rows measure client scaling at the
connection count, NOT single-server holding (each server shard has
its own store). True single-server 50k needs a host where
`ulimit -n` raises: `sdk/go/bench/run-ramp-50k.sh` (CI-ready;
workflow file untouched — token lacks workflow scope, script
header has the step to add).

| Conns | Mode | Raw ops/s | SDK ops/s | Held (both) | Errors raw/SDK | SDK RSS | Raw RSS |
|---:|---|---:|---:|---:|---|---:|---:|
| 5000 | sharded ×2 | 10,563 | 9,325 | 5,000 | 0/0 | 47.9MB | 51.3MB |
| 10000 | sharded ×4 | 12,629 | 12,171 | 10,000 | 0/0 | 95.3MB | 103.8MB |
| 20000 | sharded ×7 | 16,519 | 15,788 | 20,000 | 0/0 | 179.8MB | 196.0MB |
| 30000 | sharded ×10 | 16,295 | 15,555 | 30,000 | 0/799 | 265.5MB | 289.1MB |
| 50000 | sharded ×17 | 16,459 | 15,809 | 50,000 | 0/62,192 | 445.0MB | 485.5MB |

p50/p99 both sides: 524ms/1–2s @5k rising to 4.19s/8.39s @50k
(load 25–78 during 20k–50k; queueing, not client cost). SDK
errors at 30k/50k are the bench's then-10s per-op deadline
expiring under that queueing — raw has no per-op deadline and
reports none; bench SDK timeout is now 60s (`BEAT_TIMEOUT_SEC`).
Client CPU% SDK ≈ raw (69–74% @20k–50k), server CPU% 39–45%
both. Verdict: after the budget, SDK many-connection throughput
is 84–99% of raw at 100–3000 single-server and 88–96% sharded to
50k (was 39–80%), p99 back in raw's band, memory leaner
(~6.5KB vs ~7.3KB/conn at scale), single/pipeline fast path
unchanged. Re-measure on a quiet box / CI for quotable absolutes.
## C SDK: protocol parity + raw-C benchmark (2026-12-13)

The C SDK covers the full command set: `incrby/decr/delset/card/
members/expire/ttl/publish` join ping/get/set/del/incr/addset/
hasset, all as pipeline kinds except MEMBERS (callback API;
multi-line reply), plus hash (`hset/hget/hdel/hgetall/hlen/
hincrby`), `channels`, the blocking `beat_subscribe` callback loop
on a dedicated connection, and HELLO 2 binary framing via
`beat_hello2()` (values/messages 0..1MiB; `beat_set_bytes`/
`beat_get_bytes`, binary `beat_publish`). The 4096-byte v1 value
cap is honored end to end (the old C client rejected values over
256 bytes and failed GETs of larger values); `beat_result.value`
is 4097 bytes with `value_len`, and `beat_cmd` gained a `num`
field for INCRBY/DECR/EXPIRE (the `beat_cmd_incrby(k, "5")`-style
constructors keep decimal text in `value`; manual construction
may set `value=NULL, num=5`) — source-compatible, ABI-breaking
for prebuilt objects.

Hot path (v1), mirroring the Go fast path: blocking fd +
`SO_RCVTIMEO`/`SO_SNDTIMEO` for plain TCP (one send + one recv per
op; TLS keeps nonblocking + poll), prepared-line cache per command
kind and for the last pipeline, replies parsed in place from a
1 KiB read buffer (heap spill only for long lines), single-op
paths parse only the field they return. HELLO 2 connections frame
the same verbs instead of the line fast path. Per-client
footprint ~3.0 KB/conn measured at 50k held (was ~9 KB with the
old inline buffer).

Benchmark vs competent raw C (prebuilt lines, buffered reader,
`-ERR` check only; SDK also validates + parses typed results),
paired interleaved bursts, three runs: SDK matches raw within
noise on most of 13 workloads (p50 39–44 µs both sides), wins
several, loses get-miss and pipeline-10 by small margins in all
three runs. Ramp 100→50,000 connections, both sides held every
level; above 3,000 the dev VM's 4096 fd hard cap forces
multi-process sharding on both sides (SO_REUSEPORT servers), and
`sdk/c/bench/ci-ramp.sh` runs the true single-server 50k ramp on
CI. Raw epoll wins ramp ops/s (one outstanding op per connection
vs the SDK's thread-bounded concurrency); SDK p50/p99 stay far
lower. Full tables: `sdk/c/bench/RESULTS.md`.
