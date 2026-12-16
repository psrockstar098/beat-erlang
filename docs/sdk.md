# SDK design

Client libraries for the Beat protocol. Layout: `sdk/<lang>/`, one
README + example + tests per SDK, identical API shape and semantics
across languages, conformance-style tests against a mock and the
real server.

**In tree now: JS/TS (`sdk/js`) and Python (`sdk/python`) only.**
SDKs ship in waves — JS/TS + Python now; next PHP + Java, then
Go + Ruby, then C# + Erlang/Elixir. The later-wave SDKs were removed
from the tree on 2026-12-13 and archived (code intact in git
history); they return in that sequence, re-verified against this
spec before they ship again. Zig is the server/library (`zig/`) —
there is no Zig client SDK and no C SDK. Benchmark/design records
for archived SDKs live in git history, not here: this page describes
only what ships.

| SDK | Path | Runtime | v1 | Protocol v2.2.1 |
|---|---|---|---|---|
| JS/TS | [`sdk/js`](../sdk/js) | Node ≥ 18, Bun; zero deps | `beat-js` | `beat-js/v2` |
| Python | [`sdk/python`](../sdk/python) | Python ≥ 3.9, sync + asyncio; stdlib only | `beat` | `beat_protocol` (alias `beat_v2`) |

## Protocol (exact)

TCP, line-delimited, one-line replies. Default port 5555.
Full spec: [protocol.md](protocol.md); binary v2:
[protocol-v2.md](protocol-v2.md).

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
| `HELLO 2` | binary HELLO reply frame, then v2 opcode framing (protocol-v2.md) |
| `QUIT` | *(no reply, connection closes)* |

Errors: `-ERR <message>`. Tokens (key/member/channel/field/pattern):
printable ASCII `0x21..0x7e`, no spaces, max 256 bytes. v1 values and
messages: printable, 1–4096 bytes. Max line 8192 bytes
(`-ERR line too long`, connection closed). Counters read via `GET`
as decimal. v2 framing lifts values/messages to
0–1048576 arbitrary bytes (empty legal); v1 reads of binary values
reply `-ERR value requires HELLO 2`. No auth in the v1 protocol;
mTLS is a server option and both SDKs support it as clients.

## API shape (both SDKs)

```
connect(host, port, timeout) -> client
ping()            -> ok
get(key)          -> value | nil        (JS null, Python None)
set(key, value)   -> ok
del/delete(key)   -> bool (existed)
incr(key)         -> int64 total
addset/hasset/delset/card/members, incrby/decr, expire/ttl, publish
hset/hget/hdel/hgetall/hlen/hincrby, channels(pattern?)
command(name, ...) -> any verb, generic reply parse
subscribe(channel|pattern) -> delivery stream (dedicated conn)
pipeline(cmds) / Batch -> per-command results, in order
close()

Patterns (same semantics in both):
pool(size)        -> bounded checkout for concurrent callers
connect-with-backoff / reconnect -> redial only, never replay writes
timeout / AbortSignal (JS)       -> per-operation bound
tls options       -> mTLS client
```

JS names are camelCase (`addSet`, `pipelineBatch`,
`connectWithBackoff`); Python names are snake_case (`addset`,
`pipeline_batch`, `connect_with_backoff`) with sync `Client`/`Pool`
and asyncio `AsyncClient`/`AsyncPool` twins. Per-SDK detail:
[`sdk/js/README.md`](../sdk/js/README.md),
[`sdk/python/README.md`](../sdk/python/README.md).

## Principles

- **Typed errors**: invalid token (client-side, before sending),
  server `-ERR` (message preserved), connection/IO, timeout, closed,
  protocol, pool-exhausted, TLS, canceled. Same `kind` strings in
  both SDKs; `kind(err)` / `beat.kind(err)` classifies,
  `dialRetryable` / `beat.dial_retryable` says whether redialing is
  worth it. Redialing is never a reason to replay a write.
- **No hidden retries.** A failed write may or may not have applied;
  the SDK says so instead of silently retrying. Reconnect is
  explicit and opt-in and retries *dialing only* (bounded backoff);
  whether to re-issue the failed operation is the caller's decision.
- **Pipelining first-class**: one write, N replies read in order
  (server guarantees per-connection FIFO). An invalid token anywhere
  in a pipeline/batch means nothing is sent. Partial failure reports
  per-command outcomes for what arrived.
- **Timeouts** bound connect and each operation (deadline, not
  per-byte). A mid-operation timeout/abort kills the connection —
  the reply stream can no longer be trusted to be in sync — and the
  next operation needs a reconnect. A pre-aborted JS operation
  sends nothing.
- **Validation mirrors the server**, so bad tokens fail locally
  with a typed error instead of a round trip. A command the server
  build lacks surfaces its `-ERR` as a server error, never a local
  fake result.
- **Concurrency model differs by runtime, contract does not.** One
  connection per client. A JS `Client` and a Python `AsyncClient`
  accept concurrent calls: they queue FIFO and writes coalesce per
  tick into one socket write (auto-pipeline). A Python sync
  `Client` is not thread-safe. In all cases `Pool` bounds
  connections with exclusive checkout; broken pooled clients are
  discarded and replaced lazily, and the pool never retries an
  operation. Pub/sub always uses a dedicated connection — pushes
  would desync a request/response client.

## Protocol v2.2.1 clients

Both SDKs ship a protocol client (`beat-js/protocol`, alias `beat-js/v2`; `beat_protocol`, alias `beat_v2`): binary
framing, HELLO negotiation with directional limits, BATCH envelope,
QUIET, PUSH with per-channel seq/epoch, extension TLVs for
durability L0–L3 / deadline / idempotency, structured errors with
`execution_state` (`NOT_EXECUTED` / `MAYBE_COMMITTED` /
`EXECUTED_PARTIAL` / `EXECUTED_FAILED`). One client per SDK: the v1 line-protocol
clients were removed 2026-12-16 (server still serves v1 for other
clients); `connectAuto`/`connect_auto` are aliases of the protocol
connect, with no fallback. BATCH is an envelope
with one WAL barrier, **not** a transaction. AUTH is refused over
plaintext unless explicitly allowed for loopback dev. Spec:
[protocol-v2.md](protocol-v2.md).

## Why no shared core

TigerBeetle shares a C core because its protocol and client logic
are complex. Ours is one line in, one line out (v2: one frame in,
one frame out): each SDK is native and dependency-free. This spec
plus identical test vectors keep the two SDKs in lockstep; a
returning wave SDK must pass the same vectors before it ships.

## Benchmarks

Per-SDK raw-vs-SDK numbers live with the SDK that produced them —
compare within one run only, and read the limits stated there
(fd caps, mock vs real server):

- JS: [`sdk/js/bench/RESULTS-audit2-2026-12-14.md`](../sdk/js/bench/RESULTS-audit2-2026-12-14.md)
- Python: [`sdk/python/bench/RESULTS-audit2-2026-12-14.md`](../sdk/python/bench/RESULTS-audit2-2026-12-14.md)
