# Beat wire protocol

Two protocol versions share one port. **v1** is the line protocol
below. **v2** is the binary opcode protocol in
[protocol-v2.md](protocol-v2.md) (frozen v2.2.1: 8-byte header,
HELLO negotiation, BATCH/QUIET/PUSH, durability L0–L3). The interim
verb-frame v2 an earlier draft of this file described is **not
served** — `HELLO 2` upgrades to the binary protocol, whose HELLO
reply is a binary frame, not a `+HELLO 2` line.

## v1 transport and framing

- TCP (optionally TLS/mTLS; protocol bytes identical).
- One command per line, `\n`-terminated (`\r\n` accepted).
  Max line **8192 bytes** excluding terminator; longer gets
  `-ERR line too long` and the server closes the connection.
- Commands uppercase ASCII, exact match. Arguments space-separated
  (multiple/leading/trailing spaces tolerated; tabs are not).
- Pipelining allowed; replies in command order, except pub/sub
  deliveries (`! ...`), which may interleave on a subscribed
  connection.
- Tokens (keys, channels, members, fields, patterns): printable
  ASCII `0x21`–`0x7E`, **1–256 bytes**.
- Values (`SET`/`HSET` value, `PUBLISH` message): printable ASCII
  `0x21`–`0x7E`, **1–4096 bytes**. Binary/empty/>4096-byte values
  need v2 (max value 1 MiB); reading one over v1 fails the whole
  command with `-ERR value requires HELLO 2`.

Reply prefixes: `+` status, `-ERR ` error (connection stays open
unless noted), `:` i64, `$` bulk (`$-1` = absent), `*n` array
header + n `$` lines, `!` pub/sub delivery.

## v1 commands

| Command | Reply | Notes |
|---|---|---|
| `HELLO [1]` | `+HELLO 1` | stays v1 |
| `HELLO 2` | binary HELLO reply frame | upgrades to v2, no downgrade; refused with `-ERR ...` if the connection holds v1 subscriptions |
| `PING` | `+PONG` | |
| `SET key value` | `+OK` | clears expiry on `key` |
| `GET key` | `$value` / `$-1` | value namespace, else counter decimal |
| `DEL key` | `:1` / `:0` | whole key (all namespaces + expiry) |
| `INCR key` / `INCRBY key delta` | `:<n>` | delta i64, may be negative/0 |
| `DECR key [delta]` | `:<n>` | delta non-negative magnitude |
| `ADDSET key member` | `+OK` | |
| `HASSET key member` | `:1` / `:0` | |
| `DELSET key member` | `:1` / `:0` | |
| `CARD key` | `:<n>` | |
| `MEMBERS key` | `*n` + `$member` lines | sorted ascending |
| `HSET key field value` | `:1` new / `:0` | |
| `HGET key field` | `$value` / `$-1` | |
| `HDEL key field` | `:1` / `:0` | |
| `HGETALL key` | `*2n` field/value lines | fields sorted |
| `HLEN key` | `:<n>` | |
| `HINCRBY key field delta` | `:<n>` | exact; field must be decimal i64 or absent |
| `EXPIRE key seconds` | `:1` / `:0` | seconds 0–2147483647; 0 deletes now |
| `TTL key` | `:<n>` | `-2` absent, `-1` no expiry, else seconds remaining rounded up |
| `PUBLISH channel msg` | `:<n>` | n = local subscribers queued to |
| `SUBSCRIBE channel` / `PSUBSCRIBE pattern` | `+OK <n>` | n = subscriptions on this connection |
| `UNSUBSCRIBE channel` / `PUNSUBSCRIBE pattern` | `+OK <n>` | not-held is a no-op |
| `CHANNELS [pattern]` | `*n` + `$channel` lines | exact-subscriber channels, sorted |
| `QUIT` / `CRASH` | *(close, no reply)* | CRASH is diagnostic: kills only this connection |

Integer arguments: decimal, optional leading `-`, digits only, no
`+`, no leading zeros (`007` errors; `0`/`-0` are 0).

## Semantics

One key holds independent value / counter / set / hash namespaces
plus one expiry. No type errors: `SET k v` then `INCR k` leaves
`GET k` = `$v`, counter 1. `DEL`/`EXPIRE`/`TTL` act on the whole
key. `SET` clears expiry only; other mutations preserve it.
Counters are i64 (PN-Counter when replicated); overflow fails with
`-ERR increment or decrement would overflow`, nothing changes.
Sets are observed-remove when replicated. Hash replication is
last-writer-wins per field. Expiry is exact on one node,
best-effort across nodes (absolute deadlines replicate; a peer
that missed the `EXPIRE` can resurrect via anti-entropy).

> **TTL cap — read this:** v2 `ttl_ms` (SETEX / ADDSETEX / EXPIRE)
> is **1 … 2147483647 ms ≈ 24.8 days max**. It is an i64 on the
> wire but capped at 2³¹−1 by spec §23; SDKs reject larger values
> locally and the server rejects them as malformed. For longer
> retention, refresh the TTL or store without expiry. (v1
> `EXPIRE` seconds has the same numeric cap, ≈68 years.)

## Durability

v1 mutation replies barrier to WAL-written (L2) before sending:
an acked v1 write survives process SIGKILL. v2 writes pick a
level per op (default L2): **L0** `APPLIED_MEMORY` and **L1**
`WAL_BUFFERED` ack without waiting for the kernel write — the WAL
background thread writes buffered records within ~2 ms, so they
are lost only if the process dies inside that window; **L2**
`WAL_WRITTEN` waits for the kernel write (survives SIGKILL);
**L3** `WAL_FSYNCED` waits for fdatasync (survives power loss).
A batch barriers to its highest level. Write replies report the
achieved level (never below requested). `--no-wal` is L0-only.
Detail: [protocol-v2.md](protocol-v2.md#durability-spec-19).

## Pub/sub

Per-connection, idempotent, at most one copy per connection even
when exact + pattern both match; a subscribed publisher receives
its own message. Patterns are globs (`*`, `?`, `[abc]`, `[a-z]`,
`[^abc]`, `\` escape). Cross-node delivery is at-most-once, no
persistence. One connection holds at most 10,000 subscriptions.

**Slow subscribers get a GAP, then disconnect — never a silent
drop.** Queued+unsent push bytes are capped per connection
(`--push-queue-bytes`, default 16 MiB) and globally across all
connections (`--push-total-bytes`, default 256 MiB, the memory
bound that makes the larger per-connection cap safe at 200k held
sockets; live accounting in STATS `push_inflight_bytes`,
`push_overflows_total`, `push_gaps_total`). The old fixed caps
(256 KiB queued / 1 MiB unsent) disconnected a JS subscriber
mid-burst — 50k × 100 B is ~6.4 MB per subscriber — while Redis
buffered the burst in RAM and delivered it; 16 MiB holds that
burst. On overflow the server queues a GAP push behind
everything already accepted (v2: same channel/epoch, seq one
past the first dropped message, payload marker
`\x00beat-gap\x00`; v1: `-ERR slow consumer...` line), flushes
it, then closes. JS/Python SDKs route the GAP push to
`onGap`/`on_gap` only (never push handlers), so loss is visible
and countable from the seq delta before the close. Publishers
never block on a slow subscriber; `PUBLISH` counts only
subscribers actually queued to. Server pacing drains and sends
deliveries mid-round during publish bursts, so a fast
subscriber is not overflowed by burst size alone.

## Errors (v1, exact strings)

| Condition | Reply |
|---|---|
| Empty line | `-ERR empty command` |
| Unknown/lowercase command | `-ERR unknown command` |
| Wrong argument count | `-ERR wrong number of arguments for <CMD>` |
| Token not printable ASCII 1–256 | `-ERR key must be printable ASCII, 1-256 bytes` |
| Value/message not printable ASCII 1–4096 | `-ERR value must be printable ASCII, 1-4096 bytes` |
| Value not representable in v1 | `-ERR value requires HELLO 2` |
| `MEMBERS`/`HGETALL`/`CHANNELS` reply over 4 MiB | `-ERR reply too large` |
| 10,001st subscription | `-ERR too many subscriptions` |
| Integer malformed / out of i64 | `-ERR value is not an integer or out of range` |
| `DECR` negative delta | `-ERR decrement delta must not be negative` |
| `EXPIRE` seconds out of range | `-ERR invalid expire time` |
| Counter/`HINCRBY` overflow | `-ERR increment or decrement would overflow` |
| `HINCRBY` on non-integer field | `-ERR hash value is not an integer` |
| Bad pattern | `-ERR invalid pattern` |
| `HELLO` unsupported version | `-ERR unsupported protocol version` |
| Line over 8192 bytes | `-ERR line too long`, then close |

## Example (v1)

```
> SET greeting hello
< +OK
> HINCRBY room:1 count 3
< :3
> SUBSCRIBE news:tech
< +OK 1
> PUBLISH news:tech hello
< :1
< ! news:tech hello
```
