# Beat wire protocol

The exact client protocol every implementation lane (Zig raw, Zig VM,
Erlang reference, SDKs) must match byte for byte. The Erlang reference
in `apps/erlang` implements this spec; where an implementation cannot
match an edge, it must say so in its own docs instead of silently
diverging.

Two protocol versions share one port. **v1** is the original line
protocol. **v2** (`HELLO 2`) is length-prefixed binary framing with
binary-safe values up to 1 MiB. A connection starts in v1 and may
upgrade once; there is no downgrade. Every command below exists in
both versions unless noted; v1 argument limits are the tighter ones.

## Transport and framing (v1)

- TCP (optionally TLS/mTLS; the protocol bytes are identical).
- One command per line, terminated by `\n`. A trailing `\r` before the
  `\n` is stripped (`\r\n` accepted).
- Maximum line length: **8192 bytes excluding the terminator**. A
  longer line gets `-ERR line too long` and the server closes the
  connection. A client streaming without a newline is cut off the
  same way.
- Commands are uppercase ASCII, exact match (`ping` is unknown).
  Arguments are separated by spaces; multiple, leading and trailing
  spaces are tolerated. Tabs are not separators.
- Pipelining is allowed. Replies are sent in command order, except
  pub/sub deliveries (`! ...`), which may interleave between replies
  on a subscribed connection.
- Tokens (keys, channels, set members, hash fields, patterns):
  printable ASCII `0x21`–`0x7E` (no spaces), **1–256 bytes**.
- Values (`SET`/`HSET` value, `PUBLISH` message): printable ASCII
  `0x21`–`0x7E` (no spaces), **1–4096 bytes**.
- Clients must read lines of at least 4097 bytes (`$` + a 4096-byte
  value) and, for `MEMBERS`/`HGETALL`/`CHANNELS`, read `n` further
  lines after the `*n` header.

## HELLO and binary framing (v2)

`HELLO`, `HELLO 1` → `+HELLO 1`, connection stays in v1.
`HELLO 2` → `+HELLO 2`, and **every following byte in both
directions is framed** (the `+HELLO 2` reply itself is still a v1
line). Any other version → `-ERR unsupported protocol version`,
connection stays in v1. `HELLO` inside v2 is an unknown command
(no downgrade).

Request frame:

```
u32be payload_len          1 .. 1052672 (1 MiB + 4 KiB)
payload:
  u8 argc                  1 .. 8 (command name + arguments)
  argc × { u32be len, len bytes }
```

Argument 0 is the command name (uppercase ASCII, exact match, same
verbs as v1). Keys/channels/members/fields/patterns keep the v1
token rule (printable ASCII, 1–256 bytes). Values/messages are
**arbitrary bytes, 0–1048576 bytes** (empty is legal in v2 only).
Integer arguments are the same decimal text as v1. Pipelining
frames is allowed; replies are in command order except `!`
deliveries, which may interleave.

Reply frame: `u32be payload_len`, then payload = 1 type byte + body:

| Type | Body | Meaning |
|---|---|---|
| `+` | status bytes | `PONG`, `OK`, `OK 2` (subscriptions on this connection) |
| `-` | error bytes | full `ERR ...` text, same strings as v1 after the `-` |
| `:` | i64 big-endian | integer reply |
| `$` | u32be len + bytes, or len `0xFFFFFFFF` | bulk value, or null |
| `*` | u32be count, then count × (u32be len + bytes) | array (`MEMBERS`, `HGETALL`, `CHANNELS`) |
| `!` | u32be chan_len + channel + u32be msg_len + msg | async pub/sub delivery |

A malformed frame (argc 0 or >8, an argument overrunning the
payload, trailing bytes) gets a `-` frame `ERR malformed frame`
and the server closes the connection. A payload_len over the cap
gets `ERR frame too large` and close. These are the v2 analogues
of line-too-long; every other error keeps the connection open.

Reading a value that v1 cannot represent (empty, over 4096 bytes,
or containing bytes outside `0x21`–`0x7E`) over a v1 connection —
`GET`, `HGET`, or any field of `HGETALL` — fails the whole command
with `-ERR value requires HELLO 2`. The value itself is unaffected.

## Reply types (v1)

| Prefix | Meaning | Examples |
|---|---|---|
| `+` | status | `+PONG`, `+OK`, `+OK 2` (subscriptions on this connection) |
| `-ERR ` | error, connection stays open unless noted | `-ERR unknown command` |
| `:` | integer (signed 64-bit) | `:42`, `:-7`, `:-2` |
| `$` | bulk string, no length prefix (tokens cannot contain spaces or newlines, so the line is unambiguous) | `$bar`, `$-1` = no such value |
| `*` | array header: `*<n>` then exactly `n` `$<item>` lines | `*2` / `$a` / `$b`, `*0` |
| `!` | async pub/sub delivery | `! news hello` |

## Commands

| Command | Reply | Notes |
|---|---|---|
| `HELLO [version]` | `+HELLO 1` / `+HELLO 2` | v1 only; see above |
| `PING` | `+PONG` | |
| `SET key value` | `+OK` | clears any expiry on `key` |
| `GET key` | `$value` or `$-1` | |
| `DEL key` | `:1` / `:0` | deletes the whole key (all namespaces + expiry); `:1` iff it existed |
| `INCR key` | `:<n>` | same as `INCRBY key 1` |
| `INCRBY key delta` | `:<n>` | `delta` signed 64-bit, may be negative or 0 |
| `DECR key` | `:<n>` | same as `DECR key 1` |
| `DECR key delta` | `:<n>` | `delta` is a non-negative magnitude, 0 to 2^63−1 |
| `ADDSET key member` | `+OK` | |
| `HASSET key member` | `:1` / `:0` | |
| `DELSET key member` | `:1` / `:0` | `:1` iff the member was present and removed |
| `CARD key` | `:<n>` | number of present members; 0 if no set |
| `MEMBERS key` | `*<n>` + `n` `$member` lines | sorted bytewise ascending; `*0` if no set |
| `HSET key field value` | `:1` / `:0` | `:1` iff the field is new |
| `HGET key field` | `$value` or `$-1` | |
| `HDEL key field` | `:1` / `:0` | `:1` iff the field existed; last field removes the hash |
| `HGETALL key` | `*<2n>` + field/value lines | flat field,value pairs, fields sorted bytewise; `*0` if no hash |
| `HLEN key` | `:<n>` | number of fields; 0 if no hash |
| `HINCRBY key field delta` | `:<n>` | exact new field value; missing field starts at 0 |
| `EXPIRE key seconds` | `:1` / `:0` | `seconds` 0–2147483647; `:1` iff the key exists; 0 deletes the key immediately |
| `TTL key` | `:<n>` | `-2` no such key, `-1` exists with no expiry, else seconds remaining rounded up (a live key never reports 0) |
| `PUBLISH channel msg` | `:<n>` | `n` = local subscribers the message was queued to |
| `SUBSCRIBE channel` | `+OK <n>` | `n` = subscriptions (exact + pattern) held by this connection after subscribing |
| `PSUBSCRIBE pattern` | `+OK <n>` | glob pattern, see Pub/sub |
| `UNSUBSCRIBE channel` | `+OK <n>` | removing a subscription not held is a no-op, still `+OK <n>` |
| `PUNSUBSCRIBE pattern` | `+OK <n>` | same |
| `CHANNELS [pattern]` | `*<n>` + `n` `$channel` lines | channels with ≥1 exact subscriber, sorted; default pattern `*` |
| `QUIT` | *(no reply, connection closes)* | |
| `CRASH` | *(no reply, connection closes)* | diagnostic: kills only this connection's handler |

Integer arguments are decimal, optional leading `-`, digits only: no
`+` sign, no leading zeros (`007` is an error, `0` and `-0` are 0).

## Semantics

### Namespaces

One key holds up to four independent namespaces — a string value
(`SET`/`GET`), a counter (`INCR`/`INCRBY`/`DECR`), a set
(`ADDSET`/`HASSET`/`DELSET`/`CARD`/`MEMBERS`) and a hash
(`HSET`/`HGET`/`HDEL`/`HGETALL`/`HLEN`/`HINCRBY`) — plus one
optional expiry deadline. There are no type errors: `SET k v` then
`INCR k` leaves `GET k` returning `$v` and the counter at 1. `DEL`
and `EXPIRE`/`TTL` act on the whole key: a key "exists" if any
namespace is present. `SET` clears the expiry but not the counter,
set or hash; every other mutation preserves an existing expiry.
`INCRBY k 0` / `DECR k 0` creates the counter and `HINCRBY k f 0`
creates the hash field (the key then exists); read-only commands
and failed `DELSET`/`HDEL`/`EXPIRE` create nothing.

### Counters

Signed 64-bit totals; a missing counter starts at 0 and may go
negative. If a result would leave signed-64-bit range, the command
fails with `-ERR increment or decrement would overflow` and nothing
changes. On replicated nodes the counter is a PN-Counter (per-node
positive/negative halves, merged by pointwise max), so concurrent
increments and decrements on different nodes both survive merge.
Known edge: each node's cumulative positive (or negative) movement is
also capped at 2^63−1, so after more than that much same-direction
movement on one node, further movement in that direction reports
overflow even if the total is in range. A non-replicated
implementation with a plain integer will differ only in that edge.

### Sets

Observed-remove sets on replicated nodes: `DELSET` removes the member
as observed by this node; a concurrent `ADDSET` of the same member on
another node wins over the remove. Re-adding a removed member works.
`CARD`/`MEMBERS` reflect present members only.

### Hashes

Field values are byte strings like `SET` values (v1: printable
1–4096; v2: binary 0–1 MiB). `HINCRBY` is exact on the node that
executes it: the field must hold a strict decimal i64 (the integer
argument syntax above) or be absent; anything else fails with
`-ERR hash value is not an integer` and changes nothing; overflow
of the i64 result fails with the counter overflow error and
changes nothing. The reply is the exact new value — no read-back
approximation. Replication carries the resulting field value
(last-writer-wins per field, like `SET`), so two nodes running
`HINCRBY` on the same field concurrently converge to one node's
result, not the sum; sequential use (the presence-counter shape)
is exact everywhere once replicated. `HDEL` replicates as a field
tombstone-free delete: a concurrent `HSET` of the same field on
another node may resurrect it under anti-entropy, same best-effort
shape as expiry.

### Expiry

`EXPIRE` sets a wall-clock deadline `seconds` from now, replacing any
previous deadline. After the deadline the key is absent for every
command (`GET` → `$-1`, `TTL` → `:-2`, `DEL` → `:0`, `CARD` → `:0`,
`MEMBERS` → `*0`, `HLEN` → `:0`, `HGETALL` → `*0`, `EXPIRE` → `:0`),
and the next mutation recreates it from scratch — expired
counter/set/hash state never resurrects locally.
Whether removal is lazy or swept is not observable. Deadlines
replicate as absolute wall-clock instants, so peers expire the key at
the same moment modulo clock skew. Limits: a peer that never received
the `EXPIRE` (down or partitioned) can resurrect the key through
anti-entropy after it expires elsewhere, and a `SET` that arrives at a
peer after the `EXPIRE` it preceded clears the deadline there.
Expiry is therefore best-effort across nodes, exact on one node.

### Pub/sub

`SUBSCRIBE`/`PSUBSCRIBE` are per connection, idempotent per
channel/pattern, and last until `UNSUBSCRIBE`/`PUNSUBSCRIBE` or the
connection closes. A subscribed connection may still run every
other command. Deliveries are `! <channel> <msg>` lines (v1) or
`!` frames (v2); a pattern delivery carries the concrete channel,
not the pattern. One publish delivers **at most one copy per
connection**, even if an exact subscription and a matching pattern
subscription both match. A subscribed publisher receives its own
message. The `PUBLISH` count is the number of **local** subscribers
queued to, including the publisher if subscribed; remote delivery
is not counted (the publisher cannot wait for peers).

Patterns are globs over the channel name: `*` matches any run
(including empty), `?` one byte, `[abc]` / `[a-z]` / `[^abc]` a
byte class, `\` escapes the next byte. An unterminated `[` or a
trailing `\` is `-ERR invalid pattern`.

Cross-node: on a replicated deployment `PUBLISH` is forwarded to
every peer node and delivered to that node's subscribers,
at-most-once per node (origin + sequence dedupe), with no
persistence: a message published before a subscription, to a
channel with no subscribers, or while a peer is down is gone for
that peer. Messages over 49152 bytes are delivered locally only
(the gossip datagram cap); v1 messages (≤4096) always forward.
A binary message that v1 cannot represent is not delivered to v1
subscribers and does not count them; v2 subscribers receive it
verbatim. `CHANNELS` merges this node's channels with peers'
announced channels (announced periodically, expiring ~15 s after
a peer goes silent), so process discovery works across nodes;
pattern-only subscriptions do not create channels. Channel
names v1 cannot represent (announced by a peer) are omitted
from `CHANNELS` rather than emitted raw. One connection holds
at most 10,000 subscriptions (exact + pattern, matching v2).

## Errors

Exact strings; the connection stays open after every error except
line-too-long / malformed-frame / frame-too-large. The offending
input is never reflected back. In v2 the same text rides in a `-`
frame (`ERR ...`).

| Condition | Reply |
|---|---|
| Empty line (or spaces only) | `-ERR empty command` |
| Unknown command (including lowercase) | `-ERR unknown command` |
| Wrong argument count | `-ERR wrong number of arguments for <CMD>` |
| Key/channel/member/field/pattern not printable ASCII 1–256 bytes | `-ERR key must be printable ASCII, 1-256 bytes` |
| Value/message not printable ASCII 1–4096 bytes (v1) | `-ERR value must be printable ASCII, 1-4096 bytes` |
| Value/message over 1048576 bytes (v2) | `-ERR value must be 0-1048576 bytes` |
| Value/member not representable in v1 on `GET`/`HGET`/`HGETALL`/`MEMBERS` | `-ERR value requires HELLO 2` (whole command fails, no partial reply) |
| `MEMBERS`/`HGETALL`/`CHANNELS` reply over 4 MiB | `-ERR reply too large` (use v2 paging / negotiated frame cap) |
| 10,001st subscription on one v1 connection | `-ERR too many subscriptions` |
| Integer argument malformed or outside signed 64-bit | `-ERR value is not an integer or out of range` |
| `DECR` with a negative delta | `-ERR decrement delta must not be negative` |
| `EXPIRE` seconds negative or above 2147483647 | `-ERR invalid expire time` |
| Counter/`HINCRBY` result outside signed 64-bit | `-ERR increment or decrement would overflow` |
| `HINCRBY` on a non-integer field | `-ERR hash value is not an integer` |
| Pattern with unterminated `[` or trailing `\` | `-ERR invalid pattern` |
| `HELLO` with an unsupported version | `-ERR unsupported protocol version` |
| Line over 8192 bytes | `-ERR line too long`, then the server closes the connection |
| Malformed v2 frame | `-` frame `ERR malformed frame`, then close |
| v2 frame over 1052672 bytes | `-` frame `ERR frame too large`, then close |

## Example (v1)

```
> SET greeting hello
< +OK
> HSET room:1 count 2
< :1
> HINCRBY room:1 count 3
< :5
> HGETALL room:1
< *2
< $count
< $5
> PSUBSCRIBE news:*
< +OK 1
> PUBLISH news:tech hello
< :1
< ! news:tech hello
> CHANNELS
< *0
> SUBSCRIBE news:tech
< +OK 2
> CHANNELS news:*
< *1
< $news:tech
```

## Example (v2, hex)

```
> HELLO 2\n
< +HELLO 2\n
> 00000015 03 00000003 SET 00000001 k 00000004 00ff0a0d   (frame)
< 00000003 2b 4f4b                                          (+OK)
> 0000000d 02 00000003 GET 00000001 k
< 00000009 24 00000004 00ff0a0d                             ($ + 4 bytes)
```
