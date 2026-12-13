# Beat wire protocol

The exact client protocol every implementation lane (Zig raw, Zig VM,
Erlang reference, SDKs) must match byte for byte. The Erlang reference
in `apps/erlang` implements this spec; where an implementation cannot
match an edge, it must say so in its own docs instead of silently
diverging.

## Transport and framing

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
- Tokens (keys, channels, set members): printable ASCII `0x21`–`0x7E`
  (no spaces), **1–256 bytes**.
- Values (`SET` value, `PUBLISH` message): printable ASCII
  `0x21`–`0x7E` (no spaces), **1–4096 bytes**.
- Clients must read lines of at least 4097 bytes (`$` + a 4096-byte
  value) and, for `MEMBERS`, read `n` further lines after the header.

## Reply types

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
| `PING` | `+PONG` | |
| `SET key value` | `+OK` | value 1–4096 bytes; clears any expiry on `key` |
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
| `EXPIRE key seconds` | `:1` / `:0` | `seconds` 0–2147483647; `:1` iff the key exists; 0 deletes the key immediately |
| `TTL key` | `:<n>` | `-2` no such key, `-1` exists with no expiry, else seconds remaining rounded up (a live key never reports 0) |
| `PUBLISH channel msg` | `:<n>` | `n` = local subscribers the message was queued to; msg 1–4096 bytes |
| `SUBSCRIBE channel` | `+OK <n>` | `n` = subscriptions held by this connection after subscribing |
| `QUIT` | *(no reply, connection closes)* | |
| `CRASH` | *(no reply, connection closes)* | diagnostic: kills only this connection's handler |

Integer arguments are decimal, optional leading `-`, digits only: no
`+` sign, no leading zeros (`007` is an error, `0` and `-0` are 0).

## Semantics

### Namespaces

One key holds up to three independent namespaces — a string value
(`SET`/`GET`), a counter (`INCR`/`INCRBY`/`DECR`) and a set
(`ADDSET`/`HASSET`/`DELSET`/`CARD`/`MEMBERS`) — plus one optional
expiry deadline. There are no type errors: `SET k v` then `INCR k`
leaves `GET k` returning `$v` and the counter at 1. `DEL` and
`EXPIRE`/`TTL` act on the whole key: a key "exists" if any namespace
is present. `SET` clears the expiry but not the counter or set; every
other mutation preserves an existing expiry. `INCRBY k 0` / `DECR k 0`
creates the counter (the key then exists); read-only commands and
failed `DELSET`/`EXPIRE` create nothing.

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

### Expiry

`EXPIRE` sets a wall-clock deadline `seconds` from now, replacing any
previous deadline. After the deadline the key is absent for every
command (`GET` → `$-1`, `TTL` → `:-2`, `DEL` → `:0`, `CARD` → `:0`,
`MEMBERS` → `*0`, `EXPIRE` → `:0`), and the next mutation recreates it
from scratch — expired counter/set state never resurrects locally.
Whether removal is lazy or swept is not observable. Deadlines
replicate as absolute wall-clock instants, so peers expire the key at
the same moment modulo clock skew. Limits: a peer that never received
the `EXPIRE` (down or partitioned) can resurrect the key through
anti-entropy after it expires elsewhere, and a `SET` that arrives at a
peer after the `EXPIRE` it preceded clears the deadline there.
Expiry is therefore best-effort across nodes, exact on one node.

### Pub/sub

`SUBSCRIBE` is per connection, idempotent per channel (subscribing
twice is one subscription, one copy of each message), and lasts until
the connection closes — there is no `UNSUBSCRIBE`. A subscribed
connection may still run every other command. Deliveries are
`! <channel> <msg>` lines. `PUBLISH` reaches subscribers on the same
node only (not replicated), at most once, with no persistence: a
message published before a subscription, or to a channel with no
subscribers, is gone. A subscribed publisher receives its own message.
The `PUBLISH` count is the number of local subscribers queued to,
including the publisher if subscribed.

## Errors

Exact strings; the connection stays open after every error except
line-too-long. The offending input is never reflected back.

| Condition | Reply |
|---|---|
| Empty line (or spaces only) | `-ERR empty command` |
| Unknown command (including lowercase) | `-ERR unknown command` |
| Wrong argument count | `-ERR wrong number of arguments for <CMD>` |
| Key/channel/member not printable ASCII 1–256 bytes | `-ERR key must be printable ASCII, 1-256 bytes` |
| Value/message not printable ASCII 1–4096 bytes | `-ERR value must be printable ASCII, 1-4096 bytes` |
| Integer argument malformed or outside signed 64-bit | `-ERR value is not an integer or out of range` |
| `DECR` with a negative delta | `-ERR decrement delta must not be negative` |
| `EXPIRE` seconds negative or above 2147483647 | `-ERR invalid expire time` |
| Counter result outside signed 64-bit | `-ERR increment or decrement would overflow` |
| Line over 8192 bytes | `-ERR line too long`, then the server closes the connection |

## Example

```
> SET greeting hello
< +OK
> INCRBY visits 10
< :10
> DECR visits 3
< :7
> ADDSET tags b
< +OK
> ADDSET tags a
< +OK
> MEMBERS tags
< *2
< $a
< $b
> DELSET tags a
< :1
> CARD tags
< :1
> EXPIRE greeting 60
< :1
> TTL greeting
< :60
> SUBSCRIBE news
< +OK 1
> PUBLISH news hello
< :1
< ! news hello
```
