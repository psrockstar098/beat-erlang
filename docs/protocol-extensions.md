# Protocol extensions (Zig lane)

Implements the shared wire spec (`docs/protocol.md`) in the Zig
raw/VM variants and the Erlang app. v1: 8192-byte lines,
keys/members/channels/fields/patterns 1-256 printable bytes,
values and PUBLISH messages 1-4096 printable bytes. HELLO 2
framing (spec section in protocol.md) lifts values/messages to
0-1048576 arbitrary bytes; v1 stays fully backward compatible.

## Commands added

- `INCRBY key delta`, `DECR key [delta]` — PN-Counter (per-node
  positive/negative halves, pointwise-max merge). Overflow of the
  i64 total is `-ERR increment or decrement would overflow` and
  changes nothing. Per-node cumulative same-direction movement is
  capped at 2^63-1 (spec known edge).
- `DELSET key member`, `CARD key`, `MEMBERS key` — OR-Set remove
  (observed-remove: concurrent ADDSET elsewhere wins), O(1) CARD
  via a maintained live count, MEMBERS sorted bytewise.
- `EXPIRE key seconds`, `TTL key` — wall-clock deadline per key.
  SET clears it, every other mutation preserves it, EXPIRE 0
  deletes immediately. Expired keys are purged lazily on touch
  and by a throttled reactor sweep; exact on one node,
  best-effort across nodes (deadlines replicate as absolute
  instants; a peer that never saw the EXPIRE can resurrect the
  key via anti-entropy — spec known limit).
- `PUBLISH channel msg`, `SUBSCRIBE`/`PSUBSCRIBE`/
  `UNSUBSCRIBE`/`PUNSUBSCRIBE`, `CHANNELS [pattern]` —
  cross-node broker: PUBLISH forwards to peers (origin+seq
  dedupe, at-most-once per node, no persistence; reply counts
  local queued receivers only; messages over 49152 bytes stay
  local). Pattern glob `* ? [abc] [a-z] [^abc] \\escape`; one
  copy per connection even when exact+pattern both match;
  pattern deliveries carry the concrete channel. CHANNELS
  lists sorted distinct channels with exact subscribers, local
  plus peers' announced sets (announced ~every 5s, expire ~15s
  after a peer goes silent). A slow subscriber's queued
  deliveries cap at 64 KiB; beyond that, deliveries to it drop.
  Binary messages are not delivered to v1 subscribers.
- `HSET/HGET/HDEL/HGETALL/HLEN/HINCRBY` — native hash, a fourth
  independent namespace per key. HINCRBY is exact on one node
  and replicates the resulting absolute field value (LWW per
  field: concurrent cross-node increments converge to one
  result, not the sum). HDEL is tombstone-free: a concurrent
  HSET on another node may resurrect the field via anti-entropy.
  HGETALL is flat field/value pairs sorted by field.
- `HELLO 2` — binary-safe framing both directions (spec in
  protocol.md). Values/messages 0-1048576 arbitrary bytes,
  empty values legal. v1 GET/HGET/HGETALL of a value v1 cannot
  represent reply `-ERR value requires HELLO 2`.

One key holds independent value + counter + set namespaces plus
an optional expiry (spec): SET no longer clears the counter,
INCR no longer hides the value, DEL/EXPIRE act on the whole key.

## Durability / replication records

WAL + gossip payloads (single space-separated lines, validated
before WAL on the replicated path):

    SET k v            DEL k
    SETB k <b64url>    (binary/empty/>4096 value; ~ = empty)
    HSET k f v         HSETB k f <b64url>  HDEL k f
    INCR k node abs    NEGCR k node abs   (PN halves, absolute)
    ADDSET k m tag     REMSET k m tag,...  (DELSET tombstones)
    EXPIREAT k ms      PERSIST k           (deadline / clear)
    PUB origin sender port seq chan <b64url>  (cross-node publish)
    SUBS node port chan,...                   (channel announce)

Anti-entropy full-state now sends REMSET tombstones, NEGCR
halves and EXPIREAT deadlines (previously tombstones were
omitted, so DELSET-removed members resurrected every round).

Snapshot lines: `K` value (<=4096), `KB` binary value
(base64url, `~` = empty), `H`/`HB` hash fields, `C` counter as
`<pos>;<neg>` (legacy pos-only text still loads), `S`/`R`
set add/remove tags, `E` expiry deadline. Expired keys are
skipped on save. Erlang snapshots carry a `hashes` term key;
older snapshots without it still load.

## Criticals fixed (AI Studio review, verified against source)

- OR-Set tag sequence reset on restart: own-node tags seen in
  WAL replay / gossip / snapshot now restore the per-shard
  sequence, so a re-ADDSET after DELSET + restart cannot reuse
  a tombstoned tag and stay dead.
- `--node` unvalidated: now 1-64 printable bytes without
  `:`, `,`, `;` (space/newline would inject WAL/gossip fields;
  the punctuation makes tags/counter text ambiguous).
- INCR/SET namespace clobbering: namespaces are independent.
- Gossip omitted tombstones: REMSET now syncs (above).

## Memory / flags

- `--lsm` opt-in: the RocksDB mirror no longer opens by default.
- `--no-wal`: ephemeral mode — no WAL, no snapshot load/save, no
  data-dir writes; gossip still replicates.
- The WAL global flush mutex stays: removing it was measured
  slower (per-stripe futex waiting) when it was introduced, and
  it is not a memory cost. Deferred with that evidence.
- PNCounter is 48 B (negative half heap-boxed only on first
  decrement); OrSet 40 B with the O(1) CARD count.

## Known divergences

- Zig HELLO 2 and the SUBSCRIBE family work on the epoll raw
  path (the default serving path). VM/threaded/TLS/io_uring
  reply `-ERR HELLO 2 requires an epoll connection` (likewise
  per-verb for SUBSCRIBE family) instead of silently never
  delivering; PUBLISH and hash verbs work everywhere, VM hash
  via host imports. Erlang supports HELLO 2 on every connection
  including TLS; an Erlang frame over its 2 MiB packet cap
  closes the connection without an error frame (driver limit),
  where Zig replies `-ERR frame too large` first.
- VM MEMBERS replies cap at the 16 KiB guest out buffer
  (`-ERR value too large` beyond); raw MEMBERS is uncapped.
- VM guest out buffer grew 4 -> 16 KiB (4096-byte values);
  per-actor linear memory stays one 64 KiB page by design.
