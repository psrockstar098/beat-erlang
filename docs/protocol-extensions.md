# Protocol extensions (Zig lane)

Implements the shared wire spec (`docs/protocol.md`, Erlang lane)
in the Zig raw and VM variants. Exact limits: 8192-byte lines,
keys/members/channels 1-256 printable bytes, values and PUBLISH
messages 1-4096 printable bytes, replies and error strings as spec.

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
- `PUBLISH channel msg`, `SUBSCRIBE channel` — node-local broker,
  at-most-once, not replicated, no UNSUBSCRIBE (subscriptions die
  with the connection). Deliveries are `! <channel> <msg>` lines.
  A slow subscriber's queued deliveries cap at 64 KiB; beyond
  that, deliveries to it drop (PUBLISH still counts it queued
  only when actually queued).
- Values/messages grew 256 -> 4096 bytes. Raw binary values are
  NOT supported: the spec is printable-ASCII tokens, so binary
  payloads still need an encoding (e.g. base64url) inside 4096
  bytes. A binary framing (HELLO2) is deferred until the spec
  defines it; hash commands are likewise deferred (not in spec).

One key holds independent value + counter + set namespaces plus
an optional expiry (spec): SET no longer clears the counter,
INCR no longer hides the value, DEL/EXPIRE act on the whole key.

## Durability / replication records

WAL + gossip payloads (single space-separated lines, validated
before WAL on the replicated path):

    SET k v            DEL k
    INCR k node abs    NEGCR k node abs   (PN halves, absolute)
    ADDSET k m tag     REMSET k m tag,...  (DELSET tombstones)
    EXPIREAT k ms      PERSIST k           (deadline / clear)

Anti-entropy full-state now sends REMSET tombstones, NEGCR
halves and EXPIREAT deadlines (previously tombstones were
omitted, so DELSET-removed members resurrected every round).

Snapshot lines: `K` value (<=4096), `C` counter as
`<pos>;<neg>` (legacy pos-only text still loads), `S`/`R`
set add/remove tags, `E` expiry deadline. Expired keys are
skipped on save.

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

- SUBSCRIBE works on the epoll paths (raw multi/single and VM,
  the default serving paths). Threaded/TLS/io_uring paths reply
  `-ERR SUBSCRIBE requires an epoll connection` instead of
  silently never delivering; PUBLISH works everywhere.
- VM MEMBERS replies cap at the 16 KiB guest out buffer
  (`-ERR value too large` beyond); raw MEMBERS is uncapped.
- VM guest out buffer grew 4 -> 16 KiB (4096-byte values);
  per-actor linear memory stays one 64 KiB page by design.
