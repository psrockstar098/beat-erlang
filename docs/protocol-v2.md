# BEAT Protocol v2.2.1 — Zig reference server implementation

Status: implemented in the Zig server (`zig/src/protocol_v2.zig`)
per the frozen v2.2.1 spec. The v1 line protocol is unchanged and
served on the same port forever; v2 is negotiated per connection.

## Entry paths

1. **Direct v2**: first byte non-printable (a HELLO frame starts
   `0x00`) → binary mode; first frame must be HELLO.
2. **Text upgrade**: send `HELLO 2\n` on a v1 connection → server
   replies with a binary HELLO reply frame (defaults: all server
   features, default directional limits, ephemeral client id) and
   the connection speaks v2 frames from then on. Refused with a
   v1 error line if the connection holds v1 subscriptions.
3. Anything else printable → v1 line protocol, exactly as before.

Transports: epoll single/multi (default), mTLS thread-per-conn,
threaded `std.Io`, and io_uring all speak v2. VM executor mode
(`--vm`) is v1-only: `HELLO 2` there goes to the guest executor
and errors like any unknown command — v2 in VM mode is deferred.

## Wire summary

- 8-byte header: opcode, flags, `key_len u16`, `body_len u32`
  (little-endian); optional `id u32` when HAS_ID (flag bit 1);
  optional extension block (`ext_len u16` + TLVs) when HAS_EXT
  (flag bit 4, both directions). Body = ext block + key + args.
- QUIET (bit 0): no reply; legal only on write-class ops and
  PUBLISH (incl. batch sub-ops). Illegal/unnegotiated QUIET is an
  ERROR reply; execution failure of a legal QUIET op is silent.
- BATCH (bit 2 + BATCH opcode): outer `key_len=0`, body = ext
  block + complete sub-frames tiling exactly; one WAL barrier for
  the whole batch; per-op reply slots in envelope order (QUIET
  sub-ops produce no slot); BATCH_REPLY splits with MORE (bit 3).
- PUSH is a separate reply type (never a reply to a request):
  channel, pattern, per-channel sequence, server epoch, payload.
  Pattern syntax is glob `*` / `?`.
- HELLO: request fixed part 40 bytes, reply fixed part 50 bytes;
  feature intersection, required-feature failure, and directional
  limits (frame/value/push each direction) negotiated by min.
- Extension TLVs: durability, deadline (≤600 s), idempotency key
  (128-bit), client trace id (echoed on errors only). Unknown
  optional TLVs (<0x80) skipped; unknown critical (≥0x80) error.
- Structured errors: code + execution state (`NOT_EXECUTED`,
  `MAYBE_COMMITTED`, `EXECUTED_PARTIAL`, `EXECUTED_FAILED`) +
  retryable flag + message + detail TLVs. MSET partial execution
  carries the mandatory outcome bitmap + applied count.
- Max key/member/field 1024 bytes, max value 1 MiB, max frame
  body 16 MiB, max batch 10,000 sub-ops, in-flight window
  1024 frames / 16 MiB per connection. No compression, no QUIC.

Opcodes: HELLO, PING, GET, SET, DEL, INCR, INCRBY, DECRBY,
SETCTR, ADDSET, DELSET, HASSET, CARD, MEMBERS, EXPIRE, TTL,
SETEX, ADDSETEX, PUBLISH, SUBSCRIBE, PSUBSCRIBE, UNSUBSCRIBE,
CHANNELS, BATCH, STATS, AUTH, QUIT, CANCEL, HSET, HGET, HDEL,
HGETALL, HLEN, HINCRBY, SCAN, MGET, MSET. No opcodes beyond spec.

Semantics notes:

- Execution is in wire order per connection (HAS_ID replies
  therefore also arrive in order; the spec allows out-of-order
  but does not require it). Same-connection dependencies hold by
  construction. CANCEL returns INT 0 (target already done or
  unknown — nothing is ever queued behind execution).
- One key holds independent value / counter / set / hash
  namespaces plus one expiry (same model as v1, hash added).
  GET reads value namespace first, else the counter decimal.
- MEMBERS/SCAN are paged: body = `next_cursor u64` + ARRAY;
  cursor is an offset into the sorted snapshot list (0 = done).
  A page may be short when the negotiated frame cap binds.
- TTL/EXPIRE are milliseconds. **Cap: `ttl_ms` 1…2147483647
  (≈24.8 days max, spec §23)** — refresh or omit expiry for
  longer retention. Empty value is VALUE len 0, distinct
  from NULL.

## Durability (spec §19)

Levels: L0 `APPLIED_MEMORY`, L1 `WAL_BUFFERED`, L2
`WAL_WRITTEN`, L3 `WAL_FSYNCED`. With a WAL, default is L2 and
max is L3; without a WAL (`--no-wal`) default/max are L0 and
requesting above max is `DURABILITY_UNSUPPORTED NOT_EXECUTED`.
Each reply batch barriers only to its highest requested level:
L0/L1 ack without waiting for the kernel write (the WAL
background thread writes buffered records within ~2 ms, so an
L0/L1 write is lost only if the process dies in that window),
L2 waits for the kernel write (survives SIGKILL), L3 fdatasyncs
(survives power loss). v1 mutations are always L2. A batch
mixing levels barriers to the highest present. Write replies
carry the achieved-level extension when DURABILITY_LEVELS
negotiated; achieved is never below requested (a mixed batch
may over-deliver an L0/L1 op, reported as requested).

## Idempotency

128-bit key, single-key/single-shard ops only (illegal on MSET,
reads, PUBLISH, outer BATCH). The dedup record is written in the
same WAL record as the mutation (OPB IDEMB), so replay restores
both or neither. Same key + same fingerprint replays the stored
reply with a DEDUPED extension; same key + different fingerprint
is `IDEMPOTENCY_CONFLICT NOT_EXECUTED`. Scope is
(principal, client_id, target key, idempotency key). Capacity
1,000,000 records; expired records sweep first, then
`OVERLOADED NOT_EXECUTED` — unexpired records are never dropped.

## AUTH

Token from the `BEAT_AUTH_TOKEN` environment variable only
(never argv, never logged). Unset = no AUTH required (existing
behavior, mTLS unchanged). When set, ops before AUTH get
`UNAUTHENTICATED` (HELLO/AUTH/PING/QUIT excepted). AUTH tokens
are forbidden on plaintext by default (`FORBIDDEN`); the operator
override is `--allow-insecure-auth`. Over mTLS, AUTH is still
required when a token is configured. Failed AUTH is rate-limited
per connection (10 failures / 60 s, then close). Per-source-IP
rate limiting is not implemented.

## Storage / replication

- WAL: binary mutations are OPB records in `B2 <len> <payload>
  <checksum>` framing inside the existing striped WAL; replay
  frames by length, torn tails repair as before. Text records
  unchanged.
- Gossip: OPB payloads replicate as `OPB <from> <port> <len>`
  length-framed over TCP (same sender allowlist + validation as
  OP). Anti-entropy sends binary/large entries, hash fields and
  unexpired dedup records as OPB; text-safe entries keep the
  text OP form.
- Snapshot: entries that are not text-safe, hash fields and
  dedup records are `B <hex OPB>` lines; old snapshots load
  unchanged. WAL replay after snapshot remains the authority.
- Cross-node publish: local publishes (v1 or v2) forward to
  peers as `PUBB <from> <port> <len>` length-framed over TCP
  carrying origin sequence + epoch; peers deliver to v2
  subscribers with those values and to v1 subscribers when the
  channel/message fit the v1 line format. At-most-once, no
  re-forward, bounded dedupe ring; ordering is origin-scoped.
  Exact-subscription channels are announced every 5 s (`SUBS`,
  text-safe channels only, datagram-capped) so CHANNELS lists
  peers' channels with a 15 s expiry.
- v1 also gained hash verbs (HSET/HGET/HDEL/HGETALL/HLEN/
  HINCRBY over the same hash namespace), CHANNELS [pattern],
  PSUBSCRIBE/PUNSUBSCRIBE/UNSUBSCRIBE (epoll path), and HELLO
  [1] → `+HELLO 1`. The interim HELLO 2 verb-frame protocol is
  superseded and not served; `HELLO 2` is the spec upgrade.

## Golden vectors

`zig/tests/protocol_v2_golden.txt` — deterministic scenario
(node `golden`, epoch 1, no WAL): request/reply frame hex pairs
SDK lanes can replay byte-exact. The Zig conformance test embeds
this exact file; there is one copy.

## Honest limits

- VM mode: v1 only (above).
- AUTH per-source rate limiting not implemented (per-connection
  is).
- Push queue overflow (per-connection queued+unsent cap
  `--push-queue-bytes`, default 16 MiB; global budget
  `--push-total-bytes`, default 256 MiB) queues a GAP push
  (seq past the first dropped message, `\x00beat-gap\x00`
  marker payload, SDK `onGap`/`on_gap` only), flushes it, then
  disconnects the slow subscriber (spec §8) — never a silent
  drop; a single push larger than a subscriber's
  negotiated cap is dropped for that subscriber only (visible
  sequence gap, surfaced by SDK `onGap`/`on_gap`). Publish
  bursts are paced (mid-round drain+send), so burst size alone
  does not overflow a fast subscriber.
- Channel sequence map is bounded at 65,536 channels with
  sampled least-recently-published eviction; an evicted
  channel's sequence restarts at 1 (a visible reset, like an
  epoch change, never a shared seq 1 for every new channel).
- One BATCH reply is bounded by the 16 MiB inflight cap: once
  slots pass it, remaining non-QUIET sub-ops are shed as
  OVERLOADED / NOT_EXECUTED / retryable slots (QUIET writes
  still execute; they produce no reply bytes). SCAN collects
  at most 100,000 keys (TOO_LARGE past that — narrow the
  prefix); HGETALL over the negotiated frame cap is TOO_LARGE
  without duping the hash. MEMBERS dupes only the page.
- io_uring push delivery polls its inbox on a 2 ms timeout SQE
  while v2 connections exist (no eventfd poll SQE yet).
- A BATCH counts as one frame against the epoll per-connection
  round cap, so a 10,000-sub-op batch is one fairness unit.
