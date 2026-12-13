# BEAT binary protocol v2 — design (approval gate)

> **Status (2026-12-13):** design record. The shipped spec is
> [protocol-v2.md](protocol-v2.md); shipped SDKs are JS/TS + Python
> only. Per-language sections naming other SDKs are targets for
> their return wave (next PHP + Java, then Go + Ruby, then
> C# + Erlang/Elixir), not shipped clients.

Status: **DESIGN ONLY. No protocol code until Dominic approves this
document.** Date: 2026-12-13. Baseline: lab `beat-erlang` main
`94ea651`, v1 spec `docs/protocol.md`, SDK spec `docs/sdk.md`,
AI Studio review wave 2 (HELLO2 binary) in
`~/workspace/aistudio-review-beat-2026-12-13.md`.

Goal in one line: an out-of-the-box fast custom binary protocol —
length-prefixed frames, one-byte opcodes, request ids, batch
pipelining, binary-safe values to 1 MiB, typed replies, distinct
pub/sub push frames — with v1 line clients unchanged on the same
server, same port, same data.

Non-goals for v2.0: new data types (hash etc.), auth changes
(mTLS stays the auth story), transactions/atomic multi-key batches,
out-of-order execution, UNSUBSCRIBE (see decision D9), binary keys
(see D2).

---

## 1. Negotiation: HELLO

A connection starts in v1 line mode, exactly as today. The client
upgrades it, once, before any other command:

```
> HELLO 2\n
< +HELLO 2 <server_max_frame> <flags>\n      (still a v1 line)
... every byte after this line is binary frames, both directions
```

Rules:

- `HELLO <n>` is legal **only as the first command** on a
  connection. Later `HELLO` gets `-ERR HELLO must be first command`
  and the connection stays in its current mode. This makes mode a
  connection property decided once, never ambiguous mid-stream.
- `<n>` is the client's maximum supported version. The server
  picks `min(n, server_max)`. `HELLO 1` (or a future client asking
  `HELLO 3` against a v2 server) replies `+HELLO <picked> ...`;
  if picked is 1 the connection simply stays in line mode — that
  is the downgrade path, not an error.
- Reply fields (space-separated, extensible, unknown trailing
  fields ignored by clients): picked version, server max frame
  payload bytes, flags bitmask (bit0 pub/sub push, bit1 batch
  frame if D5 adopts it, bit2 binary values in WAL/gossip —
  §8/§9 capability bits so an SDK can warn before a write the
  cluster cannot replicate).
- An **old v1 server** replies `-ERR unknown command` and keeps
  the connection open (current v1 behaviour). SDK `protocol:
  "auto"` therefore falls back to v1 **on the same connection** —
  no redial, no failed connect. Fallback is only ever from the
  HELLO probe, never after a mutation has been sent (the existing
  maybe-committed / never-auto-retry rule is untouched).
- A v2 server with v2 disabled (`--proto2=off`, rollout §12)
  replies `+HELLO 1 ...` instead of an error, so auto clients
  degrade cleanly and explicitly.
- Malformed HELLO (`HELLO`, `HELLO x`, `HELLO 0`, extra args)
  follows v1 error shapes (`-ERR wrong number of arguments for
  HELLO`, `-ERR value is not an integer or out of range`) and
  stays in v1 mode. A client that then sends binary garbage gets
  ordinary v1 line errors / line-too-long close — no new surface.
- No binary magic preamble: HELLO keeps one port, works through
  the existing TLS termination unchanged, and a human can still
  `nc` the port and type v1. (Rejected alternative: 4-byte magic
  sniffing on first bytes — breaks the "first line is a command"
  invariant and complicates TLS/threaded paths for no gain.)

Mixed clients: mode is per connection. v1 and v2 clients share
the store, counters, sets, expiry and pub/sub broker. Cross-mode
visibility rules are §7.

## 2. Frame format

Fixed 12-byte header, little-endian, no varints on the hot path
(fixed offsets = zero-copy parse, SIMD-friendly, branch-light):

```
offset  size  field
0       4     payload_len  u32 LE — bytes following this field
4       1     opcode       u8
5       1     flags        u8
6       2     reserved     u16, must be 0 in v2.0
8       4     request_id   u32 LE
12      ...   payload      payload_len - 8 bytes
```

- `payload_len` counts opcode..end-of-payload (everything after
  the length field), so a reader does: read 4, then read exactly
  `payload_len`. Valid range: `8 ..= MAX_FRAME` (§6). Anything
  else is a fatal framing error (§5) — the stream cannot be
  resynchronised by trusting a corrupt length, so the server
  closes; it never tries to skip-and-continue.
- `request_id`: client-chosen, echoed in the reply. `0` is
  reserved for server push frames (§4) and fatal errors; clients
  must not send 0. Ids need only be unique among in-flight
  requests on that connection; wrap at 2^32 is fine. v2.0
  executes **in order per connection** and replies in order, so
  the id is for SDK demultiplexing (push interleave, batch
  bookkeeping) and future out-of-order execution — the server
  does not need an in-flight id table and does not validate
  uniqueness (documented client obligation; SDKs enforce it).
- `flags`: bit0 `MORE` (reply chunking, §3.3), bit1
  `NO_REPLY` (fire-and-forget mutation, §3.4), others reserved —
  a request with unknown flag bits or nonzero `reserved` gets a
  typed error reply, connection stays open (forward-compat
  probe behaviour), **except** framing-level violations (§5).
- Payload field encoding, schema-known per opcode (no per-field
  tags — that is the speed point):
  - `bytes`: u32 LE length + raw bytes. Zero-copy: the parser
    hands the executor a slice of the receive buffer.
  - `i64` / `u32` / `u16`: fixed LE.
  - No NUL termination, no escaping, no UTF-8 requirement on
    values. Keys/members/channels keep v1 token rules (D2).
- Payload must be consumed **exactly** by the opcode schema.
  Trailing bytes = typed error, connection stays open. (HELLO
  capability data is the one TLV-ish exception, and it is in the
  v1 line reply, not a frame.)

## 3. Opcodes and payloads

Request opcodes; reply opcode = request opcode `| 0x80`.
First payload byte of every reply is a result type (§3.2).

| Op | Name | Request payload | Reply type |
|---:|---|---|---|
| 0x01 | PING | — | OK (`PONG` bytes optional; see below) |
| 0x02 | SET | key:bytes, value:bytes | OK |
| 0x03 | GET | key:bytes | BYTES or NULL |
| 0x04 | DEL | key:bytes | INT 0/1 |
| 0x05 | INCR | key:bytes | INT total |
| 0x06 | INCRBY | key:bytes, delta:i64 | INT total |
| 0x07 | DECR | key:bytes, delta:i64 (magnitude ≥ 0) | INT total |
| 0x08 | ADDSET | key:bytes, member:bytes | OK |
| 0x09 | DELSET | key:bytes, member:bytes | INT 0/1 |
| 0x0A | HASSET | key:bytes, member:bytes | INT 0/1 |
| 0x0B | CARD | key:bytes | INT |
| 0x0C | MEMBERS | key:bytes | ARRAY (chunkable) |
| 0x0D | EXPIRE | key:bytes, seconds:u32 | INT 0/1 |
| 0x0E | TTL | key:bytes | INT |
| 0x0F | PUBLISH | channel:bytes, msg:bytes | INT queued |
| 0x10 | SUBSCRIBE | channel:bytes | INT subscriptions held |
| 0x11 | QUIT | — | OK, then server closes |
| 0x7F | BATCH | reserved, D5 | — |
| 0xFE | (server) fatal error | §5 | — |
| 0xFF | (server) pub/sub push | §4 | — |

Semantics are **identical to v1** (`docs/protocol.md`): namespaces,
PN-counter, OR-set, expiry, overflow, idempotent SUBSCRIBE,
node-local at-most-once pub/sub. v2 changes framing and value
limits, not meaning. `CRASH` stays a v1-only diagnostic, no opcode.
DECR always carries the delta field in v2 (v1's optional arg is a
line-protocol wart; SDK `decr(key)` sends delta 1).

### 3.1 Value rules in v2

- Value / PUBLISH msg: **0 ..= 1 MiB (1,048,576) arbitrary bytes**
  — empty value is legal in v2 and distinct from missing (NULL
  reply type). This is a deliberate v1 difference (v1: 1..4096
  printable). Decision D3 if Dominic wants min 1 kept.
- Key / member / channel: unchanged, 1..256 printable ASCII
  `0x21..0x7E` (D2). Rationale: keys flow into WAL stripes,
  gossip, snapshot, shard hashing and MEMBERS sorting; binary
  keys are a separate design. Values are the payload users
  actually need binary (images, protobuf, compressed blobs).

### 3.2 Reply result types

```
0x00 OK     no further bytes (PING: OK + "PONG" bytes field, so a
            generic decoder still sees the familiar payload;
            SUBSCRIBE uses INT instead, per table)
0x01 INT    i64 LE
0x02 BYTES  u32 len + bytes
0x03 NULL   no further bytes (GET miss)
0x04 ARRAY  u32 count, then count × (u32 len + bytes)
0x05 ERROR  u16 error code (§5) + u32 len + message bytes
```

One generic decoder in every SDK; typed helpers assert the type
they expect and surface `ErrProtocol` on mismatch — same taxonomy
as today.

### 3.3 Chunked replies (MORE flag)

MEMBERS of a big set (and a batch reply, if D5 adopts BATCH) can
exceed MAX_FRAME. Such a reply is sent as multiple frames, same
opcode + request_id, `MORE` set on all but the last; ARRAY chunks
carry their own per-chunk count, SDK concatenates. GET never
chunks (value ≤ 1 MiB fits one frame by construction of
MAX_FRAME). Chunking is reply-only; requests are never chunked
(a 1 MiB value is one frame — that is what the cap is sized for).

### 3.4 NO_REPLY flag

Optional, decision D6: mutation frames with `NO_REPLY` get no
reply frame (errors included — fire-and-forget means the client
accepts silence; a framing error still closes). Saves reply
bandwidth/CPU on write floods; costs observability. SDK exposure
would be explicit (`setNoReply`), never a default, and pipeline
accounting must skip those ids. Recommendation: reserve the bit,
implement only if bench (§11) shows reply cost matters.

### 3.5 Batch / pipeline

Primary mechanism, no new opcode needed: **pipelining** — SDK
encodes N frames into one buffer, one `write`, reads N replies
matched by request_id. Server executes sequentially in arrival
order; per-frame errors are per-frame ERROR replies and do not
abort the rest (v1 pipeline semantics). This already gets the
syscall and round-trip wins; the existing Go/JS pipeline APIs
map onto it unchanged.

Optional BATCH frame (opcode 0x7F, decision D5): payload =
u32 count + count × (u8 opcode, u32 len, payload); one reply
frame (chunkable) with count × typed results. Pros: one header
per batch, server can pre-size reply, atomicity *illusion* —
but it is **not atomic** across shards and must not be sold as
such; cons: nested length validation, partial-failure encoding,
reply-size blowup, another parser. Recommendation: **reserve
0x7F, ship pipeline-only v2.0, add BATCH only if §11 bench shows
header/parse cost at pipeline-100 is material** (12 B header on
small ops is the thing to measure).

## 4. Pub/sub push frames

- Server→client only, opcode `0xFF`, `request_id = 0`, flags 0.
  Payload: channel:bytes, msg:bytes (msg up to 1 MiB, binary).
- Distinct opcode + id 0 means an SDK demux never confuses a
  delivery with a reply, even mid-pipeline — the v1 `! chan msg`
  interleave problem class disappears.
- SUBSCRIBE itself is a normal request/reply (INT count). A
  subscribed connection may run all commands; pushes interleave
  between replies. No UNSUBSCRIBE in v2.0 (D9), subscriptions die
  with the connection, idempotent per channel — v1 semantics.
- Slow-subscriber bound: today queued deliveries cap at 64 KiB
  per subscription and drop beyond it. One 1 MiB message would
  never queue under that cap. Proposal: cap becomes
  `max(64 KiB, 2 × max_msg)` bytes queued per subscription
  (configurable, decision D7), drop-and-don't-count beyond it —
  PUBLISH's INT remains "actually queued", never optimistic.
  Memory math must be stated wherever the cap is raised:
  cap × subscriptions is the worst-case queue memory.
- Cross-mode delivery (§7): a v1 subscriber cannot receive a
  binary/oversize message; it is skipped for that delivery and
  not counted. A v2 subscriber receives v1-published messages
  as ordinary bytes.

## 5. Errors

Two classes, never blurred:

**Typed errors** — reply frame, opcode `req|0x80`, type ERROR,
connection stays open, offending input never reflected:
`u16 code + message`. Codes are stable API; messages are for
humans and may be reworded. Initial registry (mirrors v1 strings
where they exist):

| Code | Name | v1 equivalent |
|---:|---|---|
| 1 | UNKNOWN_OPCODE | unknown command |
| 2 | BAD_PAYLOAD | wrong number of arguments |
| 3 | BAD_KEY | key must be printable ASCII, 1-256 bytes |
| 4 | BAD_VALUE | value must be printable ASCII, 1-4096 bytes (v2 text: value exceeds 1 MiB) |
| 5 | BAD_INTEGER | value is not an integer or out of range |
| 6 | NEGATIVE_DECR | decrement delta must not be negative |
| 7 | BAD_EXPIRE | invalid expire time |
| 8 | OVERFLOW | increment or decrement would overflow |
| 9 | BINARY_VALUE_V1 | new, §7 |
| 10 | HELLO_NOT_FIRST | new (v1-mode line error) |
| 11 | PROTO2_DISABLED | new |
| 12 | VALUE_TOO_LARGE_FOR_CLUSTER | new, §9 interim gate |
| 13 | INTERNAL | — |

SDKs map codes to the existing typed taxonomy (`ServerError`
carrying code + message; JS `ServerError.code`, Go
`*ServerError.Code`, C `beat_last_error_code()`), so callers can
branch on code, never on message text.

**Fatal framing errors** — server sends one `0xFE` frame
(request_id = offending id if known, else 0; payload = ERROR
body with code 100 FRAME_TOO_LARGE / 101 BAD_LENGTH /
102 BAD_RESERVED) **best-effort**, then closes. Best-effort
because a peer flooding garbage may not be readable; close is
the guarantee. Triggers: `payload_len` < 8 or > MAX_FRAME,
length that overflows usize arithmetic, push/fatal opcode sent
by a client. Unknown *request* opcode is **not** fatal (typed
error 1) so newer SDKs can probe older servers safely.

## 6. Limits and memory discipline

| Limit | Value | Why |
|---|---|---|
| Value / msg | 1 MiB | the ask; fits one frame |
| MAX_FRAME payload_len | 1 MiB + 4 KiB | SET key 256 + lens + header slack; GET reply likewise |
| Key/member/channel | 256 B printable | unchanged (D2) |
| In-flight buffered bytes / conn | read-pause at 4 MiB unprocessed (today: 64 KiB line mode) | pipeline-100 of 1 MiB SETs must flow without unbounded buffering; pause reads, don't drop |
| Retained recv buffer / conn | shrink back to ≤ 64 KiB when idle after a large frame | 350k idle conns × retained 1 MiB = death; idle RSS/conn must not regress vs v1 |
| Subscriber queue | D7 | §4 |
| MEMBERS chunk | ≤ MAX_FRAME per chunk | §3.3 |

Parser discipline (the zero-copy claim, stated precisely):
header parsed in place; field slices point into the receive
buffer; **no allocation per frame** on the small-op path; the
single unavoidable copy is value→store on SET (owned) and
store→out-buffer on GET (lifetime: the shard lock cannot be held
across a socket write; writev-gather from store memory is
rejected for v2.0, revisit only with refcounted values).
A claimed `payload_len` never pre-allocates: the buffer grows as
bytes actually arrive, so a header promising 1 MiB costs the
server nothing until the bytes show up (slow-loris bound: idle
timeout on a partial frame, same family as existing conn
timeouts; exact value with implementation).

Paths: v2 lands first on the epoll raw paths (multi/single —
the default serving paths, where SUBSCRIBE already works).
VM guest (16 KiB out buffer, 64 KiB page), threaded/TLS and
io_uring paths either share the parser or refuse HELLO 2 with
`+HELLO 1` downgrade (SDK auto-fallback covers it) — decision
D8. No path may silently half-support v2.

## 7. Cross-mode (v1 ⇄ v2) data rules

- v2 GET of a v1-written value: ordinary BYTES. v1 SET overwrites
  a binary value: fine, value becomes printable.
- **v1 GET of a binary or >4096 value**: cannot be represented
  on a line. Reply `-ERR value is binary or too large; use
  HELLO 2` (code 9 semantics), connection stays open. Never
  `$-1` (that would lie: the key exists), never raw bytes (a
  newline in the value would corrupt the client's stream).
- v1 PUBLISH is printable ≤4096 by construction; v2 subscribers
  get it as bytes. v2 PUBLISH of binary/>4096: v2 subscribers
  get the push; v1 subscribers are skipped, not counted (§4).
- Counters/sets/expiry/DEL/TTL: mode-blind, no rules needed.
- MEMBERS to v1: members are printable ≤256 always (D2), safe.

## 8. WAL impact

Today: text records, space-separated, checksummed, 4 stripes,
per-key order, group commit, torn-tail truncation
(`zig/src/wal.zig`). A binary or 1 MiB value **cannot** go in a
text record — newline/space bytes corrupt replay. Options:

- **A. Binary WAL records (recommended).** New record form in
  the same stripe files: `u32 len, u8 type, length-prefixed
  fields, u32 CRC32C trailer`. Replay becomes a record scanner:
  first byte distinguishes legacy text line (ASCII verb) from
  binary record (magic/type byte outside ASCII verb space —
  exact discriminator in implementation spec). Torn tail:
  short read or CRC mismatch truncates that stripe there, same
  guarantee as today. All mutation types get binary forms so
  new writes are uniform; legacy records replay forever.
  Group-commit buffers must absorb a 1 MiB record (pending
  buffer grows, releases after flush; oversize single record
  flushes alone). Downgrade: an old binary cannot replay binary
  records — same class as the existing stripe downgrade warning,
  documented, and gated by rollout (§12): binary records are
  only written once a binary/large value actually arrives, so a
  v1-only workload's WAL stays old-format readable.
- B. Base64url the value into a text record (+33% bytes, encode
  CPU on hot path, 1.4 MB lines vs replay chunking). Rejected
  except as emergency interim.
- C. Reject binary/>4096 SET when WAL is on (`--no-wal` allows).
  Honest but makes v2's headline feature config-dependent;
  acceptable only as a phase-1 gate behind HELLO flag bit2 so
  SDKs see it before writing. Decision D4 covers A-vs-C phasing.

Crash/replay tests required before ship: kill -9 mid-1 MiB-SET,
torn binary record at every truncation offset, mixed
legacy+binary stripes, CRC corruption mid-file, snapshot+WAL
combined recovery with binary values (§10).

## 9. Gossip / replication impact

Today: UDP SWIM-lite, `OP <from> <port> <wal-payload>` text,
payload cap 8192, peer allowlist, TCP fallback newline-framed
(`zig/src/gossip.zig`). A 1 MiB value fits neither UDP nor the
text payload. Design:

- `OP2` binary datagram for values that fit a safe UDP payload
  (≤ ~7 KiB incl. key/overhead): length-prefixed fields, same
  allowlist sender check, same apply-through-WAL path.
- Larger values travel the **TCP gossip channel**, upgraded from
  newline framing to the §2 length-prefixed framing (cap
  MAX_FRAME, peer-identity handshake first). Anti-entropy
  full-state uses the same channel for oversize entries instead
  of today's skip-and-log. TCP here is not the fallback anymore
  for large values; it is the designed path, UDP stays for
  liveness + small ops.
- Capability: PING/ACK gain a version/caps field. A peer that
  does not advertise OP2 never receives binary/large ops; the
  sender counts + logs skipped replication (never silent), and
  HELLO flag bit2 tells SDKs the cluster cannot carry binary
  values end-to-end. Interim gate option: with peers configured
  and any v1 peer present, binary/>4096 SET is rejected with
  code 12 rather than diverging silently — decision D4.
- Idempotence unchanged: replicated records carry absolute
  PN halves / OR-set tags / deadlines, so TCP redelivery and
  anti-entropy overlap stay safe. Pub/sub remains node-local,
  not replicated, in both modes.
- Security unchanged in kind: allowlist is not authentication,
  gossip stays on private network/VPN; length caps validated
  before allocation on the TCP channel exactly as §6.

## 10. Snapshot impact

Today: `SNAP1` text lines + SHA256 body digest, atomic rename,
1 GiB cap, load falls back to WAL on bad digest
(`zig/src/snapshot.zig`). Binary values break text lines the
same way as WAL.

- `SNAP2`: header `SNAP2` + SHA256, body = length-prefixed
  binary records (K/C/S/R/E equivalents with bytes fields).
  Loader accepts SNAP1 and SNAP2 forever.
- Writer emits SNAP2 **only when the store actually contains a
  binary or >4096 value**; otherwise SNAP1, preserving
  downgrade readability for v1-only data (same principle as §8A).
- Cap: 1 GiB file cap stays; a store of 1 MiB values hits it
  with ~1000 keys — save-refusal already exists and keeps the
  previous snapshot + WAL recovery; document the arithmetic for
  operators. Streaming save (no whole-body materialisation) is
  a known adjacent improvement, out of scope unless bench/RSS
  forces it.
- LSM/RocksDB mirror (`--lsm`, opt-in): binary-safe by nature,
  but its value encoding/length assumptions must be audited and
  tested with 1 MiB binary before v2 is enabled with `--lsm`.

## 11. SDK API mapping (all languages)

Common contract, additive only — no v1 signature breaks anywhere:

- Connect option `protocol: auto | v1 | v2` (spelling per
  language idiom). Default during rollout: `auto` in new SDK
  versions once server v2 ships (§12); `v2` = fail if HELLO
  downgrades; `v1` = never probe. Pool: negotiation per
  connection, pool is homogeneous because every dial runs the
  same option; a pooled conn that negotiated v1 in a v2 pool is
  discarded, not mixed.
- Bytes-first value API beside the string API:
  `setBytes/getBytes/publishBytes` (+ `set` accepting bytes
  where the language has one string type). `get` (string) on a
  binary value: decode UTF-8 strictly and error typed, never
  lossy-replace silently. Empty value ≠ missing in every API.
- Pipeline/batch builders unchanged in shape; results gain the
  bytes variant. Push subscription API unchanged; message type
  becomes bytes (string accessor decodes).
- Errors: server code (§5) exposed on the existing ServerError
  type; client-side validation mirrors caps (key token rules,
  value ≤ 1 MiB in v2, ≤4096 printable in v1 mode — validation
  is mode-aware, so an auto client that fell back to v1 rejects
  a 1 MiB value locally with a typed error, not a round trip).
- No hidden retries, maybe-committed, pool/reconnect/context
  semantics: unchanged from `docs/sdk.md`.

Per language (existing Go/JS first; PHP/Java/Python/Ruby/C#/
Erlang lanes are v1-in-flight in parallel — v2 mapping is the
target they adopt additively; Elixir/Rust are design targets):

| Lang | Bytes type | Zero-copy / notes |
|---|---|---|
| Go | `[]byte` (`GetBytes` into caller buffer exists; add `SetBytes` value form) | blocking-fd fast path unchanged; frame parse in place in existing 2 KiB→growable buffer |
| JS/TS | `Uint8Array` (`getBytes`); `get` decodes | subarray view + documented copy option; FIFO queue demux by id, push to subscription handler |
| PHP | `string` (already binary-safe) | `fread` exact-length loop; no ext deps |
| Java | `byte[]` / `ByteBuffer` | NIO channel, gathering write for pipeline |
| Python | `bytes` (sync + asyncio twins) | `memoryview` slices; struct pack header |
| Ruby | `String` ASCII-8BIT | `readpartial` state machine |
| C# | `byte[]` / `ReadOnlyMemory<byte>` | `System.IO.Pipelines` PipeReader zero-copy slices |
| Erlang | `binary` | `gen_tcp` raw + `{active, once}` flow control; binary pattern-match header |
| Elixir | `binary` | GenServer conn owner, same framing as Erlang lane |
| Rust | `Vec<u8>` / `Bytes` | tokio + BytesMut split frames zero-copy; sync client optional |

Conformance: one shared golden-vector file (hex frames:
every opcode, every reply type, push, errors, chunked MEMBERS,
1 MiB value hash, split-at-every-byte reassembly) consumed by
every SDK's tests plus server tests — the lockstep mechanism
`docs/sdk.md` already uses, extended to bytes.

## 12. Bench plan (v1 vs v2 vs raw)

Raw = hand-written minimal client per protocol (no SDK), so
three numbers per workload: v1-SDK, v2-SDK, raw (both framings
where they differ). Paired interleaved bursts on the shared VM,
alternating order, median — the method `docs/sdk.md` already
trusts; absolute ops/s quoted only with load noted. CI ramp for
connection scale (VM fd/CPU ceilings are not the protocol's).

Workloads: sequential PING / GET hit / SET (small); pipeline
10 / 100 / 1000; concurrent 10 / 100 / 1000 conns mixed;
connection ramp 10k→500k held (CI) with idle RSS/conn and
active ops/s; large values 4 KiB / 64 KiB / 1 MiB SET+GET
(throughput MB/s + ops/s, binary vs printable); mixed
read/write; pub/sub fanout 1→100/1000 subscribers small + 64 KiB
msgs; WAL on/off and gossip on/off for write paths. Metrics:
ops/s, p50/p99, client+server CPU, allocs/op, RSS/conn idle and
after large frame (buffer-shrink proof, §6).

Ship gates (proposed, Dominic to set final numbers):
v2 sequential ≥ v1 within noise; v2 pipeline-100 ≥ v1;
v2-SDK within 5% of raw-v2 on pipeline-100; idle RSS/conn no
regression vs v1 at ramp scale; 1 MiB value path shows exactly
the two documented copies (no hidden third).

## 13. Rollout / migration

1. **This design approved** (decisions §14 answered).
2. Server v2 behind `--proto2` (default off), epoll paths,
   WAL binary records + SNAP2 + gossip OP2/TCP as separate
   reviewable steps, each with crash/replay tests. Erlang lane:
   implement HELLO2 in the reference or document divergence in
   its STATUS — spec parity is the repo rule.
3. Go + JS SDKs: `protocol` option, opt-in `v2`, `auto`
   available but not default. Golden vectors land here.
4. Remaining SDKs adopt per §11 as their v1 lanes land.
5. Server `--proto2` default on; SDK default flips to `auto`
   in a minor release with changelog. v1 line protocol is
   **never removed** — it is the debug/human interface and the
   compat floor.
6. Downgrade story documented at each step: data written with
   binary/large values needs a v2 binary to read back (WAL/
   snapshot); v1-only data stays downgrade-readable by the
   conditional-format rule (§8/§10).

## 14. Decisions for Dominic

- **D1 HELLO shape**: `HELLO <max>` first-command-only, downgrade
  reply instead of error. Recommend: as designed.
- **D2 Keys stay printable ≤256**, only values/msgs go binary
  ≤1 MiB. Recommend: yes for v2.0.
- **D3 Empty value legal** in v2 (0 bytes ≠ missing). Recommend: yes.
- **D4 Durability phasing**: binary WAL records + SNAP2 +
  gossip OP2/TCP in the same release as protocol v2, or
  protocol first with code-12 rejection when WAL/peers cannot
  carry binary values. Recommend: WAL+snapshot with protocol
  (a SET that cannot survive restart is a trap), gossip TCP
  channel may follow one step later behind the HELLO cap bit +
  code 12 when peers are configured.
- **D5 BATCH frame**: reserve opcode, pipeline-only v2.0,
  bench decides. Recommend: yes.
- **D6 NO_REPLY flag**: reserve bit, implement only if bench
  demands. Recommend: yes.
- **D7 Subscriber queue cap**: `max(64 KiB, 2×max_msg)`
  configurable vs keep 64 KiB (large msgs to slow subs drop).
  Recommend: raise as designed, document memory math.
- **D8 Non-epoll paths** (VM/threaded/TLS/io_uring): downgrade
  to v1 via HELLO reply initially vs block v2 until all paths
  support it. Recommend: downgrade initially, TLS path second
  (shared parser), VM last or never (64 KiB page).
- **D9 UNSUBSCRIBE opcode**: add in v2 (cheap, clients ask) vs
  strict v1 parity. Recommend: add — v2-only, no compat cost.
  (If yes: opcode 0x12, INT remaining subscriptions.)
- **D10 SDK default**: `auto` default once server default-on,
  vs stay opt-in `v2`. Recommend: auto, with `v1` pin available.

## 15. Risks / open implementation questions

- Reactor integration: partial-frame state per conn in the epoll
  loop without regressing the small-op fast path (v1 line scan
  and v2 frame scan share the recv slab; mode branch per conn,
  not per byte).
- Reply coalescing: pipeline-100 replies + interleaved pushes
  in one out-buffer flush; MORE-chunked MEMBERS must not starve
  other conns (per-round send cap already exists).
- WAL scanner rewrite is the riskiest piece (recovery path);
  it gets its own step + fuzz/truncation tests before any
  binary record is written by default.
- Gossip TCP channel: connection management, peer identity,
  backpressure when a peer is slow (bounded queue, drop =
  anti-entropy repairs, never block the mutation path).
- 1 MiB values × shard lock hold time on SET/GET copy: measure
  in bench; if it hurts tail latency, chunked copy under lock
  or refcounted values become a follow-up design.
