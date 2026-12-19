# Security — Zig side

Scope: the Zig variants (raw single, raw multi, VM). The Erlang
reference is not covered here.

## Threat model

beat-zig is a benchmark-grade distributed KV service built for
**trusted networks**. Performance and concurrency are the priority
(Dominic's standing direction); critical safety — auth bypass,
data loss, sandbox escape, crash — is fixed with cheap checks,
while slow hardening is documented as accepted risk below instead
of applied. Concretely:

- The **client port has no authentication** (plaintext mode). Anyone
  who can reach it can read/write/delete all keys, `CRASH` their
  own connection, and drive load. Run it on a private network, or
  use mTLS mode (all three `--tls-*` flags) where client
  certificates are required and verified.
- The **gossip port** (client port + 1000, UDP + TCP fallback) is
  for configured peers only and belongs on a private network/VPN.
- The **VM guest module** (`--vm-module`) is operator-supplied code
  running in a WASM sandbox; it is not trusted with host memory,
  but it is trusted to use the KV imports as any client could.
- **Local files** (WAL, snapshot, LSM dir) are trusted. An attacker
  who can write the data dir already owns the state.

## Fixed (critical, cheap checks)

1. **Gossip sender check** (`zig/src/gossip.zig`). `OP`,
   `SYNC_REQ`, and `PING` are acted on only when the sender
   matches a configured peer: source IP + advertised gossip port,
   or — old message format, UDP only — the exact source address.
   Before this, any sender could `OP SET ...` (unauthenticated
   remote write into store + WAL) or `SYNC_REQ` a full-state dump
   to an arbitrary address. With no `--peers`, gossip is never
   started, and an empty peer table matches nobody anyway.
   Residual: this is an allowlist, not authentication — see
   "Gossip peer-match limits" below.
2. **Replicated-payload validation before WAL**
   (`Store.validateReplicatedPayload`, `zig/src/kv.zig`). Exact
   arity per verb (`SET`/`DEL`/`INCR`/`ADDSET`), every token
   printable ASCII ≤ 256 bytes (no control/newline), node id
   ≤ 64 bytes, counter value a non-negative i64, payload
   ≤ 1024 bytes. Malformed payloads are rejected and never
   WAL-logged; previously they were logged verbatim, permanently
   poisoning replay. Counter arithmetic saturates at
   `maxInt(i64)` (`crdt.addClamped`) — a replicated entry at the
   ceiling can no longer overflow-panic or wrap negative.
3. **Partial TLS flags fail closed** (`zig/src/main.zig`). Any of
   `--tls-cert/--tls-key/--tls-ca` without all three exits with an
   error instead of silently serving plaintext.
4. **WAL torn-tail truncation** (`zig/src/wal.zig`, `main.zig`).
   Replay reports the first-corrupt offset; startup truncates the
   WAL to the valid prefix (fsynced) before accepting writes, and
   terminates a final record torn exactly at its newline.
   Previously new appends landed after the corrupt tail and were
   stranded at the next replay — acknowledged writes silently
   lost. Repair failure is fatal (fail closed).
5. **VM admin commands gated** (`--vm-admin`, default off;
   `zig/src/vm.zig`). Client `HOTSWAP` and `SPAWN` reply
   `-ERR admin disabled` unless the operator opted in, and the
   guest `spawn` import is gated the same way. Guest return
   values/pointers in `deliver`/`instantiate` are validated
   (negative/OOB → actor restart, never host panic). Host KV
   imports enforce the wire token rule (printable, ≤ 256 bytes)
   and treat out-of-bounds guest slices as errors — previously an
   OOB `kv_set` wrote the empty key/value. `log`/`send` imports
   are size-capped and control-byte-checked.
6. **TLS path bounds** (`zig/src/tls.zig`). Max line 8192 bytes
   (same as plaintext paths; overlong closes the connection —
   previously the line buffer grew without bound), plus
   `SO_RCVTIMEO`/`SO_SNDTIMEO`: 10 s handshake, 60 s read idle.
   Cheap because TLS is thread-per-connection.
7. **Actor/supervision bounds** (`actor.zig`, `supervisor.zig`,
   `scheduler.zig`, `lockfree.zig`, `net.zig`). Supervisor
   exit/shutdown messages ride a priority control lane, so a
   flooded data mailbox cannot drop `stop()` or starve exit
   notifications; restart intensity is capped (10 restarts /
   10 s, monotonic clock) so a crash-looping factory cannot
   spawn threads forever; duplicate live actor ids are rejected
   and link notifications are generation-checked (no stale
   incarnation delivery); queue capacities are validated at
   runtime (cap 0 / non-power-of-two is an error in every build
   mode, not a debug assert); scheduler queues are capped and
   LIFO pop is aged against starvation; exited connection
   actors on the threaded path are reaped instead of leaking.
8. **Unknown-command echo** (`kv.zig`, `vm_guest.zig`). The
   command is echoed only if it is a printable token ≤ 64 bytes;
   raw binary/control input gets a generic `-ERR unknown command`
   instead of being reflected on the wire.

## Accepted risks (documented, deliberately not "fixed")

These are real exposures traded for speed/concurrency. Each is
mitigated by deployment (private network, mTLS, operator limits),
not by per-request work on the hot path:

- **No auth on the plaintext client port.** Trusted-network only.
  Adding per-connection auth would tax every benchmarked path;
  mTLS mode is the authenticated option.
- **Slowloris / no idle timeout on the epoll path.** The epoll
  reactors hold idle/slow connections at ~hundreds of bytes each
  (that is the 200k-connection design point); there is no
  idle-timeout sweep and no per-connection rate limit. An
  attacker with network reach can hold connections and drip
  bytes; the cost is bounded memory per connection, not threads.
  Operators can bound the count with `--max-connections <n>`
  (default 0 = unlimited; excess connects are closed immediately
  and counted). The thread-per-connection paths are bounded
  differently: `--threaded` caps live connection actors at 1024
  with 300 s read / 30 s write socket timeouts, and TLS mode has
  its own socket timeouts (item 6 above).
- **Unbounded state and WAL growth.** No key quotas, eviction, or
  per-connection state caps: a client can create keys/counters/
  set members until memory runs out, and the WAL is never
  truncated by snapshots, so it grows until the operator rotates
  it. Quota checks and eviction would sit on every mutation.
- **OR-Set quadratic behavior.** `ADDSET` duplicate-check,
  `HASSET`, and merge scan pair lists linearly, so a set with N
  (member, tag) pairs costs O(N) per add and O(N·M) per contains
  against tombstones. A hostile client can build one huge set and
  make every operation on it expensive. An index would fix it at
  a memory cost for the common small-set case; not paid.
- **Output amplification.** `SYNC_REQ` from a peer returns the
  full state (now peer-only, still large); `GET` replies are
  value-sized; pipelining lets a client queue unbounded replies
  behind one connection. No output quotas are enforced.
- **Shard hash skew.** Keys route by Wyhash (seed 0, known) modulo
  shard count. An attacker can craft keys that all land on one
  shard/reactor and serialize on its mutex, defeating multi-core
  scaling for that traffic. A secret hash seed would cost a
  config/coordination story across nodes; not paid.
- **Gossip peer-match limits.** The sender check matches source
  IP + advertised gossip port. UDP source addresses can be
  spoofed, the advertised port is a claim (the TCP fallback's
  ephemeral source port is why identity rides in the message),
  and same-IP peers are distinguished only by that claim. It
  stops casual/accidental cross-talk and unauthenticated writes
  from arbitrary addresses; it does not stop a determined
  attacker on the gossip network. Keep gossip on a private
  network/VPN; do not expose port+1000.
- **VM client commands `CRASH`/`SPIN`/`SEND`** remain available
  without `--vm-admin`: `CRASH` traps only the caller's actor
  (connection closes, supervisor restarts it), `SPIN` burns one
  fuel budget then restarts, `SEND` is mailbox-capped. They are
  part of the protocol demo surface; the damage is bounded to
  the caller's connection/actor.
- **Counter saturation.** Totals pin at `maxInt(i64)` instead of
  growing past it. Exact totals beyond that are unrepresentable;
  saturation is the documented behavior, not an error.

## Operator checklist

- Plaintext mode: bind/reachable only from trusted hosts.
- Untrusted reachability: mTLS with all three `--tls-*` flags
  (partial flags now refuse to start).
- Gossip port (client port + 1000, UDP and TCP): peers only,
  private network/VPN.
- `--vm-admin` only when HOTSWAP/SPAWN are actually needed, and
  only on a trusted client network — it is not authenticated
  beyond reachability.
- Watch data-dir disk usage: WAL growth is operator-rotated.
