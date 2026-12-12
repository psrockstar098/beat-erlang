# Erlang side: security posture

Scope: `apps/erlang/**`. Priority is performance/concurrency;
critical holes are fixed cheaply, medium/low hardening that
would slow the serving path (connection caps, client idle
timeouts, quotas) is deliberately not done. Accepted risks are
listed at the bottom.

## Fixed (critical)

- **Safe term decoding.** Every `binary_to_term` on network or
  file bytes (gossip UDP, gossip TCP, WAL replay, snapshot load)
  uses `[safe]`: no new atoms, no funs/pids/refs/ports from the
  wire. All atoms in legitimate terms already exist in the
  loaded modules.
- **Gossip op schema validation.** Before `apply_remote`, ops
  must be `{set,K,V}` / `{del,K}` / `{counter,K,Map}` /
  `{addset,K,Member,Tag}` / `{orset,K,Adds,Removes}` with
  printable-ASCII keys/values/members of 1–256 bytes, counter
  maps bounded (≤1024 entries, values in i64 range), OR-Set
  adds/removes and tag lists bounded, tag integers in i64 range.
  The legacy non-idempotent `{incr,...}` delta op is no longer
  accepted from the network. `{state,...}` op lists are capped
  (8192/message; senders chunk dumps to ~48 KB), `{members,...}`
  lists are capped and each entry validated (node id, IPv4
  literal only — no DNS lookups on peer input, port ranges,
  gossip port = TCP port + 1000), and the peer set is capped at
  128. Malformed messages are dropped; they cannot crash the
  gossip server, a writer shard, or the coordinator.
- **Gossip listener gating.** The gossip UDP/TCP sockets bind
  only when `--peers` is configured or `--gossip` is given. A
  standalone node exposes no gossip port at all.
  - With configured peers and no `--gossip` (strict mode),
    every gossip message must come from a configured/known
    peer: exact address + gossip port (UDP source port must
    match the claimed gossip port) and, once bound, matching
    node id. Unknown senders get no state dump and cannot
    write. Peers must be configured with the address they
    actually send from, on both sides.
  - `--gossip` additionally enables open join-based formation
    from unknown peers. That is a trusted-network-only mode.
  - Wire format note: `{kv_op,...}` and `{members,...}` now
    carry the sender's node id + gossip port. Upgrade all
    cluster members together; mixed versions will not replicate.
- **Gossip TCP bounds.** `packet_size` capped at 1 MiB on the
  listener and on outbound connections; readers time out after
  60 s waiting for a frame and close the connection (a real
  peer reconnects on its next send). State dumps are chunked so
  the cap does not break anti-entropy on a large store.
- **WAL torn-tail truncation.** Replay stops at the first
  torn/corrupt/schema-invalid record and truncates the file to
  the last good offset before appends resume, so records
  written after a crash are not stranded behind garbage.
- **No raw reflection.** Unknown client commands get a static
  `-ERR unknown command`; client bytes are never echoed back.

## Accepted risks (documented, not fixed)

- **No cryptographic peer authentication.** Gossip identity is
  an allowlist on address/port/node-id claims. UDP source
  spoofing, or any host that can send from a configured peer's
  address (same host, shared NAT, compromised peer), can inject
  ops or request a dump. **Gossip requires a trusted network**
  (private subnet / VPN / firewall rules); never expose the
  gossip port (TCP port + 1000, UDP and TCP) to untrusted
  networks. `--gossip` open-join mode is weaker still: anyone
  who can reach the port can join, dump, and write.
- **Client protocol is unauthenticated** (plain TCP; `--tls`
  gives mTLS). Anyone who can reach the client port can read
  and write all keys and issue `CRASH` for their own
  connection. No connection caps, idle timeouts, or quotas by
  design (performance priority); volumetric DoS is handled by
  network placement, not the server.
- **CRDT payload growth by a legitimate-but-hostile peer** is
  bounded per message, not in aggregate: an authorized peer can
  still fill the store over time. Trusted peers only.
- **Local files are trusted.** WAL/snapshot decoding is safe
  and schema-checked, but a writer with data-dir access can
  still replace state with schema-valid contents. Protect the
  data directory with filesystem permissions.
- **Distributed Erlang (`--node`/`--dist-peer`)** uses the
  standard cookie model; treat the cookie as a credential and
  keep distribution ports on a trusted network.
