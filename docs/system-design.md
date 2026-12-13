# System design

One distributed key-value/echo program, implemented four ways (Zig
single, Zig multi, Zig VM, Erlang) against one spec and one
benchmark. This doc is the design. How the connection count is
achieved: [concurrency.md](concurrency.md). VM detail:
[vm.md](vm.md).

## Spec

TCP, line-delimited, one-line replies. Default port 5555 (Zig) /
5556 (Erlang in examples). Keys/members/channels space-free printable, 1-256 bytes; values/messages 1-4096 bytes. Exact spec: [protocol.md](protocol.md).

| Command | Reply | Meaning |
|---|---|---|
| `PING` | `+PONG` | liveness |
| `SET <key> <value>` | `+OK` | write plain value |
| `GET <key>` | `$<value>` or `$-1` | read (counters read as decimal) |
| `DEL <key>` | `:1` / `:0` | delete value/counter/set |
| `INCR` / `INCRBY` / `DECR` | `:<total>` | PN-Counter |
| `ADDSET <key> <member>` | `+OK` | OR-Set add |
| `HASSET <key> <member>` | `:1` / `:0` | OR-Set membership |
| `DELSET <key> <member>` | `:1` / `:0` | OR-Set remove |
| `CARD` / `MEMBERS` | `:<n>` / `*<n>` + lines | set size / sorted members |
| `EXPIRE` / `TTL` | `:1`/`:0` / `:<secs>` | per-key deadline |
| `PUBLISH` / `SUBSCRIBE` | `:<queued>` / `+OK <n>` | node-local pub/sub, `!` deliveries |
| `CRASH` | — (connection dies) | kill only this connection/actor |
| `QUIT` | — (silent close) | clean close |

VM guest adds actor commands (`SPAWN`, `SEND`, `SPIN`, `HOTSWAP`)
through the same line protocol; see `zig/src/vm_guest.zig`.

Every variant provides: supervision with crash restart, WAL +
snapshots, gossip replication with CRDTs, optional mTLS. Same
protocol, same durability point, same benchmark — both sides real.

## Components

```mermaid
flowchart LR
  C[Clients] -->|TCP lines| R[Reactor / acceptors]
  R --> E[Execute command]
  E --> S[(Sharded store<br/>values · counters · sets)]
  E --> W[WAL append]
  W -->|flush before replies| K[(wal file)]
  W -.->|fdatasync ~2ms| K
  S --> SN[Snapshot]
  E -->|replicate op| G[Gossip]
  G <-->|UDP SWIM-lite / TCP fallback| P[Peers]
  G -->|applyReplicated| S
```

| Piece | Zig | Erlang |
|---|---|---|
| Connection layer | epoll reactors, 32 B slots (`event_loop.zig`) | process per conn, 64 acceptors (`beat_conn`, `beat_acceptor`) |
| Store | sharded hash maps, 16 B small values (`kv.zig`) | ETS + 32 writer shards (`beat_kv`, `beat_kv_shard`) |
| CRDTs | PN-Counter, OR-Set (`crdt.zig`) | same (`beat_crdt`) |
| WAL | one file, group commit (`wal.zig`) | per-shard files, group commit |
| Snapshots | line format + SHA-256 (`snapshot.zig`) | term dump, pause/rotate/resume |
| Gossip | SWIM-lite UDP + TCP fallback (`gossip.zig`) | gossip + anti-entropy (`beat_gossip`) |
| Supervision | hand-built actors/supervisors; VM = WASM actors | OTP supervision trees |
| mTLS | OpenSSL 3.0 (`tls.zig`), tested live | OTP `ssl`, tested live |
| LSM | RocksDB when present, bounded config (`lsm.zig`) | — (ETS + WAL) |

## Data flow

**Read** (`GET`, `HASSET`): parse once → hash key once → shard mutex
(Zig) or direct ETS lookup (Erlang) → reply. No WAL, no replication.

**Write** (`SET`, `DEL`, `INCR`, `ADDSET`), in order:

1. Parse; compute key hash once, reuse for shard choice and map probe.
2. Take the shard mutex. It is held across steps 3–4 — this is what
   makes WAL order equal apply order.
3. Append the record to the WAL pending buffer (never writes here,
   never blocks on disk).
4. Commit in memory (prepared-commit: allocation done before append,
   so commit after append cannot fail halfway).
5. Release mutex; queue the reply behind the round's flush barrier.
6. End of round: WAL batch written to the kernel in one `write`,
   then replies sent. Background thread `fdatasync`s every ~2 ms.
7. Replicate the op to peers via gossip (skipped when no peers).

**Recovery:** load snapshot if its SHA-256 verifies, then replay WAL
records in file order, stopping at the first corrupt/torn tail line.
Snapshots never truncate the WAL, so WAL replay alone always
reconstructs state; a bad snapshot only costs time. Snapshot write
is tmp-file + atomic rename, refused above 1 GiB rather than
writing one load would reject.

**Replication:** gossip carries `PING`/`ACK` liveness (suspect 3 s,
dead 8 s), `OP` mutation messages, and `SYNC_REQ` anti-entropy
(full state as `OP` burst; next round repairs loss). Peer identity
is source IP + advertised gossip port (TCP port + 1000). UDP first,
short TCP connection fallback with identical bytes where UDP is
blocked. Incoming ops apply through the same shard-mutex + WAL path
as local writes, so replicated state is durable here too.

**CRDT merge:** PN-Counter halves merge by per-node max (INCR/NEGCR records carry
absolute per-node values, so duplicate delivery never double-counts).
OR-Set merges by union of add/remove tags; a remove only removes
tags the remover observed — concurrent add wins.

## Durability guarantee

Stated once, matched exactly on both sides:

- **Reply means the record is in the OS kernel.** An acknowledged
  write survives SIGKILL of the server process. No window.
- **Power loss window ≈ 2 ms + one fdatasync.** Sync is batched
  behind replies on a background thread, in Zig and Erlang alike.
  Neither side pays per-write fsync; neither side skips the write.
- Torn tail writes are detected (checksum in Zig WAL records,
  CRC-framed terms in Erlang) and ignored on replay.

## Supervision and self-healing

- `CRASH` kills exactly one connection (Zig slot / Erlang process /
  VM actor). The loop, store, and other connections keep serving.
- Zig VM: one-for-one actor restart on trap or fuel exhaustion;
  hot-swap onto a new module without dropping connections.
- Erlang: OTP supervisors; connection children are temporary
  (a crashed connection is not restarted — the client reconnects),
  writer shards and gossip are supervised workers.
- Hand-built Zig actor runtime + supervision trees +
  work-stealing scheduler (`actor.zig`, `supervisor.zig`,
  `scheduler.zig`, `lockfree.zig`) back the `--threaded` path.
- Kill-test in the harness: SIGKILL mid-load, restart, data present.
  Failover test: peer takes over reads after a node dies.

## Distribution

- Membership and failure detection: SWIM-lite gossip as above.
- Consistency: eventual. Plain `SET` is last-writer-wins by arrival;
  counters and sets converge by CRDT merge; anti-entropy repairs
  missed ops within one sync round.
- Known hole, stated plainly: plain-value `DEL` has no tombstone in
  anti-entropy dumps, so a peer that missed the delete can resurrect
  the key on the next sync. Proper fix needs tombstones (protocol
  change); noted, not hidden. OR-Set removes do carry tombstones.
- mTLS: mutual, both sides verify certificates (OpenSSL in Zig,
  OTP `ssl` in Erlang), tested live. VM mode does not combine with
  mTLS yet.

## Honest limits

| Piece | State |
|---|---|
| GPU offload | Planned only — no GPU here, no fake code (`gpu.zig`) |
| eBPF / XDP | Planned only — design + integration point documented (`ebpf.zig`) |
| QUIC | ngtcp2 linked; handshake blocked in this environment; TCP fallback carries traffic (`quic.zig`) |
| DPDK | `rte_eal` wired; no packet I/O here (`dpdk.zig`) |
| io_uring | Multi-reactor loop, opt-in `--uring`, CI-benched 2026-12-12: epoll-multi speed, ~11× memory; epoll default (`uring.zig`) |
| Zig VM | Interpreter, one host thread, actor pool default 16; ~23.6 MB binary vs ~5.8 MB raw |
| Erlang DEL | Resurrection via anti-entropy possible (above) |
| 500k conns | Attempt wired into CI; no held number claimed yet |
| 1M+ conns | Needs large host + several load generators |

## Repo layout

```
zig/src/        Zig implementation (event_loop, kv, wal, vm, gossip, …)
apps/erlang/    Erlang/OTP implementation
bench/          C++ harness (bench.cpp), run.sh, tune.sh, results/
docs/           concurrency.md, system-design.md, vm.md
.github/        CI: build, unit tests, 1k..350k ramp, 500k attempt
```

## Build, run, bench

```sh
# Zig (0.17.1)
cd zig && zig build -j2
./zig-out/bin/beat-zig --port 5555 --data-dir /tmp/beat-zig             # multi (default)
./zig-out/bin/beat-zig --workers 1 --port 5555 --data-dir /tmp/beat-zig # single
./zig-out/bin/beat-zig --vm --port 5555 --data-dir /tmp/beat-zig        # VM actors
./zig-out/bin/beat-zig --port 5555 --data-dir /tmp/beat-zig --peers host:5555  # clustered

# Erlang (OTP 25+)
cd apps/erlang && make && make test
bash run.sh --port 5556 --data-dir /tmp/beat-erl

# Benchmark: all four, 1k..350k ramp, six tests
# (scalability, concurrency, load, performance, CPU, memory)
bash bench/run.sh compare
```

Tests: Zig unit 49 passed / 3 skipped, Erlang eunit 11/11, smoke
suites (`zig/tests/integration.zig`, `beat-test smoke|multi|vm|all`),
harness kill-test/failover.
Latest numbers and verdict: [README](../README.md).
