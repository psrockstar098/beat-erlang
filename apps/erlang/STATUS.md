# beat-erlang — STATUS

Reference implementation of the distributed KV/echo TCP service the Zig
library is measured against. All code under `apps/erlang/` (1,779 lines
of Erlang + tests). No git commands were run; no secrets, tokens, keys
or credentials are in any file (TLS certs are generated at runtime
into the data dir by `run.sh`, never committed).

## Environment

- **Erlang/OTP 25** (erts 13.2.2.5, `erl`/`erlc` at `/usr/bin`), Ubuntu
  24.04, 4 CPUs. `rebar3` NOT installed — plain `erlc` + Makefile.
- **VM replacement mid-task:** the VM was replaced around 03:07 and
  the parent's Erlang install was wiped (`erl: command not found`,
  `/usr/lib/erlang` gone, `/tmp` wiped). Reinstalled OTP 25 from the
  parent's scripts (`scripts/install-erlang.sh` + `install-erlang2.sh`,
  with the `main` package index re-fetched first), debs in
  `/tmp/erlang-install/`. The dpkg lock was held by a system os-intent
  replay (podman install) for ~220s; install completed after it freed.
  `erlang-ssl` was left unconfigured (`iU`, missing
  `erlang-runtime-tools` → `erlang-mnesia`) and was finished afterwards
  (`apt-get install erlang-mnesia erlang-runtime-tools` +
  `dpkg --configure -a`); all three packages are now `ii` and
  `application:ensure_all_started(ssl)` returns
  `{ok,[crypto,asn1,public_key,ssl]}`.
- **This VM blocks UDP outright:** `gen_udp:send` returns
  `{error, eperm}` and Python `sendto` raises `PermissionError`.
  Gossip therefore runs over its TCP fallback here (see below).

## What is implemented (all real, verified)

- **Wire protocol** (`src/beat_conn.erl`): `PING`, `SET`, `GET`, `DEL`,
  `INCR`, `ADDSET`, `HASSET`, `CRASH`, `QUIT`, `-ERR` on unknown /
  malformed. Keys/values: single tokens, printable ASCII, 1–256 bytes.
  Prints exactly `listening on 0.0.0.0:<port>` on stdout when ready.
- **CLI** (`src/beat_main.erl`, `run.sh`): `--port`, `--data-dir`,
  `--peers host:port,...`, `--node`, `--dist-peer` (repeatable),
  `--tls`, `--help`. Defaults port 5555, data-dir `./data`.
- **OTP structure**: `beat_erlang_app`, `beat_erlang_sup`
  (one_for_one), `beat_kv` (gen_server, ETS), `beat_conn_sup`
  (simple_one_for_one, temporary children), `beat_acceptor` (listener
  + 4 acceptors, replaces dead acceptors in place), `beat_conn` (one
  gen_server actor per connection, `gen_tcp` or `ssl` transport).
- **Persistence** (`src/beat_kv.erl`): `disk_log` WAL
  (`<data-dir>/wal.log`, synchronous `disk_log:log/2` per mutation),
  replay on start, file snapshots every 60s + on demand
  (`snapshot.term`, WAL rotated after snapshot). Survives `kill -9`
  (verified below, including WAL repair after unclean shutdown).
- **CRDTs** (`src/beat_crdt.erl`): real G-Counter (INCR) and OR-Set
  (ADDSET/HASSET) with commutative/idempotent merge. Counters
  replicate as full merged maps (not deltas), so duplicate or
  out-of-order delivery cannot double-count.
- **Gossip** (`src/beat_gossip.erl`): real SWIM-lite — ping/ack with
  500ms timeout, suspect after 1 miss, dead after 3, join, member
  exchange, anti-entropy full-state sync every 5s and on join.
  **Transport is dual:** UDP primary (gossip port = TCP port + 1000);
  at startup the node probes UDP by sending to itself, and if the
  send fails it runs gossip over TCP on the same port (length-prefixed
  `{packet, 4}` terms, persistent connections). A peer dead over UDP
  is also tried over TCP. SWIM semantics are identical on either
  transport. A TCP gossip listener always runs alongside the UDP
  socket. Peer identity is by node id (one entry per node; a
  known-good `--peers` address is never replaced by an advertised
  one — see "Bugs found").
- **mTLS** (`src/beat_tls.erl`, `run.sh`): `--tls` generates a
  self-signed CA + server + client cert with openssl into
  `<data-dir>/tls/` at runtime (keys `chmod 600`), server started
  with `{certfile, keyfile, cacertfile, verify, verify_peer}` +
  `fail_if_no_peer_cert`. Verified with `openssl s_client` below.
- **Distributed Erlang** (`src/beat_dist.erl`): `--node` starts a
  named node (`net_kernel:start`, shortnames unless the name contains
  `@`, then longnames), `--dist-peer` nodes are `net_adm:ping`ed at
  start. Two-node cluster verified below. Note: `epmd` must be
  running; on this VM it was started once with `epmd -daemon` and
  stayed up. (An early dist failure was `epmd` not running yet, not
  a code bug.)
- **Supervision proof**: `CRASH` exits only that connection's actor
  (temporary child, not restarted); the supervisor reports
  `child_terminated / connection_crash_requested` and the server keeps
  serving other connections and accepts new ones. Covered by
  `test/beat_protocol_test.erl` and visible in test output.

## Planned / NOT implemented

- **QUIC**: not implemented. Erlang's `quicer` NIF is not available
  here (no rebar3, no prebuilt quicer). Documented as planned in
  `src/beat_dist.erl` and `README.md`, not present.
- No other planned items: everything else in the spec is done.

## Verification (all run for real)

### `make` — clean compile

```
$ cd apps/erlang && make
erlc -o ebin src/beat_acceptor.erl src/beat_conn.erl ... src/beat_tls.erl
```
No warnings, no errors (one earlier `unsafe variable` fix and one
`get/1` auto-import clash fixed during development).

### `make test` — 11/11 pass in ~6s

```
$ make test
======================== EUnit ========================
module 'beat_kv'
  beat_kv: set_get_del_test...ok
  beat_kv: incr_test...ok
  beat_kv: orset_test...ok
  beat_kv: wal_replay_test...ok
  beat_kv: snapshot_restore_test...ok
  beat_kv: remote_apply_test...ok
  beat_kv: wal_repair_after_kill_test...ok
module 'beat_crdt'
  beat_crdt: gcounter_test...ok
  beat_crdt: orset_test...ok
beat_protocol_test: protocol...ok        (incl. CRASH supervision proof)
beat_gossip_test: two_node_replication...[2.090 s] ok
=======================================================
  All 11 tests passed.
```

### Live smoke — SIGKILL persistence (port 15755)

```
$ ./run.sh --port 15755 --data-dir /tmp/smoke
listening on 0.0.0.0:15755
PING            -> +PONG
SET mykey myvalue -> +OK
INCR mycnt      -> :1, :2
ADDSET myset member1 -> +OK
GET mykey       -> $myvalue
HASSET myset member1 -> :1
$ kill -9 <beam pid>            # SIGKILL, no clean shutdown
$ ./run.sh --port 15755 --data-dir /tmp/smoke
disk_log: repairing "/tmp/smoke/wal.log" ...
listening on 0.0.0.0:15755
GET mykey       -> $myvalue
INCR mycnt      -> :3
HASSET myset member1 -> :1
```

### Live two-node replication (ports 15561/15562)

```
SET replkey replval / INCR repcnt / ADDSET repset mem   on A (15561)
GET replkey -> $replval, INCR repcnt -> :2, HASSET repset mem -> :1   on B (15562)
ADDSET backset mem2 on B -> HASSET backset mem2 -> :1 on A
```

### Live mTLS (port 15756)

```
$ ./run.sh --port 15756 --data-dir /tmp/tlsdata --tls
generating mTLS test certificates in /tmp/tlsdata/tls ...
listening on 0.0.0.0:15756
$ printf 'PING\nSET tlsk tlsval\nGET tlsk\n' | openssl s_client \
    -connect 127.0.0.1:15756 -quiet \
    -CAfile /tmp/tlsdata/tls/ca.crt \
    -cert /tmp/tlsdata/tls/client.crt -key /tmp/tlsdata/tls/client.key
+PONG
+OK
$tlsval
```
Plain TCP to the TLS port gets a TLS alert (unusable); `s_client`
without a client certificate fails with `alert certificate required`
(SSL alert 116) — mutual auth is enforced.

### Live distributed cluster (ports 15757/15758, hostname htch-runtime)

```
A: distributed node: 'beat1@htch-runtime' / listening on 0.0.0.0:15757
B: distributed node: 'beat2@htch-runtime'
   dist peer 'beat1@htch-runtime': pong / listening on 0.0.0.0:15758
probe: ping beat1: pong, ping beat2: pong,
       nodes: ['beat1@htch-runtime','beat2@htch-runtime']
SET distkey distval on A -> GET distkey on B -> $distval
```

## Bugs found and fixed during verification (all real)

1. `.app` env overwrite: `application:set_env` before
   `ensure_all_started` is overwritten by the `.app` file's env
   (nodes silently listened on 5555). Fixed: `application:load`
   first, then `set_env`, then start (`src/beat_main.erl`, protocol
   test).
2. `disk_log:log_term/2` does not exist — the API is `disk_log:log/2`.
3. `disk_log:open` with `{repair, true}` returns
   `{repaired, Log, Recovered, BadBytes}` after an unclean shutdown,
   not `{ok, Log}` — the restart crashed on the badmatch. Fixed to
   accept both; regression test `wal_repair_after_kill_test` added.
4. UDP blocked on this VM (`gen_udp:send` → `{error, eperm}`).
   Added the TCP gossip fallback with a startup UDP probe.
5. `self()` inside a `spawn_link` fun is the child's pid, not the
   server's — gossip TCP readers cast at the acceptor and messages
   were silently dropped. Fixed by capturing `self()` before spawn
   (init + acceptor-restart handler).
6. TCP ping/ack/state messages did not carry the sender's gossip
   port, so a TCP peer could never be resolved and no ack ever
   flowed. Wire format extended: ping/ack/state_req/state now carry
   `GossipPort`.
7. Counter double-count (`:3` instead of `:2`): nodes advertised
   their non-loopback address, producing two peer entries per node
   and double delivery of INCR deltas. Fixed twice: (a) counters
   replicate as full merged maps (idempotent merge), (b) one peer
   entry per node id.
8. `self_addr()` advertises the sandbox egress address
   (`198.19.0.2`); connecting to it raised a sandbox approval card
   and hung the test run. Fixed: a known-good `--peers` address is
   never replaced by an advertised one (see `note_peer`). The
   pending approval for 198.19.0.2:16562 is moot — no approval
   should be needed anymore.
9. `make test` hung for ~271s even after passing: spawned gossip
   nodes survive `erlang:halt()` and hold the make pipeline's
   stdout pipe open. Fixed in the test: spawn strings record the
   beam pid (`echo $$ > /tmp/beat-gossip-*.pid`) and the cleanup
   kills by pid file. `make test` now takes ~6s with no strays.
10. A UDP bind failure (`eaddrinuse` — a Zig test binary from the
    parallel Zig work holds UDP 16555/16556) took the whole node
    down at startup. Fixed: UDP open failure degrades to TCP-only
    instead of crashing init.
11. Members lists could add the node itself as a peer. Guarded.

## Integration fix (parent, 2026-12-11 ~04:25 GMT)

**WAL durability bug found by the bench harness kill-test, fixed here.**
`run.py --kill-test` reported `data_survived: false` for Erlang while
the manual smoke test had shown survival. Root cause, proven with a
timed repro (`/tmp/repro4.py`): `disk_log:log/2` buffers — after a SET
that already replied `+OK`, `wal.log` stayed 8 bytes (header only) and
the record only landed on disk ~2s later. A SIGKILL inside that window
lost the record. The `wal_repair_after_kill_test` eunit test had missed
it because it kills only the kv gen_server, not the beam, so the
disk_log process lived on and flushed on its timer.

Fix (`src/beat_kv.erl`, `wal/1`): call `disk_log:sync/1` after every
`disk_log:log/2`, so the record is in the OS page cache before the
mutation replies. Still not fsync-per-write (no power-loss claim).
Re-verified: `make test` 11/11, harness `--kill-test` now reports
`data_survived: true`. The header comment in `beat_kv.erl` was
corrected to describe the buffering honestly.

## Caveats / honest limits

- **UDP gossip was never exercised live on this VM** (UDP send is
  blocked at the sandbox level). The UDP code path is the same
  `handle_datagram` logic used by the TCP path for message handling,
  but a live UDP-only run has not been observed here. On a normal
  host the startup probe returns `ok` and UDP is used.
- **Durability is SIGKILL-level, not power-loss-level:**
  `disk_log:log/2` is a synchronous write to the OS, so state
  survives `kill -9` (proven above), but there is no fsync per
  write; a full OS/power crash could lose the tail. `disk_log:sync/1`
  runs on snapshot and graceful shutdown.
- **Throughput not benchmarked here** — that is the harness's job
  (`bench/`); no performance claims are made.
- Two sandbox approval cards timed out unanswered during this
  session (one for the 198.19.0.2 gossip connect, one unidentified
  during a `make test` run). Both are moot after fix #8; nothing
  was approved by me.
- `/tmp/beat-gossip-a` / `/tmp/beat-gossip-b` data dirs and
  `/tmp/beat-gossip-*.pid` files may linger after test runs; the
  test removes the data dirs but a stale `node.id` can survive a
  killed run. Harmless (node ids are meant to be stable).
- The Zig test binary (`.zig-cache/.../root --seed=...`, pid 17683
  at time of writing) holds UDP 16555/16556 — I did not touch it;
  smoke tests used other ports (15755–15758).

## Files

```
apps/erlang/
  beat_erlang.app.src  Makefile  run.sh  README.md  STATUS.md  .gitignore
  src/  beat_erlang_app.erl  beat_erlang_sup.erl  beat_kv.erl
        beat_conn.erl  beat_conn_sup.erl  beat_acceptor.erl
        beat_gossip.erl  beat_crdt.erl  beat_tls.erl
        beat_dist.erl  beat_main.erl
  test/ beat_protocol_test.erl  beat_gossip_test.erl
```

## Fair-fight audit (2026-12-11, branch erlang/fair-fight)

Dominic challenged whether the Erlang side was handicapped (CI:
7.3k ops/s at 50k conns, 49k errors, failed 100k/200k). It was.
Ranked findings, worst first:

1. **Single gen_server for every command, reads included.** All
   50k connections funnelled through one mailbox; the public ETS
   table with read_concurrency was never read directly. Server CPU
   sat at ~82% of ONE core locally while other schedulers idled.
   Queueing delay then hit the 5s default `gen_server:call`
   timeout, crashing connection processes — the 49k measure errors.
2. **`disk_log:sync/1` per mutation** (3/8 of the mixed workload),
   serialised through the disk_log process. The Zig side
   group-commits; Erlang was paying a sync per write for the same
   stated guarantee.
3. **Gossip cast per mutation even with zero peers** — every
   mutation queued in the gossip mailbox to fold over an empty map.
4. **4 acceptors, backlog 1024**, default socket buffer.
5. **No VM flags**: default process limit 262144 and port limit
   65536 (harness already raised +Q) cap a 200k ramp; no async
   thread pool for file IO.
6. Minor: `valid_token` built a list per token; connection
   processes never hibernated (~6.7KB/idle conn locally).

Fixes (same spec/protocol/durability semantics):
- GET/HASSET read ETS directly in the connection process
  (read+write concurrency). Mutations route by `phash2(Key)` to
  32 writer shards (`beat_kv_shard`), each serialising its keys.
- Group commit per shard: overlay computes the batch, WAL terms
  `alog` + ONE `disk_log:sync`, ETS applied, then replies.
  Reply still means the record survives SIGKILL — identical
  guarantee to Zig's write-to-kernel-before-reply. Overlay means
  readers never see an undurable write.
- Snapshot pauses shards (flush + queue), dumps, rotates WAL,
  resumes. Shard crash links to the coordinator; supervisor
  restart replays the WAL.
- Broadcast skipped entirely until a peer has ever been seen
  (peers are never removed, so the set-once flag is exact).
- Acceptor pool `max(10, min(64, schedulers*4))`, backlog 4096,
  socket buffer 2048. Connection processes hibernate between
  lines. `run.sh`: `+P 524288 +Q 1048576 +A 64`.
- Mutation calls use infinity timeout (queueing = backpressure,
  bounded by in-flight commands).

Verification: eunit 11/11; harness kill-test recovery 485ms data
survived; failover key visible 1.9ms; 8x2000 concurrent INCR =
exact 16001; SIGKILL durability of SET+INCR verified manually.

Local bench (shared 4-CPU VM, fd cap 4096, client+server contend;
identical params, mixed, pipeline 1, 5s/level):
before 1000 conns 4,766 ops/s p50 141ms, 3000 conns 3,138 ops/s
p50 806ms. After: 1000 conns ~10.8-13.5k ops/s, 3000 conns
~10.8-12.8k ops/s p50 107-171ms, 0 errors. ~3x locally; the VM
quota caps both sides, so CI 50k/100k/200k is the real test —
branch CI does not trigger (main-only workflow), numbers land
after merge.

Genuinely Erlang's cost, not our code: ~5KB/idle connection
(process heap/stack + port + driver buffer, after hibernate)
vs Zig's 40B slot; per-op message copying and GC; disk_log
process serialises syncs across shards. Expect Erlang to close
much of the gap, not all of it.
