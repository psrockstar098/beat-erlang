# How this level of concurrency was achieved

Simple words first: **a connection is not a thread and not a process in
the Zig variants. It is a 32-byte slot in a table.** One thread with
`epoll` watches all of them and only touches the ones that sent
something. That is the whole trick. Everything below is detail.

Measured at 350,000 held connections (CI run 48983438623, bench
`20261212-141230`, 4 vCPU runner shared by client and server, mixed workload,
pipeline 1, 0 errors everywhere). Runner variance is 20–40% between
runs — compare within one run only.

| Variant | Held | Ops/s | CPU | RSS |
|---|---:|---:|---:|---:|
| Zig single | 350k | 57,799 | 91% | 121.9 MB |
| Zig multi | 350k | 106,394 | 168% | 166.0 MB |
| Zig VM | 350k | 48,875 | 229% | 137.2 MB |
| Erlang | 350k | 39,363 | 209% | 3,323.0 MB |

CPU 100% = one core. All four held 1k→350k, 0 errors; multi and VM
held 500k measured (96,877 / 46,842 ops/s).

## The four ways to hold 350k connections

| Variant | One connection is… | Threads serving | Idle conn costs |
|---|---|---|---|
| Zig single | 32-byte slot | 1 reactor | slot only, no buffers |
| Zig multi | 32-byte slot | N reactors (SO_REUSEPORT) | slot only, no buffers |
| Zig VM | slot + share of 16 WASM actors | N reactors, one VM per worker | slot only |
| Erlang | one BEAM process | all schedulers | process heap (hibernated) |

## Zig single — one epoll reactor

Code: `zig/src/event_loop.zig` (`EpollServer`). This is the default
and measured single-core path (`--workers 1`); io_uring is opt-in
(`--uring`) only — multi-reactor (one ring per worker,
SO_REUSEPORT), one WAL barrier and one `submit_and_wait` per CQE
batch. CI-benched 2026-12-12 (run 49020856843): same speed as epoll multi, ~11x memory; epoll stays default.

- **Slot table.** Connections live in chunks of 4,096 slots that never
  move. A slot is 32 bytes (comptime-asserted): fd, generation,
  buffer indexes, packed flags including epoll interest. Queues carry
  (slot id, generation), so a stale reference to a recycled
  connection is detected and skipped.
- **Idle = no heap.** Recv goes into one shared 32 KiB scratch
  buffer; complete lines execute in place. Only a partial line or
  leftover pipeline is stashed, in a pooled buffer. Drained output
  buffers return to the pool. Pool caps per reactor: 4,096 buffers,
  2 MiB total retained — RSS scales with *active* connections, not
  held ones.
- **Level-triggered epoll, lazy interest.** Fast path does no
  `epoll_ctl` per request. Read interest is `IN|RDHUP`, write
  interest added only when output blocks. A connection with no
  interest is removed from epoll entirely — `EPOLLHUP` fires even
  for a zero-interest registration and would spin the loop.
- **Batch rounds.** One round: up to 4,096 epoll events, 4,096
  connection visits, 16,384 commands, 32 commands per connection
  (fairness: one pipelining client cannot monopolize the loop),
  64 KiB send per connection. Replies collect in a reply slab
  (retained cap 512 KiB) and go out in one send pass.
- **Accept gating.** `acceptReady` runs only when the listen socket
  was signaled, the event batch filled, or accepts resume after
  EMFILE pause — no guaranteed-EAGAIN `accept4` syscall every round,
  and a long batch cannot starve accepts (that starvation is what
  used to cap the VM variant below 100k).
- **Backpressure.** Reads pause at 64 KiB unsent replies, resume
  below 16 KiB. A slow reader cannot pin unbounded memory.
- **WAL flush barrier.** Replies are held until the round's WAL
  batch is written to the kernel (`flushWalForReplies`), once per
  round, not per command. `fdatasync` runs on a background thread
  every 2 ms — the loop never waits on disk sync.

Bytes/conn math at 200k: 200,000 × 32 B slots = 6.4 MB, plus ready/
dirty queues, slab, pool, and the store itself. Measured total above
idle: 386 B/conn. The rest is kernel socket state, which is not in
our RSS but is real memory on the box (see OS side below).

## Zig multi — reactors + sharded store

Code: `serveMulti` in `zig/src/event_loop.zig`, sharding in
`zig/src/kv.zig`. Default mode (`--workers auto`, max 16).

- N reactor threads, each with its own SO_REUSEPORT listen socket —
  the kernel balances accepts — its own epoll instance and slot
  table, exactly as single.
- The store is split into N shards. A key's shard is
  `Wyhash(key) % N`, the same hash the shard maps use, computed once
  at parse time (`parsed.key_hash`).
- **Direct shard execution (pass 5).** Every command executes on the
  connection's own reactor, under the target shard's mutex. Earlier
  versions dispatched cross-core over SPSC rings + eventfd and
  re-parsed the line on arrival; that hop cost more than the mutex.
  The rings remain in code, idle and shrunk, for revert/future use.
- **FIFO argument.** Only the connection's reactor ever processes
  that connection, in wire order, appending each reply before
  parsing the next line. Replies cannot overtake each other.
- **WAL order argument.** Each shard function holds the shard mutex
  across WAL append + in-memory commit. There is no per-reactor WAL
  staging buffer anywhere, so file order = append order = apply
  order per key. Replay reproduces live state.
- Accepted risk: a hot shard's mutex bounces between reactors.
  Uniform keys spread load; hot-key skew is the known weak spot.

## Zig VM — WASM actors on zwasm

Code: `zig/src/vm.zig` (host), `zig/src/vm_guest.zig` (guest),
plugged into the same epoll loop through a generic `LineExecutor`
hook, so connection handling above is shared, not copied.

- Actors are WebAssembly instances on zwasm. The host keeps epoll,
  store, WAL, gossip, supervision. Guest calls host imports
  (`env.kv_get/set/del/incr/addset/hasset`, `send`, `spawn`) and
  exports `init`/`handle`; signatures are validated at instantiate.
- **Bounded pool, default 16 actors** (`--vm-actors`). One instance
  per connection does not scale (≥64 KiB linear memory each), so
  connections pin round-robin onto the pool. Measured ~0.30 MiB RSS
  per instance; throughput was flat at 16/32/64, so 16 is pure
  memory saving. Spawned actors beyond the pool are real instances.
- **Fuel budget** per message (default 1,000,000): a runaway actor
  traps instead of starving the loop — preemptive fairness raw Zig
  does not have.
- **Supervision:** one-for-one restart on trap/fuel exhaustion.
  **Hot-swap:** `HOTSWAP` restarts actors onto a new module version
  without dropping host, connections, store, or WAL (actor state
  resets).
- **Round budget:** executor rounds cap at 1,024 visits / 2 ms so
  WAL flush + send passes stay frequent.
- Limit, honest: zwasm's host-import path is an **interpreter**.
  VM mode now runs one reactor + VM per worker (multi-worker),
  which is how it beats Erlang at 200k — at higher CPU (268%).

## Erlang — process per connection

Code: `apps/erlang/src/`. The OTP way, done properly after the
fair-fight fixes.

- One `gen_server` process per connection (`beat_conn`), under 64
  sharded `simple_one_for_one` supervisors (`beat_conn_sup`), fed by
  64 acceptors (`beat_acceptor`, backlog 65,535) pinned to shards.
- Reads (`GET`/`HASSET`) go direct to ETS from the connection
  process — no middleman. Writes route by `phash2(Key)` to one of
  32 writer shards (`beat_kv_shard`), each group-committing its own
  WAL file: one `file:write` per batch before replies, background
  `fdatasync` ~2 ms behind — the same durability point as Zig.
- Flow control `{active, 64}` with passive re-arm; idle connections
  hibernate after 5 s, shrinking the heap.
- Why heavy: even hibernated, a BEAM process + socket + buffers is
  kilobytes, not 32 bytes. Measured 7,760 B/conn at 200k — ~20×
  Zig single. Erlang's wins are elsewhere: isolation, preemptive
  scheduling, hot code upgrade. It holds 200k with 0 errors; it
  just pays memory and CPU (218%) to do it.
- History: Erlang once stuck at ~489 held in CI. Cause was our own
  code — per-request hibernate (a full GC per command), one shared
  WAL process with sync per batch, acceptor stalls. Fixed; the
  numbers above are the fair fight.

## Kernel / OS side — the other half

User-space leanness is necessary, not sufficient. At 200k+ the
kernel is a co-author:

| Limit | What it caps | What we do |
|---|---|---|
| fd limit (`ulimit -n`) | sockets per process | harness raises via `prlimit` where allowed; CI hard limit was 208,192 |
| `net.core.somaxconn` | listen backlog (silently truncates `listen()`) | `bench/tune.sh` raises to 65,535 best-effort, logs before/after |
| `tcp_max_syn_backlog` | half-open connects in a burst | raised best-effort in `bench/tune.sh` |
| Ephemeral ports | client connections per source IP (~28k) | client binds across 127/8 loopback aliases; port range widened in CI |
| Kernel socket buffers | RAM per connection, both sides | small buffers; counted honestly — 500k conns × 2 sides is GBs of kernel memory |
| TIME_WAIT / conntrack | churn after disconnect storms | raised caps in bench tuning; cumulative ramp avoids churn |

Client and server share the CI box, so client CPU/memory/fds count
against the same 4 vCPU / 16 GB. At 200k they already use most of
it; that caps measurement before it caps the server.

## The ladder: 500k, 1M, 5M, 10M

- **500k:** attempt wired into CI (kernel tuning + separate 500k
  ramps after the 200k compare). No held number is claimed until a
  run artifact proves it.
- **1M:** needs a bigger server host and separate load-generator
  machines. One free runner cannot hold 1M server sockets + 1M
  client sockets.
- **5M / 10M:** serious hardware. At ~400 B/conn user-space that is
  2–4 GB of connection state alone, plus kernel socket memory on
  both sides, plus the CPU to touch them. The design is ready —
  slot table, no per-connection buffers — proving it needs machines
  free tiers do not give.

Design detail: [system-design.md](system-design.md). VM detail:
[vm.md](vm.md). Numbers history: `bench/STATUS.md`.
