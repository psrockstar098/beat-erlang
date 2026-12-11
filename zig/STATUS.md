# STATUS.md — beat-erlang Zig side

Last verified: **2026-12-11 ~04:15 GMT**, Zig 0.17.1, Ubuntu 24.04, 4 CPUs,
~900 MB free RAM, single NUMA node, no GPU.

Everything below is what was actually run. Nothing is claimed from
code-reading alone.

## Verdict

- `zig build -j2` — **passes** (binary `zig-out/bin/beat-zig`, 18,020,258 bytes).
- Unit tests (direct `zig test` invocation) — **30/30 pass, 0 fail, 0 skip**
  (run 9, `/tmp/test-run9.log`, `TEST EXIT: 0`).
- Live smoke test `zig/smoke-test.py` — **30/30 checks pass**
  (`ALL SMOKE TESTS PASSED`, final run 2026-12-11 ~04:15 GMT).
- `zig build test -j2` (the build-system test step) — **hangs in this
  environment** (test runner `--listen=-` server mode; repeatedly
  backgrounded past 120 s with zero output). This is environmental, not a
  test failure: the same test binary run directly finishes in ~7 s.
  Use the direct command in "Verify commands" below.

## Verify commands

Build:

```sh
cd zig && ~/.local/bin/zig build -j2
```

Tests (direct invocation — the reliable path here; the `.zig-cache/o/<hash>`
segments are cache-derived and may change after a clean rebuild, re-derive
them from the `zig build` command line if stale):

```sh
cd zig && ~/.local/bin/zig test \
  --dep build_options --dep c_openssl --dep c_lsm --dep c_ngtcp2 --dep c_dpdk \
  -Mroot=src/root.zig \
  -Mbuild_options=.zig-cache/o/8ef3041debaa59e1ddb21c9077d14e8e/options.zig \
  -Mc_openssl=.zig-cache/o/163b19b62a72ef2892ef6b929210d516/c_openssl.zig \
  -Mc_lsm=.zig-cache/o/fe530fc56a4698858821aded29bed6b8/c_rocksdb.zig \
  -Mc_ngtcp2=.zig-cache/o/7472af429e0798785f6ea8129effef78/c_ngtcp2.zig \
  -Mc_dpdk=.zig-cache/o/d3fdc11c10103d562113826959edebd7/c_dpdk.zig \
  -lssl -lcrypto -lrocksdb -lngtcp2 -lrte_eal -lc --cache-dir .zig-cache -j2
```

Live smoke test (protocol, CRASH isolation, SIGKILL durability, two-node
replication, `--no-uring`, mTLS with and without a client cert):

```sh
cd zig && python3 smoke-test.py
```

## Test results (run 9, 2026-12-11)

30 tests, all pass:

| # | Test | Result |
|---|------|--------|
| 1 | root test_0 | OK |
| 2 | actor: send, handle, mailbox full | OK |
| 3 | actor: crash kills only that actor | OK |
| 4 | sys.mutex: heavy contention does not lose a wake | OK |
| 5 | supervisor: crash is observed | OK |
| 6 | supervisor: restart factory is invoked on crash (`supervisor: restarted actor 77 (victim)`) | OK |
| 7 | scheduler: all tasks run and stealing happens | OK |
| 8–10 | lockfree MPMC queue (round trip / full then drains / multi-producer drain) | OK |
| 11 | lockfree SPSC ring: round trip and wraparound | OK |
| 12 | wal: append, kill-simulated reopen, replay | OK |
| 13 | wal: torn tail is ignored, not replayed | OK |
| 14 | snapshot: save, load, digest check | OK |
| 15 | kv: protocol round trip in-memory | OK |
| 16 | kv: wal replay restores state | OK |
| 17 | lsm: backend status is honest — `lsm backend: rocksdb (available=true)` | OK |
| 18–20 | crdt G-Counter (concurrent merge / serialize round trip), OR-Set add/merge/add-wins | OK |
| 21 | gossip: two nodes replicate a write within 5s | OK |
| 22–24 | simd hash matches scalar; keysEqual exact; OpenSSL SHA-256 known vector | OK |
| 25 | numa: detects topology — `NUMA: 1 node(s) detected (node0: 4 cpus); single-node machine, mbind is a no-op` | OK |
| 26 | tls: mTLS handshake, PING, and rejection without a client cert | OK |
| 27 | quic: status is honest — `QUIC: EXPERIMENTAL — ngtcp2 linked, but the QUIC TLS crypto backend (ngtcp2_crypto_ossl) is not packaged for Ubuntu 24.04, so handshakes cannot complete; TCP fallback in use` | OK |
| 28 | dpdk: status is honest — `EAL: Detected CPU lcores: 4` … `EAL: FATAL: Cannot init VFIO` → `dpdk: rte_eal_init failed (expected on this VM: no hugepages/NIC)` | OK |
| 29 | ebpf: status is honest | OK |
| 30 | gpu: status is honest | OK |

## Smoke test results (final run, 2026-12-11 ~04:15 GMT)

All 30 checks passed:

```
PASS: PING -> +PONG
PASS: SET k1 hello -> +OK
PASS: GET k1 -> $hello
PASS: GET missing -> $-1
PASS: INCR ctr -> :1
PASS: INCR ctr -> :2
PASS: ADDSET s m1 -> +OK
PASS: HASSET s m1 -> :1
PASS: HASSET s m2 -> :0
PASS: DEL k1 -> :1
PASS: GET k1 after DEL -> $-1
PASS: BOGUS x -> -ERR
PASS: SET onlyone -> -ERR
PASS: second connection PING -> +PONG
PASS: CRASH closes only its own connection
PASS: server still serves the first connection after CRASH
PASS: GET durable after SIGKILL restart -> $yes
PASS: GET durable-ctr after SIGKILL restart -> $1
PASS: PING after restart -> +PONG
PASS: write SET repl-key on node A -> +OK
PASS: INCR repl-ctr on A -> :1
PASS: ADDSET on A -> +OK
PASS: read repl-key on node B within 5s -> $repl-val
PASS: read repl-ctr on B -> $1
PASS: HASSET repl-set on B -> :1
PASS: --no-uring PING -> +PONG
PASS: --no-uring SET -> +OK
PASS: --no-uring GET -> $u
PASS: mTLS with client cert: PING -> +PONG
PASS: mTLS without client cert: no +PONG (handshake rejected)
ALL SMOKE TESTS PASSED
```

Server startup log (plain TCP path, verbatim):

```
NUMA: 1 node(s) detected (node0: 4 cpus); single-node machine, mbind is a no-op
lsm backend: rocksdb (available=true)
QUIC: EXPERIMENTAL — ngtcp2 linked, but the QUIC TLS crypto backend (ngtcp2_crypto_ossl) is not packaged for Ubuntu 24.04, so handshakes cannot complete; TCP fallback in use
DPDK: WIRED, NOT RUNNABLE HERE — EAL may init with --no-huge/--no-pci, but there is no DPDK-bound NIC, so no packet I/O is possible; kernel stack in use
eBPF/XDP: PLANNED — no program or loader; needs CAP_BPF + an XDP-capable NIC, neither available on this VM
GPU: PLANNED — no GPU on this VM, no CUDA/HIP runtime; CPU @Vector SIMD in simd.zig is the real vector path
beat-zig: WAL replay: 0 records applied
beat-zig: io_uring unavailable (error.PermissionDenied); falling back to threaded server
net: threaded std.Io path active
listening on 0.0.0.0:5555
```

## Per-module status

| Module | Kind | State |
|---|---|---|
| `actor.zig` — actor runtime | hand-built | Implemented + tested. Bounded mailbox (256), spawn/send/link/monitor, crash = only that actor dies. |
| `supervisor.zig` — supervision trees | hand-built | Implemented + tested. Restartable factories; crash observed and replacement spawned. |
| `scheduler.zig` — work-stealing scheduler | hand-built | Implemented + tested. Per-worker deques; thieves steal half from the front; 400-task test proves steals > 0. |
| `lockfree.zig` — MPMC queue + SPSC ring | hand-built | Implemented + tested. Vyukov-style bounded MPMC; multi-producer/single-consumer drain test. |
| `net.zig` — threaded TCP server | hand-built | Implemented + tested live. **This is the live serving path on this VM.** |
| `uring.zig` — io_uring loop | hand-built | Code-complete, **NOT runnable on this VM**. `IoUring.init` returns `error.PermissionDenied` (sandbox/seccomp blocks `io_uring_setup`; proven directly: the syscall returns -1 EPERM even though `/proc/sys/kernel/io_uring_disabled` = 0). Server falls back to `net.zig` at runtime and logs which path is active. The io_uring loop has never been proven live anywhere. |
| `wal.zig` — append-only WAL, fsync, replay | hand-built | Implemented + tested live. SIGKILL restart restores values (smoke test). Torn tail is ignored on replay. |
| `snapshot.zig` — snapshots | hand-built | Implemented + tested. `SNAP1` format, SHA-256 digest header, atomic rename; bad digest refused. |
| `kv.zig` — KV store | hand-built | Implemented + tested live. Full wire protocol. INCR records carry the absolute per-node value, so replay and duplicate gossip delivery are idempotent (max-merge, never double-count). |
| `lsm.zig` — LSM storage | C/asm-library-backed (RocksDB 8.9.1 via C API) | Implemented + tested. `rocksdb/c.h` + `librocksdb` present; build probes and links it; `lsm backend: rocksdb (available=true)` in test and live logs. KV store writes through to RocksDB. Compaction/memtable/SSTables live inside RocksDB. Falls back to WAL+memory if RocksDB open fails. LevelDB probed as second choice, not installed. |
| `crdt.zig` — G-Counter + OR-Set | hand-built | Implemented + tested. Merge = per-entry max (counter), tag union with add-wins (set). |
| `gossip.zig` — SWIM-lite + replication | hand-built | Implemented + tested live. UDP SWIM-lite (ping/ack, suspect >3 s, dead >8 s) **plus a TCP fallback that is what actually replicates on this VM**: UDP `sendto` returns EPERM even to 127.0.0.1 (proven 2026-12-11), so `sendTo` falls back to short TCP connections on the same gossip port (TCP port + 1000). Two-node replication verified live (SET/INCR/ADDSET arrive within 5 s). |
| `simd.zig` — vectorized hashing/comparison | hand-built @Vector + C/asm-library-backed (OpenSSL EVP SHA-256) | Implemented + tested. @Vector 4-lane FNV-1a hash used by the WAL checksum hot path; test proves it matches the scalar reference. SHA-256 is OpenSSL EVP (assembly-backed), known-vector test for "abc". Labelled exactly as that — @Vector is hand-built SIMD, not an "asm library". |
| `numa.zig` — NUMA allocator | hand-built | Implemented + tested. Parses `/sys/devices/system/node/online`; `mbind` via syscall when a node is requested; falls back to the page allocator with a log. This VM: 1 node, reported honestly. |
| `tls.zig` — mTLS | C/asm-library-backed (OpenSSL 3.0) | Implemented + tested live. Real mTLS: server loads cert chain + key, verifies key match, loads CA, `SSL_VERIFY_PEER | SSL_VERIFY_FAIL_IF_NO_PEER_CERT`. Verified live with `openssl s_client`: cert client gets `+PONG`; cert-less client is rejected at `SSL_accept` (`peer did not return a certificate`) and never reaches the protocol. |
| `quic.zig` — QUIC transport | C-library-backed scaffold (ngtcp2 0.12.1), EXPERIMENTAL | libngtcp2 is present and linked (`ngtcp2_cid_init` proven live in the test). **Handshakes cannot complete here**: Ubuntu 24.04 ships no `libngtcp2-crypto-ossl-dev`, and OpenSSL 3.0 has no QUIC TLS APIs (those live in the quictls fork, not installed). TCP fallback is the live path. |
| `dpdk.zig` — DPDK | C-library-backed (DPDK 24, `rte_eal`) | Wired to the real API and called live: `rte_eal_init` runs in the test and fails with `EAL: FATAL: Cannot init VFIO` (expected — no hugepages, no bound NIC). **Not runnable on this VM**; no packet I/O is possible here. There is no single `libdpdk`; the link is `rte_eal`, whose DT_NEEDED entries pull the rest. |
| `ebpf.zig` — eBPF/XDP | PLANNED only | Interface + design doc + honest status. No program or loader; needs CAP_BPF + an XDP-capable NIC, neither available here. |
| `gpu.zig` — GPU offload | PLANNED only | Interface + design doc + honest status. No GPU on this VM, no CUDA/HIP runtime. |
| `sys.zig` — raw-syscall wrappers | hand-built | Implemented. Needed because Zig 0.17 removed most of `std.posix` socket/file calls and `std.fs`. Includes the futex-based `Mutex` (lost-wake fix: `unlock` wakes whenever the previous state was non-zero). |

## Things that failed during this session (and what was done)

- **io_uring blocked by the sandbox.** `IoUring.init` → `error.PermissionDenied`
  despite `/proc/sys/kernel/io_uring_disabled` = 0. Proven with a direct
  `io_uring_setup` syscall returning -1 EPERM. Fallback to the threaded
  server is the live path; the io_uring loop is unproven live.
- **UDP blocked on this VM.** `sendto` → EPERM even to loopback. Gossip
  gained a TCP fallback on the same port; that is what replicates live.
- **`takeDelimiterExclusive('\n')` in Zig 0.17.1 leaves the `\n` in the
  stream** (it tosses only the content length), so the second command on a
  connection read as `""` forever and flooded `-ERR empty command`.
  Fixed in `net.zig` by using `takeDelimiterInclusive('\n')` and stripping
  the delimiter by hand; verified by the passing smoke test.
- **`zig build test` hangs** in this environment (test-runner listen mode);
  direct `zig test` is the reliable verify path.
- **DPDK translate-c gap:** `rte_version()` lives in `rte_version.h`, not
  `rte_eal.h`; `src/c/c_dpdk.h` now includes both.
- **First smoke run left a stray server** (the script exited on FAIL without
  cleanup) and a **second smoke run deleted its own WAL** on restart
  (`start_server` wiped the data dir). Both were test-harness bugs, not
  server bugs; fixed in `smoke-test.py` (tracked servers + `finally`
  cleanup + preflight kill of stale listeners + `wipe=False` on restart).
- **Lost-wake in `sys.Mutex`, lost task in `scheduler.stealHalf`,
  shutdown dropping queued work, double-frees in the kv tests** — all found
  by the test suite during this session and fixed; regression tests added
  (mutex heavy-contention test: 8 threads × 2000 cycles = 16,000 increments,
  asserted exactly).
- **`erlang-ssl` half-installed** blocked the first apt installs of
  `librocksdb-dev` / `libngtcp2-dev` / `libdpdk-dev` (unmet dependencies);
  fixed with `apt-get install -y --fix-broken`, after which all three
  libraries installed and their headers verified present.

## Known limits / open items

- io_uring path never proven live (blocked on this VM); benchmark claims
  about io_uring rest on code + fallback, not a live run.
- QUIC handshake blocked (no crypto backend package for Ubuntu 24.04).
- DPDK cannot do packet I/O here (no hugepages / bound NIC).
- `zig build test` hangs here; use the direct `zig test` command above.
- mTLS server leak note: on a fatal startup error (e.g. bind failure) the
  debug allocator reports a small leak of the duped TLS path strings
  (`main.zig` parseArgs) — cosmetic, error path only, no leak on the
  running path.
- No benchmark numbers yet — this build is the program; benchmarking
  Erlang vs Zig is the parent's next step.

## 2026-12-11 optimization pass

- Serving: io_uring probed first; epoll event loop
  (`src/event_loop.zig`) is the measured path here (io_uring_setup
  EPERM). Round-robin fairness budgets, pooled connections/buffers,
  backpressure, SIMD newline scan. `--threaded` keeps the old
  actor-per-connection path; `--epoll` forces epoll.
- WAL group commit: write before reply, fdatasync coalesced
  (2 ms window; see pass 3 below). Acknowledged writes survive SIGKILL
  (kill-test + smoke prove it); power-loss window ~2 ms + fdatasync.
  RocksDB write sync off; WAL is the durability barrier.
- Request path: `Store.executeInto` (fixed tokens, reusable output),
  capacity-retaining values, stack ADDSET tags, cached G-Counter
  total, O(1) OR-Set contains, smp_allocator, ReleaseFast default.
- std.Io audit (Dominic's direction): Future = snapshot task;
  Select = snapshot watchdog race; Group = gossip anti-entropy
  fan-out; Batch/Operation.net_send = gossip replicate fan-out;
  MultiArrayList = gossip peer table (SoA); BitStack = per-peer ack
  history; std.simd = newline scan; std.valgrind memcheck =
  pooled-buffer annotations; std.posix = socket constants/options
  in sys.zig. `std.Io.Evented` does not compile in Zig 0.17.1
  (references missing `Operation.net_accept`) — verified locally;
  fiber-per-connection also cannot reach 500k (60 MiB virtual stack
  per fiber). Docs pages at ziglang.org returned 403 to the fetcher;
  APIs were read from the installed 0.17.1 stdlib source.
- Tests: 31/31 unit, smoke all pass. Bench: see README before/after.

## 2026-12-11 optimization pass 2 (own review; AI Studio not used)

- Epoll loop: consumption offset instead of memmoving the input
  remainder after every command; recv directly into the pooled
  connection buffer, once per visit (level-triggered re-notifies);
  epoll interest cached so unchanged masks skip epoll_ctl;
  connections in an array with swap-removal instead of a hash map.
- Mutex: waiter count, so uncontended unlock pays no futex WAKE
  syscall. WAL/kv: manual record/reply formatting instead of
  std.fmt; replication payloads formatted only when a peer exists.
- Verified: 28 passed / 3 skipped unit tests (LSM/QUIC/DPDK libs
  absent after VM replacement), smoke all pass. Pipelined mixed
  workload, single connection: ~0.17M -> ~3.6-4.8M ops/s locally
  (the old per-command memmove dominated). The compare harness
  does not pipeline and is client-bound locally, so its numbers
  barely move; CI ramp is the comparison that counts.

## 2026-12-11 optimization pass 3 (Google AI Studio review applied)

- Source: Gemini 4 Hydrogen (AI Studio, Thinking Medium) review of
  the hot path at 42670b9. All seven items verified against the
  code and applied; none rejected. Two adaptations: buffer pool
  instead of a shared scratch buffer (same idle-memory result, no
  extra copy path), and the redundant epoll MOD removal also
  applied to the line-too-long close (same pattern as QUIT).
- WAL: `append` never fdatasyncs (was every 128 records mid-batch,
  ~51k ops/s ceiling); flush-to-kernel at 256 KiB, fdatasync
  coalesced in flushForReplies/syncIfDue (2 ms window / 8192
  records). Write-before-reply and ~2 ms power-loss window
  unchanged. pending/unsynced counters atomic (gossip thread vs
  event-loop unlocked reads were a data race).
- Epoll: batch limits 4096 events (heap array) / 8192 visits /
  32768 commands per round, per-conn cap stays 32. Idle conns hold
  no heap I/O buffers (bounded pool, 1024 buffers, >128 KiB freed;
  valgrind annotations kept). No epoll MOD on QUIT.
- kv/main/scheduler: counter-map guard on SET; unused Scheduler no
  longer started in main (nothing submitted to it; library + tests
  keep it); stealHalf O(n) instead of O(n^2); markDead OOM parks
  the conn on an orphan list instead of recycling under the
  ready/dirty queues; --node validated 1..64 bytes (addSetFast tag
  buffer guard too).
- Verified locally: 28 passed / 3 skipped unit (libs absent),
  smoke all pass (CRASH isolation, SIGKILL durability, two-node
  replication, mTLS). Pipelined mixed, single connection, median
  of 3: tmpfs 1.69M -> 2.21M ops/s; workspace disk 15.2k -> 181k
  ops/s (the fdatasync stall, removed). Local 1000-conn harness
  unchanged within noise (10,720 -> 10,451 ops/s, client-bound).
  3000 idle connections: 6.1 MB RSS total.

## 2026-12-11 optimization pass 4 (AI Studio Extra High review applied)

- Source: Gemini 4 Hydrogen (AI Studio, Thinking Extra High) review
  of the same hot path; additions over the Medium pass above.
  Every bug claim was verified against the code before fixing;
  all eight held. Rank 2 (multi-core SO_REUSEPORT reactors +
  key-partitioned Store shards, cross-core ops over SpscRing +
  eventfd) was NOT implemented in this pass: major architecture
  change, pending Dominic's decision (implemented in pass 5). Gemini's projection for it (1.5M-4M+ ops/s)
  is a claim, not a measurement; its Rank 1 projection (250-500k
  ops/s on the CI ramp) was also not met — the ramp is bounded by
  the Python load generator and one-request-at-a-time clients.
- WAL (Rank 1+6): fdatasync moved to a background thread with
  atomic written/synced sequence counters, no mutex held during
  sync; event loop no longer wakes every 1 ms for WAL sync.
  appendParts formats records directly into the pending buffer
  (checksum over the written region, on-disk bytes identical),
  hex-pair table, streaming replay in 1 MiB chunks (64 MiB cap
  gone; corrupt no-newline chunk = truncated tail). Durability
  unchanged: write-to-kernel before replies (SIGKILL-safe),
  power-loss window ~2 ms + one fdatasync. Spawn failure falls
  back to inline group-commit. No hard backpressure if
  written-synced grows under sustained write pressure (noted,
  not implemented).
- Event loop (Rank 3+4): connections are 32-byte slots in a
  chunked table that never moves; ready ring/dirty/epoll carry
  (id, generation) references, stale refs skipped — structurally
  kills the use-after-recycle corruption. Shared 32 KiB scratch
  recv, pooled leftover/output buffers (4096 max, valgrind
  annotations paired), ready ring buffer, backlog 65535,
  TCP_NODELAY on listen fd, RLIMIT_NOFILE raised in main, batch
  limits 4096/4096/16384 (per-conn cap 32).
- Bugs fixed: RDHUP 100% CPU spin + dropped replies on half-close
  (peerEof flushes pending out, RDHUP dropped when paused/
  closing; verified 0.010 s CPU over 2 s with 200 half-closed
  conns, replies delivered); EMFILE accept busy-loop (pause on
  fd quota, resume on close); max_line_len bypass when the
  newline arrived in the same read (verified rejected, not
  executed); HashMap uninitialized slot on OOM in kv/crdt/
  snapshot (reserve + dupe before insert); SpscRing/MpmcQueue
  wraparound panics (wrapping arithmetic); Scheduler.start error
  leak (errdefer stop/join/free).
- Store (Rank 5): 24-byte SmallValue SSO (23-byte inline, manual
  tag; snapshot/gossip read via .slice()); del via
  getEntry/removeByPtr with empty-map guards; branchless
  validToken; single-pass tokenizer; length-bucket dispatch;
  16-byte SIMD newline pass. Batch store locking rejected:
  uncontended futex mutex is already syscall-free and snapshot
  save holds the lock for its whole scan.
- Lockfree/scheduler (Rank 7): cache-line-aligned positions,
  cached peer cursors in SpscRing; stealHalf was already O(n)
  from pass 3.
- Verified locally: 30 passed / 3 skipped unit, smoke all pass
  (CRASH, SIGKILL, replication, mTLS), targeted half-close /
  line-length / no-spin / crash checks pass. Pipelined A/B vs
  dd8fc26, alternating runs, replies + INCR total verified:
  disk 200k-op median 303k -> 828k ops/s; tmpfs 1M-op median
  1.12M -> 1.23M ops/s (200k-op tmpfs runs were noise-dominated).
  Local 1000-conn harness 6,212 -> 7,013 ops/s (client-bound).
- CI ramp run 48775123060 (commit 3b939a3): Zig 54,283 ops/s @1k
  -> 48,099 @20k, p99 26 -> 437 ms, RSS 16.4 -> 145.1 MB, 0
  errors; Erlang 5,523 -> 2,946 ops/s, 16,804 errors @20k.
  Ops/s below the previous run for both sides (runner variance,
  ~20% between runs); RSS and 20k p99 improved.

## 2026-12-11 pass 5 (Rank 2: single-core + multi-core selectable)

- Dominic's order: support both. `--workers 1` = the exact
  single-core epoll path above, behavior unchanged. `--workers N`
  (2..16) = N SO_REUSEPORT reactor threads, shard i owned by
  reactor i. `--workers 0`/`auto` (default) = CPU count capped
  at 16 — Erlang uses all BEAM schedulers, so auto is the fair
  fight; 1 stays for exact single-core numbers. Multi-core setup
  failure (e.g. no SO_REUSEPORT) falls back to single-core epoll
  with a log line. mTLS/`--threaded` keep their loops but execute
  against the sharded store; reactors take precedence over
  io_uring (one ring cannot use the other cores).
- Store sharding is internal (`kv.zig`): per-shard mutex + maps,
  owner = hash(key) % shards; WAL/LSM/replication shared. Every
  existing caller (gossip, snapshot, TLS, threaded, io_uring)
  routes by key under the owning shard's mutex. Snapshot locks
  one shard at a time (not atomic across shards; recovery
  replays the full WAL over it and every record form is
  idempotent in WAL order). Gossip full-state iterates shards;
  incoming replication routes internally.
- Cross-core ops: cache-line-aligned SPSC ring per ordered
  reactor pair + eventfd wakeup batched on a flag transition.
  Owner executes, writes the WAL batch to the kernel, only then
  pushes the reply — no reply is sent before its mutation is
  SIGKILL-durable in either mode. Single WAL file kept (format,
  replay, snapshot, tooling unchanged; appends already batched
  under one mutex); power-loss window stays ~2 ms. Per-connection
  FIFO via sequence numbers (window 256): local replies take
  sequence slots while cross-core work is in flight; in-order
  replies drain directly, only out-of-order replies are held
  (pooled map), so an idle/sequential connection stores nothing.
  Ring-full senders help drain their own incoming work instead
  of blocking (symmetric-deadlock avoidance). CRASH/QUIT/EOF/
  line-too-long semantics preserved with work in flight.
- Bug found by benching: lost wakeup in the eventfd flag
  protocol (sender true->true swap erased by receiver's plain
  clear; ~4.5% of pipelined batches stalled exactly 1000 ms,
  the epoll timeout). Fixed with seq_cst exchange-then-drain
  until quiet, bounded passes + self-signal. A busy-poll spin
  was tried and removed: on this shared 4-CPU box it starved
  the client/peers and halved throughput.
- Verified locally (4 shared CPUs, Python client): unit
  32 passed / 3 skipped; smoke all pass with BEAT_WORKERS=1 and
  BEAT_WORKERS=4 (protocol, CRASH, SIGKILL, two-node
  replication, mTLS); zig/multi-test.py all pass (300 cross-shard
  keys, 620-command pipelined FIFO exact order, QUIT behind
  pipeline, 8x2000 concurrent INCR = exact 16000, CRASH with
  work in flight, snapshot + SIGKILL + restart at workers=2,
  snapshot-only recovery with WAL removed, 100-key gossip
  multi-core). Connection slot is now 40 bytes (sequence state).
- Local bench, identical params, medians of 3: pipelined mixed
  1 conn tmpfs single 851,860 vs multi 139,833 ops/s (multi runs
  138k-258k, noisy); 8 conns single 793,742 vs multi 337,839;
  1 conn workspace disk single 484,557 vs multi 141,370.
  Pipelined single-connection work pays a cross-core hop +
  scheduler wakeup per batch in multi mode and 4 reactors
  contend with the client on 4 shared CPUs — single-core wins
  that shape here. 1000-conn harness (client-bound): single
  10,594 ops/s p99 154 ms RSS 8.3 MB vs multi 9,500 ops/s
  p99 126 ms RSS 13.6 MB. CI ramp (compare.py now runs
  zig-single, zig-multi, Erlang) is the many-connection test.
- Rejected/deferred: per-shard WAL files (replay/snapshot/
  tooling complexity for no measured need); local execution of
  remote-owned keys under the shard mutex (would erase the hop
  but abandon owner-only execution, the design's point);
  busy-poll spin (measured worse here, above).

## 2026-12-11 pass 6 (AI Studio pass 3, Gemini 4 Hydrogen Thinking High)

Review: ~/workspace/aistudio-review-pass3-2026-12-11.md (snapshot
b17dc71). Every claim verified against current code; all 7 bugs
were real and are fixed. Semantics unchanged (supervision, WAL
write-to-kernel-before-replies, ~2 ms power-loss window,
replication, mTLS, per-connection FIFO, single-core behavior).

Bugs fixed:
- 1.1 window_blocked spin: read interest now drops while the
  sequence window is full (updateInterest on block), and run()
  checks EPOLL.ERR before IN|RDHUP (a reset while blocked spun
  the reactor forever). Verified: 0.020 s CPU over a 2 s
  window-blocked wait, 0.010 s after RST mid-pipeline, server
  alive, all 20,000 replies exact.
- 1.2 drainRequests lost wakeup/starvation: round-robin peer
  order + per-peer cap; leftover ring work sets
  cross_core_pending (epoll timeout 0 + self-signal), so a
  capped drain cannot stall queued requests for 1000 ms.
- 1.3 OOM-dropped cross-core reply froze FIFO: replies now go
  through pre-reserved scratch_out + pending_resps chunk
  (appendAssumeCapacity, flushed every 512 after the WAL
  barrier); execute OOM still answers "-ERR internal error".
- 1.4 u32 sequence overflow: all seq arithmetic wrapping
  (+%= / -%); bounds check is offset-based; dropHeld iterates
  by offset. Long FIFO verified: 10,000 replies exact order.
- 1.5 WAL pending_records ordering (acq_rel increment, release
  store) and dispatchRemote rechecks fd after drainIncoming
  before retrying the ring push (no request for a closed slot).
- 1.6 snapshot OR-Set tombstone wiped live tags: R lines now
  tombstone exactly one tag (OrSet.removeTag /
  Store.removeSetTag), order-independent. New unit test:
  add, remove, re-add, save, load -> member present.
- 1.7 replication send under shard mutex: mutations format the
  payload under the lock, unlock, then replicate;
  sendFullState collects messages under the lock and sends
  after unlocking. A blocking TCP-fallback connect no longer
  stalls the owning reactor or snapshot save.

Optimizations applied:
- 2.1 local reads: GET/HASSET with nothing in flight execute on
  the local reactor under the shard mutex (linearizes at mutex
  acquisition; in-flight reads still queue for FIFO). This
  supersedes pass 5's blanket rejection for reads only;
  mutations still execute on the owner.
- 2.2 finishSeq only updateInterest on window reopen or stale
  OUT (was up to 2 epoll_ctl per cross-core reply).
- 2.3 wake flags cache-line aligned (64 B each); wake signals
  coalesced in per-reactor masks flushed per round / 512
  dispatches / immediately on ring-full spin.
- 2.5 buffer pool caps: 16 KiB max pooled buffer + 8 MiB pooled
  bytes per reactor (was 512 MiB worst-case idle retained);
  scratch_out for sequence/remote replies; in_buf reserve
  256 -> 4096.
- 2.6 parse/hash once: Store.parseCommand + executeParsed with
  shard hint; routing and execution share tokenize + owner hash.
  Shard-variant ops (setShard/delShard/incrShard/
  addSetFastShard/getIntoShard/hasSetShard) avoid re-hashing.

Rejected: 2.4 per-reactor WAL staging. Staged records would let
a gossip-thread append for the same key overtake an earlier
staged local mutation in WAL order, so crash replay could end
in a different state than the live store. The WAL mutex is
already syscall-free uncontended; not worth the ordering risk.

Verified: unit 33 passed / 3 skipped (new snapshot tombstone
test); smoke all pass BEAT_WORKERS=1 and =4; multi-test.py all
pass; targeted checks pass (window-blocked no-spin, half-close
4,000 replies in order, RST no-spin + alive, 10,000-command
FIFO exact).
Local bench (shared 4-CPU VM, Python pipelined client, /tmp
data dir, medians of 3, identical params before/after):
mixed 1 conn single 3,673,269 -> 3,718,074 ops/s (noise;
runs overlap), multi 162,809 -> 620,891; mixed 8 conns single
4,699,974 -> 4,940,753, multi 434,139 -> 586,335. GET-only
after (no before measured): multi 4,441,213 (1 conn) /
6,343,305 (8 conns) vs single 6,224,804 / 7,097,051 — local
reads closed most of the multi-core gap. CI ramp numbers are
the harness agent's to merge into README; this pass did not
touch bench/ or README.md.

## VM Zig (zwasm) — 2026-12-11

Second variant built: `--vm` runs the same program with request
execution inside WASM actors on zwasm v2.12.2 (pinned commit
9387295 in build.zig.zon, Apache-2.0). Design, ABI and limits:
docs/vm.md. Headlines:

- Backend is the zwasm INTERPRETER: its Linker (host imports)
  path is interp-only; JIT needs import-free modules. Engine
  kind is read back from the instance and logged at startup.
- Single host thread (zwasm is single-threaded per process);
  `--workers` does not apply in VM mode.
- Actor pool (default 128, `--vm-actors`), connections pinned
  round-robin; per-connection FIFO by synchronous dispatch.
  Spawn/send/self/log host imports; mailboxes capped and drained
  with a bounded budget.
- Fuel per message (default 1,000,000, `--vm-fuel`): SPIN traps
  OutOfFuel, actor restarts, others keep serving (preemptive
  fairness). CRASH traps, actor restarts, connection closes —
  raw semantics. HOTSWAP restarts all actors onto guest v2 (or a
  reloaded `--vm-module` file); store/WAL/connections survive.
- Guest protocol parsing/validation/reply formatting runs in
  WASM (`src/vm_guest.zig`, v1+v2 embedded); storage via
  `env.kv_*` host imports into the same Store/WAL/gossip.
  Acknowledged writes survive SIGKILL (same WAL flush barrier).

Verified: unit 41/41 direct test binary (5 new vm tests:
protocol, trap isolation + state reset, fuel preemption,
hot-swap, spawn/send); `python3 vm-test.py` all 26 checks pass
(protocol, spawn/send, SPIN fairness, hot-swap v1->v2, CRASH
isolation, SIGKILL durability); raw smoke still all pass
(BEAT_WORKERS=1). `zig build test` runner failure in this
environment is the known listen-mode issue; direct binary is
ground truth here, CI runs the build-system step.

Local bench (shared 4-CPU VM, C++ harness, mixed, /tmp data,
single runs — noisy, treat as ranges): 3,000 conns pipeline 1:
raw-single 24,955 ops/s, raw-multi 28,465, vm 25,782; 0 errors
all; RSS 28.1 / 33.6 / 61.8 MB (VM idle baseline 49.9 MB with
128 actors). 8 conns pipeline 64: raw-single 69k-75k ops/s,
raw-multi 58k, vm 36k-53k; 0 errors. 50k ramp locally is
client-capped: fd hard limit 4096 on this VM (held 4,091,
20,445 ops/s, p99 107 ms, 0 errors, limiting_factor=client) —
the 50k/100k/200k VM ramp needs CI, where the harness adds a
`zig-vm` compare entry mapping to `--vm` (bench/ is harness
territory; not edited here). Binary 23.6 MB vs 5.8 MB raw.

## TigerBeetle lessons pass (branch perf/tigerbeetle-lessons, 2026-12-11)

Profile first (C++ harness, 3,000 conns, 8 s, pipeline 1, local VM):
idle conns are lean (55 B/conn single, slot 40 B, no idle heap
buffers); memory is state, not connections — ping 419 B/conn vs
mixed 4,369 B/conn single / 5,977 multi. State footprint measured
with a counting allocator: 4,301 B/conn, 60 allocs/conn (25 value
keys + 1 counter + 1 set x 10 members).

Fixes: compact CRDTs (GCounter first entry inline, zero allocs
single-node; OrSet flat (member,tag) pairs with inline strings,
no per-member hash tables); SmallValue 24 -> 16 B (values-map
entry 40 -> 32 B); bounded RocksDB (4 MiB write buffer, 1 MiB
block cache, 64 open files, RocksDB WAL disabled — our WAL is
durability); counting-allocator footprint test with budget.

After (same params): mixed single 2,726 B/conn (-38%), RSS
30.1 -> 25.2 MB, 41.5k -> 47.4k ops/core; multi 4,369 B/conn
(-27%), RSS 35.8 -> 30.9 MB, 39.3k -> 43.9k ops/core; 0 errors.
Unit 43/43, smoke workers=1 and =4, multi-test all pass.
Next: inline-key value map, static allocation after init.

## 2026-12-11 pass 7 (AI Studio pass 4, branch perf/aistudio-pass4)

Bugs fixed: VM drainMailboxes/hotSwap UAF, restart/spawn
double-free+leak, unambiguous guest ABI (handle i64 quit bit,
kv_incr status+out, signature validation — old external modules
rejected cleanly), EPOLL.HUP spin (CTL_DEL at zero interest),
gossip TCP fallback (IP+port liveness, anti-entropy reply port,
stop() UAF), snapshot max-size ADDSET load, WAL/memory atomicity
(prepared commit), partial-reply OOM corruption, gossip
applyReplicated append-before-lock replay divergence.
VM 100k: acceptReady every iteration + 512/2ms executor round
cap, pending-mail bitset (no 128-actor scan), zero-alloc host
KV imports, guest switch dispatch, 64KiB instances, pool 64.
Per-worker Vm rejected with evidence: zwasm Engine is
single-threaded per process (process-global state).
Raw: WAL double-buffer (single mutex-ordered stream, append
never writes; ordering argument in wal.zig), reply slab,
read_pause 64KiB, cross-core local-flag wakeup, Slot 32B,
store micro-opts, arg-count gate before routing.
Verified: unit 48/48, smoke workers=1 and =4, multi-test,
vm-test all pass; HUP/RST idle CPU 0.020s/2s; 50x SEND SPAWN
during drain alive. Local 3,000 conns mixed pipeline 1:
single 26.8k -> 29.3k ops/s, multi 29.5k -> 28.3k, VM
23.3-24.0k -> 21.8-22.2k (noise band), VM RSS 55.5 -> 41-44MB,
0 errors. Branch CI does not trigger (main-only); merge runs
the 50k/100k/200k four-way ramp — VM 100k is the number to watch.
