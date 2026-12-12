# VM Zig — actors on zwasm

Raw Zig is the speed path. VM Zig (`--vm`) runs the same program with
request execution inside WebAssembly actors on
[zwasm](https://github.com/zwasm/zwasm) (pinned v2.12.2), buying what raw
Zig cannot: per-actor isolation, preemptive fairness via fuel budgets, and
hot code swap.

## Run

```sh
cd zig && zig build
./zig-out/bin/beat-zig --vm --port 5555 --data-dir ./data
# --vm-actors <n>  actor pool size per worker (default 4, max 4096)
# --vm-fuel <n>    fuel budget per message (default 1,000,000)
# --vm-module <f>  external guest .wasm (default: embedded)
# BEAT_VM_WORKERS=<n>  reactor workers (default: one per CPU, cap 32;
#                      1 = single host thread)
```

Same protocol as raw, plus VM-only commands:

| Command | Reply | Meaning |
|---|---|---|
| `VERSION` | `+VM1` / `+VM2` | guest module version |
| `STATE` | `:<n>` | messages handled by this actor since (re)start |
| `SELF` | `:<id>` | actor serving this connection (worker-local id) |
| `SPAWN` | `:<id>` | spawn a new actor on this worker |
| `SEND <id> <word>` | `:0` / `:-1` | message an actor's mailbox (same worker) |
| `SPIN` | `-ERR actor out of fuel (restarted)` | runaway-actor demo |
| `HOTSWAP` | `+OK hot-swapped generation <n>` | restart all actors on next module version |

## How it works

- Host (Zig): epoll loops, store, WAL, snapshots, gossip, supervision —
  shared with raw. Acknowledged writes survive SIGKILL, same as raw.
- **Multi-worker (Erlang-scheduler shape):** one reactor thread per
  worker on `SO_REUSEPORT`, each worker owning a full VM (own zwasm
  Engine/Linker/actor pool). The store/WAL are the shared,
  mutex-guarded host state raw multi already uses. Actor ids and
  mailboxes are worker-local (like node-local pids); connections pin
  to the worker that accepted them. Memory scales as
  workers × actors (~0.31 MiB/actor).
- Guest (`zig/src/vm_guest.zig` → wasm32): protocol parsing and replies.
  Storage only through host imports (`env.kv_*`, `env.self_id/log/send/spawn`).
- One-for-one supervision: a trap (`CRASH`) or fuel exhaustion (`SPIN`)
  restarts that actor fresh; others keep serving. `CRASH` also closes its
  connection, matching raw.
- Hot-swap: the worker that receives `HOTSWAP` swaps itself and
  publishes a shared generation; every other worker swaps itself
  lazily before its next command, so no worker serves a stale module
  after its first post-swap command. Host, connections, store and WAL
  never drop. Actor state does not migrate.
- Raw and VM are separate files (`event_loop.zig` vs `vm.zig`/`vm_guest.zig`);
  only genuinely shared modules are common.

## Why per-worker Engines are safe enough here (zwasm audit)

Upstream zwasm documents single-threaded-per-process
(`include/zwasm.h` "Threads": stores share process-global state).
That is the contract; running per-worker Engines goes beyond it, so
the pinned v2.12.2 source was audited for every process-global on
the interpreter + Linker (host-import) path actually used:

- Interpreter dispatch table: lazily built behind a plain bool,
  read-only afterwards. Worker 0 is fully initialized on the main
  thread before any worker thread starts, so the table is populated
  before concurrent reads.
- `dbg`/`trace`/call-profile globals: comptime-off in ReleaseFast
  (the default build), never written on the hot path.
- Hook/refusal/compile counters and `trapping_callback_store`:
  test-only code.
- Trap registry, EH registry, signal handlers: JIT-only; the Linker
  path is interp-pinned (`linker.zig`: "the Linker path stays
  INTERP-pinned"), so none of it is touched. The EH registry is
  mutex-guarded anyway.
- Bounds-check mode global: read-only in our use (never set).
- **Native-stack limit (the one real trap):** zwasm caches the
  stack limit per Runtime from the *first calling thread*
  (`runtime.zig` `native_stack_limit`, upstream #695). Instances
  instantiated on the main thread trap `CallStackExhausted` when
  first called from a worker thread. Measured exactly that before
  the fix. Rule now enforced by construction: every worker builds
  its VM on its own thread, and restarts/spawns/hot-swaps already
  run on the owning worker thread.
- Allocator is `smp_allocator` (thread-safe); store/WAL locking is
  the raw-multi design.

Evidence, not an upstream guarantee: a unit test hammers 4
independent VMs on 4 threads against one store (mixed ops, `CRASH`,
`SPIN`, mid-flight shared hot-swap, every reply checked), and
`BEAT_VM_WORKERS=1` restores the single-thread shape. **A zwasm
upgrade must re-run this audit and that test.**

## Alternatives evaluated (2026-12-12)

The interpreter ceiling is real: mixed workload is ~501 fuel
(guest instructions) per command after the guest squeeze below, and
single-core VM held 41,352 ops/s at 200k in CI vs Erlang's 75,672
(multi-scheduler). Multi-worker landed; latest CI run 48983438623: VM 48,875 ops/s
at 350k vs Erlang's 39,363 in the same run, and 500k held measured
at 46,842 ops/s, 0 errors. Options:

- **Per-worker zwasm Engines (chosen):** keeps isolation, fuel,
  hot-swap and the guest ABI exactly; scales the interpreter across
  cores the way Erlang scales BEAM. Local A/B (shared 4-CPU VM,
  noisy, pipeline 64, 16 conns): PING 190k → 347k ops/s
  (1 → 4 workers) in one session; SET 72k → 85k and GET
  104k → 122k in another (no LSM linked after a VM replacement).
  Mixed pipeline-64 was flat locally (~70k both) when the
  store had one shard for VM mode; VM mode now gets 256
  shards (`main.zig`), so that cap is gone — re-measure
  before quoting either number.
- **Wasmtime C API (JIT):** prototype measured 825k mixed ops/s
  single-thread in-process with stub host imports (real guest
  module, fuel on) — the JIT ceiling is ~an order above the
  interpreter. Cost: `libwasmtime.so` is 28 MB (static archive
  67 MB) against a 23.6 MB total binary today, a Rust-built C
  dependency in a Zig-only build, and a full host-import/ABI
  rewrite. Documented thread-safe and fuel-capable, so it is the
  credible next step *if* multi-worker zwasm still loses to Erlang
  in CI — not before. It does not: 48,875 vs 39,363 at 350k
  in run 48983438623 (fuel −15% landed). No server-level A/B justifies the dependency
  today; the in-process 825k number alone does not.
- **WAMR:** AOT mode is near-native in published benchmarks, but
  AOT needs a `wamrc` compile step per module, which breaks
  runtime hot-swap of an arbitrary `.wasm` file; its interpreter
  is not obviously faster than zwasm's, and it is another C
  dependency. Rejected for now.
- **zwasm JIT via import-free guest:** the Linker path is
  interp-pinned; JIT needs import-free modules. Splitting the
  guest into parse/format phases around host-side KV would break
  the actor ABI (custom modules, spawn/send/self, state) for a
  JIT whose host-import support is explicitly a follow-up upstream.
  Rejected.
- **Custom bytecode VM in Zig:** could beat the interpreter, but
  loses real WASM guests, the validated ABI, and hot-swap of
  external modules — the properties VM Zig exists for. Rejected.

## Guest squeeze (fuel per command, deterministic)

Fuel is guest instructions executed, so these numbers are
exact, not sampled. Bench-shaped lines (keys like
`k12345:7`), mixed rotation PING/SET/GET/INCR/ADDSET/HASSET/
GET/PING. A unit test pins the rotation average under 520.

| Command | Before (2026-12-12 AM) | After |
|---|---:|---:|
| PING | 225 | 225 |
| SET | 816 | 703 |
| GET | 550 | 503 |
| INCR | 727 | 567 |
| ADDSET | 738 | 614 |
| HASSET | 907 | 675 |

Mixed rotation average: 592 → 501 fuel/cmd (−15%).

What changed:

- **Token validation once, host-side.** The guest used to
  validate every key/value/member in interpreted code, then
  the host validated again natively. Host imports now return
  `-2` for a bad token (missing/error/out-of-bounds keep
  their old codes), the guest maps `-2` to the exact wire
  errors its own check produced, and the host check — the
  one that stops control bytes reaching the WAL — is
  unchanged. This is the biggest single cut (SET −113,
  HASSET −121 before the reply change below).
- **Small-int reply fast path.** DEL/HASSET/INCR replies are
  small non-negative ints; they skip the division loop and
  tmp-buffer round-trip (INCR −111, HASSET −111 more).
- **Hand-rolled SEND id parse.** `std.fmt` stays out of the
  guest; decoded code is per-actor memory.
- **Actor pool 16 → 4 per worker.** Per-instance RSS is
  ~0.31 MiB and memory scales workers × actors: idle RSS at
  4 workers was 27.5 MiB (16/worker) vs 12.4 MiB (4/worker).
  Local interleaved A/B: 4 beat 16 at 2000 conns
  pipeline-1 (28.3–29.6k vs 26.3–27.8k ops/s, same server
  CPU, RSS 19.6 vs 35.3 MiB) and matched at pipeline-64.
  Dispatch is synchronous per worker, so the pool bounds
  distinct actor state, not throughput; `--vm-actors`
  overrides for state-heavy guests.

## Batching: what exists, what was measured, what is not shipped

Already batched, one operation doing multi work:

- **Reactor rounds:** each epoll round executes up to the
  round budgets of lines across connections, then one WAL
  flush barrier (group commit) and one send pass for all
  replies (reply slab). Pipelined lines on a connection
  execute back-to-back in the same round.
- **Host imports:** one `env.kv_*` call per command does
  validate + store + WAL append; token validation is no
  longer duplicated guest-side (above).
- **Mailbox drain:** bounded batch (1024 deliveries) after
  each command, round-robin across actors with mail, so a
  message storm cannot monopolize the loop.
- **Parallelism shape:** one reactor thread per worker,
  each with its own Engine — the Erlang scheduler shape.
  Zig `Io` groups would not add parallelism beyond the
  workers, and concurrent invokes on one worker's Engine
  are outside the audited-safe shape (see audit above), so
  there is no Io-group batching inside a worker.

Measured and **not shipped** (2026-12-12): a guest
`handle_batch` entry (up to 8 length-prefixed lines, one
invoke, progress word for trap accounting) driven from the
mailbox drain. In-process, 32k commands, interleaved runs:

- PING batch8 was 15–35% faster wall-clock than one invoke
  per line — invoke overhead (export lookup, frame, locals
  alloc) is real and amortizes.
- Mixed-rotation batch8 was 16–130% **slower** wall-clock
  despite guest fuel only +2% vs the sum of singles, and
  the batch code's mere presence in the guest raised
  single-line fuel from 501 to 538–564 mixed avg through
  code layout/inlining shifts. The hot path paid for a cold
  path's win, so it was reverted.
- A `\n`-joined batch format was worse again: the guest
  separator scan cost more fuel than the invoke it saved.
  Length-prefixed framing is the right shape if revisited.

Round-level batching (group a round's lines by actor, one
invoke per actor per round) is the version that could move
the CI pipeline-1 shape, but the executor hook is per-line
(`event_loop.zig`, core lane): it needs a batch executor
interface that hands the VM a round's lines before replies
are due, plus a guest layout fix so the batch entry does
not tax `handle`. Until both exist, per-line invoke is the
measured-best shape for mixed traffic.

## Honest limits

- **Interpreter, not JIT.** Host imports force zwasm's Linker/interpreter
  path; its JIT needs import-free modules.
- **Actor pool, not actor-per-connection.** Connections pin
  round-robin onto a bounded pool per worker (default 4;
  ~0.31 MiB RSS per actor, so pool memory is
  workers × actors × 0.31 MiB).
- **Per-line guest invoke.** Every command pays one zwasm
  invoke (export lookup, frame, locals). Batching measured
  slower for mixed traffic today — see Batching above.
- **Capacity today:** holds 350k, 0 errors — 48,875 ops/s, 137.2 MB,
  229% CPU at 350k (CI run 48983438623, multi-worker), beating
  Erlang's 39,363 ops/s in the same run; 500k held at 46,842 ops/s.
- Binary ~23.6 MB vs ~5.8 MB raw. mTLS and `--threaded` don't combine with
  `--vm` yet.

## Verify

```sh
cd zig && zig build && ./zig-out/bin/beat-test vm
./zig-out/bin/beat-test smoke
zig build test   # unit tests incl. multi-worker hammer
```
