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
# --vm-actors <n>  actor pool size per worker (default 16, max 4096)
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
  workers × actors (~0.30 MiB/actor).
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

The interpreter ceiling is real: mixed workload is ~536 fuel
(guest instructions) per command after the guest squeeze below, and
single-core VM held 41,352 ops/s at 200k in CI vs Erlang's 75,672
(multi-scheduler). Multi-worker landed: 85,678 ops/s at 200k in CI
run 48964552112, beating Erlang's 80,373 in the same run. Options:

- **Per-worker zwasm Engines (chosen):** keeps isolation, fuel,
  hot-swap and the guest ABI exactly; scales the interpreter across
  cores the way Erlang scales BEAM. Local A/B (shared 4-CPU VM,
  noisy, pipeline 64, 16 conns): PING 190k → 347k ops/s
  (1 → 4 workers) in one session; SET 72k → 85k and GET
  104k → 122k in another (no LSM linked after a VM replacement).
  Mixed pipeline-64 is flat locally (~70k both) — capped by the
  serialized write path (below) and client CPU, not the
  interpreter.
- **Wasmtime C API (JIT):** prototype measured 825k mixed ops/s
  single-thread in-process with stub host imports (real guest
  module, fuel on) — the JIT ceiling is ~an order above the
  interpreter. Cost: `libwasmtime.so` is 28 MB (static archive
  67 MB) against a 23.6 MB total binary today, a Rust-built C
  dependency in a Zig-only build, and a full host-import/ABI
  rewrite. Documented thread-safe and fuel-capable, so it is the
  credible next step *if* multi-worker zwasm still loses to Erlang
  in CI — not before.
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

Masked-word SWAR token validation for short tokens, overlap-tail
SWAR for long ones, first-byte dispatch guards:

| Command | Before | After |
|---|---:|---:|
| PING | 233 | 225 |
| SET | 1039 | 743 |
| GET | 590 | 477 |
| INCR | 767 | 654 |
| ADDSET | 748 | 654 |
| HASSET | 925 | 823 |

Mixed rotation average: ~666 → ~536 fuel/cmd (−20%).

## Honest limits

- **Interpreter, not JIT.** Host imports force zwasm's Linker/interpreter
  path; its JIT needs import-free modules.
- **Write path serializes.** VM mode still creates a 1-shard store
  (`main.zig` forces `workers=1` for `--vm`), so all workers contend
  on one shard mutex + WAL + LSM. Locally mixed pipeline-64 is
  flat ~70k (1 vs 4 workers) while PING/GET/SET scale. Fix belongs to the main lane: shard count =
  VM workers in `main.zig`. Until then multi-worker wins where the
  interpreter is the bottleneck (many connections, pipeline 1 — the
  CI ramp shape, VM at 96% of one core) and is neutral where writes
  serialize.
- **Actor pool, not actor-per-connection.** Connections pin round-robin onto
  a bounded pool per worker (default 16; ~0.30 MiB RSS per actor).
- **Capacity today:** holds 200k, 0 errors — 85,678 ops/s, 153.3 MB,
  268% CPU at 200k (CI run 48964552112, 2026-12-12, multi-worker),
  beating Erlang's 80,373 ops/s in the same run.
- Binary ~23.6 MB vs ~5.8 MB raw. mTLS and `--threaded` don't combine with
  `--vm` yet.

## Verify

```sh
cd zig && zig build && ./zig-out/bin/beat-test vm
./zig-out/bin/beat-test smoke
zig build test   # unit tests incl. multi-worker hammer
```
