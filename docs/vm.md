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
# --vm-actors <n>  actor pool size (default 16, max 4096)
# --vm-fuel <n>    fuel budget per message (default 1,000,000)
# --vm-module <f>  external guest .wasm (default: embedded)
```

Same protocol as raw, plus VM-only commands:

| Command | Reply | Meaning |
|---|---|---|
| `VERSION` | `+VM1` / `+VM2` | guest module version |
| `STATE` | `:<n>` | messages handled by this actor since (re)start |
| `SELF` | `:<id>` | actor serving this connection |
| `SPAWN` | `:<id>` | spawn a new actor |
| `SEND <id> <word>` | `:0` / `:-1` | message an actor's mailbox |
| `SPIN` | `-ERR actor out of fuel (restarted)` | runaway-actor demo |
| `HOTSWAP` | `+OK hot-swapped generation <n>` | restart all actors on next module version |

## How it works

- Host (Zig): epoll loop, store, WAL, snapshots, gossip, supervision —
  shared with raw. Acknowledged writes survive SIGKILL, same as raw.
- Guest (`zig/src/vm_guest.zig` → wasm32): protocol parsing and replies.
  Storage only through host imports (`env.kv_*`, `env.self_id/log/send/spawn`).
- One-for-one supervision: a trap (`CRASH`) or fuel exhaustion (`SPIN`)
  restarts that actor fresh; others keep serving. `CRASH` also closes its
  connection, matching raw.
- Hot-swap restarts every actor on the new module. Host, connections, store
  and WAL never drop. Actor state does not migrate.
- Raw and VM are separate files (`event_loop.zig` vs `vm.zig`/`vm_guest.zig`);
  only genuinely shared modules are common.

## Honest limits

- **Interpreter, not JIT.** Host imports force zwasm's Linker/interpreter
  path; its JIT needs import-free modules.
- **One host thread.** zwasm is single-threaded per process, so `--vm`
  ignores `--workers`. Raw multi is the multi-core variant.
- **Actor pool, not actor-per-connection.** Connections pin round-robin onto
  a bounded pool (default 16; ~0.30 MiB RSS per actor, throughput flat
  across 16/32/64 locally, so the small pool is pure memory saving).
- **Capacity today:** holds 200k, 0 errors — 42,649 ops/s, 85.7 MB,
  369 B/conn at 200k (CI run 48862388992, 2026-12-11; slower runner). Slowest variant,
  leanest per connection.
- Binary ~23.6 MB vs ~5.8 MB raw. mTLS and `--threaded` don't combine with
  `--vm` yet.

## Verify

```sh
cd zig && zig build && ./zig-out/bin/beat-test vm
```
