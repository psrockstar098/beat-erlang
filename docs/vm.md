# VM Zig — actors on zwasm

The second beat-erlang variant. Raw Zig (`--workers 1|N`) is the
speed path. VM Zig (`--vm`) runs the same KV/echo program with
request execution inside WebAssembly actors on
[zwasm](https://github.com/zwasm/zwasm) (Apache-2.0, pinned to the
v2.12.2 commit in `zig/build.zig.zon`), buying the Erlang
properties raw Zig cannot: per-actor isolation, preemptive
fairness via fuel budgets, and hot code swap.

## Run

```sh
cd zig && zig build
./zig-out/bin/beat-zig --vm --port 5555 --data-dir ./data
# options: --vm-actors <n>   actor pool size (default 64, max 4096)
#          --vm-fuel <n>     fuel budget per message (default 1,000,000)
#          --vm-module <f>   external guest .wasm (default: embedded v1)
```

Same wire protocol as raw (PING/SET/GET/DEL/INCR/ADDSET/HASSET/
CRASH/QUIT), plus VM-only commands:

| Command | Reply | Meaning |
|---|---|---|
| `VERSION` | `+VM1` / `+VM2` | guest module version |
| `STATE` | `:<n>` | messages handled by this actor since (re)start |
| `SELF` | `:<id>` | actor id serving this connection |
| `SPAWN` | `:<id>` | spawn a new actor instance |
| `SEND <id> <word>` | `:0` / `:-1` | enqueue a message to an actor mailbox |
| `SPIN` | `-ERR actor out of fuel (restarted)` | runaway-actor / fairness demo |
| `HOTSWAP` | `+OK hot-swapped generation <n>` | restart all actors onto the next module version (embedded v1↔v2 toggle, or reload `--vm-module` file) |

## File layout

Raw Zig and VM Zig are separate files; shared modules are the
genuinely common parts both variants import.

| File | Variant | Contents |
|---|---|---|
| `zig/src/vm.zig` | VM | zwasm host runtime: actor pool, supervision, fuel, hot-swap, host imports, `serveVm` |
| `zig/src/vm_guest.zig` | VM | guest actor (wasm32-freestanding, v1+v2 embedded): protocol parsing + reply formatting |
| `zig/vm-test.py` | VM | live smoke test for `--vm` mode |
| `zig/src/event_loop.zig` | raw (+shared loop) | epoll reactors, single/multi-core; generic `LineExecutor` hook VM plugs into — never imports VM code |
| `zig/src/actor.zig`, `supervisor.zig`, `scheduler.zig`, `lockfree.zig`, `uring.zig`, `net.zig`, `tls.zig`, `quic.zig`, `dpdk.zig`, `ebpf.zig`, `gpu.zig`, `simd.zig`, `numa.zig` | raw | raw runtime pieces |
| `zig/src/kv.zig`, `wal.zig`, `snapshot.zig`, `gossip.zig`, `crdt.zig`, `lsm.zig`, `sys.zig` | shared | store, WAL, snapshots, replication, CRDTs — both variants execute against these |
| `zig/src/main.zig` | glue | CLI + variant selection only; `--vm` branch constructs the Vm and calls `vm.serveVm`, no VM logic inline |

## Architecture

- Host (Zig): epoll loop, store, WAL, snapshots, gossip,
  supervision — unchanged from raw. Replies still wait for the
  WAL flush barrier, so acknowledged writes survive SIGKILL in
  VM mode exactly as in raw mode.
- Guest (`zig/src/vm_guest.zig`, compiled to wasm32-freestanding
  at build time, v1 and v2 embedded in the binary): protocol
  parsing, validation, reply formatting. Storage only through
  host imports.
- Actor ABI — imports `env.self_id/log/send/spawn` and
  `env.kv_get/kv_set/kv_del/kv_incr/kv_addset/kv_hasset`;
  exports `memory`, `init()`, `handle(ptr,len,out,out_cap) -> i64`
  (bits 0-31 reply length, bit 32 quit, reserved bits must be
  zero; violations restart the actor, never panic the host),
  `msg_buf()`, `out_buf()`. `kv_incr` returns a status and
  writes the i64 result through an out pointer, so a legit -1
  cannot collide with the error code. Export signatures are
  validated at spawn; old-ABI external modules are rejected
  cleanly instead of mis-marshalled.
- Supervision is one-for-one: a trap (CRASH) or fuel exhaustion
  (SPIN) restarts that actor as a fresh instance of the current
  module — state resets, mailbox drops, other actors and
  connections keep serving. CRASH also closes its connection,
  matching raw semantics.
- Hot-swap compiles the new module and restarts every actor onto
  it. Host, connections, store and WAL never drop. Actor state
  does not migrate (no Erlang-style `code_change` callback yet).
- Mailboxes are host queues (cap 1024/actor), drained with a
  bounded budget after each connection message so a message
  storm cannot monopolize the loop.

## Honest limits

- **Interpreter, not JIT.** zwasm's Linker path (host imports)
  runs the interpreter; its JIT is reachable only for
  import-free modules. Actors need host imports, so VM Zig is
  interpreter-backed today. The server log prints the engine
  kind read back from the instance.
- **Single host thread.** zwasm is single-threaded per process,
  so `--vm` ignores `--workers`. VM Zig does not use multi-core
  yet; raw multi is the multi-core variant.
- **Actor pool, not actor-per-connection.** Each instance
  carries at least a 64 KiB linear memory (the embedded guest
  declares more), so 50k instances would need gigabytes.
  Connections pin round-robin onto a bounded pool
  (`--vm-actors`, default 64); per-connection FIFO holds
  because dispatch is synchronous in the epoll loop. Spawned
  actors are real extra instances up to 4096.
- **Binary size**: ~23.6 MB vs ~5.8 MB raw (zwasm runtime +
  two embedded guests).
- mTLS and `--threaded` do not combine with `--vm` yet.

## Benchmark

`zig-vm` is the same binary with `--vm`; the C++ harness adds it
as a compare entry next to `zig-single` / `zig-multi` / Erlang
(harness-owned change: one entry mapping to `--vm` instead of
`--workers`). Local numbers and the 50k+ ramp are recorded in
`zig/STATUS.md`.

## Verify

```sh
cd zig && zig build && python3 vm-test.py   # live smoke, VM mode
zig build test                              # unit tests incl. vm.zig
```
