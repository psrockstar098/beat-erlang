# beat-erlang — Zig side

A distributed key-value/echo TCP service in Zig 0.17.1, built to be
benchmarked against the same program written in Erlang. One actor per
connection, supervision trees, work-stealing scheduler, WAL durability,
gossip replication, CRDT counters and sets.

## Build

```sh
cd zig
zig build -j2          # binary: zig-out/bin/beat-zig
```

Tests (direct invocation — `zig build test` hangs in this VM's test-runner
listen mode; see STATUS.md):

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
replication, `--no-uring`, mTLS):

```sh
cd zig && zig build -j2 && ./zig-out/bin/beat-test smoke
```

## Run

```sh
./zig-out/bin/beat-zig --port 5555 --data-dir ./data [--peers host:port,host:port] [--node <name>]
```

Options:

| Flag | Default | Meaning |
|---|---|---|
| `--port <n>` | 5555 | TCP listen port |
| `--data-dir <path>` | `./data` | WAL + snapshots + RocksDB live here |
| `--peers host:port,...` | none | gossip/replication peers |
| `--node <name>` | `node` | node id (used in CRDT entries) |
| `--tls-cert/--tls-key/--tls-ca <path>` | none | enable mTLS (client cert required) |
| `--quic` | off | attempt the QUIC transport (experimental; see below) |
| `--no-uring` | off | force the threaded server instead of io_uring |
| `--snapshot-secs <n>` | off | periodic snapshot interval |

Startup prints exactly `listening on 0.0.0.0:<port>` when ready to accept.

## Wire protocol

TCP, line-delimited commands ending `\n`, one-line replies:

| Command | Reply |
|---|---|
| `PING` | `+PONG` |
| `SET <key> <value>` | `+OK` |
| `GET <key>` | `$<value>` or `$-1` |
| `DEL <key>` | `:1` if deleted, `:0` if absent |
| `INCR <key>` / `INCRBY <key> <delta>` / `DECR <key> [delta]` | `:<total>` (PN-Counter CRDT) |
| `ADDSET <key> <member>` | `+OK` (OR-Set add) |
| `HASSET <key> <member>` | `:1` / `:0` |
| `DELSET <key> <member>` | `:1` / `:0` (OR-Set remove) |
| `CARD <key>` / `MEMBERS <key>` | `:<n>` / `*<n>` + `$<member>` lines, sorted |
| `EXPIRE <key> <secs>` / `TTL <key>` | `:1` / `:0` / `:<secs>` / `:-1` / `:-2` |
| `PUBLISH <chan> <msg>` / `SUBSCRIBE <chan>` | `:<queued>` / `+OK <n>`, then `! <chan> <msg>` deliveries |
| `CRASH` | crashes only this connection's actor, then closes the connection; the server keeps running |
| `QUIT` | closes the connection |
| unknown / malformed | `-ERR <message>` |

Keys/members/channels are single tokens, no spaces, printable ASCII, 1-256 bytes; values/messages 1-4096 bytes. Full spec: `docs/protocol.md`; Zig-lane notes: `docs/protocol-extensions.md`.

Persistence: mutations are WAL-logged (group-commit fsync before replies)
and survive a `SIGKILL` restart. Replication: with `--peers`, mutations
replicate to peers eventually (within ~5 s).

## Capability matrix

Third column is the honest classification: **hand-built** (written here in
Zig), **C/asm-library-backed** (a real external library via Zig's C interop),
or **planned** (interface + design doc only, no implementation).

| Capability | Module | Kind | Status |
|---|---|---|---|
| Actor runtime (mailbox, spawn, link/monitor) | `actor.zig` | hand-built | Done, tested |
| Supervision trees (restart crashed actors) | `supervisor.zig` | hand-built | Done, tested |
| Work-stealing scheduler | `scheduler.zig` | hand-built | Done, tested — real stealing proven |
| Lock-free MPMC queue + SPSC ring | `lockfree.zig` | hand-built | Done, tested |
| TCP server (threaded) | `net.zig` | hand-built | Done, tested live — **the live path on this VM** |
| io_uring accept/recv/send loop | `uring.zig` | hand-built | Code-complete, **not runnable on this VM** — `io_uring_setup` returns EPERM (sandbox/seccomp) even though the kernel setting is 0; falls back to `net.zig` at runtime |
| WAL (append, fsync, replay, torn-tail rejection) | `wal.zig` | hand-built | Done, tested live (SIGKILL restart) |
| Snapshots (digest-verified, atomic rename) | `snapshot.zig` | hand-built | Done, tested |
| KV store + wire protocol | `kv.zig` | hand-built | Done, tested live |
| LSM-tree storage | `lsm.zig` | **C-library-backed: RocksDB 8.9.1 via its C API** | Done, tested — `lsm backend: rocksdb (available=true)`; KV writes through to RocksDB; falls back to WAL+memory if open fails |
| PN-Counter + OR-Set CRDTs | `crdt.zig` | hand-built | Done, tested (merge, add-wins) |
| Gossip (SWIM-lite + anti-entropy replication) | `gossip.zig` | hand-built | Done, tested live — UDP SWIM-lite **plus a TCP fallback**, which is what actually replicates here (UDP `sendto` returns EPERM even to loopback on this VM) |
| Vectorized hashing / key comparison | `simd.zig` | hand-built @Vector **+ C/asm-library-backed: OpenSSL EVP SHA-256** | Done, tested — @Vector 4-lane FNV-1a (used by the WAL checksum hot path, proven equal to scalar); SHA-256 is OpenSSL EVP. @Vector is labelled hand-built SIMD, not an "asm library" |
| NUMA-aware allocation (`mbind`) | `numa.zig` | hand-built | Done, tested — parses `/sys/devices/system/node/online`; 1 node on this VM, reported honestly |
| mTLS | `tls.zig` | **C-library-backed: OpenSSL 3.0** | Done, tested live — real mTLS, client cert required; cert-less clients rejected at `SSL_accept` |
| QUIC transport | `quic.zig` | **C-library-backed scaffold: ngtcp2 0.12.1** | EXPERIMENTAL — libngtcp2 linked and proven live, but handshakes cannot complete: Ubuntu 24.04 ships no `libngtcp2-crypto-ossl-dev` and OpenSSL 3.0 has no QUIC TLS APIs. TCP fallback is the live path |
| DPDK | `dpdk.zig` | **C-library-backed: DPDK 24 (`rte_eal`)** | Wired to the real API and called live (`rte_eal_init` runs, fails with `Cannot init VFIO` — no hugepages / bound NIC). **Not runnable here**; no packet I/O possible on this VM |
| eBPF / XDP | `ebpf.zig` | planned | Interface + design doc only — needs CAP_BPF + XDP-capable NIC, neither available here |
| GPU offload | `gpu.zig` | planned | Interface + design doc only — no GPU on this VM |

## Layout

```
zig/
├── build.zig            # probes for RocksDB / LevelDB / OpenSSL / ngtcp2 / DPDK headers
├── build.zig.zon        # package beat-erlang-zig 0.1.0, no dependencies
├── tests/integration.zig # live end-to-end checks: beat-test smoke|multi|vm|all
├── STATUS.md            # what is implemented vs planned, exact verify commands,
│                        # real test counts and outputs, failures encountered
└── src/
    ├── main.zig         # CLI + wiring (binary beat-zig)
    ├── root.zig         # library root, re-exports all modules
    ├── sys.zig          # raw-syscall wrappers (Zig 0.17 removed most of std.posix)
    ├── actor.zig  supervisor.zig  scheduler.zig  lockfree.zig
    ├── net.zig  uring.zig  wal.zig  snapshot.zig  kv.zig  lsm.zig
    ├── crdt.zig  gossip.zig  simd.zig  numa.zig
    ├── tls.zig  quic.zig  dpdk.zig  ebpf.zig  gpu.zig
    └── c/               # translate-c shim headers (c_openssl.h, c_rocksdb.h,
                         # c_leveldb.h, c_ngtcp2.h, c_dpdk.h)
```

## Notes for the benchmark

- The live serving path on this VM is the threaded `std.Io` server; the
  io_uring loop is real code that this VM's sandbox blocks, so any
  io_uring performance claim needs a machine where `io_uring_setup`
  succeeds.
- INCR records carry the absolute per-node value, so WAL replay and
  duplicate gossip delivery merge idempotently (max) and can never
  double-count.
- No secrets, tokens, keys, or credentials are stored anywhere in this
  tree. TLS certificates are supplied at runtime via `--tls-*` flags.
