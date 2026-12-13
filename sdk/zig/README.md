# beat-erlang Zig SDK

Native Zig client for BEAT Protocol v2.2.1 (8-byte binary frames,
HELLO negotiation with directional limits, BATCH/QUIET/PUSH,
durability L0–L3, structured errors with execution_state), with
automatic fallback to the v1 line protocol against v1-only servers.
Explicit allocator, raw Linux syscalls, TCP_NODELAY, zero
dependencies beyond libc (getaddrinfo).

```zig
const beat = @import("beat");

var client = try beat.Client.connect(allocator, "127.0.0.1", 5555, .{});
defer client.deinit();
try client.set("greeting", "hello");          // binary-safe on v2
const v = (try client.get("greeting")).?;     // owned; free it
defer allocator.free(v);
const n = try client.incr("visits");
client.close();
```

## Surface

- One connection per `Client` (not thread-safe). `Pool` for bounded
  concurrent checkout; `MuxClient` for concurrent auto-batching over
  one connection (same-tick coalescing, correlation-id demux).
- `pipeline(cmds, results)` one write FIFO; `batchEnvelope` one
  BATCH frame (one WAL barrier, **not** a transaction — per-slot
  results). `Batch` builder queues same-tick calls.
- Full verb set: ping/get/set/del/incr/incrBy/decrBy/setCtr,
  addSet/delSet/hasSet/card/members (cursor paging), expire/ttl
  (ms), setEx/addSetEx, publish/subscribe/psubscribe/unsubscribe
  (push demuxed from replies; `on_push` callback or `waitPush`),
  channels, stats, hash ops, scan, mget/mset, cancel.
- Per-op options: `Cmd.withOptions(.{ .durability = .l3,
  .deadline_ms = 500, .idempotency_key = key })`, `.quiet()` for
  fire-and-forget writes (success = flushed, never applied/durable).
- Errors: `error.ServerError` etc. plus `client.last_error`
  (`code`, `state`, `retryable`, `applied_count`, bitmap).
  `state == .not_executed` is the only blind-retry-safe outcome;
  timeout/IO after flush is `.maybe_committed`. Mutations are never
  auto-retried. `reconnect(backoff)` redials, renegotiates and
  resubscribes; it never replays writes.
- Negotiation: `.protocol = .auto` (default) tries v2.2.1 then v1;
  `.v2` requires v2.2.1; `.v1` skips negotiation. An auth token
  disables fallback and is refused over plaintext unless
  `allow_insecure_auth` (loopback dev). mTLS is not available yet:
  Zig 0.17 `std.crypto.tls` has no client-certificate support.
- `getInto(key, buf)` is the zero-alloc GET hot path.

## Build / test / bench

```sh
zig build test                 # codec golden vectors; integration skips w/o env
zig build bench                # raw v1/v2 vs SDK bench binary
./zig-out/bin/beat-bench 127.0.0.1 16555 20000 3 50
```

Integration tests take `BEAT_MOCK_ADDR` (spec test double:
`sdk/go/bench/mockserver`), `BEAT_V2_ADDR` (real v2.2.1 server),
`BEAT_V1_ADDR`/`BEAT_ADDR` (real v1 server, fallback test).
`./test-real-server.sh host port` runs them against a real server.
Example: `zig build && ./zig-out/bin/beat-example 127.0.0.1 5555`.
