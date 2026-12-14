# BEAT for http.zig — cache, sessions, rate limiting, pub/sub

A raw BEAT client + http.zig middleware/example: the four things a
Zig web app otherwise wires Redis for, backed by BEAT instead.

- `src/store.zig` — synchronous BEAT protocol **v2.2.1** client
  (text `HELLO 2` upgrade, 8-byte-header binary frames, SETEX,
  HSET/HGET, INCR+EXPIRE window, PUBLISH/SUBSCRIBE/PSUBSCRIBE
  PUSH) plus a blocking connection pool with broken-connection
  replacement. No SDK dependency. It also speaks RESP so the
  benchmark can run the identical app against Redis — that lane
  exists only for the before/after numbers.
- `src/middleware.zig` — `Cache` (GET response cache, TTL,
  `X-Cache: HIT/MISS/BYPASS`), `RateLimit` (fixed window,
  INCR + EXPIRE-on-first-hit, 429 + `Retry-After`), `Session`
  helpers over a BEAT hash with sliding TTL.
- `src/main.zig` — example app: cached route with observable
  origin hits, KV, counter, cookie sessions, rate-limited routes,
  SSE bridge (dedicated SUBSCRIBE per stream), WebSocket bridge
  (one PSUBSCRIBE connection fanning out to registered clients;
  client messages are PUBLISHed back through the store).
- `bench/` — load generator + correctness/fanout/connection-scale
  checks and the orchestrator that runs both backends through the
  same routes. Results in `results/`, report in `REPORT.md`.

## Run

```bash
# BEAT server (lab build) on 17555, app on 18811
./beat-server/zig-out/bin/beat-zig --port 17555 --data-dir results/beat-data
zig build -Dcpu=baseline
./zig-out/bin/beat-httpz-example --backend beat --port 18811 --store-port 17555

curl -i http://127.0.0.1:18811/cached/1   # X-Cache: MISS, then HIT
curl -X POST -d alice http://127.0.0.1:18811/session/s1
curl -H "Cookie: sid=s1" http://127.0.0.1:18811/me
curl http://127.0.0.1:18811/sse/room1 &   # then:
curl -X POST -d hello http://127.0.0.1:18811/publish/room1
```

## Dependency note

`build.zig.zon` points `httpz` at the pinned clone in `upstream/`
(http.zig `0e7d521`, with `deps/metrics` + `deps/websocket` at the
exact commits its `build.zig.zon` pins) because tarball fetch is
blocked by this VM's egress proxy. In a standalone checkout:

```bash
zig fetch --save "git+https://github.com/karlseguin/http.zig#0e7d52126def9a59882f7d12d44b2d535ded2162"
```

## Failure policy

Store down ⇒ cache fails open (`X-Cache: BYPASS`, handler runs),
rate limiter fails open by default (`X-RateLimit: BYPASS`,
`fail_closed` available), session load reads as logged-out, KV /
counter / publish return 503, SSE streams error/close, the
WebSocket bridge reconnects with backoff. The pool replaces broken
connections, so the app recovers on store restart without an app
restart — measured in the kill/restart bench, not just claimed.

## Known limits

- Synchronous client: one in-flight op per pooled connection
  (pool size = store concurrency). No BATCH/QUIET/idempotency-key
  use yet, though the protocol supports all three.
- Cache stores body only (JSON assumed), keyed by path (query
  string not part of the key), no stampede protection: N
  concurrent misses all run the handler (BEAT has no SET NX in
  the op set used here).
- Rate limiter is fixed-window (boundary burst = 2× limit),
  bucketed by path.
- SSE: http.zig spawns a thread per event stream, so SSE
  connection scale is thread-bound, not store-bound.
- Linux-only client (raw syscalls), like the BEAT server.
