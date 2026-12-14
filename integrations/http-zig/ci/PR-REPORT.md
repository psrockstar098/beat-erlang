# http.zig example: BEAT-backed cache, sessions, rate limiting, pub/sub

Adds `integrations/http-zig/`: a raw BEAT protocol v2.2.1 client for
Zig (no SDK dependency), http.zig middleware on top of it, an example
app, and a CI bench that runs the identical app binary against BEAT
and against Redis (AOF `appendfsync everysec`) so the numbers are a
before/after, not a claim.

## What it adds

- `src/store.zig` — synchronous BEAT v2.2.1 client: text `HELLO 2`
  upgrade, 8-byte-header binary frames, SETEX, GET, INCR, EXPIRE,
  HSET/HGET, PUBLISH/SUBSCRIBE/PSUBSCRIBE with PUSH decoding, blocking
  connection pool with generation-poisoned stale-connection discard
  (app recovers on store restart without an app restart). Cache,
  session and rate-limit writes carry the **L1 durability extension**
  (ack without waiting for the kernel WAL write, ~2 ms sync tick
  flushes; loss in an immediate crash = cache miss / re-login /
  rate-limit window reset). It also speaks RESP so the same app runs
  on Redis for the baseline — that lane exists only for the numbers.
- `src/middleware.zig` — http.zig `Cache` (TTL response cache,
  `X-Cache: HIT/MISS/BYPASS`, fails open), `RateLimit` (fixed window
  INCR + EXPIRE-on-first-hit, 429 + `Retry-After`, fail-open default,
  `fail_closed` available), `Session` helpers (hash + sliding TTL).
- `src/main.zig` — example app: `/health`, `/cached/:id` (origin-hit
  counter in store), `/kv`, `/counter`, `/session` + cookie `/me`,
  `/limited` (50/60s), `/limited-perf`, `/publish`, `/sse/:chan`,
  `/ws/:chan` (one PSUBSCRIBE bridge fanning out to WebSocket
  clients, client messages PUBLISHed back).
- `bench/bench.py` + `ci/run-ci.sh` — correctness suite, interleaved
  A/B load bench (3 reps, order alternates), concurrency sweep
  (1/8/32/64 workers), SSE fanout, large-value probe, kill/restart
  durability. http.zig is fetched at a pinned commit in CI
  (0e7d521, metrics ac16729, websocket b37e0e5; all MIT), not vendored.

## Correctness evidence (local, both backends identical)

Verified repeatedly on a shared contended VM (throughput there is
client/app/VM-bound and not quoted as a result; correctness is exact):

- Cache MISS→HIT, body identical, `origin_hits` frozen at 1 on hit.
- KV roundtrip; counter exact under concurrency (32×100 INCR, delta
  3201 incl. probe, 0 errors).
- Session POST + Set-Cookie, GET, cookie `/me` all correct.
- **Rate-limit accuracy: 200 concurrent vs limit 50 → exactly
  50×200 + 150×429 on both backends.**
- WebSocket handshake, welcome, client message PUBLISHed and echoed
  back through the PSUBSCRIBE bridge.
- SSE fanout 100 subs × 20 msgs: 2000/2000 delivered both backends;
  1,000 SSE connections × 1 msg: 1000/1000 both.
- Large values through the app (700 KiB / 1 MiB seeded in store,
  20× GET, full body verified): parity with Redis after the
  large-value stall fix.
- Kill/restart (SIGKILL store, app kept running), identical both:
  during outage `/kv` 503, `/cached` 200 `X-Cache: BYPASS`,
  `/health` 200; after restart durable KV and session read back on
  the first attempt (WAL replay / AOF), no app restart. L1 session
  written 300 ms before SIGKILL survived (sync tick had flushed).
- Store RSS locally ~7–14 MB (BEAT) vs ~13–22 MB (Redis).

Write routes (SETEX/INCR/rate-limit) previously trailed Redis
1.4–2.7× because every write paid the L2 WAL barrier vs Redis's async
AOF. Cache/session/rate-limit writes now use L1; the CI rerun below
is the first load measurement since that change — no parity claim
until it lands.

## CI results — TO FILL from the quiet-host rerun

Runner: TO FILL (cpu/cores/RAM from `http-zig-summary.md`).
Same app binary, pool=64 threads=64, 32 workers × 400 = 12,800
req/route/rep, median of 3 interleaved reps.

| route | BEAT req/s | Redis req/s | BEAT p50/p99 µs | Redis p50/p99 µs | store RSS MB B/R |
|---|---|---|---|---|---|
| health (no store) | TO FILL | TO FILL | | | |
| cache hit | TO FILL | TO FILL | | | |
| kv get | TO FILL | TO FILL | | | |
| kv put (SETEX, L1) | TO FILL | TO FILL | | | |
| counter INCR (L1) | TO FILL | TO FILL | | | |
| session get | TO FILL | TO FILL | | | |
| rate-limit INCR (L1) | TO FILL | TO FILL | | | |

Concurrency sweep (1/8/32/64), SSE fanout 100×20, SSE 1000 conns,
large-value p50/p99, kill/restart + L1 tick-kill: TO FILL from
`bench/results/http-zig-summary.md` (artifact) /
`http-zig-results.json` (raw).

Reading the table: the health route is the no-store ceiling. If store
routes sit at health parity, the Python load client + app bound the
run, not either store, and only the write-route and RSS deltas are
claimable.

## Honest limits

- **SSE scale is thread/fd-bound in the example, not store-bound.**
  Each SSE stream costs a thread plus 2 fds (client + dedicated store
  subscription). Locally 1,000 conns proven; 3,000 hit
  `error.ProcessFdQuotaExceeded` at the VM's RLIMIT_NOFILE=4096
  (958/3000 delivered, app RSS 597 MB). A shared-subscription SSE
  design (one PSUBSCRIBE, in-process fanout, like the WS bridge)
  would halve fd use — named as next step, not built here.
- **No cache stampede protection**: N concurrent misses all run the
  handler. Cache stores body only (JSON assumed), keyed by path
  (query string not in key). Rate limiter is fixed-window (boundary
  burst = 2× limit), bucketed by path.
- Synchronous client: one in-flight op per pooled connection (pool
  size = store concurrency). No BATCH/QUIET/idempotency-key use yet,
  though the protocol supports all three. No HSETEX (pipeline
  HSET+EXPIRE, same as Redis).
- Demo `/kv` PUT shares the L1 `setEx` helper — fine for an example,
  not a data-store durability story.
- Linux-only client (raw syscalls), like the BEAT server.
- Docs: `docs/protocol.md` previously described a superseded interim
  verb-frame v2; it now correctly points at the frozen v2.2.1 binary
  protocol in `docs/protocol-v2.md`. This client is built against
  v2.2.1. (Verified fixed in the current tree — no stale-docs action
  needed with this PR.)

## Reproduce

```bash
# from repo root, after the workflow's zig build step
# (zig/zig-out/bin/beat-zig present, Zig 0.17.1 on PATH):
bash integrations/http-zig/ci/run-ci.sh
# -> bench/results/http-zig-results.json + http-zig-summary.md

# smoke only (build + correctness + tiny load):
bash integrations/http-zig/ci/run-ci.sh --smoke

# run the example by hand:
./zig/zig-out/bin/beat-zig --port 17555 --data-dir /tmp/beat-data &
cd integrations/http-zig && zig build   # fetches pinned http.zig via ci script first if upstream/ absent
./zig-out/bin/beat-httpz-example --backend beat --port 18811 --store-port 17555
curl -i http://127.0.0.1:18811/cached/1   # X-Cache: MISS, then HIT
```
