# RFC: optional shared HTTP cache backend (BEAT) for fleets

Status: DRAFT for Dominic's review. Not submitted anywhere; no upstream
contact made. Base: lightpanda-io/browser @
8e661c539a09da62982b753a7c84fbee6d690ff5 (1.1.0-dev.1+8e661c5).

## Proposal

Lightpanda's HTTP cache is SQLite-backed and local to each process. The
normal deployment — a fleet of headless browsers crawling/extracting —
re-fetches the same JS/CSS/font/image assets in every process and after
every restart. This adds an **opt-in** shared-cache backend speaking to a
BEAT server (a small Zig KV/pubsub service) over TCP:

```
lightpanda fetch --http-cache-beat=127.0.0.1:5655[/namespace] <url>
```

- Default unchanged: no flag = today's behaviour; `--http-cache-beat`
  takes precedence over `--http-cache-dir` when both are given.
- Diff shape: +44 lines of wiring (Config, help, Cache union variant,
  errno mapping) + one new file `src/network/cache/BeatCache.zig`
  (765 lines incl. tests). No new build dependency: the client is plain
  TCP, ~4-connection pool, 250 ms IO timeout, 1 s circuit breaker.
- Failure contract: any BEAT error/timeout = cache miss = origin fetch.
  The page never fails because the cache did (verified: dead BEAT serves
  from origin, 1.78 s vs 2.4 s no-cache locally after an errno-mapping fix
  this integration surfaced in `sys/net`).
- Namespace = key prefix, for multi-tenant isolation on one BEAT.

## Semantics parity evidence

RFC 9111 decisions stay in the existing `Cache.zig`; BeatCache mirrors
SqliteCache storage semantics: one variant per URL selected by Vary
digest, revalidation, script-cache body-hash check. Private entries are
**not** stored in the shared BEAT. Bodies chunk at 48 KiB (BEAT values
cap at 1 MiB; >64 KiB frames hit a latency cliff in BEAT today),
metadata written last as the commit point, SHA-256 verified on read,
torn/missing chunk = miss, TTL = freshness + 1 d stale retention capped
20 d.

- Upstream cache tests with the backend in tree: **49/49 pass**
  (`make test F="Cache"`, local debug build).
- Real-browser fleet bench (4 workers × 12 pages, each fetch its own
  process, 50 ms origin delay, shared asset pool + uniques,
  Cache-Control mix incl. immutable/no-cache/private/no-store; origin
  counters are ground truth). Local debug build, contended VM — origin
  req/bytes reliable, wall indicative:

  | backend | phase | wall s | origin req | origin MB | 304s |
  |---|---|---|---|---|---|
  | none | cold/warm | 48.0 / 50.5 | 480 / 480 | 57.3 / 57.3 | 0 |
  | sqlite-local | cold / warm | 44.5 / 38.8 | 264 / 144 | 21.2 / 3.77 | 52 / 64 |
  | sqlite-shared | cold / warm | 37.1 / 33.2 | 179 / 144 | 8.98 / 3.77 | 61 / 64 |
  | beat | cold / warm | 43.2 / 40.1 | 195 / 144 | 11.9 / 3.77 | 58 / 64 |
  | beat (4-conn pool, run2) | cold / warm | 34.3 / 31.4 | 210 / 144 | 13.5 / 3.77 | 58 / 64 |
  | sqlite-shared (run2) | cold / warm | 22.4 / 25.0 | 229 / 144 | 16.8 / 3.77 | 54 / 64 |

  Warm is **exact parity** with SQLite every run (144 req / 3.77 MB /
  64×304). Cold origin load collapses vs per-process SQLite and vs none.
  Single-page repeat identical to SQLite (10 req/1.41 MB cold →
  3 req/0.14 MB warm, 1×304).

## CI results (quiet host) — TO FILL

From `ci/run-ci.sh` on the beat-erlang PR branch (release build,
4 CPU / 16 GB runner). Fill from `lightpanda-results.json`:

| backend | phase | wall s | origin req | origin MB | 304s | errors |
|---|---|---|---|---|---|---|
| none | cold / warm | TO FILL | | | | |
| sqlite-local | cold / warm | TO FILL | | | | |
| sqlite-shared | cold / warm | TO FILL | | | | |
| beat | cold / warm | TO FILL | | | | |

Build: ___ min (release) · cache tests: ___/49 · BEAT RSS after bench:
___ MB · runner: ___ CPU / ___ GB · run URL: ___

## Honest limits

- **Wall loses today**: beat ~1.3–1.5x sqlite-shared within each local
  run (sequential 48 KiB chunk GETs + TCP vs local file; debug build
  exaggerates). Release CI numbers will say how much remains. The win
  claimed is origin load + one shared copy, not page wall.
- **No request coalescing**: cold stampede race vs sqlite-shared flips
  by run (195 vs 179 req run1; 210 vs 229 run2). A lease/pub-sub
  coalescing design exists on paper, not in code.
- **No eviction / entry limit**: TTL expiry only; `clear()` is a no-op.
- **One variant per URL** (same as SqliteCache today).
- **Host must be an IP literal** — no DNS resolution in the client yet.
- BEAT restart without WAL loses the cache (repopulates cold-like;
  fallback verified). Tenant auth on BEAT is deployment-side, not in
  this patch. 206/range not stored.
- AGPL: this backend lives in Lightpanda's tree under Lightpanda's
  license; BEAT remains a separate service, nothing links.

## Reproduce

```bash
# 1. Lightpanda at base + patch
git clone https://github.com/lightpanda-io/browser.git && cd browser
git checkout 8e661c539a09da62982b753a7c84fbee6d690ff5
git apply beatcache.patch
make download-v8          # prebuilt V8; without it V8 compiles (10+ min)
make build                # release (make build-dev for debug/dev_fast)
make test F="Cache"       # expect 49/49

# 2. BEAT + origin + fleet bench (from the integration dir)
beat --port 5655 --data-dir ./beat-data --no-wal &
ORIGIN_PORT=18899 ORIGIN_DELAY_MS=50 python3 origin.py &
ORIGIN_PORT=18899 BEAT_ADDR=127.0.0.1:5655 python3 fleet_bench.py \
  none sqlite-local sqlite-shared beat

# Or the whole lane, as CI runs it:
BEAT_BIN=/path/to/beat RESULTS_DIR=./results LIGHTPANDA_BUDGET_MIN=35 \
  bash ci/run-ci.sh
```
