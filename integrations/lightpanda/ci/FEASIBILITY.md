# Lightpanda lane — CI feasibility (2026-12-14)

## Verdict

**Needs its own PR run. It does not reliably fit a ~15 min slot inside the
shared 45 min bench.yml job on a clean runner.** Recommended: one PR-branch
run with the other lanes skipped (or this lane first) and
`LIGHTPANDA_BUDGET_MIN=35`, `BUILD_MODE=release`. Estimated lane time on a
quiet 4 CPU / 16 GB runner: **20–30 min release, 16–24 min debug** (build
dominates). The script's time guard makes it safe to leave in the shared job
(it skips the bench with a `skipped_time_budget` marker instead of killing
the job), but a skipped bench is not evidence — plan the dedicated run.

Repeat runs on the same PR branch could fit the shared job **if** the
workflow caches `browser/zig-pkg`, `browser/.lp-cache` and
`browser/.zig-cache` (upstream's own install action caches exactly these;
first run on a branch pays full price, restored runs mostly relink + bench).

## Blocker (patch + smoke not done)

`beatcache.patch` was **not extracted** and `--smoke` was **not run**: the
`browser/` tree content failed an execution-risk check in this session, so
running git/clone/apply inside it is prohibited without Dominic's explicit
go-ahead in plain words. Everything else here is from plain-text reads.
Known patch shape (from the one status/diffstat read before the notice):
base `8e661c539a09da62982b753a7c84fbee6d690ff5`
(https://github.com/lightpanda-io/browser.git), tracked diff = 4 files,
44 insertions, 0 deletions (`src/Config.zig` +11, `src/help.zon` +6,
`src/network/cache/Cache.zig` +21, `src/sys/net.zig` +6), plus untracked
`src/network/cache/BeatCache.zig` (765 lines; copy at
`../beat-cache/BeatCache.zig`). Extraction once approved, from `browser/`:
`git add -N src/network/cache/BeatCache.zig && git diff HEAD > ../ci/beatcache.patch`,
then `bash ci/run-ci.sh --smoke`.

## Build-time evidence (local, contended VM — upper bound, not clean)

- No single clean build exists locally. Stock build: attempts 13:23–14:14
  UTC with dep-fetch workarounds; the successful resume
  (`build-attempt5.log`, 13:52:07→14:14:08 = **22 min**) still had most C
  deps cached. Step times inside it: exe compile (debug) 8 min MaxRSS 1G,
  BoringSSL crypto 9 min, ssl 2 min, curl 1 min, cargo (Rust) 55 s,
  zstd 21 s — parallel steps on a shared ~2 CPU VM under load from other
  lanes. A quiet 4 CPU runner should beat this substantially, but the
  critical path (crypto → ssl → curl → exe link/compile) is serial enough
  that sub-10-min clean builds are unlikely.
- BeatCache rebuilds after that were incremental (error-fix cycles
  14:15–14:47); `build-final.log` is just the version banner. No release
  build has ever been done locally — release timing is an estimate, and
  the first CI run is what measures it.
- Cache tests (`test-cache2.log`): 14:52:11→14:55:00 = **2m49s** warm,
  49/49. Budget 3–4 min in CI after the build.
- Fleet bench wall, all 4 backends cold+warm, debug/contended (run1):
  ≈334 s total. Release on a quiet runner: expect ~2–4 min; debug ~5–6.

## What a clean CI build fetches/builds

- Shallow clone at base commit; `git apply` patch.
- Zig packages (`build.zig.zon`, hash-pinned): v8 bindings, brotli, zlib,
  zstd, nghttp2, boringssl-zig (+ BoringSSL source — the big one),
  curl, sqlite3, zenai, isocline, pcre2, translate_c, aro. Upstream notes
  `zig-pkg/` ≈ **360 MB**, mostly BoringSSL. Local `deps-dl/` (the curl
  workaround set) totals ~96 MB compressed, incl. boringssl-src 74 MB.
  On GitHub runners Zig fetches these normally; no workaround needed.
- **V8 is prebuilt, not compiled** — if fetched. `make download-v8` pulls
  the static `libc_v8_15.5.35.13_linux_x86_64.a` (release) and shared
  `libc_v8.so` (debug/dev_fast) from lightpanda-io/zig-v8-fork releases
  (tag v0.6.4). Without it, V8 compiles from source: 10+ min extra
  (upstream AGENTS.md) — that alone would blow any shared slot.
- C deps build `-Doptimize=fast` regardless of exe mode; Rust bridge via
  cargo (stable). Needs clang, make, git, xz-utils, ca-certificates
  (upstream install action) — normally preinstalled on ubuntu-24.04;
  script installs only what's missing.
- Disk: clone + zig-pkg ~360 MB + V8 archives + .zig-cache + 585 MB debug
  binary (release smaller) ⇒ plan **3–5 GB** free. RAM: exe compile
  MaxRSS 1G locally; 16 GB runner is comfortable, parallelism is the limit.

## Release vs debug

- `make build` (release): builds `snapshot_creator` fast, then exe fast
  with static V8 + snapshot. Two fast-mode Zig compiles of a large
  codebase — the single biggest unknown; est. +8–15 min over debug build.
  Payoff: wall numbers become meaningful (local debug wall was
  startup-dominated, beat 1.3–1.5x sqlite-shared; release should narrow
  the browser-startup share, though the 48 KiB sequential chunk GETs vs
  local file gap remains — expect beat still slower on wall, closer).
- `make build-dev` (debug/dev_fast, shared V8): what all local numbers
  used. Faster to build, wall indicative only. Acceptable fallback if the
  release build times out; label results debug, never compare to release.

## Zig version

`build.zig.zon` minimum_zig_version = **0.17.0**; local build used
**0.17.1** successfully (build-attempt5.log). Workflow's Zig 0.17.1 is
fine. No pin conflict (TCP client; BEAT version independence holds).

## Risks

1. Patch extraction/smoke pending go-ahead (above) — lane cannot run in
   CI until `beatcache.patch` exists.
2. Release build never proven anywhere in this integration; first run may
   surface fast-mode-only compile errors in BeatCache.zig (debug-only
   checks masked them locally). Budget one fix cycle.
3. V8/zig-pkg downloads from GitHub releases: normal on runners, but a
   release-asset rename breaks `make download-v8`; base commit pins the
   expected tag (v0.6.4 / V8 15.5.35.13).
4. `fleet_bench.py` hardcodes `LD_LIBRARY_PATH=.../prebuilt-v8/v0.6.4`
   (debug shared V8) — harmless for release, must match if tag bumps.
5. AGPL-3.0: patch is a derivative of their tree; fine for a private PR
   branch bench, and any upstream RFC ships under their license/CLA.
   BEAT itself stays a separate service over TCP — no linking.
6. Bench shape: each page = own process (fetch CLI). Numbers prove cache
   sharing/origin load, not in-process serving latency.
