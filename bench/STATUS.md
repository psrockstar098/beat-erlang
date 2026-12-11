# bench/STATUS.md — benchmark harness

Date: 2026-12-11 ~02:52 GMT. Harness built and verified. **No real
implementation has been benched yet** — neither the zig nor the erlang
server was ready when this was written (see "Real impl runs" below).

## Harness features

All files under `~/workspace/beat-erlang-src/bench/`:

- `run.py` — Python 3.12, stdlib only (`asyncio`). Starts the server as a
  subprocess from `config.json`, waits for the exact
  `listening on 0.0.0.0:<port>` line (30 s timeout), runs N concurrent
  connections with a deterministic mixed workload
  (PING / SET / GET / INCR / ADDSET / HASSET rotation) or ping-only,
  and reports JSON: impl, connections_requested, connections_held (peak
  actually connected), ops_total, ops_sec, p50/p99/max/mean latency,
  errors, server_max_rss_mb (VmHWM from `/proc/<pid>/status`, sampled
  every 250 ms), duration_s. Connection failures are counted as errors
  and show up as `connections_held < connections_requested` — never hidden.
  A missing server binary exits 2 with `skipped: true` and a plain
  "not built / not available" reason; no numbers are fabricated.
  `TCP_NODELAY` is set on harness sockets so Nagle + delayed ACK does not
  add measurement noise.
- `run.py --kill-test` — writes a key, SIGKILLs the server, restarts it,
  reports `recovery_ms` (time to first successful PING) and
  `data_survived` (GET returns the pre-kill value).
- `run.py --failover` — starts two nodes of the same impl (ports P, P+1,
  `--peers` pointing at each other), writes a key to node A, SIGKILLs A,
  polls GET on B for up to 30 s, reports `failover_ms` +
  `key_visible_on_b`.
- `compare.py` — runs both impls with identical parameters, sequentially
  (no port clashes), writes `results/<YYYYMMDD-HHMMSS>.json` and `.md`
  (markdown comparison table) and prints the table. Defaults: 1000
  connections, 10 s, mixed workload.
- `config.json` — server start commands (exactly as specified), default
  ports (zig 5555, erlang 5556), defaults (1000 connections, 10 s).
- `dryrun_server.py` — ~100-line asyncio reference implementation of the
  same wire protocol, used only to prove the harness measures correctly.
  Persists state as JSON in `--data-dir` so the kill-test can be exercised.
- `README.md` — how to run each mode, what each metric means, honest VM limits.

## Dry-run proof (real numbers, reference server only)

All runs against `bench/dryrun_server.py` on this VM (4 CPUs, ~900 MB free
RAM). These numbers prove the harness measures; the dryrun server is a
slow single-threaded reference, **not a contender** — its numbers must
never be quoted as a zig/erlang result.

| Run | Result |
|---|---|
| 1 conn, ping, 5 s | 21,609 ops, 4,321.6 ops/s, p50 0.197 ms, p99 0.55 ms, 0 errors — single-connection latency is sub-ms, so the harness itself adds no meaningful overhead |
| 20 conn, ping, 5 s | 33,957 ops, 6,788.4 ops/s, p50 1.697 ms, p99 30.5 ms, 0 errors |
| 200 conn, ping, 5 s | 44,104 ops, 8,770.8 ops/s, p50 15.3 ms, p99 71.2 ms, 0 errors |
| 20 conn, mixed, 5 s | 11,447 ops, 2,282.6 ops/s, p50 6.2 ms, p99 39.0 ms, 0 errors |
| 200 conn, mixed, 5 s | 7,472 ops, 1,397.0 ops/s, p50 97.5 ms, p99 467 ms, 0 errors |
| **1000 conn, mixed, 10 s** | **10,541 ops, 844.4 ops/s, p50 402.6 ms, p99 4,720 ms, max 4,956 ms, 0 errors, 1000/1000 connections held, server max RSS 28.0 MB, duration 12.48 s** |
| kill-test | `recovery_ms: 206.4`, `data_survived: true` (`GET` returned `$survive-me` after SIGKILL + restart) |
| failover | `key_visible_on_b: false`, `failover_ms: null` — honest: the dryrun server accepts `--peers` but does not replicate, so the key never appears on node B |
| zig missing | exit 2, `{"skipped": true, "reason": "zig server not built"}` |
| erlang missing | exit 2, `{"skipped": true, "reason": "erlang server not available"}` |
| compare.py (10 conn, 2 s) | both impls skipped, wrote `results/20261211-025227.json` + `.md` with n/a table |

Why latency grows with connection count on the dryrun: the reference
server is single-threaded asyncio and does a **synchronous JSON file
write on every mutation** (SET/INCR/ADDSET), which blocks its event loop
for all connections; at 1000 connections that dominates (p99 4.7 s, and
the run stretched to 12.48 s waiting for in-flight ops). The client and
server also share this one 4-CPU box, so at high connection counts the
load generator competes with the server for CPU. Both effects are
properties of the reference server / this VM, not harness error — the
harness held all 1000 connections with 0 errors throughout.

## Real impl runs

**None yet.** Checked 2026-12-11 ~02:52 GMT:

- Zig: `~/workspace/beat-erlang-src/zig/` does not exist at all — no
  binary, no STATUS.md. Not ready.
- Erlang: `~/workspace/beat-erlang-src/apps/erlang/` exists with
  `src/beat_crdt.erl`, `test/`, `beat_erlang.app.src`, but **no `run.sh`
  and no STATUS.md** — still being built. Not ready.

So `run.py` correctly skips both (exit 2, see above) and `compare.py`
records both as skipped in `results/20261211-025227.*`.

## Left for integration

1. When each sibling reports ready in its STATUS.md, run the real bench:
   `python3 bench/compare.py` (1000 connections, 10 s, mixed) and save
   the results under `bench/results/`.
2. Also run `--kill-test` and `--failover` per impl and record those
   numbers in the results files / this STATUS.md.
3. If an impl's `--peers` flag differs from the assumed
   `--peers 127.0.0.1:<port>` form, update `run.py`'s failover command
   construction (and `config.json`) to match its real interface — do not
   fake a failover result.
4. The 500k-connection target is not testable on this VM (see README.md
   "Honest limits"); a bigger machine is needed for that scale.

## Integration fixes (parent, 2026-12-11)

- **`/tmp` filled up (100%, 512 MB tmpfs) and broke everything.**
  Scratch from earlier work (`/tmp/beat-zig-smoke` 302 MB,
  `/tmp/erlang-install` 133 MB, `/tmp/waltest` 75 MB) filled the
  tmpfs. Consequences, all observed: Erlang died at startup with
  `{error,enospc}` writing `node.id`; Zig writes failed (83 ops/s,
  2085 errors one run). The first symptom (three consecutive 30 s
  startup timeouts) was misread as a server bug until the fast-fail
  change exposed the real error. Fix: `/tmp` cleaned; `compare.py`
  removes stale `/tmp/beat-bench-*` dirs before each run; the Zig
  smoke test's data dir moved from `/tmp/beat-zig-smoke` to
  `zig/.smoke-data/` (correctness-only, speed-insensitive).
  Bench data itself STAYS on `/tmp`: fsync+4KB is ~0.0 ms on tmpfs
  vs ~12.7 ms median on the workspace disk, and both servers
  sync-per-mutation — a trial run with data on the workspace disk
  collapsed to ~80–90 ops/s with ~2000 timeouts for BOTH impls.
  Lesson: tmpfs is the fast path; the fix is hygiene, not moving
  off tmpfs.
- **`run.py` `Server.start()` now fails fast** when the server exits
  early (returns the exit code + full stdout instead of waiting out
  the 30 s timeout), and **`run_kill_test` has a try/finally** so a
  failed start can no longer orphan a server holding the port (the
  orphan cascaded into the next two runs).
- **Erlang WAL sync fix (in `apps/erlang/`, not the harness):**
  `disk_log:log/2` buffers ~2 s, so a SIGKILL right after `+OK`
  lost the record; `beat_kv:wal/1` now calls `disk_log:sync/1`
  after every log. Harness `--kill-test` for Erlang went from
  `data_survived: false` to `true` after the fix.
- **Final verified results (2026-12-11, after all fixes)** — see
  `bench/results/` and the root README. Headline, 1000 connections /
  10 s / mixed: Erlang currently beats Zig on throughput and p99 on
  this VM; both hold 1000/1000 connections with 0 errors; both
  survive SIGKILL with data intact; both fail over a killed node
  with the key already replicated.

## 2026-12-11 optimization + ramp update

- Ramp mode added (`bench/ramp.py`, `--ramp` in run/compare):
  cumulative levels, client-vs-server failure classification, fd
  soft-limit raising, ceiling report. Local verification
  100/500/1000 mixed 2 s/level on optimized code: zig held all,
  20918.8/19840.5/21923.3 ops/s, RSS 18.4/21.7/25.0 MB; erlang held
  all, 5527.5/5498.8/5255.5 ops/s, RSS 52.0/58.0/69.6 MB
  (`bench/results/20261211-094550.*`).
- Config paths are repo-relative now; compare.py exits 2 if either
  impl is skipped (CI run #2 was hollow-green because absolute VM
  paths did not exist on the runner).
- First optimized mixed run collapsed (7 ops, 56419 errors):
  pooled connection structs from `allocator.create` were used
  without applying field defaults. Fixed in epoll and io_uring
  paths; rerun is the headline result. Kept here, not hidden.
- Headline after optimization: mixed 13177.2 vs 4590.0 ops/s,
  ping 11711.3 vs 7880.0, 1000 conns/10 s, this VM.

## 2026-12-11 C++ harness + 50k minimum

- Python harness replaced by `bench/bench.cpp` (C++17, epoll client,
  multi-threaded; `bench/run.sh` builds with g++). Same workload,
  ramp semantics, error classification and JSON fields; new fields:
  idle baseline (RSS+CPU at 0 conns, 1 s), server/client CPU%,
  ops/core, bytes/conn. Kill-test/failover ported; dryrun reference
  server is now a `bench dryrun-server` mode. `run.py`, `ramp.py`,
  `dryrun_server.py` deleted.
- Dominic's order: minimum 50k connections, no more 1k benchmarks.
  Headline ramp is 50000,100000,200000 (compare default). Above 20k
  the client auto-binds 127/8 loopback aliases (~20k conns/source
  IP; verified locally 127.0.0.2 / 127.0.1.1 / 127.1.0.1 bind and
  connect). Compare gives each impl its own source range
  (127.0/127.1/127.2) against TIME_WAIT exhaustion. Erlang launched
  with `ERL_FLAGS="+Q 1048576"` so OTP's 65536-port default does not
  cap the ramp. Connect batches stay 500/wait-complete (no SYN
  flood); connect vs measure errors reported separately.
- Local A/B, zig-single, identical params (harness verification at
  small scale only — this VM's fd hard limit is 4096 and cannot be
  raised, so 50k cannot run here; Erlang not installed locally):
  fixed 1000/10 s mixed: Python 10406.4 ops/s p50 89.525 ms vs
  C++ 25129.5 ops/s p50 23.516 ms (server CPU 48.5%, client 53.8%).
  Ramp 1000,3000/5 s: Python 11545.7/12223.9 ops/s p50
  88.621/225.102 ms vs C++ 15312.2/15081.5 ops/s p50
  31.681/119.379 ms (client CPU 34-39%, server ~30%: shared-VM
  latency bound, neither saturated). C++ pipeline 32, fixed
  1000/5 s: 77369.7 ops/s — server capacity far past the Python
  ceiling. Kill-test zig: recovery 73.6 ms, data survived.
  Failover zig: key visible on B in 0.8 ms.
- CI workflow still calls `python3 bench/compare.py --ramp
  1000,5000,10000,20000` (gh token scopes gist/read:org/repo, no
  workflow scope — verified). `bench/compare.py` is now a
  transitional shim that runs the C++ 50k+ ramp and says so;
  results files record true levels. Permanent fix: edit the
  workflow line via GitHub web UI to
  `bash bench/run.sh compare --ramp 50000,100000,200000 --duration 5 --workload mixed`
  and delete the shim.
- First CI 50k+ ramp (run 48787313714, commit 269c835): zig-single
  50000 held, 46232.4 ops/s, p50 843.17 ms, p99 1100.837 ms, RSS
  293.9 MB, server CPU 84.7%, client 196.0%, 6048 B/conn, 0 errors.
  zig-multi 50000 held, 67524.0 ops/s, p50 498.458 ms, p99
  1231.566 ms, RSS 95.4 MB, server CPU 152.0%, client 150.5%,
  1873 B/conn, 0 errors. Erlang 50000 held but 41881 measure errors
  (server_connection_reset), 7424.0 ops/s, p99 4180.389 ms, RSS
  812.7 MB, server CPU 201.7%, client 69.0%; at the 100000 target
  it collapsed to 9800 held / 220.0 ops/s / RSS peak 3205.1 MB.
  Multi-IP alias binding proven on the runner (50k > ~28k one-IP
  cap). 100k/200k for Zig client-limited at 65529 held: runner fd
  hard limit is 65536 for client and server alike (471
  client_fd_limit connect errors, 0 measure errors, still
  44375.2/47719.8 ops/s at 65529 held).
- Fixes after that run: bytes_per_conn now divides by peak held,
  not survivors after errors (Erlang 50k read 97096 B/conn off
  8119 survivors; correct figure (812.7-60.9)MB/50000 = 15765).
  Harness raises the fd hard limit when the target exceeds it
  (direct setrlimit, else re-exec under sudo prlimit where
  passwordless sudo exists; fail-soft capped with the limit
  recorded) so 100k/200k can run on CI.
- CI 50k/100k/200k ramp with fd raise (run 48789257437, commit
  d38c3e2, fd hard limit raised to 208192 on the runner):
  zig-single held 50000/100000/200000, 0 errors, 85374.9/79336.0/
  72645.7 ops/s, RSS 304.1/606.9/1064.7 MB, server CPU
  78.9/86.6/90.0%, client CPU 184.2/222.8/267.6%, 6164/6303/5552
  B/conn. zig-multi held all three, 0 errors, 127904.8/115474.8/
  118548.7 ops/s, RSS 109.9/200.7/294.8 MB, server CPU
  155.5/165.5/192.8%, client 141.1/144.3/187.9%, 2177/2041/1515
  B/conn. Erlang: 50000 held, 48422 measure errors, 7407.8 ops/s,
  RSS 2307.6 MB, 47144 B/conn; 100000 held, 54345 errors,
  14099.2 ops/s, RSS 3249.3 MB; 200000 target collapsed to 47155
  held, 213.6 ops/s, RSS peak 6652.1 MB, server-limited.
  Runner variance between the two 50k runs is large (zig-single
  46232.4 -> 85374.9 ops/s); compare within a run only. README
  headline updated to this run.
