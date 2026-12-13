# Bench status — run history

Newest first. Bad runs stay listed; that is the point. Compare numbers
within one run only — CI runner variance is 20–40% between runs.
Full JSON/markdown per run: `bench/results/` and CI artifacts.

## 2026-12-13 — open-loop quiet latency run: corrected p99.9 measured (run 49137231364)

Harness gained open-loop mode (`--rate` / `--rate-per-conn`,
intended-send scheduling, offered/sent/completed/late/dropped,
send lag, service vs corrected latency, 0.5%-bucket histogram
p50/p99/p99.9 over every op; closed-loop gains p99.9 too).
Quiet run via one-shot `bench/quiet-open-loop.marker` (run.sh
ran only `bench/run-quiet-open-loop.sh`, no compare/proto/500k
pollution): 50k/100k/150k/200k held cumulative, offered
1 req/s/conn, 10 s/level, mixed, zig-multi vs Erlang, both
rc=0, 0 errors, all levels fully held. Completed of offered /
corrected p99.9: zig-multi 499,998/500k, 154.1 ms @50k;
999,934/1M, 286.0 ms @100k; 1,236,115/1.5M, 2,254.5 ms @150k;
1,157,794/2M, 3,102.3 ms @200k. Erlang 428,744/500k,
4,693.2 ms @50k; 529,529/1M, 6,236.4 ms @100k;
574,324/1.5M, 10,902.7 ms @150k; 583,693/2M, 11,233.9 ms
@200k. Drops are almost all no-idle-connection: 1 req/s/conn
at 150k+ exceeds what either server drains at pipeline 1 on
this runner, and the client itself lags (send-lag p99 569 ms
zig / 811 ms Erlang @200k, client CPU ~149-196%), so the top
levels grade client+server together. The 150k->200k connect
increment took ~372 s (zig) / ~389 s (Erlang) after the 150k
measure — connect-after-load is its own wall. Artifact:
bench-results-a10be02, quiet-open-loop-summary.md. Marker
removed after this run; normal pushes are back to the headline
compare.

## 2026-12-13 — spec v2.2.1 proto ramp 50k-200k: held, 0 errors, twice (runs 49133175939, 49137991259)

Harness speaks spec framing vs spec server 1da91d4 (binary
HELLO, opcode frames, real BATCH, ramp before matrix).
Both runs: 50k/100k/150k/200k idle+active, v1/v2/raw1/raw2,
held == idle held == target, 0 connect/measure errors.
Run 49133175939 server CPU/RSS invalid (sudo-wrapper pid,
0%/7.4 MB); fixed by argv0 match (e218f35, also removed the
quiet open-loop marker after its run triggered).
Run 49137991259 valid: 200k v2 98,694 ops/s p50 1,619ms p99
2,454ms, server CPU 127% of one core, RSS peak 138.8 MB,
client CPU 182% (shared 4 vCPU runner, ops are floors).
Deep pipeline/batch100 v2 server-bound ~2.8M vs v1 5.3M
ops/s (raw2 same wall); pubsub v2 +95% push/s vs v1.
Full numbers: bench/REPORT-proto-v2.md spec section.

## 2026-12-12 — zig-uring lane: CI permits io_uring, measured (run 49020856843)

Compare is now five impls: zig-single, zig-multi (epoll),
zig-uring (`--workers auto --uring`), zig-vm, Erlang. Results
carry `serving_path_evidence` from server logs so an epoll
fallback can never be labeled io_uring. This run's evidence:
`net: io_uring multi-reactor path active (4 workers,
SO_REUSEPORT, sharded store)` — the GitHub runner permits rings
(the local VM sandbox does not). All five held every level
1k..350k, 0 connect/measure errors. At 350k ops/s / RSS / CPU:
uring 117,329 / 1,967.5 MB / 182%, multi 114,215 / 180.2 MB /
159%, single 62,736 / 124.6 MB / 91%, VM 62,493 / 148.0 MB /
237%, Erlang 47,460 / 3,638.4 MB / 219%. 500k attempts (uring
first): uring 106,380 ops/s, 2,614.9 MB, held, 0 errors; multi
110,830 / 51.3 MB; VM 67,480; single 59,576; Erlang timed out
(rc=124, recorded). Verdict: io_uring gives no speed jump at
pipeline 1 (+2.7% @350k, -4% @500k vs epoll multi, within
runner variance) and costs ~11x memory (~5.9 KB/conn buffers).
Epoll multi stays default. Next lever: shrink uring
per-connection buffers / registered buffers+files, recv
multishot. Artifact: bench-results-82a909b, file
20261212-201758.json/.md.

## 2026-12-12 — full ramp 1k..350k: all four held every level (run 48983438623)

Dominic's order: headline ramp is now 1k/5k/10k/30k/50k/80k/
100k/150k/200k/350k, all four impls, identical parameters
(measure 2 s/level below 50k, 5 s at 50k+, recorded per level
as `measure_duration_s`). No 300k/400k level: 350k sits below
the ~400k-held connect cliff, so held-at-350k is a measured
result, not a wall attempt. The workflow still hardcodes
50k/100k/200k (gh token lacks workflow scope); `bench/run.sh`
rewrites that argument to the full ramp, runs the compare FIRST
on a fresh kernel (the old 500k-attempt-first order burned
750 s and polluted the compare's connects), then the 500k
attempts while the script budget allows. Results JSON/markdown
are rewritten after every impl (`complete: false` until the
last lands), so an OOM/timeout kill mid-impl cannot erase
finished impls' numbers; a killed compare exits 0 so the
artifact uploads (upload step has no `if: always()` — workflow
fix still wanted), while a finished compare with a
skipped/errored impl still exits nonzero.

First run (48969891844, commit `7c0b327`, job success via the
partial-results path — not a complete comparison): zig-single
held EVERY level 1k..350k, 0 connect/measure errors; at 350k
57,054 ops/s, p99 5.37 s, RSS 176.0 MB, 472 B/conn. But the
350k connect took 786.8 s (levels up to 200k connected in
<=1.6 s each): every 5000-batch waited ~60 s on a few dropped
SYNs retransmitting on backoff, the batch barrier serialising
behind them. zig-multi hit the same wall (325k held at 414.7 s
into its 350k connect) and the 1500 s compare cap killed the
run mid-multi; zig-vm and Erlang never ran. Partial artifact
(`complete: false`, zig-single only) is the record; no held
claim for multi/vm/Erlang from this run. Fix: sliding-window
connect for targets >200k (5000 in flight, slots refill on
completion, 60 s per-connect deadline, same error semantics),
compare cap 1500->1750 s, script budget 2100->2150 s.

Second run (48972877041, commit `b7b112e`, again partial):
sliding window alone did not fix connect — zig-single held
331,942 at the 350k target (34 connect timeouts, connect
585.4 s), zig-multi 345,274 (14 timeouts, 814.4 s), zig-vm
292,551 (513 timeouts, 85.0 s); all held every level up to
200k with 0 errors, measure errors 0 everywhere, limiting
factor ambiguous at 350k. The 1750 s cap killed the run during
Erlang; Erlang has no result yet. Diagnosis: cumulative ramp
starts the 350k connects with ~89k measure requests still
queued server-side from the 200k level (p99 queueing 3.4 s)
and replies unread in client buffers, starving accept — a
fresh connect-only attempt reached 400k held in ~15 s. Fixes:
settle phase between levels (read-and-discard until quiet,
20 s cap, recorded as settle_s/settle_drained_replies; no
commands sent, measure untouched), connect timeouts recorded
but replaced with fresh attempts (bounded: +10% attempts cap,
120 s no-progress stop, 600 s level cap; client errors and
server death still stop immediately), fd headroom
target+8192 -> target+65536.

Third run (48976335568, commit `85a7720`, partial again):
zig-single and zig-multi both held EVERY level 1k..350k with
0 connect/measure errors (350k: single 43,455 ops/s, 115.9 MB,
315 B/conn; multi 79,522 ops/s, 150.4 MB, 376 B/conn). But
350k connect still took 548.3 s / 554.9 s (~273 connects/s,
0 timeouts), so the cap killed the run during zig-vm; vm and
Erlang still have no full-ramp result. Suspect: 5000-SYN burst
overflows loopback txqueuelen 1000 (would not tune up),
dropped SYNs pace completion at window/retransmit-latency.
Fix: sliding window 5000 -> 500.

Fourth run (48979832299, commit `fd3a3ed`, partial): window
500 was worse — single held 348,500 and multi 346,500 at the
350k target, 0 errors, both stopped by the 600 s level cap at
~250 connects/s; cap killed the run during zig-vm again.
Connect completion rate is ~250/s above 200k held however it
is issued single-threaded, vs ~26k/s fresh connect-only. Fix:
parallel connect issuing across the client threads (500 in
flight each, slot-claim accounting, monitor thread owns
server alive/RSS checks), plus a connect_level_cap error
marker so a capped level no longer reports limiting factor
"none".

Fifth run (48983438623, commit `4a247f6`): COMPLETE
(`complete: true`, compare rc=0, 1062 s). Parallel connect
fixed it — 350k connect 179-194 s per impl. All four impls
held EVERY level 1k/5k/10k/30k/50k/80k/100k/150k/200k/350k,
0 connect errors, 0 measure errors, limiting factor none.
At 350k: zig-multi 106,394 ops/s, p99 3.18 s, RSS 166.0 MB,
478 B/conn; zig-single 57,799, p99 5.19 s, 121.9 MB,
348 B/conn; zig-vm 48,875, p99 5.01 s, 137.2 MB, 360 B/conn;
Erlang 39,363, p99 5.79 s, 3,323.0 MB, 7,605 B/conn. Multi
~2.7x Erlang at ~1/20 memory at 350k, same run only. Bonus:
the 500k attempts after the compare also held and measured —
zig-multi 500k held, 96,877 ops/s, 0 errors (connect 489.1 s);
zig-vm 500k held, 46,842 ops/s, 0 errors (connect 441.5 s);
single/Erlang 500k skipped on time budget. First measured
500k numbers; ceiling above 500k not measured.

## 2026-12-12 — VM multi-worker + WAL stripes/shards (run 48964552112, commit `fa08479`)

All four held 50k/100k/200k, 0 errors. Compare within run only
(runner variance 20-40%). At 200k: zig-multi 135,483 ops/s,
156.8 MB, 159% CPU, p99 2.24 s; zig-single 95,907, 121 MB,
96%, p99 2.35 s; zig-vm 85,678, 153.3 MB, 268%, p99 3.17 s;
Erlang 80,373, 1,901.7 MB, 231%, p99 5.94 s. VM multi-worker
now beats Erlang (was 41,352 single-worker). Multi ~1.7x Erlang
at ~1/12 memory. 50k/100k in root README.

## 2026-12-12 — pass 6 + security (run 48908593365, commit `1b06139`)

All four held 50k/100k/200k, 0 errors. Compare within run only
(runner variance 20-40%). At 200k: zig-multi 134,207 ops/s,
137.6 MB, 157% CPU, p99 1.72 s; zig-single 94,983, 111.9 MB,
99%, p99 2.39 s; zig-vm 41,352, 82.6 MB, 96%, p99 4.70 s;
Erlang 75,672, 1,892.4 MB, 234%, p99 5.47 s. Multi ~1.8x Erlang
at ~1/14 memory. 50k/100k in root README. 500k attempt in same
run again held 450k during connect, timed out before 500k —
450k held proven, no measured 500k ops number.

## 2026-12-11 — pass 5 (run 48862388992, commit `a5b9e44`)

All four held 50k/100k/200k, 0 errors. Runner slower than run
48838924699 for everyone — compare within run. At 200k: zig-multi
93,509 ops/s, 102.7 MB, 156% CPU, p99 2.1 s; zig-single 58,686,
79.2 MB (was 960 MB — epoll now the default single path, io_uring
opt-in), 95%; zig-vm 42,649, 85.7 MB, 97%; Erlang 45,393,
1,782.3 MB, 218%, p99 5.9 s. Multi ~2.1x Erlang at ~1/17 memory.

## 2026-12-11 — 500k attempt wired into CI (results pending)

Goal ladder: 500k → 1M → 5M → 10M. Step one runs on the free
4-vCPU/16GB runner. Caps found: fd hard limit 208,192 (harness
already re-execs under `sudo prlimit` to raise it), and a connect
cliff above ~50k (run 48838924699: 50k connects in 0.7 s, next
50k ~35 s, next 100k ~255 s, same for every impl — kernel/client,
not server). `bench/tune.sh` now best-effort raises somaxconn,
SYN/netdev backlogs, conntrack max, tcp_mem thresholds, file-max,
TIME_WAIT buckets and the ephemeral range, logging before/after
to `bench/results/ci-env.txt`. Client sockets get 4 KiB buffers.
After the main 50k/100k/200k compare, CI runs separate 500k
single-impl ramps (zig-multi first, then VM/single/Erlang while
the 45-min job budget allows), logged to
`bench/results/500k-<label>.log/.json`. No 500k number is claimed
until a run artifact shows held/errors.

Iteration 1 (runs 48861985559 + 48862388992, both success on the
main compare): tuning applied cleanly (somaxconn 4096→65535,
conntrack 262k→1M, tcp_mem raised, port range widened). Connect
cliff moved: 100k level now connects in ~0.7–1.6 s (was ~35 s),
but 200k still takes ~173–303 s per impl. 500k zig-multi timed
out at the 600 s cap during connect in both runs (no held number
recorded); Erlang 500k also timed out; VM/single attempts in one
run died instantly on an orphaned root-owned server holding the
port (cleanup fixed with sudo pkill). Iteration 2 adds loopback
txqueuelen 1000→100000 (SYN-burst drops), conntrack hashsize
logging, and connect progress logging every 25k held so a timeout
shows exactly how far it got.

Iteration 2 (run 48869312442, success): lo txqueuelen would not
change (stays 1000), but progress logging paid off — zig-multi
500k connect reached 375k held in 19.9 s, 400k at 30.1 s, then
cliff: 425k at 245 s, 450k at 497 s, 600 s cap hit before 500k.
450k held during connect is proven; no measured ops at 500k yet.
Suspect: conntrack/TIME_WAIT accumulation — main compare closes
4×200k connections before the attempt, so by ~400k held the
1M conntrack cap is plausibly full. Iteration 3: conntrack max
and TIME_WAIT buckets 1M→4M, attempt cap 600→750 s, pre-attempt
sockstat/conntrack-count logging.

Iteration 3 (run 48876455682, success): pre-500k conntrack count
only 200k, TIME_WAIT 147k — conntrack was NOT full. A merged-line
typo in run.sh killed the zig-multi attempt instantly (rc=2,
fixed); zig-single then reached 450k held at 654 s, same cliff
after 400k held (~800k sockets both sides). Iteration 4: connect
batch 500→5000 with 60 s deadline for targets >200k, so SYN
retransmit backoff overlaps thousands of good connects instead
of serialising behind each 500-batch barrier.

Iteration 4 (run 48883993479, success; main compare all four
held 200k, 0 errors, multi 104k ops/s @200k): bigger batches did
not move the cliff — 375k held at 8.7 s, 400k at 19.7 s, 425k at
262 s, 450k at 505 s, cap hit. Iteration 5: zig-multi 500k runs
FIRST on a fresh kernel, before the main compare leaves ~147k
TIME_WAIT sockets + 200k conntrack entries behind.

Iteration 5 (run 48889460043, success; main compare all four
held 200k, 0 errors): fresh kernel, same cliff — 400k held at
28 s, 425k at 405 s, cap hit. The ~400k-held / ~800k-socket
connect cliff is deterministic on this runner across batch
sizes, tuning, and kernel state. Best proven: 450k held during
connect (iterations 2 and 4). Measured 500k needs the load
client on a separate machine; the attempt stays wired in CI so
any runner improvement shows up in artifacts.

## 2026-12-11 — run 48838924699 (commit `879f372`) ✅

All four held 200k, 0 errors at every level. Erlang fixed (AI Studio
review: per-shard WAL, connect drain, no per-request hibernate) — was
stuck at ~489 held. VM holds 100k/200k (accept-starvation fix).

| Target | Zig single | Zig multi | Zig VM | Erlang |
|---:|---|---|---|---|
| 50k | 86,912 ops/s, 264.1 MB | 141,403, 48.3 MB | 46,538, 61.9 MB | 75,379, 857.7 MB |
| 100k | 80,685, 514.8 MB | 136,779, 83.9 MB | 53,973, 91.1 MB | 66,202, 1,006.3 MB |
| 200k | 76,659, 960.3 MB | 137,845, 143.3 MB, 717 B/conn | 45,176, 106.7 MB, 403 B/conn | 63,091, 1,666.4 MB, 8,388 B/conn, p99 5.7 s |

## 2026-12-11 — run 48827790663 (commit `5774fee`) ✅

First run with fair-fight Erlang + AI Studio pass 4 fixes.

| Target | Zig single | Zig multi | Zig VM | Erlang |
|---:|---|---|---|---|
| 50k | 44,732 ops/s, held 50k, 0 err | 77,747, held 50k, 0 err | 31,454, held 50k, 0 err | held 489, ramp aborted |
| 100k | 47,954, held 100k, 0 err | 79,513, held 100k, 0 err | held 62,044, 456 connect err | — |
| 200k | 35,977, held 200k, 0 err | 81,762, held 200k, 0 err, 93.2 MB | — | — |

Erlang: 11 connect timeouts in the first 500 batch aborted the ramp; the 489
held then served 49,543 ops/s, p99 24 ms, 0 measure errors. Connect-path
failure in CI, cause unproven (local 3,000-conn check clean). Not Erlang's
ceiling. VM still does not hold 100k.

## 2026-12-11 — run 48807864447 (commit `95d06f0`) ✅

TigerBeetle-pattern memory fixes at scale: multi held 200k, 0 errors,
RSS 100.6 MB (487 B/conn); ops/s lower than the run before = runner
variance. VM held 62,064 at 100k target. Erlang held 484 at 50k — same
connect artifact as above, not a fair Erlang number.

## 2026-12-11 — run 48803340380 (commit `c9705b6`) ✅

First four-way ramp. Multi 90,614 @50k → 96,936 @200k, 0 errors. Single
50,774 → 46,296, 0 errors. VM 42,265 @50k, held 61,956 at 100k target.
Erlang (pre-fair-fight, single gen_server): 7,290 @50k with 49,088 errors,
collapsed at 100k — that Erlang code was handicapped; see fair-fight below.

## 2026-12-11 — earlier same day

- C++ harness replaced the old load generator (it was the ceiling: 10,406 vs 25,130
  ops/s at fixed 1k locally). First C++ CI ramp: multi 127,905 @50k →
  118,549 @200k, 0 errors; Erlang 7,408 @50k, 48,422 errors.
- Erlang fair-fight audit: the reference had one gen_server for everything
  plus sync-per-mutation. Fixed with ETS direct reads, 32 writer shards,
  group commit. Local ~3× faster, 0 errors; CI connect artifact above
  still blocks its 50k+ number.
- Two CI runs failed on an Erlang gossip test flake (timing assumption,
  fixed by polling; replication itself never lost an update).
