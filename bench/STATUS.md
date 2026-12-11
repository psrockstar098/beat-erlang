# Bench status — run history

Newest first. Bad runs stay listed; that is the point. Compare numbers
within one run only — CI runner variance is 20–40% between runs.
Full JSON/markdown per run: `bench/results/` and CI artifacts.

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

- C++ harness replaced Python (Python was the ceiling: 10,406 vs 25,130
  ops/s at fixed 1k locally). First C++ CI ramp: multi 127,905 @50k →
  118,549 @200k, 0 errors; Erlang 7,408 @50k, 48,422 errors.
- Erlang fair-fight audit: the reference had one gen_server for everything
  plus sync-per-mutation. Fixed with ETS direct reads, 32 writer shards,
  group commit. Local ~3× faster, 0 errors; CI connect artifact above
  still blocks its 50k+ number.
- Two CI runs failed on an Erlang gossip test flake (timing assumption,
  fixed by polling; replication itself never lost an update).
