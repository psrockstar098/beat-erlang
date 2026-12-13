# Raw C vs SDK C — results (2026-12-13)

Server: beat-zig built from `94ea651` (multi-worker default,
`--no-wal`, port 18103), shared dev VM (1.5-CPU quota, other lanes
running; load 8–16 during paired runs, far higher earlier). Raw =
competent hand-written C (prebuilt lines, 8 KiB buffered reader,
`-ERR` check only). SDK additionally validates tokens and parses
typed results. Compare raw vs SDK within a run only.

## Paired single-connection (10 rounds × 2000-op bursts, alternating)

SDK vs raw, three consecutive runs (positive = SDK faster):

| Workload | Run 1 | Run 2 | Run 3 | p50 raw→sdk (run 2) |
|---|---:|---:|---:|---|
| ping | −18.1% | −0.0% | −0.4% | 43→43 µs |
| get-hit | −16.0% | −4.2% | +4.4% | 39→40 µs |
| get-miss | −6.4% | −3.8% | −7.5% | 44→44 µs |
| set | −3.3% | −3.3% | +24.5% | 43→44 µs |
| del-existing | −4.8% | +0.3% | +11.0% | 41→47 µs |
| incr-same | −2.3% | +0.0% | +9.1% | 41→41 µs |
| incr-distinct | −4.7% | +1.3% | +20.5% | 45→44 µs |
| addset | −6.3% | +3.6% | +13.4% | 363→361 µs |
| hasset | +5.8% | +3.1% | −7.7% | 41→41 µs |
| mixed | +5.9% | −12.4% | −4.1% | 40→40 µs |
| pipeline-1 | −5.1% | −5.2% | +22.3% | 40→41 µs |
| pipeline-10 | −2.4% | −2.9% | −12.6% | 42→42 µs |
| pipeline-100 | +15.5% | −6.2% | −7.6% | 56→58 µs |

Run 1 absolute (raw → SDK ops/s): ping 17,533 → 14,360; get-hit
19,848 → 16,669; mixed 18,787 → 19,896; pipeline-10 145,027 →
141,580; pipeline-100 972,016 → 1,122,657. Errors 0 both sides,
all runs. Verdict: SDK matches raw within noise on most workloads
(p50 identical at 39–44 µs) despite validation + typed parsing;
no workload loses consistently across all three runs except
get-miss and pipeline-10 (small margins). What got it there:
blocking fd + `SO_RCVTIMEO` (one send + one recv per op, no poll
wakeup — the old nonblocking+poll path measured −10…−60% under
load), prepared-line cache per kind + last-pipeline cache, replies
parsed in place from a 1 KiB buffer, single-op paths that parse
only the field they return.

## Connection ramp 100 → 50,000 (mixed, 2 s measure/level)

VM cap, named: `RLIMIT_NOFILE` hard cap 4096, raising it is
refused (`setrlimit`/`prlimit` EPERM), so above 3,000 both sides
shard across processes — client workers ≤3,000 conns each, server
processes sharing the port via SO_REUSEPORT (own data dirs; shared
bench keys are per-shard). A true single-server 50k ramp needs CI:
`ci-ramp.sh` raises the limit via sudo prlimit and runs
`--single-server`. Raw = epoll, one outstanding op per connection.
SDK = blocking clients, 32 threads/worker round-robin (no async
API; outstanding ops bounded by threads, so raw wins ops/s at
scale while SDK latency stays far lower — the documented
pool-model trade-off).

| Conns | Side | Held | Errors | Ops/s | p50 | p99 | Client CPU% | Server CPU% | Client RSS MB | Client B/conn | Server RSS MB | Procs |
|---:|---|---:|---:|---:|---|---|---:|---:|---:|---:|---:|---|
| 100 | sdk | 100 | 0 | 17,292 | 0.26ms | 8.19ms | 46% | 39% | 2.3 | 24,412 | 6 | 1w/1s |
| 100 | raw | 100 | 0 | 19,482 | 2.05ms | 16.38ms | 40% | 33% | 1.9 | 19,988 | 6 | 1w/1s |
| 500 | sdk | 500 | 0 | 13,944 | 0.51ms | 16.38ms | 43% | 7% | 3.4 | 7,135 | 6 | 1w/1s |
| 500 | raw | 500 | 0 | 21,316 | 16.38ms | 32.77ms | 43% | 36% | 2.1 | 4,431 | 6 | 1w/1s |
| 1,000 | sdk | 1,000 | 0 | 14,455 | 0.51ms | 8.19ms | 45% | 8% | 4.4 | 4,648 | 6 | 1w/1s |
| 1,000 | raw | 1,000 | 0 | 16,082 | 32.77ms | 131.07ms | 39% | 35% | 2.3 | 2,420 | 6 | 1w/1s |
| 2,000 | sdk | 2,000 | 7 | 9,268 | 1.02ms | 16.38ms | 32% | 7% | 6.8 | 3,553 | 6 | 1w/1s |
| 2,000 | raw | 2,000 | 0 | 17,857 | 65.54ms | 131.07ms | 38% | 36% | 2.9 | 1,505 | 6 | 1w/1s |
| 3,000 | sdk | 3,000 | 0 | 12,522 | 0.51ms | 8.19ms | 35% | 8% | 8.7 | 3,050 | 6 | 1w/1s |
| 3,000 | raw | 3,000 | 0 | 14,794 | 131.07ms | 262.14ms | 31% | 30% | 3.4 | 1,183 | 6 | 1w/1s |
| 5,000 | sdk | 5,000 | 0 | 11,165 | 1.02ms | 16.38ms | 36% | 9% | 15.4 | 3,230 | 11 | 2w/2s |
| 5,000 | raw | 5,000 | 0 | 12,258 | 262.14ms | 524.29ms | 35% | 26% | 6.2 | 1,293 | 11 | 2w/2s |
| 10,000 | sdk | 10,000 | 3 | 15,952 | 2.05ms | 32.77ms | 54% | 12% | 30.6 | 3,203 | 21 | 4w/4s |
| 10,000 | raw | 10,000 | 0 | 21,364 | 262.14ms | 1048.58ms | 99% | 39% | 12.5 | 1,307 | 22 | 4w/4s |
| 20,000 | sdk | 20,000 | 0 | 18,036 | 4.10ms | 65.54ms | 74% | 17% | 58.2 | 3,051 | 37 | 7w/7s |
| 20,000 | raw | 20,000 | 0 | 30,915 | 1048.58ms | 1048.58ms | 111% | 42% | 23.2 | 1,216 | 37 | 7w/7s |
| 30,000 | sdk | 30,000 | 0 | 21,900 | 8.19ms | 65.54ms | 95% | 22% | 86.0 | 3,004 | 53 | 10w/10s |
| 30,000 | raw | 30,000 | 0 | 40,187 | 2097.15ms | 2097.15ms | 157% | 49% | 33.9 | 1,186 | 54 | 10w/10s |
| 50,000 | sdk | 50,000 | 0 | 30,404 | 16.38ms | 65.54ms | 136% | 30% | 144.4 | 3,029 | 90 | 17w/17s |
| 50,000 | raw | 50,000 | 0 | 41,171 | 2097.15ms | 2097.15ms | 208% | 46% | 57.0 | 1,195 | 91 | 17w/17s |

Both sides held every level including 50,000. SDK errors: 7 IO at
2,000 and 3 IO at 10,000 (stale connections from the long connect
phase surfacing on first use — no hidden retry, by design; pool
`ping_on_acquire` or explicit reconnect covers it), zero elsewhere
including 50,000. SDK client memory ~3.0 KB/conn at scale (1 KiB
read buffer + prepared-line caches; was ~9 KB/conn with the old
8.7 KiB inline buffer) vs raw ~1.2 KB/conn. Latency percentiles
are log2-bucket floors. Absolute ops/s are load-depressed;
re-measure on a quiet box / CI before quoting.
