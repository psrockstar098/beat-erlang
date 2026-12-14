# Python SDK audit bench — 2026-12-14

Full-SDK audit (beat.py + beat_v2.py) on branch
`audit/python-sdk-20261214`, base lab main `87c5c2b`. Bugs fixed are
pinned in `../test_audit_regressions.py` (30 tests); suite total
92 tests OK (1 skipped, mTLS env-gated), mock + real server.

## Method

Real server: prebuilt `beat-zig` from a sibling clone of the same
commit (fresh `zig build` from this tree is blocked by the known
zwasm dependency hash mismatch in `zig/build.zig.zon`; that is a
server-tree issue, not touched here). Server `--no-wal`, loopback,
Python 3.12.3, 4-CPU VM under load ~3.8 (other agents running) —
absolute numbers move with load; ratios are interleaved within the
run (sides alternate in small chunks, median of 5 reps).

Two raw baselines, both competent hand-written clients
(`bench/bench_opt.py`): **raw** = per-op frame build + send + parse
(asyncio raw serializes pairing with a lock); **batched** = the same
architecture by hand (prebuilt/joined writes, FIFO multiplexing,
MGET/MSET/BATCH frames, QUIET+barrier, bulk push parse) — the honest
ceiling. SDK vs raw shows the architecture win; SDK vs batched shows
implementation overhead. Both are reported, wins and losses.

Reproduce: `BEAT_ADDR=127.0.0.1:15555 BEAT_BENCH_SCALE=0.25 python3 bench/bench_opt.py`

## Headline (final run below)

- Sequential single-op: parity, 1.03–1.06x per-op raw, 0.97–1.03x
  batched (~19–20k ops/s, RTT-bound; p50 ~48–50us/op).
- Pipeline-100 GET: 380,997 ops/s, 20.69x raw, 0.88x batched.
  Pipeline-1000: 554,622, 27.47x raw, 0.83x batched.
- Batch-100 envelope: 304,287, 16.65x raw, 0.75x batched.
- Fresh pipeline-100 varying keys (build+send): 260,946, 13.24x raw,
  1.00x batched.
- get_many-100 (MGET): 471,360, 24.09x raw, 0.88x batched.
  set_many-100 (MSET): 493,633, 27.51x raw, 0.90x batched.
- write_pipeline-100 quiet+barrier: 497,719, 38.64x raw, 0.66x
  batched (p99 spike 38us in this run; p50 1.39 vs 1.03us/op).
- Concurrent gather-256, 1 conn: 156,337, 15.31x raw, 1.06x batched.
  Gather-1024: 130,068, 11.73x raw, 0.76x batched. Mixed-256:
  150,016, 11.88x raw, 0.77x batched. Async pool-8 gather-1024:
  128,770, 8.22x raw, 0.72x batched.
- Sync pool-8 threads: 11,426, 0.80x raw, 0.92x batched — a LOSS vs
  per-op raw: raw threads each own a connection with no lock; the
  pool pays acquire/release locking plus GIL contention on
  sequential RTT-bound ops.
- Pub/sub sync: 205,225 deliveries/s, 12.53x raw, 0.62x batched.
  Async: 219,798, 25.02x raw, 0.62x batched. The SDK builds a dict
  per message (channel/pattern/seq/epoch/message/gap) and queues
  it; batched raw parses bare values. That API cost is the gap.
- Client CPU: 82–96% of one core on the concurrent/pipeline shapes
  (server is a separate process, not counted); RSS flat ~24MiB
  across shapes (deltas 0.0–0.5MiB).

Audit optimizations measured in profile runs (same server, before →
after): pipeline-100 340k → 451k ops/s, batch-100 311k → 363k,
get_many-100 584k → 633k (plan-cache reuse for borrowed payloads,
inlined UTF-8 decode in bulk materialization). In bench_opt ratios
vs batched: pipeline-100 0.74x → 0.88x, pipeline-1000 0.70x →
0.83x, batch-100 0.62x → 0.75x, get_many 0.80x → 0.88x,
set_many 0.74x → 0.90x.

## Connection ramp / memory

`BEAT_RAMP_CONNS=256,1024,2048 python3 bench/bench_ramp.py` against
the real server: all held, 0 errors. Connect 0.16s / 0.68s / 1.37s;
GET rounds 17,178 / 13,615 / 17,606 ops/s; client CPU ~62–66%;
RSS 21.1 → 27.4 → 45.4 → 70.1MiB across scales (incremental
~13–26KiB per held async connection, allocator retention included).
Pinned buffers after the audit: 33KiB per sync v2 connection
(16KiB RX scratch + 16KiB pump + 1KiB TX, was 81KiB), 8KiB RX per
async v2 connection (was 16KiB), 16KiB RX per sync v1 connection
(was 64KiB). Buffers grow on burst and shrink back.
fd limit on this box is 4096/process, so 50k+ ramps belong in CI.

## v1 bench (bench/bench.py --quick, same server)

SDK vs competent raw (prebuilt lines, buffered reader): seq shapes
0.82–0.97x (GET-miss 1.53x), pipeline-20 mixed 254,121 ops/s 0.74x,
pipeline-200 1,100,380 ops/s 0.81x, pool32 threads 0.68x, async seq
0.77–0.80x, async 1-conn 256-concurrent GET 65,625 ops/s 14.12x.
v1 sequential/async-seq pay per-op timer/cache bookkeeping the raw
client does not; the concurrent multiplex shape is the v1 win.
v2 is the performance lane.

## Full final bench_opt output

```
target: real server 127.0.0.1:15555 scale=0.25 reps=5
load: (3.783203125, 3.7568359375, 2.72509765625)  python: 3.12.3

seq GET (1500 ops/side/rep, median of 5)
  sdk          19,247 ops/s    1.04x raw   1.03x batched  p50    49.75us/op  p99   159.34us/op  cpu  51.5%  err 0
  raw          18,449 ops/s  p50    54.06us/op  p99    84.39us/op  cpu  51.2%  err 0
  batched      18,659 ops/s  p50    51.28us/op  p99    86.51us/op  cpu  52.3%  err 0
  rss 23.8 -> 23.8 MiB (+0.0)

seq SET (1500 ops/side/rep, median of 5)
  sdk          19,950 ops/s    1.03x raw   1.00x batched  p50    47.74us/op  p99   122.94us/op  cpu  51.9%  err 0
  raw          19,444 ops/s  p50    50.06us/op  p99   158.69us/op  cpu  50.9%  err 0
  batched      19,978 ops/s  p50    47.92us/op  p99    87.64us/op  cpu  53.6%  err 0
  rss 23.8 -> 23.8 MiB (+0.0)

seq INCR (1500 ops/side/rep, median of 5)
  sdk          20,367 ops/s    1.06x raw   1.03x batched  p50    48.39us/op  p99    92.21us/op  cpu  52.3%  err 0
  raw          19,180 ops/s  p50    51.67us/op  p99   121.59us/op  cpu  49.6%  err 0
  batched      19,779 ops/s  p50    47.09us/op  p99   248.22us/op  cpu  47.6%  err 0
  rss 23.8 -> 23.8 MiB (+0.0)

seq mixed GET/SET/INCR/GET (1500 ops/side/rep, median of 5)
  sdk          20,114 ops/s    1.06x raw   0.97x batched  p50    48.95us/op  p99    66.51us/op  cpu  53.4%  err 0
  raw          18,989 ops/s  p50    50.87us/op  p99    79.05us/op  cpu  53.9%  err 0
  batched      20,636 ops/s  p50    47.67us/op  p99    62.19us/op  cpu  55.4%  err 0
  rss 23.8 -> 23.8 MiB (+0.0)

pipeline-10 GET (1500 ops/side/rep, median of 5)
  sdk         105,271 ops/s    5.36x raw   0.78x batched  p50     8.32us/op  p99    19.61us/op  cpu  65.4%  err 0
  raw          19,635 ops/s  p50    47.13us/op  p99   101.18us/op  cpu  55.8%  err 0
  batched     135,587 ops/s  p50     6.96us/op  p99    16.62us/op  cpu  62.3%  err 0
  rss 23.8 -> 23.9 MiB (+0.1)

pipeline-100 GET (1500 ops/side/rep, median of 5)
  sdk         380,997 ops/s   20.69x raw   0.88x batched  p50     2.43us/op  p99     6.10us/op  cpu  82.7%  err 0
  raw          18,413 ops/s  p50    49.59us/op  p99    94.90us/op  cpu  53.9%  err 0
  batched     434,564 ops/s  p50     2.11us/op  p99     5.35us/op  cpu  79.9%  err 0
  rss 23.9 -> 23.9 MiB (+0.0)

pipeline-1000 GET (4000 ops/side/rep, median of 5)
  sdk         554,622 ops/s   27.47x raw   0.83x batched  p50     1.75us/op  p99     2.75us/op  cpu  91.4%  err 0
  raw          20,193 ops/s  p50    48.60us/op  p99    55.79us/op  cpu  55.3%  err 0
  batched     665,593 ops/s  p50     1.48us/op  p99     2.43us/op  cpu  88.6%  err 0
  rss 24.0 -> 24.0 MiB (+0.0)

batch-100 envelope GET (1500 ops/side/rep, median of 5)
  sdk         304,287 ops/s   16.65x raw   0.75x batched  p50     3.14us/op  p99    13.44us/op  cpu  73.9%  err 0
  raw          18,279 ops/s  p50    52.85us/op  p99   284.48us/op  cpu  41.7%  err 0
  batched     404,890 ops/s  p50     2.25us/op  p99    16.35us/op  cpu  54.9%  err 0
  rss 24.0 -> 24.0 MiB (-0.0)

fresh pipeline-100 varying keys (build+send) (1500 ops/side/rep, median of 5)
  sdk         260,946 ops/s   13.24x raw   1.00x batched  p50     3.67us/op  p99    10.59us/op  cpu  86.9%  err 0
  raw          19,706 ops/s  p50    49.48us/op  p99   139.96us/op  cpu  54.6%  err 0
  batched     262,130 ops/s  p50     3.75us/op  p99     7.64us/op  cpu  88.0%  err 0
  rss 24.0 -> 24.0 MiB (+0.0)

get_many-100 (MGET) (1500 ops/side/rep, median of 5)
  sdk         471,360 ops/s   24.09x raw   0.88x batched  p50     2.02us/op  p99     3.38us/op  cpu  75.3%  err 0
  raw          19,568 ops/s  p50    48.71us/op  p99    83.37us/op  cpu  54.8%  err 0
  batched     535,506 ops/s  p50     1.77us/op  p99    33.85us/op  cpu  59.2%  err 0
  rss 24.0 -> 24.0 MiB (+0.0)

set_many-100 (MSET) (1500 ops/side/rep, median of 5)
  sdk         493,633 ops/s   27.51x raw   0.90x batched  p50     1.87us/op  p99     8.18us/op  cpu  64.6%  err 0
  raw          17,941 ops/s  p50    48.47us/op  p99   151.77us/op  cpu  50.4%  err 0
  batched     550,320 ops/s  p50     1.74us/op  p99    21.84us/op  cpu  53.9%  err 0
  rss 24.0 -> 24.0 MiB (+0.0)

write_pipeline-100 SET quiet+barrier (1500 ops/side/rep, median of 5)
  sdk         497,719 ops/s   38.64x raw   0.66x batched  p50     1.39us/op  p99    38.19us/op  cpu  33.2%  err 0
  raw          12,880 ops/s  p50    60.00us/op  p99   215.28us/op  cpu  35.7%  err 0
  batched     752,046 ops/s  p50     1.03us/op  p99     4.52us/op  cpu  38.3%  err 0
  rss 24.0 -> 24.0 MiB (-0.0)

concurrent gather-64 GET, 1 conn (1024 ops/side/rep, median of 5)
  sdk          51,223 ops/s    7.87x raw   1.43x batched  p50     9.27us/op  p99   217.19us/op  cpu  43.8%  err 0
  raw           6,506 ops/s  p50   157.03us/op  p99   586.77us/op  cpu  35.3%  err 0
  batched      35,923 ops/s  p50     9.03us/op  p99   274.07us/op  cpu  24.8%  err 0
  rss 24.4 -> 24.5 MiB (+0.1)

concurrent gather-256 GET, 1 conn (1024 ops/side/rep, median of 5)
  sdk         156,337 ops/s   15.31x raw   1.06x batched  p50     6.36us/op  p99    15.83us/op  cpu  91.1%  err 0
  raw          10,211 ops/s  p50    98.11us/op  p99   188.93us/op  cpu  61.1%  err 0
  batched     147,477 ops/s  p50     5.06us/op  p99    14.19us/op  cpu  77.7%  err 0
  rss 25.0 -> 25.1 MiB (+0.1)

concurrent gather-1024 GET, 1 conn (4096 ops/side/rep, median of 5)
  sdk         130,068 ops/s   11.73x raw   0.76x batched  p50     6.61us/op  p99    28.86us/op  cpu  80.4%  err 0
  raw          11,085 ops/s  p50    90.12us/op  p99   131.78us/op  cpu  69.1%  err 0
  batched     171,326 ops/s  p50     4.83us/op  p99    20.26us/op  cpu  78.1%  err 0
  rss 26.2 -> 21.0 MiB (-5.2)

concurrent gather-256 mixed GET/SET/INCR (1024 ops/side/rep, median of 5)
  sdk         150,016 ops/s   11.88x raw   0.77x batched  p50     6.69us/op  p99     7.39us/op  cpu  95.7%  err 0
  raw          12,625 ops/s  p50    79.02us/op  p99    93.46us/op  cpu  75.4%  err 0
  batched     193,674 ops/s  p50     5.15us/op  p99     7.64us/op  cpu  94.9%  err 0
  rss 21.0 -> 21.0 MiB (+0.0)

async pool-8 gather-1024 GET (4096 ops/side/rep, median of 5)
  sdk         128,770 ops/s    8.22x raw   0.72x batched  p50     7.00us/op  p99    13.58us/op  cpu  88.3%  err 0
  raw          15,661 ops/s  p50    59.21us/op  p99    98.39us/op  cpu  79.2%  err 0
  batched     177,803 ops/s  p50     5.13us/op  p99    15.36us/op  cpu  92.4%  err 0
  rss 22.8 -> 23.4 MiB (+0.5)

sync pool-8 threads GET (8x128) (4096 ops/side/rep, median of 5)
  sdk          11,426 ops/s    0.80x raw   0.92x batched  p50    81.83us/op  p99   128.65us/op  cpu  88.2%  err 0
  raw          14,290 ops/s  p50    65.44us/op  p99    90.23us/op  cpu  90.5%  err 0
  batched      12,468 ops/s  p50    79.54us/op  p99   121.02us/op  cpu  85.5%  err 0
  rss 23.7 -> 23.7 MiB (-0.0)

pubsub sync publish-100 -> 1 sub (deliveries) (800 ops/side/rep, median of 5)
  sdk         205,225 ops/s   12.53x raw   0.62x batched  p50     4.71us/op  p99     7.15us/op  cpu  82.0%  err 0
  raw          16,377 ops/s  p50    58.95us/op  p99    76.60us/op  cpu  46.1%  err 0
  batched     331,009 ops/s  p50     3.02us/op  p99     6.33us/op  cpu  68.5%  err 0
  rss 23.8 -> 23.8 MiB (+0.0)

pubsub async publish-100 -> 1 sub (deliveries) (800 ops/side/rep, median of 5)
  sdk         219,798 ops/s   25.02x raw   0.62x batched  p50     4.64us/op  p99    42.21us/op  cpu  58.8%  err 0
  raw           8,786 ops/s  p50    96.84us/op  p99   665.81us/op  cpu  55.6%  err 0
  batched     353,766 ops/s  p50     2.96us/op  p99    38.03us/op  cpu  61.6%  err 0
  rss 24.4 -> 24.4 MiB (+0.0)

done.
```
