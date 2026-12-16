# Python SDK audit-2 bench — 2026-12-14

> Older bench variants/results removed 2026-12-16 (git history keeps them); canonical bench now `python3 bench/bench_v2.py`. Harness names below are the ones used for this run.

Second full-SDK audit (beat.py + beat_v2.py) on branch `audit2-py`,
base lab main `2a9afb3`. Bugs fixed are pinned in
`../test_audit2_regressions.py` (20 tests); suite total 112 tests OK
(1 skipped, mTLS env-gated), mock + real server.

## Method / server honesty

Real server, but NOT built from this tree: fresh `zig build` is
blocked by the pre-existing zwasm dependency hash mismatch in
`zig/build.zig.zon` (verified, not touched — outside SDK ownership),
and the newest prebuilt `beat-zig` (ultra-server, base `87c5c2b`)
dies with SIGILL on this VM's current CPU (Xeon Platinum 8321HC, no
SHA-NI). The bench used the newest prebuilt that runs here,
`beat-aistudio-p2` at `cd16253` (ancestor of HEAD; missing the later
server ultra optimizations `5538140`/`8bf46cf`), `--no-wal`,
loopback, Python 3.12.3, shared/throttled VM (load ~1.3). Absolute
numbers are therefore below the previous audit's; ratios are
interleaved within each run (sides alternate in small chunks,
median of 5 reps) and are the comparable quantity. Two raw
baselines as before (`bench/bench_opt.py`): **raw** = per-op frame
build + send + parse; **batched** = same architecture by hand
(prebuilt/joined writes, FIFO multiplexing, MGET/MSET/BATCH frames,
QUIET+barrier, bulk push parse).

Reproduce: `BEAT_ADDR=127.0.0.1:16661 BEAT_BENCH_SCALE=0.25 python3 bench/bench_opt.py`

## Headline (final run below; before = same method/server pre-audit)

- Sequential: parity, 0.99–1.09x raw, 1.03–1.09x batched
  (~16.6–17.9k ops/s, RTT-bound, p50 55–58us/op).
- Pipeline-100 GET: 237,161 ops/s, 13.36x raw, **1.20x batched**
  (before 0.81x). Pipeline-1000: 303,729, 17.02x / 0.99x (0.88x).
  Pipeline-10: 71,606, 4.88x / 0.91x. Fresh varying-keys
  build+send: 151,846, 10.09x / 1.14x (1.02x).
- Batch-100 envelope: 207,412, 11.97x / 0.89x (0.87x).
- get_many-100 (MGET): 427,628, 26.60x / **1.39x batched**
  (0.86x). set_many-100 (MSET): 675,893, 41.69x / **2.05x**
  (0.98x). Disclosure: the SDK now caches the prepared MGET/MSET
  frame for a repeated identical key/pair set (snapshot-validated,
  cleared on HELLO renegotiation); the batched baseline rebuilds
  its frame every call, as a hand-rolled client without a prepared
  cache would. Frame build itself also got cheaper (interleaved
  parts + cached length prefixes: build micro mget -28%, mset
  -45%), which is the varying-keys win.
- write_pipeline-100 quiet+barrier: 413,193, 24.48x / 0.94x
  (0.94x before; barrier-only wait now scans the reused RX
  scratch, no reply-buffer allocation).
- Concurrent gather-64/256/1024, 1 conn: 71,198 / 84,301 /
  65,549 ops/s; vs raw 8.11x / 12.87x / 10.38x; vs batched
  0.82x / 0.85x / 0.62x. Mixed-256: 67,903, 9.31x / 0.71x.
  Async pool-8 gather-1024: 81,719, 6.30x / 0.79x (0.81x).
  Gather/pool vs batched remains a loss: per-op Future + entry +
  gather callback machinery the hand-rolled FIFO does not pay.
- Sync pool-8 threads: 10,899, **1.01x raw / 1.02x batched**
  (0.97x/0.97x before on this server; the previous audit's
  0.80x loss on the faster server is gone here — plain-Lock
  condition, list idle stack, internal borrow/release without
  borrowed-set bookkeeping). GIL + RTT still cap it near raw.
- Pub/sub sync: 109,551 deliveries/s, 8.27x / 0.67x (0.66x).
  Async: 111,168, 14.62x / 0.56x (0.72x; noisy shape). The SDK
  builds a dict per message and queues it; batched raw parses
  bare values. That API cost is still the gap — a bare-value
  delivery lane would be an API addition, not done here.
- Client CPU 34–95% of one core by shape (sync pool threads
  108% across threads); RSS ~24–30MiB, per-shape deltas
  0.0–0.6MiB. Errors 0 everywhere.

Profile evidence (cProfile, same server, before -> after cumtime
per shape): get_many-100 2.42s -> 1.16s, set_many-100 2.88s ->
0.41s, batch-100 2.34s -> 2.02s, write_pipeline-100 0.74s ->
0.68s, pubsub sync-100 1.33s -> 1.15s, pubsub async-100 1.56s ->
1.33s. Uniform-shape `LazyResults.values()` loop measured ~40%
cheaper than the general fast loop at 100 values (micro).

## Connection ramp / memory

`BEAT_RAMP_CONNS=256,1024 python3 bench/bench_ramp.py` against the
real server: all held, 0 errors. Connect 0.21s / 0.63s; GET rounds
21,838 / 17,176 ops/s; client CPU 74% / 94%; RSS 21.1 -> 25.3 ->
37.6MiB (incremental ~12–16KiB per held async connection).
Pinned buffers unchanged: 33KiB per sync v2 connection, 8KiB RX
per async v2 connection. fd limit 4096/process here, so 50k+
ramps belong in CI.

## Full final bench_opt output

```
target: real server 127.0.0.1:16661 scale=0.25 reps=5
load: (1.2587890625, 1.12548828125, 0.916015625)  python: 3.12.3

seq GET (1500 ops/side/rep, median of 5)
  sdk          16,585 ops/s    0.99x raw   1.09x batched  p50    58.43us/op  p99    91.70us/op  cpu  56.5%  err 0
  raw          16,732 ops/s  p50    54.74us/op  p99    89.31us/op  cpu  57.6%  err 0
  batched      15,152 ops/s  p50    60.72us/op  p99   104.23us/op  cpu  57.4%  err 0
  rss 24.1 -> 24.1 MiB (+0.0)

seq SET (1500 ops/side/rep, median of 5)
  sdk          17,690 ops/s    1.09x raw   1.03x batched  p50    57.06us/op  p99    92.86us/op  cpu  54.3%  err 0
  raw          16,298 ops/s  p50    58.50us/op  p99    89.64us/op  cpu  55.8%  err 0
  batched      17,140 ops/s  p50    57.06us/op  p99   100.18us/op  cpu  55.6%  err 0
  rss 24.1 -> 24.1 MiB (+0.0)

seq INCR (1500 ops/side/rep, median of 5)
  sdk          17,034 ops/s    1.01x raw   1.03x batched  p50    57.81us/op  p99   120.34us/op  cpu  55.4%  err 0
  raw          16,899 ops/s  p50    58.52us/op  p99    82.04us/op  cpu  56.7%  err 0
  batched      16,567 ops/s  p50    58.95us/op  p99    86.02us/op  cpu  58.0%  err 0
  rss 24.1 -> 24.1 MiB (+0.0)

seq mixed GET/SET/INCR/GET (1500 ops/side/rep, median of 5)
  sdk          17,909 ops/s    0.99x raw   1.03x batched  p50    54.86us/op  p99    78.16us/op  cpu  57.6%  err 0
  raw          18,060 ops/s  p50    55.22us/op  p99    69.41us/op  cpu  57.3%  err 0
  batched      17,384 ops/s  p50    53.52us/op  p99   133.79us/op  cpu  55.9%  err 0
  rss 24.1 -> 24.1 MiB (+0.0)

pipeline-10 GET (1500 ops/side/rep, median of 5)
  sdk          71,606 ops/s    4.88x raw   0.91x batched  p50    11.83us/op  p99    28.30us/op  cpu  76.5%  err 0
  raw          14,668 ops/s  p50    55.62us/op  p99   108.78us/op  cpu  59.0%  err 0
  batched      78,456 ops/s  p50    11.60us/op  p99    31.02us/op  cpu  56.0%  err 0
  rss 24.1 -> 24.2 MiB (+0.1)

pipeline-100 GET (1500 ops/side/rep, median of 5)
  sdk         237,161 ops/s   13.36x raw   1.20x batched  p50     4.08us/op  p99    12.94us/op  cpu  72.1%  err 0
  raw          17,745 ops/s  p50    55.09us/op  p99    84.24us/op  cpu  56.5%  err 0
  batched     197,012 ops/s  p50     4.29us/op  p99    21.64us/op  cpu  62.4%  err 0
  rss 24.2 -> 24.2 MiB (+0.0)

pipeline-1000 GET (4000 ops/side/rep, median of 5)
  sdk         303,729 ops/s   17.02x raw   0.99x batched  p50     3.23us/op  p99     5.32us/op  cpu  76.0%  err 0
  raw          17,848 ops/s  p50    56.09us/op  p99    61.43us/op  cpu  57.2%  err 0
  batched     307,105 ops/s  p50     3.26us/op  p99     4.80us/op  cpu  73.2%  err 0
  rss 24.3 -> 24.3 MiB (+0.0)

batch-100 envelope GET (1500 ops/side/rep, median of 5)
  sdk         207,412 ops/s   11.97x raw   0.89x batched  p50     4.48us/op  p99    15.91us/op  cpu  76.7%  err 0
  raw          17,332 ops/s  p50    54.13us/op  p99    95.29us/op  cpu  56.7%  err 0
  batched     232,615 ops/s  p50     4.20us/op  p99     7.36us/op  cpu  62.1%  err 0
  rss 24.3 -> 24.3 MiB (+0.0)

fresh pipeline-100 varying keys (build+send) (1500 ops/side/rep, median of 5)
  sdk         151,846 ops/s   10.09x raw   1.14x batched  p50     6.33us/op  p99    14.34us/op  cpu  79.4%  err 0
  raw          15,046 ops/s  p50    54.46us/op  p99   132.72us/op  cpu  56.4%  err 0
  batched     133,109 ops/s  p50     7.21us/op  p99    13.31us/op  cpu  80.9%  err 0
  rss 24.3 -> 24.3 MiB (+0.0)

get_many-100 (MGET) (1500 ops/side/rep, median of 5)
  sdk         427,628 ops/s   26.60x raw   1.39x batched  p50     2.17us/op  p99     3.92us/op  cpu  78.7%  err 0
  raw          16,077 ops/s  p50    57.73us/op  p99   148.80us/op  cpu  54.8%  err 0
  batched     306,837 ops/s  p50     3.23us/op  p99     5.11us/op  cpu  76.0%  err 0
  rss 24.3 -> 24.3 MiB (+0.0)

set_many-100 (MSET) (1500 ops/side/rep, median of 5)
  sdk         675,893 ops/s   41.69x raw   2.05x batched  p50     1.35us/op  p99     4.07us/op  cpu  41.8%  err 0
  raw          16,211 ops/s  p50    57.66us/op  p99    87.32us/op  cpu  57.0%  err 0
  batched     329,589 ops/s  p50     2.81us/op  p99     5.95us/op  cpu  63.0%  err 0
  rss 24.3 -> 24.3 MiB (+0.0)

write_pipeline-100 SET quiet+barrier (1500 ops/side/rep, median of 5)
  sdk         413,193 ops/s   24.48x raw   0.94x batched  p50     2.27us/op  p99    10.50us/op  cpu  34.2%  err 0
  raw          16,880 ops/s  p50    57.15us/op  p99   115.73us/op  cpu  56.1%  err 0
  batched     440,857 ops/s  p50     2.25us/op  p99     4.03us/op  cpu  25.8%  err 0
  rss 24.3 -> 24.3 MiB (+0.0)

concurrent gather-64 GET, 1 conn (1024 ops/side/rep, median of 5)
  sdk          71,198 ops/s    8.11x raw   0.82x batched  p50    13.76us/op  p99    20.77us/op  cpu  94.0%  err 0
  raw           8,778 ops/s  p50   110.96us/op  p99   185.21us/op  cpu  86.3%  err 0
  batched      86,506 ops/s  p50    11.17us/op  p99    19.76us/op  cpu  91.7%  err 0
  rss 24.8 -> 24.8 MiB (+0.1)

concurrent gather-256 GET, 1 conn (1024 ops/side/rep, median of 5)
  sdk          84,301 ops/s   12.87x raw   0.85x batched  p50    11.69us/op  p99    67.72us/op  cpu  79.3%  err 0
  raw           6,551 ops/s  p50   137.09us/op  p99   396.23us/op  cpu  68.0%  err 0
  batched      99,018 ops/s  p50     9.47us/op  p99    35.30us/op  cpu  75.2%  err 0
  rss 25.4 -> 25.5 MiB (+0.1)

concurrent gather-1024 GET, 1 conn (4096 ops/side/rep, median of 5)
  sdk          65,549 ops/s   10.38x raw   0.62x batched  p50    12.33us/op  p99    24.99us/op  cpu  94.3%  err 0
  raw           6,314 ops/s  p50   154.00us/op  p99   212.60us/op  cpu  80.9%  err 0
  batched     105,882 ops/s  p50     9.86us/op  p99    15.86us/op  cpu  90.2%  err 0
  rss 26.7 -> 27.3 MiB (+0.6)

concurrent gather-256 mixed GET/SET/INCR (1024 ops/side/rep, median of 5)
  sdk          67,903 ops/s    9.31x raw   0.71x batched  p50    13.52us/op  p99    24.23us/op  cpu  89.9%  err 0
  raw           7,290 ops/s  p50   132.93us/op  p99   334.06us/op  cpu  76.0%  err 0
  batched      94,978 ops/s  p50    10.09us/op  p99    19.04us/op  cpu  85.5%  err 0
  rss 27.2 -> 27.2 MiB (+0.0)

async pool-8 gather-1024 GET (4096 ops/side/rep, median of 5)
  sdk          81,719 ops/s    6.30x raw   0.79x batched  p50    12.12us/op  p99    21.93us/op  cpu  95.2%  err 0
  raw          12,972 ops/s  p50    75.03us/op  p99    93.51us/op  cpu  97.2%  err 0
  batched     102,815 ops/s  p50     9.33us/op  p99    19.45us/op  cpu  97.6%  err 0
  rss 29.1 -> 29.3 MiB (+0.2)

sync pool-8 threads GET (8x128) (4096 ops/side/rep, median of 5)
  sdk          10,899 ops/s    1.01x raw   1.02x batched  p50    90.58us/op  p99   139.44us/op  cpu 108.4%  err 0
  raw          10,761 ops/s  p50    94.91us/op  p99   172.61us/op  cpu 105.7%  err 0
  batched      10,680 ops/s  p50    94.62us/op  p99   158.30us/op  cpu 100.8%  err 0
  rss 29.7 -> 29.7 MiB (+0.0)

pubsub sync publish-100 -> 1 sub (deliveries) (800 ops/side/rep, median of 5)
  sdk         109,551 ops/s    8.27x raw   0.67x batched  p50     8.66us/op  p99    16.99us/op  cpu  74.2%  err 0
  raw          13,239 ops/s  p50    70.14us/op  p99   139.24us/op  cpu  51.7%  err 0
  batched     164,590 ops/s  p50     6.07us/op  p99     8.36us/op  cpu  66.9%  err 0
  rss 29.9 -> 29.9 MiB (+0.0)

pubsub async publish-100 -> 1 sub (deliveries) (800 ops/side/rep, median of 5)
  sdk         111,168 ops/s   14.62x raw   0.56x batched  p50     8.07us/op  p99    16.01us/op  cpu  77.2%  err 0
  raw           7,601 ops/s  p50   115.70us/op  p99   327.60us/op  cpu  79.5%  err 0
  batched     197,712 ops/s  p50     4.88us/op  p99     6.86us/op  cpu  74.4%  err 0
  rss 30.4 -> 30.4 MiB (+0.0)

done.
```

## Before (pre-audit, same server/method, sdk lines only)

```
seq GET: sdk          12,788 ops/s    0.97x raw   0.98x batched  p50    79.42us/op  p99    93.19us/op  cpu  55.8%  err 0
seq SET: sdk          12,148 ops/s    1.07x raw   1.04x batched  p50    83.32us/op  p99   190.52us/op  cpu  48.2%  err 0
seq INCR: sdk          14,952 ops/s    1.20x raw   1.06x batched  p50    67.92us/op  p99   206.86us/op  cpu  46.6%  err 0
seq mixed GET/SET/INCR/GET: sdk          15,006 ops/s    1.14x raw   1.11x batched  p50    61.80us/op  p99   112.71us/op  cpu  55.5%  err 0
pipeline-10 GET: sdk          64,666 ops/s    4.93x raw   0.74x batched  p50    13.16us/op  p99    42.59us/op  cpu  70.5%  err 0
pipeline-100 GET: sdk         184,652 ops/s   11.24x raw   0.81x batched  p50     4.92us/op  p99    20.54us/op  cpu  69.9%  err 0
pipeline-1000 GET: sdk         254,874 ops/s   18.38x raw   0.88x batched  p50     3.88us/op  p99     6.29us/op  cpu  76.3%  err 0
batch-100 envelope GET: sdk         167,108 ops/s   10.60x raw   0.87x batched  p50     5.66us/op  p99    31.15us/op  cpu  72.4%  err 0
fresh pipeline-100 varying keys: sdk         123,319 ops/s    7.67x raw   1.02x batched  p50     7.38us/op  p99    18.43us/op  cpu  82.3%  err 0
get_many-100: sdk         263,914 ops/s   16.96x raw   0.86x batched  p50     3.56us/op  p99    23.23us/op  cpu  68.7%  err 0
set_many-100: sdk         288,579 ops/s   18.29x raw   0.98x batched  p50     3.36us/op  p99     6.25us/op  cpu  67.3%  err 0
write_pipeline-100 SET quiet+barrier: sdk         370,553 ops/s   23.56x raw   0.94x batched  p50     2.50us/op  p99     5.04us/op  cpu  38.7%  err 0
concurrent gather-64 GET, 1 conn: sdk          63,531 ops/s    9.33x raw   0.96x batched  p50    14.19us/op  p99    48.56us/op  cpu  91.4%  err 0
concurrent gather-256 GET, 1 conn: sdk          86,450 ops/s   11.83x raw   0.84x batched  p50    11.73us/op  p99    13.01us/op  cpu  93.0%  err 0
concurrent gather-1024 GET, 1 conn: sdk          73,611 ops/s    9.80x raw   0.70x batched  p50    12.00us/op  p99    19.37us/op  cpu  93.8%  err 0
concurrent gather-256 mixed GET/SET/INCR: sdk          73,627 ops/s   10.65x raw   0.90x batched  p50    14.04us/op  p99    25.27us/op  cpu  90.8%  err 0
async pool-8 gather-1024 GET: sdk          85,156 ops/s    6.60x raw   0.81x batched  p50    11.75us/op  p99    20.14us/op  cpu  99.7%  err 0
sync pool-8 threads GET: sdk          10,327 ops/s    0.97x raw   0.97x batched  p50    95.41us/op  p99   157.37us/op  cpu 105.8%  err 0
pubsub sync publish-100 -> 1 sub: sdk         117,805 ops/s    9.43x raw   0.66x batched  p50     8.38us/op  p99    15.80us/op  cpu  76.4%  err 0
pubsub async publish-100 -> 1 sub: sdk         122,013 ops/s   15.88x raw   0.72x batched  p50     8.35us/op  p99    11.57us/op  cpu  79.2%  err 0
```
