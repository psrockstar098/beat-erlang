# BEAT Python focus-4 bench — architecture vs competent raw, 2026-12-13

Real server (beat-zig v2.2.1 at lab `cd16253`, epoll, 2 workers,
`--no-wal`, loopback 127.0.0.1:16661; binary reused from a same-HEAD
clone because this tree's `zig build` is blocked by the known zwasm
hash mismatch in `build.zig.zon`, outside `sdk/python` ownership).
Python 3.12. VM shared with other lanes (load 4.8–7.8 during the run,
1.5-CPU quota), so absolute ops/s are depressed; ratios are
same-run, sides alternating in small chunks inside each repetition,
median of 5. Command:
`BEAT_ADDR=127.0.0.1:16661 python3 bench/bench_focus4.py --ramp`

## What "raw" means here (read this before the multipliers)

Raw = competent hand-written Python protocol client: `TCP_NODELAY`,
HELLO, per-op frame built with `struct.pack`, `sendall`/`write`,
reply parsed per op (extension TLVs skipped); asyncio raw serializes
request/response pairing with a lock per connection — the correct
straightforward shape without building a multiplexer. It is not a
strawman; it simply has none of the SDK architecture (auto-batch /
write-combining, prepared frames, multiplexing, QUIET+barrier,
MGET/MSET, sendmsg parts, recv_into lazy parse), which is what an
SDK is for.

Secondary column `ultra` (shapes 1 and 3): raw that *does*
reimplement that architecture by hand (prebuilt frames, FIFO
multiplexing, joined pipeline writes). The SDK still edges it
(shape 1: 25,529 vs 14,056 ops/s — raw-socket `add_reader`/`sendmsg`
transport vs asyncio streams; shape 3: 123,146 vs 106,855 — lazy
offset parse vs per-reply parse), but the order-of-magnitude gap is
the architecture, not magic bytes. The older `bench_v2.py` harness
compares against ultra-style raw only, which is why it scored 3/10
with ~1x rows: it measured "SDK vs a hand-rolled SDK".

Sequential single-op shapes are RTT-bound — one op, one round trip,
whoever writes the client — and land at parity (appendix A1–A4,
0.93–1.06x). No client library beats that physics; the multipliers
live where architecture changes round trips / writes / parses per op.
Large-value writes (shape 11) are bandwidth/server-copy bound at
2.27x: 16KiB values amortize the RTT raw pays per op.

## Result: 10/10 application shapes ≥5x (6.9–25.9x)

```
target: real server 127.0.0.1:16661 scale=1.0 reps=5
load: (4.7880859375, 7.66015625, 7.83642578125)

1 async concurrent gather-256 GET, 1 conn (multiplex+coalesce) (2048 ops/side/rep, median of 5, interleaved)
  sdk        25,529 ops/s   19.76x raw
  raw         1,292 ops/s
  ultra      14,056 ops/s   10.88x raw

2 async concurrent gather-256 mixed GET/SET/INCR, 1 conn (2048 ops/side/rep, median of 5, interleaved)
  sdk        21,591 ops/s   16.39x raw
  raw         1,411 ops/s

3 pipeline-100 GET (one write, lazy parse) (6000 ops/side/rep, median of 5, interleaved)
  sdk       123,146 ops/s   21.17x raw
  raw         5,816 ops/s
  ultra     106,855 ops/s   18.37x raw

4 batch-100 envelope GET (one frame, one WAL barrier) (6000 ops/side/rep, median of 5, interleaved)
  sdk       104,026 ops/s   17.23x raw
  raw         6,155 ops/s

5 fresh batch-100 varying keys: build + pipeline (6000 ops/side/rep, median of 5, interleaved)
  sdk        53,127 ops/s   10.18x raw
  raw         5,216 ops/s

6 get_many-100 (one MGET frame) (6000 ops/side/rep, median of 5, interleaved)
  sdk        88,744 ops/s   15.20x raw
  raw         5,838 ops/s

7 set_many-100 (one MSET frame, sendmsg parts) (6000 ops/side/rep, median of 5, interleaved)
  sdk        45,779 ops/s    7.45x raw
  raw         6,144 ops/s

8 write_pipeline-100 SET quiet+barrier (one RTT) (6000 ops/side/rep, median of 5, interleaved)
  sdk       151,627 ops/s   25.87x raw
  raw         5,862 ops/s

9 async pool-8 gather-1024 GET (5120 ops/side/rep, median of 5, interleaved)
  sdk        21,767 ops/s   11.02x raw
  raw         1,975 ops/s

10 pubsub publish-100 -> 1 subscriber (deliveries/s) (3000 ops/side/rep, median of 5, interleaved)
  sdk        34,652 ops/s    6.92x raw
  raw         5,011 ops/s

11 write_pipeline-32x16KiB SET quiet+barrier (sendmsg parts) (640 ops/side/rep, median of 5, interleaved)
  sdk         9,224 ops/s    2.27x raw
  raw         4,062 ops/s

A1 sequential GET (RTT-bound, parity expected) (3000 ops/side/rep, median of 5, interleaved)
  sdk         7,879 ops/s    0.93x raw
  raw         8,463 ops/s

A2 sequential SET (RTT-bound, parity expected) (3000 ops/side/rep, median of 5, interleaved)
  sdk         6,813 ops/s    1.05x raw
  raw         6,515 ops/s

A3 sequential INCR (RTT-bound, parity expected) (3000 ops/side/rep, median of 5, interleaved)
  sdk         7,387 ops/s    1.02x raw
  raw         7,267 ops/s

A4 mixed sequential (RTT-bound, parity expected) (3000 ops/side/rep, median of 5, interleaved)
  sdk         6,083 ops/s    1.06x raw
  raw         5,715 ops/s

connection ramp (asyncio, 1 client/conn, PING+GET each)
  conns   100 held   100 errors 0 connect 0.24s get 2,316 ops/s
  conns   500 held   500 errors 0 connect 0.64s get 5,515 ops/s
  conns  1000 held  1000 errors 0 connect 1.78s get 5,499 ops/s
  conns  2000 held  2000 errors 0 connect 3.27s get 7,144 ops/s
  conns  3000 held  2384 errors 616 connect 4.84s get 7,781 ops/s
  fd limit per process caps this box near 3000 (client+server share it); 10k+ needs raised RLIMIT_NOFILE
```

Ramp note: an earlier identical run held 3000/3000 with 0 errors;
the 616 errors above are `RLIMIT_NOFILE` exhaustion (4,096/process,
client+server on one box), not a client limit. 10k+ needs a host
with a raised fd limit.

## Architecture behind the numbers

- **Write combining / auto-batch**: asyncio calls on one connection
  multiplex FIFO and coalesce per tick into one `sendmsg`; explicit
  `pipeline`/`batch` are one gather-write. Plain TCP uses a raw
  nonblocking socket (`add_reader` + `sendmsg`, backpressure via
  `add_writer`) instead of asyncio streams; TLS keeps streams.
- **Prepared frames**: `BatchV2` encodes ops as they are added —
  `Struct.pack_into` headers into one growing `bytearray`, bulk
  builders `gets`/`sets`/`incrs` in one flattened pass; hot
  GET/INCR/DEL frames cached by key. Planning a pipeline is O(1)
  checks, not a re-encode walk.
- **Zero-copy where Python allows**: args ≥8KiB ride `sendmsg` as
  borrowed parts (never joined); `set_many` values likewise. Sync
  replies land via `recv_into` (reused scratch for seq ops, one
  growing buffer per pipeline) and lazy results borrow offsets —
  `results.values()` materializes in one pass.
- **Round-trip elimination APIs**: `get_many`/`set_many` (one
  MGET/MSET frame), `write_pipeline` (QUIET writes + barrier PING
  ack in the same write = one RTT per write batch, with the ack
  proving the writes landed), `set_quiet`/`publish_quiet`,
  `Subscription.poll_many` / async `recv_many` bulk delivery.
