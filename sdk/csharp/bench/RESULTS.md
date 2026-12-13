# C# SDK vs raw C# — measured results (2026-12-13)

Server: `beat-zig` built from lab main `94ea651`, multi-worker
default, `--no-wal`, same box as the client. Shared dev VM under
heavy parallel load (loadavg 5–24 during the session, other SDK
lanes building/benching) — compare raw vs SDK **within** a run;
absolute ops/s are load-depressed and move between runs.

Raw client is competent hand-written code: `Socket`, `NoDelay`,
prebuilt lines, reused receive buffer, in-place scan, reply-prefix
check only. The SDK additionally validates tokens, parses typed
results and returns strings — it does strictly more work per op.

## Paired sequential (15 rounds × 2,000 ops/side, alternating, median)

Run 1 (loadavg ~8):

| Workload | Raw ops/s | SDK ops/s | SDK vs raw | SDK alloc |
|---|---:|---:|---:|---:|
| PING | 8,246 | 8,380 | +1.6% | 0 B/op |
| GET hit | 8,213 | 8,265 | +0.6% | 32 B/op (the string) |
| GET miss | 8,552 | 8,264 | −3.4% | 0 |
| SET | 7,228 | 7,356 | +1.8% | 0 |
| INCR | 8,880 | 8,408 | −5.3% | 0 |
| HASSET | 7,205 | 7,622 | +5.8% | 0 |
| mixed | 7,787 | 8,429 | +8.2% | 8 B/op |
| pipeline10 | 106,036 | 89,113 | −16.0% | 16 B/op |
| pipeline100 | 1,177,024 | 1,145,016 | −2.7% | 16 B/op |

Run 2 (loadavg ~7→5): SDK faster on 5/9 again — GET hit +7.6%,
GET miss +0.9%, SET +0.7%, HASSET +0.8%, mixed +0.9%; PING −7.6%,
INCR −0.3%, pipeline10 −0.3%, pipeline100 −6.4%.

Verdict, honest split: **single ops are parity-to-slightly-ahead**
(5/9 both runs, most deltas inside load noise, 0 B/op except the
returned GET string). **Pipelines raw still wins** (−0.3…−16% at
depth 10, −3…−6% at depth 100): raw only checks reply prefixes,
the SDK parses every reply into typed `BeatResult`s and allocates
the GET strings (16 B/op = one 32 B string per two commands).

## Concurrent ramp (mixed SET/GET/INCR/HASSET, ~60k ops/level)

| Conns | Side | Held | Errors | Ops/s | p50 | p99 | Alloc |
|---:|---|---:|---:|---:|---:|---:|---:|
| 100 | raw | 100 | 0 | 7,730 | 0.08ms | 11.7ms | 33 B/op |
| 100 | sdk | 100 | 0 | 10,956 | 0.08ms | 13.3ms | 25 B/op |
| 100 | sdk-async | 100 | 0 | 11,109 | 3.6ms | 34.0ms | 880 B/op |
| 500 | raw | 500 | 0 | 5,180 | 0.14ms | 18.7ms | 100 B/op |
| 500 | sdk | 500 | 0 | 7,304 | 0.14ms | 15.0ms | 27 B/op |
| 500 | sdk-async | 500 | 0 | 18,525 | 21.1ms | 80.6ms | 976 B/op |
| 1000 | raw | 1000 | 0 | 5,993 | 0.16ms | 22.9ms | 183 B/op |
| 1000 | sdk | 1000 | 0 | 10,062 | 0.14ms | 15.5ms | 29 B/op |
| 1000 | sdk-async | 1000 | 0 | 16,828 | 41.6ms | 148.5ms | 1049 B/op |
| 2000 | raw | 2000 | 0 | 11,875 | 0.21ms | 13.0ms | 349 B/op |
| 2000 | sdk | 2000 | 0 | 6,061 | 0.20ms | 25.8ms | 34 B/op |
| 2000 | sdk-async | 2000 | 0 | 10,617 | 101.1ms | 406.0ms | 1193 B/op |
| 3000 | raw | 3000 | 0 | 7,058 | 0.30ms | 23.4ms | 517 B/op |
| 3000 | sdk | 3000 | 0 | 15,014 | 0.24ms | 13.8ms | 39 B/op |
| 3000 | sdk-async | 3000 | 0 | 14,710 | 106.0ms | 474.1ms | 1328 B/op |

All sides held every level, zero errors. Default (blocking) SDK
beat raw at 100/500/1000/3000 and lost at 2000 (load spiked to
23.7 by the end). `AsyncIo` posts the highest ops/s at 500–2000
but with queueing p50s (21–106 ms) and ~1 KB/op — throughput by
batching, not latency. Blocking SDK keeps raw-class p50 with
~30 B/op. Latency here is CPU-starvation queueing on the shared
box, not client overhead; re-measure on a quiet host before
quoting absolutes.

## The two traps that cost 2× before they were found

1. **Async connect poisons blocking IO.** `TcpClient.ConnectAsync`
   (and a non-blocking `Poll` connect) switches the socket to
   .NET's async mode irreversibly: sync `Receive` afterwards is
   emulated with an async wait, ~140 B/op and half the ops/s,
   even after `Blocking = true`. The dialer therefore connects
   synchronously (throwaway thread when a timeout/cancellation
   token applies, socket close interrupts it).
2. **Dual-mode sockets blackhole IPv4 loopback here.** A default
   `TcpClient` connecting to `::ffff:127.0.0.1` got EINPROGRESS,
   queued the send, and never received — the IPv4 listener never
   saw it. The dialer pins the socket family to the resolved
   address (and tries each resolved address in turn).

Nested `async ValueTask` layers also boxed a state machine each
(~150 B/op total); the hot path is now one inline blocking
operation returning an already-completed `ValueTask`.
