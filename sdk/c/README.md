# beat-erlang C SDK

Client for the beat-erlang protocol ([design + patterns](../../docs/sdk.md)).
POSIX sockets. One connection per client, not thread-safe — use a
`beat_pool` for concurrent callers. No hidden retries: a failed write
may or may not have applied; reconnect is explicit and retries
dialing only.

```c
#include "beat_client.h"
beat_client *c = NULL;
beat_connect("127.0.0.1", 5555, 5000, &c);
beat_set(c, "greeting", "hello");
char buf[4097]; int found;
beat_get(c, "greeting", buf, sizeof(buf), &found);
beat_close(c);
```

Build: add `beat_client.c` to your project, include `beat_client.h`,
link `-lpthread` (pool). Plain TCP has no other dependencies; mTLS
needs OpenSSL: `-DBEAT_WITH_TLS ... -lssl -lcrypto`.

Patterns:

- **Pool**: `beat_pool_create(host, port, timeout_ms, size, &pool)`,
  `beat_pool_acquire(pool, wait_ms, &c)` (`wait_ms` 0 →
  `BEAT_ERR_POOL_EXHAUSTED`, -1 waits forever), `beat_pool_release`.
  Broken clients are discarded and replaced lazily.
- **Reconnect**: `beat_connect_retry(host, port, timeout,
  &backoff, &c)` and `beat_reconnect(c, &backoff)` with
  `beat_backoff_default()` — bounded exponential backoff on dial
  failures only, never on writes.
- **Deadlines**: `timeout_ms` bounds connect and each operation;
  `beat_set_timeout(c, ms)` overrides per call. A timeout kills the
  connection (reply stream desync) — reconnect or release to pool.
- **Pipelining**: `beat_pipeline()` with `beat_cmd_set(...)`-style
  constructors; results storage is caller-owned and reusable (the
  twin of Go `PipelineInto`). One write, per-command results in order.
- **mTLS**: `beat_connect_tls(host, port, timeout, &tls_opts, &c)`
  (or `beat_pool_create_ex` / `beat_connect_ex`) for a server started
  with `--tls-cert/--tls-key/--tls-ca`; needs the `BEAT_WITH_TLS`
  build. Without it, TLS options return `BEAT_ERR_TLS`.
- **Errors**: typed `beat_status` in lockstep with Go;
  `beat_status_str(s)` for logging, `beat_dial_retryable(s)` for the
  redial decision, server `-ERR` text via `beat_last_error()`.

Test (server running):
`cc -O2 -Wall -o test_client test_client.c beat_client.c -lpthread && ./test_client [port]`
mTLS test: `cc -O2 -DBEAT_WITH_TLS -o test_tls test_tls.c beat_client.c -lssl -lcrypto -lpthread && ./test_tls <port> <ca.pem> <cert.pem> <key.pem>`
Example: `cc -O2 -o example example.c beat_client.c -lpthread && ./example [port]`

Commands: `beat_ping/get/set/del/incr/incrby/decr/addset/hasset/
delset/card/members/expire/ttl/publish`, all also as pipeline kinds
except MEMBERS (callback API), plus hash `beat_hset/hget/hdel/
hgetall/hlen/hincrby`, `beat_channels`, and the blocking
`beat_subscribe` callback loop on a dedicated connection.
`beat_hello2()` switches a connection to binary framing (values/
messages 0–1MiB via `beat_set_bytes`/`beat_get_bytes` and binary
`beat_publish(c, chan, msg, len, &receivers)`); typed verbs and
pipelines frame automatically, and reconnect renegotiates.
Keys/members/channels/fields 1–256 bytes, v1 SET values and PUBLISH
messages 1–4096 bytes, validated locally. `beat_get` buffer must
hold 4097 bytes for a max-size value.

## Benchmark: raw C vs SDK C

`bench/` holds a competent hand-written raw C client (prebuilt
lines, 8 KiB buffered reader, `-ERR` check — it does not validate
tokens or parse typed results; the SDK does both) and the SDK side,
mirroring `sdk/go/bench` workloads: PING, GET hit/miss, SET, DEL,
INCR same/distinct, ADDSET, HASSET, mixed, pipeline depths 1/10/100,
paired interleaved bursts so load drift hits both sides. The ramp
holds 100–50,000 connections running mixed ops: raw via one epoll
loop per worker (one outstanding op per connection), SDK via
blocking clients driven by threads (the C API has no async/epoll
surface, so outstanding ops are bounded by thread count — held
connections still scale; per-client footprint is ~1.5 KiB).

```sh
# server (multi-worker default; --no-wal like the other SDK benches)
cd zig && zig build -Doptimize=ReleaseFast
./zig-out/bin/beat-zig --port 18103 --data-dir ~/.cache/beat-data --no-wal &
cd ../sdk/c
python3 bench/run_bench.py paired --port 18103 --rounds 10 --burst 2000
python3 bench/run_bench.py ramp --port 18103 --secs 3
```

The dev VM hard-caps `RLIMIT_NOFILE` at 4096 (cannot be raised), so
above ~3k connections the local ramp shards both sides across
processes (SO_REUSEPORT server processes, own data dirs). For a
true single-server 50k ramp on CI: `bash bench/ci-ramp.sh` (raises
the fd limit via sudo prlimit, then `--single-server`). Results:
`bench/RESULTS.md`.
