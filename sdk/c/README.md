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
char buf[257]; int found;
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
