# beat-erlang C SDK

Client for the beat-erlang protocol ([design](../../docs/sdk.md)).
POSIX sockets, no dependencies. One connection per client, not
thread-safe (one client per thread). No hidden retries.

```c
#include "beat_client.h"
beat_client *c = NULL;
beat_connect("127.0.0.1", 5555, 5000, &c);
beat_set(c, "greeting", "hello");
char buf[257]; int found;
beat_get(c, "greeting", buf, sizeof(buf), &found);
beat_close(c);
```

Build: add `beat_client.c` to your project, include `beat_client.h`.
Pipelining: `beat_pipeline()` — one write, per-command results in order.
Errors are typed (`beat_status`); server `-ERR` text via `beat_last_error()`.

Test (server running): `cc -O2 -Wall -o test_client test_client.c beat_client.c && ./test_client [port]`
