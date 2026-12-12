/* Integration test: expects a running server. Usage: test_client [port] */
#include "beat_client.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static int failures = 0;
#define CHECK(cond, msg) do { if (!(cond)) { printf("FAIL %s\n", msg); failures++; } } while (0)

int main(int argc, char **argv) {
    int port = argc > 1 ? atoi(argv[1]) : 5555;
    beat_client *c = NULL;
    CHECK(beat_connect("127.0.0.1", port, 5000, &c) == BEAT_OK, "connect");
    if (!c) return 1;
    char buf[257]; int found = -1, existed = -1, present = -1; int64_t total = 0;

    CHECK(beat_ping(c) == BEAT_OK, "ping");
    CHECK(beat_get(c, "sdk-missing", buf, sizeof(buf), &found) == BEAT_OK && found == 0, "get missing");
    CHECK(beat_set(c, "sdk-k", "sdk-v") == BEAT_OK, "set");
    CHECK(beat_get(c, "sdk-k", buf, sizeof(buf), &found) == BEAT_OK && found == 1 &&
          strcmp(buf, "sdk-v") == 0, "get");
    CHECK(beat_del(c, "sdk-k", &existed) == BEAT_OK && existed == 1, "del existed");
    CHECK(beat_del(c, "sdk-k", &existed) == BEAT_OK && existed == 0, "del missing");
    CHECK(beat_del(c, "sdk-counter", &existed) == BEAT_OK, "counter reset");
    for (int i = 1; i <= 3; i++)
        CHECK(beat_incr(c, "sdk-counter", &total) == BEAT_OK && total == i, "incr exact");
    CHECK(beat_get(c, "sdk-counter", buf, sizeof(buf), &found) == BEAT_OK &&
          found == 1 && strcmp(buf, "3") == 0, "counter reads decimal");
    CHECK(beat_addset(c, "sdk-set", "m1") == BEAT_OK, "addset");
    CHECK(beat_hasset(c, "sdk-set", "m1", &present) == BEAT_OK && present == 1, "hasset yes");
    CHECK(beat_hasset(c, "sdk-set", "m2", &present) == BEAT_OK && present == 0, "hasset no");
    CHECK(beat_set(c, "bad key", "v") == BEAT_ERR_INVALID_TOKEN, "invalid token local");

    /* Pipeline: FIFO order + per-command results. */
    beat_cmd cmds[] = {
        { BEAT_CMD_SET, "sdk-p", "one" },
        { BEAT_CMD_INCR, "sdk-counter", NULL },
        { BEAT_CMD_GET, "sdk-p", NULL },
        { BEAT_CMD_PING, NULL, NULL },
    };
    beat_result res[4]; size_t done = 0;
    CHECK(beat_pipeline(c, cmds, 4, res, &done) == BEAT_OK && done == 4, "pipeline done");
    CHECK(res[0].status == BEAT_OK && res[1].total == 4 &&
          res[2].found == 1 && strcmp(res[2].value, "one") == 0 &&
          res[3].status == BEAT_OK, "pipeline FIFO results");

    /* Constructors + caller-owned results reuse (PipelineInto parity). */
    beat_cmd cmds2[] = { beat_cmd_set("sdk-p", "three"), beat_cmd_get("sdk-p") };
    CHECK(beat_pipeline(c, cmds2, 2, res, &done) == BEAT_OK && done == 2 &&
          strcmp(res[1].value, "three") == 0, "cmd constructors + results reuse");

    /* Error taxonomy. */
    CHECK(strcmp(beat_status_str(BEAT_ERR_POOL_EXHAUSTED), "pool_exhausted") == 0,
          "status_str");
    CHECK(beat_dial_retryable(BEAT_ERR_IO) && beat_dial_retryable(BEAT_ERR_TIMEOUT) &&
          !beat_dial_retryable(BEAT_ERR_TLS) && !beat_dial_retryable(BEAT_ERR_SERVER),
          "dial_retryable");

    /* Deadline pattern: per-operation timeout override. */
    beat_set_timeout(c, 5000);
    CHECK(beat_ping(c) == BEAT_OK && !beat_is_closed(c), "set_timeout + is_closed");

    /* Explicit reconnect: redial in place, then keep using client. */
    beat_backoff bo = beat_backoff_default();
    CHECK(beat_reconnect(c, &bo) == BEAT_OK, "reconnect");
    CHECK(beat_set(c, "sdk-r", "back") == BEAT_OK, "set after reconnect");
    CHECK(beat_get(c, "sdk-r", buf, sizeof(buf), &found) == BEAT_OK &&
          found == 1 && strcmp(buf, "back") == 0, "get after reconnect");
    beat_close(c);

    /* Connect with backoff: good port succeeds, dead port gives IO
     * after bounded attempts (fast policy for the test). */
    beat_client *c2 = NULL;
    CHECK(beat_connect_retry("127.0.0.1", port, 5000, &bo, &c2) == BEAT_OK && c2,
          "connect_retry ok");
    beat_close(c2);
    beat_backoff fast = { 2, 10, 20, 2.0, 0.0 };
    c2 = NULL;
    CHECK(beat_connect_retry("127.0.0.1", 1, 500, &fast, &c2) == BEAT_ERR_IO && !c2,
          "connect_retry dead port IO");

    /* Pool: bounded checkout, exhausted/timeout, release, destroy
     * with a client still out (release after destroy is safe). */
    beat_pool *pool = NULL;
    CHECK(beat_pool_create("127.0.0.1", port, 5000, 2, &pool) == BEAT_OK && pool,
          "pool create");
    beat_client *p1 = NULL, *p2 = NULL, *p3 = NULL;
    CHECK(beat_pool_acquire(pool, 1000, &p1) == BEAT_OK && p1, "pool acquire 1");
    CHECK(beat_pool_acquire(pool, 1000, &p2) == BEAT_OK && p2, "pool acquire 2");
    CHECK(beat_pool_acquire(pool, 0, &p3) == BEAT_ERR_POOL_EXHAUSTED && !p3,
          "pool exhausted");
    CHECK(beat_pool_acquire(pool, 100, &p3) == BEAT_ERR_TIMEOUT && !p3,
          "pool acquire timeout");
    CHECK(beat_set(p1, "sdk-pool", "x") == BEAT_OK, "pool client set");
    beat_pool_release(pool, p1);
    CHECK(beat_pool_idle(pool) == 1, "pool idle count");
    beat_pool_set_ping_on_acquire(pool, 1);
    CHECK(beat_pool_acquire(pool, 1000, &p3) == BEAT_OK && p3, "pool reacquire ping");
    CHECK(beat_get(p3, "sdk-pool", buf, sizeof(buf), &found) == BEAT_OK &&
          found == 1, "pool client get");
    beat_pool_release(pool, p3);
    beat_pool_destroy(pool); /* p2 still out */
    CHECK(beat_ping(p2) == BEAT_OK, "checked-out client survives destroy");
    beat_pool_release(pool, p2);
    printf(failures ? "C SDK: %d FAILURES\n" : "C SDK: ALL PASSED\n", failures);
    return failures ? 1 : 0;
}
