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

    beat_close(c);
    printf(failures ? "C SDK: %d FAILURES\n" : "C SDK: ALL PASSED\n", failures);
    return failures ? 1 : 0;
}
