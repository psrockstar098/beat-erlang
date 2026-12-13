/* Example: cc -O2 -o example example.c beat_client.c -lpthread
 *          ./example [port] */
#include "beat_client.h"
#include <stdio.h>
#include <stdlib.h>

int main(int argc, char **argv) {
    int port = argc > 1 ? atoi(argv[1]) : 5555;

    /* Single client, with explicit reconnect on dial failure. */
    beat_backoff backoff = beat_backoff_default();
    beat_client *c = NULL;
    if (beat_connect_retry("127.0.0.1", port, 5000, &backoff, &c) != BEAT_OK) {
        fprintf(stderr, "connect failed\n");
        return 1;
    }
    beat_set(c, "greeting", "hello");
    char buf[4097]; int found = 0;
    beat_get(c, "greeting", buf, sizeof(buf), &found);
    printf("greeting = %s\n", found ? buf : "(missing)");

    /* Pipeline: one write, per-command results, reused storage. */
    beat_cmd cmds[] = {
        beat_cmd_incr("visits"),
        beat_cmd_get("greeting"),
        beat_cmd_ping(),
    };
    beat_result res[3]; size_t done = 0;
    if (beat_pipeline(c, cmds, 3, res, &done) == BEAT_OK) {
        printf("visits = %lld, greeting = %s\n",
               (long long)res[0].total, res[1].value);
    }
    beat_close(c);

    /* Pool: bounded checkout for concurrent callers. */
    beat_pool *pool = NULL;
    if (beat_pool_create("127.0.0.1", port, 5000, 4, &pool) != BEAT_OK)
        return 1;
    beat_client *pc = NULL;
    if (beat_pool_acquire(pool, 1000, &pc) == BEAT_OK) {
        int64_t total = 0;
        beat_incr(pc, "visits", &total);
        printf("visits via pool = %lld\n", (long long)total);
        beat_pool_release(pool, pc);
    }
    beat_pool_destroy(pool);
    return 0;
}
