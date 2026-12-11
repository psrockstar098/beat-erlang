/* Example: cc -O2 -o example example.c beat_client.c && ./example [port] */
#include "beat_client.h"
#include <stdio.h>
#include <stdlib.h>

int main(int argc, char **argv) {
    beat_client *c = NULL;
    int port = argc > 1 ? atoi(argv[1]) : 5555;
    if (beat_connect("127.0.0.1", port, 5000, &c) != BEAT_OK) {
        fprintf(stderr, "connect failed\n");
        return 1;
    }
    beat_set(c, "greeting", "hello");
    char buf[257]; int found = 0;
    beat_get(c, "greeting", buf, sizeof(buf), &found);
    printf("greeting = %s\n", found ? buf : "(missing)");
    int64_t total = 0;
    beat_incr(c, "visits", &total);
    printf("visits = %lld\n", (long long)total);
    beat_close(c);
    return 0;
}
