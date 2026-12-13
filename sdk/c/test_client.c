/* Integration test: expects a running server. Usage: test_client [port] */
#include "beat_client.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <pthread.h>
#include <unistd.h>

static int failures = 0;
#define CHECK(cond, msg) do { if (!(cond)) { printf("FAIL %s\n", msg); failures++; } } while (0)

static int member_seen = 0;
static char member_last[257];
static void member_cb(void *ctx, const char *member, size_t member_len) {
    (void)ctx;
    member_seen++;
    snprintf(member_last, sizeof(member_last), "%.*s", (int)member_len, member);
}

/* HELLO 2 subscribe delivery, on its own connection/thread. */
static char sub_chan[64], sub_msg[64];
static int sub_cb(void *ctx, const char *channel, size_t channel_len,
                  const char *message, size_t message_len) {
    (void)ctx;
    snprintf(sub_chan, sizeof(sub_chan), "%.*s", (int)channel_len, channel);
    snprintf(sub_msg, sizeof(sub_msg), "%.*s", (int)message_len, message);
    return 1; /* stop after first delivery */
}
static int sub_port;
static beat_status sub_status;
static void *sub_thread(void *arg) {
    (void)arg;
    beat_client *sc = NULL;
    if (beat_connect("127.0.0.1", sub_port, 5000, &sc) != BEAT_OK ||
        beat_hello2(sc) != BEAT_OK) {
        sub_status = BEAT_ERR_IO;
        if (sc) beat_close(sc);
        return NULL;
    }
    sub_status = beat_subscribe(sc, "sdk-chan2", 0, sub_cb, NULL);
    beat_close(sc);
    return NULL;
}

int main(int argc, char **argv) {
    int port = argc > 1 ? atoi(argv[1]) : 5555;
    beat_client *c = NULL;
    CHECK(beat_connect("127.0.0.1", port, 5000, &c) == BEAT_OK, "connect");
    if (!c) return 1;
    char buf[4097]; int found = -1, existed = -1, present = -1; int64_t total = 0;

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
        beat_cmd_set("sdk-p", "one"),
        beat_cmd_incr("sdk-counter"),
        beat_cmd_get("sdk-p"),
        beat_cmd_ping(),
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


    /* 4096-byte values (docs/protocol.md): set/get/pipeline round
     * trip, 4097 rejected locally, small get buffer is PROTOCOL. */
    {
        static char big[4097], big2[4098];
        memset(big, 'v', 4096); big[4096] = '\0';
        memset(big2, 'v', 4097); big2[4097] = '\0';
        CHECK(beat_set(c, "sdk-big", big) == BEAT_OK, "set 4096 value");
        CHECK(beat_get(c, "sdk-big", buf, sizeof(buf), &found) == BEAT_OK &&
              found == 1 && strcmp(buf, big) == 0, "get 4096 value");
        char small[64];
        CHECK(beat_get(c, "sdk-big", small, sizeof(small), &found) ==
              BEAT_ERR_PROTOCOL, "get small buf protocol");
        CHECK(beat_ping(c) == BEAT_OK, "connection usable after small buf");
        CHECK(beat_set(c, "sdk-big", big2) == BEAT_ERR_INVALID_TOKEN,
              "set 4097 invalid local");
        beat_cmd bc[] = { beat_cmd_set("sdk-big2", big), beat_cmd_get("sdk-big2") };
        static beat_result bres[2];
        CHECK(beat_pipeline(c, bc, 2, bres, &done) == BEAT_OK && done == 2 &&
              bres[1].value_len == 4096 && strcmp(bres[1].value, big) == 0,
              "pipeline 4096 value");
        /* Prepared-line cache must not serve stale args. */
        CHECK(beat_set(c, "sdk-cache", "first") == BEAT_OK, "cache set 1");
        CHECK(beat_set(c, "sdk-cache", "second") == BEAT_OK, "cache set 2");
        CHECK(beat_get(c, "sdk-cache", buf, sizeof(buf), &found) == BEAT_OK &&
              strcmp(buf, "second") == 0, "cache not stale");
    }

    /* Protocol parity commands. */
    {
        int64_t n = 0, secs = 0;
        int flag = -1;
        CHECK(beat_del(c, "sdk-num", &flag) == BEAT_OK, "num reset");
        CHECK(beat_incrby(c, "sdk-num", 10, &n) == BEAT_OK && n == 10, "incrby");
        CHECK(beat_incrby(c, "sdk-num", -3, &n) == BEAT_OK && n == 7, "incrby neg");
        CHECK(beat_decr(c, "sdk-num", 2, &n) == BEAT_OK && n == 5, "decr");
        CHECK(beat_decr(c, "sdk-num", -1, &n) == BEAT_ERR_INVALID_TOKEN,
              "decr negative local");
        CHECK(beat_del(c, "sdk-members", &flag) == BEAT_OK, "members reset");
        beat_addset(c, "sdk-members", "b");
        beat_addset(c, "sdk-members", "a");
        CHECK(beat_card(c, "sdk-members", &n) == BEAT_OK && n == 2, "card");
        member_seen = 0;
        size_t mn = 0;
        CHECK(beat_members(c, "sdk-members", member_cb, NULL, &mn) == BEAT_OK &&
              mn == 2 && member_seen == 2 && strcmp(member_last, "b") == 0,
              "members sorted callback");
        CHECK(beat_delset(c, "sdk-members", "a", &flag) == BEAT_OK && flag == 1,
              "delset present");
        CHECK(beat_delset(c, "sdk-members", "a", &flag) == BEAT_OK && flag == 0,
              "delset absent");
        CHECK(beat_expire(c, "sdk-members", 60, &flag) == BEAT_OK && flag == 1,
              "expire exists");
        CHECK(beat_ttl(c, "sdk-members", &secs) == BEAT_OK && secs > 0 && secs <= 60,
              "ttl counting");
        CHECK(beat_ttl(c, "sdk-no-such-key", &secs) == BEAT_OK && secs == -2,
              "ttl missing -2");
        CHECK(beat_expire(c, "sdk-members", -1, &flag) == BEAT_ERR_INVALID_TOKEN,
              "expire negative local");
        CHECK(beat_publish(c, "sdk-chan", "hello", 5, &n) == BEAT_OK && n == 0,
              "publish no subscribers");
        beat_cmd pc[] = { beat_cmd_incrby("sdk-num", "5"), beat_cmd_card("sdk-members"),
                          beat_cmd_ttl("sdk-members"), beat_cmd_publish("sdk-chan", "x") };
        static beat_result pres[4];
        CHECK(beat_pipeline(c, pc, 4, pres, &done) == BEAT_OK && done == 4 &&
              pres[0].total == 10 && pres[1].total == 1,
              "pipeline parity commands");
    }

    /* Hash verbs in v1, then HELLO 2 binary + hash + pub/sub.
     * After beat_hello2 the typed verbs and pipeline frame; the
     * reconnect below must renegotiate v2. */
    {
        int64_t n = 0;
        int flag = -1;
        size_t vlen = 0, pairs = 0;
        CHECK(beat_del(c, "sdk-hash", &flag) == BEAT_OK, "hash reset");
        CHECK(beat_hset(c, "sdk-hash", "f1", "v1", 2, &flag) == BEAT_OK &&
              flag == 1, "hset new v1");
        CHECK(beat_hset(c, "sdk-hash", "f1", "v1b", 3, &flag) == BEAT_OK &&
              flag == 0, "hset existing v1");
        CHECK(beat_hget(c, "sdk-hash", "f1", buf, sizeof(buf), &vlen,
                        &found) == BEAT_OK && found == 1 && vlen == 3 &&
              memcmp(buf, "v1b", 3) == 0, "hget v1");
        CHECK(beat_hlen(c, "sdk-hash", &n) == BEAT_OK && n == 1, "hlen v1");
        CHECK(beat_hello2(c) == BEAT_OK, "hello2");
        static const char binval[] = "a\0b\xff c";
        CHECK(beat_set_bytes(c, "sdk-bin", binval, sizeof(binval) - 1) ==
              BEAT_OK, "set_bytes binary");
        CHECK(beat_get_bytes(c, "sdk-bin", buf, sizeof(buf), &vlen,
                             &found) == BEAT_OK && found == 1 &&
              vlen == sizeof(binval) - 1 &&
              memcmp(buf, binval, vlen) == 0, "get_bytes binary");
        CHECK(beat_set(c, "sdk-v2", "framed") == BEAT_OK, "set v2 typed");
        CHECK(beat_get(c, "sdk-v2", buf, sizeof(buf), &found) == BEAT_OK &&
              found == 1 && strcmp(buf, "framed") == 0, "get v2 typed");
        CHECK(beat_incrby(c, "sdk-num", 1, &n) == BEAT_OK && n == 11,
              "incrby v2");
        CHECK(beat_members(c, "sdk-members", member_cb, NULL, &pairs) ==
              BEAT_OK && pairs == 1, "members v2");
        beat_cmd vc[] = { beat_cmd_set("sdk-v2p", "x"),
                          beat_cmd_incrby("sdk-num", "1"),
                          beat_cmd_get("sdk-v2p") };
        static beat_result vres[3];
        CHECK(beat_pipeline(c, vc, 3, vres, &done) == BEAT_OK && done == 3 &&
              vres[1].total == 12 && vres[2].value_len == 1 &&
              strcmp(vres[2].value, "x") == 0, "pipeline v2");
        CHECK(beat_hincrby(c, "sdk-hash", "cnt", 5, &n) == BEAT_OK && n == 5,
              "hincrby v2");
        CHECK(beat_hgetall(c, "sdk-hash", NULL, NULL, &pairs) == BEAT_OK &&
              pairs == 2, "hgetall v2 pairs");
        CHECK(beat_hdel(c, "sdk-hash", "cnt", &flag) == BEAT_OK && flag == 1,
              "hdel v2");
        sub_port = port;
        pthread_t th;
        CHECK(pthread_create(&th, NULL, sub_thread, NULL) == 0,
              "subscribe thread");
        usleep(300000);
        CHECK(beat_publish(c, "sdk-chan2", "hi", 2, &n) == BEAT_OK && n == 1,
              "publish v2 one receiver");
        pthread_join(th, NULL);
        CHECK(sub_status == BEAT_OK && strcmp(sub_chan, "sdk-chan2") == 0 &&
              strcmp(sub_msg, "hi") == 0, "subscribe v2 delivery");
        size_t nchan = 99;
        CHECK(beat_channels(c, NULL, NULL, NULL, &nchan) == BEAT_OK,
              "channels v2");
    }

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
