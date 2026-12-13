/* Raw C vs SDK C benchmark + connection-ramp worker.
 *
 * Raw side is the competent hand-written client a C programmer would
 * write without the SDK (mirrors sdk/go/bench raw): prebuilt command
 * lines, one reused write buffer for distinct keys, 8 KiB buffered
 * reader with memchr line scan, reply checked for the -ERR prefix.
 * It does NOT validate tokens or parse typed results; the SDK does
 * both, so an SDK win is despite doing more work.
 *
 * Modes:
 *   bench paired --port P [--rounds R] [--burst B]
 *       Single connection, alternating raw/SDK bursts per workload
 *       (order flips every round), so machine-load drift hits both
 *       sides. Prints one line per workload.
 *   bench ramp --side sdk|raw --port P --conns N --secs S
 *              [--threads T] [--id I]
 *       Hold N connections and run the mixed workload until the
 *       deadline; prints one JSON line. Raw uses a single epoll
 *       loop, one outstanding op per connection. The SDK API is
 *       blocking per client (no async/epoll surface), so the SDK
 *       side uses T threads round-robin over their clients: held
 *       connections scale, outstanding ops are bounded by threads.
 *       Destination IPs rotate over 127.<id>.x.y so ephemeral ports
 *       do not cap the ramp at ~28k tuples per destination.
 */
#define _POSIX_C_SOURCE 200809L
#define _GNU_SOURCE
#include "../beat_client.h"

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/tcp.h>
#include <pthread.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <time.h>
#include <unistd.h>

static int64_t now_ns(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (int64_t)ts.tv_sec * 1000000000LL + ts.tv_nsec;
}
static double cpu_ms(void) {
    struct rusage ru;
    getrusage(RUSAGE_SELF, &ru);
    return (ru.ru_utime.tv_sec + ru.ru_stime.tv_sec) * 1000.0 +
           (ru.ru_utime.tv_usec + ru.ru_stime.tv_usec) / 1000.0;
}
static long rss_kb(void) {
    FILE *f = fopen("/proc/self/status", "r");
    if (!f) return -1;
    char line[256];
    long v = -1;
    while (fgets(line, sizeof(line), f))
        if (sscanf(line, "VmRSS: %ld kB", &v) == 1) break;
    fclose(f);
    return v;
}

/* ---------- raw client (competent hand-written) ---------- */
typedef struct {
    int fd;
    char rbuf[8192];
    size_t rlen, roff;
    char wbuf[256];
} raw_client;

static int raw_connect(raw_client *c, const char *host, int port) {
    c->fd = socket(AF_INET, SOCK_STREAM, 0);
    if (c->fd < 0) return -1;
    int one = 1;
    setsockopt(c->fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
    struct sockaddr_in a = { .sin_family = AF_INET, .sin_port = htons((uint16_t)port) };
    inet_pton(AF_INET, host, &a.sin_addr);
    if (connect(c->fd, (struct sockaddr *)&a, sizeof(a)) != 0) {
        close(c->fd); c->fd = -1; return -1;
    }
    c->rlen = c->roff = 0;
    return 0;
}
static int raw_send_all(raw_client *c, const char *buf, size_t len) {
    size_t off = 0;
    while (off < len) {
        ssize_t n = send(c->fd, buf + off, len - off, MSG_NOSIGNAL);
        if (n <= 0) { if (n < 0 && errno == EINTR) continue; return -1; }
        off += (size_t)n;
    }
    return 0;
}
/* Read one reply line; error only on IO or -ERR prefix (Go raw parity). */
static int raw_read_reply(raw_client *c) {
    for (;;) {
        char *nl = memchr(c->rbuf + c->roff, '\n', c->rlen - c->roff);
        if (nl) {
            int err = c->rbuf[c->roff] == '-';
            c->roff = (size_t)(nl - c->rbuf) + 1;
            if (c->roff == c->rlen) c->roff = c->rlen = 0;
            return err ? -1 : 0;
        }
        if (c->roff > 0) {
            memmove(c->rbuf, c->rbuf + c->roff, c->rlen - c->roff);
            c->rlen -= c->roff; c->roff = 0;
        }
        ssize_t n = recv(c->fd, c->rbuf + c->rlen, sizeof(c->rbuf) - c->rlen, 0);
        if (n <= 0) { if (n < 0 && errno == EINTR) continue; return -1; }
        c->rlen += (size_t)n;
    }
}
static int raw_do(raw_client *c, const char *line, size_t len) {
    if (raw_send_all(c, line, len) != 0) return -1;
    return raw_read_reply(c);
}
#define RAW_DO(c, lit) raw_do(c, lit, sizeof(lit) - 1)
static int raw_do_key(raw_client *c, const char *prefix, long i) {
    int n = snprintf(c->wbuf, sizeof(c->wbuf), "%s%ld\n", prefix, i);
    return raw_do(c, c->wbuf, (size_t)n);
}
static const char *mixed_lines[5] = {
    "PING\n", "GET benchkey\n", "SET benchkey benchvalue\n",
    "INCR benchcounter\n", "HASSET benchset member1\n"
};
static int raw_mixed(raw_client *c, long i) {
    const char *l = mixed_lines[i % 5];
    return raw_do(c, l, strlen(l));
}
static int raw_pipeline(raw_client *c, int depth) {
    /* Prebuilt per depth, like a hand-written client would cache. */
    static char buf[100 * 32];
    static int built_depth = 0;
    static size_t built_len = 0;
    if (built_depth != depth) {
        built_len = 0;
        for (int i = 0; i < depth; i++) {
            size_t n = strlen(mixed_lines[i % 5]);
            memcpy(buf + built_len, mixed_lines[i % 5], n);
            built_len += n;
        }
        built_depth = depth;
    }
    if (raw_send_all(c, buf, built_len) != 0) return -1;
    for (int i = 0; i < depth; i++)
        if (raw_read_reply(c) != 0) return -1;
    return 0;
}

/* ---------- SDK side ---------- */
typedef struct {
    beat_client *c;
    beat_cmd cmds[100];
    beat_result *results; /* heap: beat_result carries a value buffer */
    char keybuf[64];
    char valbuf[4200];
} sdk_side;

static int sdk_mixed(sdk_side *s, long i) {
    int found; int64_t total;
    beat_status st;
    switch (i % 5) {
    case 0: st = beat_ping(s->c); break;
    case 1: st = beat_get(s->c, "benchkey", s->valbuf, sizeof(s->valbuf), &found); break;
    case 2: st = beat_set(s->c, "benchkey", "benchvalue"); break;
    case 3: st = beat_incr(s->c, "benchcounter", &total); break;
    default: st = beat_hasset(s->c, "benchset", "member1", &found); break;
    }
    return st == BEAT_OK ? 0 : -1;
}
static int sdk_pipeline(sdk_side *s, int depth) {
    const beat_cmd mixed_cmds[5] = {
        beat_cmd_ping(), beat_cmd_get("benchkey"),
        beat_cmd_set("benchkey", "benchvalue"),
        beat_cmd_incr("benchcounter"),
        beat_cmd_hasset("benchset", "member1"),
    };
    for (int i = 0; i < depth; i++) s->cmds[i] = mixed_cmds[i % 5];
    size_t done = 0;
    return beat_pipeline(s->c, s->cmds, (size_t)depth, s->results, &done) == BEAT_OK
               ? 0 : -1;
}

/* ---------- paired mode ---------- */
typedef int (*work_fn)(void *ctx, long i);
typedef struct { const char *name; work_fn raw, sdk; long burst_scale; } workload;

static raw_client *g_raw;
static sdk_side *g_sdk;
static int w_raw_ping(void *x, long i) { (void)x; (void)i; return RAW_DO(g_raw, "PING\n"); }
static int w_sdk_ping(void *x, long i) { (void)x; (void)i; return beat_ping(g_sdk->c) == BEAT_OK ? 0 : -1; }
static int w_raw_gethit(void *x, long i) { (void)x; (void)i; return RAW_DO(g_raw, "GET benchkey\n"); }
static int w_sdk_gethit(void *x, long i) { (void)x; (void)i; int f; return beat_get(g_sdk->c, "benchkey", g_sdk->valbuf, sizeof(g_sdk->valbuf), &f) == BEAT_OK && f ? 0 : -1; }
static int w_raw_getmiss(void *x, long i) { (void)x; (void)i; return RAW_DO(g_raw, "GET benchmiss\n"); }
static int w_sdk_getmiss(void *x, long i) { (void)x; (void)i; int f; return beat_get(g_sdk->c, "benchmiss", g_sdk->valbuf, sizeof(g_sdk->valbuf), &f) == BEAT_OK && !f ? 0 : -1; }
static int w_raw_set(void *x, long i) { (void)x; (void)i; return RAW_DO(g_raw, "SET benchkey benchvalue\n"); }
static int w_sdk_set(void *x, long i) { (void)x; (void)i; return beat_set(g_sdk->c, "benchkey", "benchvalue") == BEAT_OK ? 0 : -1; }
static int w_raw_del(void *x, long i) { (void)x; return raw_do_key(g_raw, "DEL delkey", i); }
static int w_sdk_del(void *x, long i) { (void)x; int e; snprintf(g_sdk->keybuf, sizeof(g_sdk->keybuf), "delkey%ld", i); return beat_del(g_sdk->c, g_sdk->keybuf, &e) == BEAT_OK ? 0 : -1; }
static int w_raw_incr(void *x, long i) { (void)x; (void)i; return RAW_DO(g_raw, "INCR benchcounter\n"); }
static int w_sdk_incr(void *x, long i) { (void)x; (void)i; int64_t t; return beat_incr(g_sdk->c, "benchcounter", &t) == BEAT_OK ? 0 : -1; }
static int w_raw_incrd(void *x, long i) { (void)x; return raw_do_key(g_raw, "INCR inckey", i); }
static int w_sdk_incrd(void *x, long i) { (void)x; int64_t t; snprintf(g_sdk->keybuf, sizeof(g_sdk->keybuf), "inckey%ld", i); return beat_incr(g_sdk->c, g_sdk->keybuf, &t) == BEAT_OK ? 0 : -1; }
static int w_raw_addset(void *x, long i) { (void)x; (void)i; return RAW_DO(g_raw, "ADDSET benchset member1\n"); }
static int w_sdk_addset(void *x, long i) { (void)x; (void)i; return beat_addset(g_sdk->c, "benchset", "member1") == BEAT_OK ? 0 : -1; }
static int w_raw_hasset(void *x, long i) { (void)x; (void)i; return RAW_DO(g_raw, "HASSET benchset member1\n"); }
static int w_sdk_hasset(void *x, long i) { (void)x; (void)i; int f; return beat_hasset(g_sdk->c, "benchset", "member1", &f) == BEAT_OK ? 0 : -1; }
static int w_raw_mixed(void *x, long i) { (void)x; return raw_mixed(g_raw, i); }
static int w_sdk_mixed(void *x, long i) { (void)x; return sdk_mixed(g_sdk, i); }
static int w_raw_p1(void *x, long i) { (void)x; (void)i; return raw_pipeline(g_raw, 1); }
static int w_sdk_p1(void *x, long i) { (void)x; (void)i; return sdk_pipeline(g_sdk, 1); }
static int w_raw_p10(void *x, long i) { (void)x; (void)i; return raw_pipeline(g_raw, 10); }
static int w_sdk_p10(void *x, long i) { (void)x; (void)i; return sdk_pipeline(g_sdk, 10); }
static int w_raw_p100(void *x, long i) { (void)x; (void)i; return raw_pipeline(g_raw, 100); }
static int w_sdk_p100(void *x, long i) { (void)x; (void)i; return sdk_pipeline(g_sdk, 100); }

static int cmp_u32(const void *a, const void *b) {
    uint32_t x = *(const uint32_t *)a, y = *(const uint32_t *)b;
    return (x > y) - (x < y);
}
static double pct(uint32_t *lat, size_t n, double q) {
    if (!n) return 0;
    size_t idx = (size_t)(q * (double)(n - 1) + 0.5);
    return (double)lat[idx]; /* stored in us */
}

static int run_paired(int port, int rounds, long burst) {
    raw_client raw;
    sdk_side sdk;
    memset(&sdk, 0, sizeof(sdk));
    sdk.results = calloc(100, sizeof(beat_result));
    if (raw_connect(&raw, "127.0.0.1", port) != 0) { fprintf(stderr, "raw connect failed\n"); return 1; }
    if (beat_connect("127.0.0.1", port, 30000, &sdk.c) != BEAT_OK) { fprintf(stderr, "sdk connect failed\n"); return 1; }
    g_raw = &raw; g_sdk = &sdk;
    /* Seed (untimed): benchkey/benchset + delkey0.. for DEL bursts.
     * DEL consumes distinct keys; seed enough for every burst/round
     * by re-seeding before each DEL burst in the loop below. */
    beat_set(sdk.c, "benchkey", "benchvalue");
    beat_addset(sdk.c, "benchset", "member1");
    beat_del(sdk.c, "benchmiss", &(int){0});

    workload ws[] = {
        { "ping", w_raw_ping, w_sdk_ping, 1 },
        { "get-hit", w_raw_gethit, w_sdk_gethit, 1 },
        { "get-miss", w_raw_getmiss, w_sdk_getmiss, 1 },
        { "set", w_raw_set, w_sdk_set, 1 },
        { "del-existing", w_raw_del, w_sdk_del, 1 },
        { "incr-same", w_raw_incr, w_sdk_incr, 1 },
        { "incr-distinct", w_raw_incrd, w_sdk_incrd, 1 },
        { "addset", w_raw_addset, w_sdk_addset, 1 },
        { "hasset", w_raw_hasset, w_sdk_hasset, 1 },
        { "mixed", w_raw_mixed, w_sdk_mixed, 1 },
        { "pipeline-1", w_raw_p1, w_sdk_p1, 1 },
        { "pipeline-10", w_raw_p10, w_sdk_p10, 10 },
        { "pipeline-100", w_raw_p100, w_sdk_p100, 100 },
    };
    printf("%-16s %12s %12s %9s | raw p50/p99 us %8s %9s | sdk p50/p99 us %8s %9s | errors\n",
           "workload", "raw ops/s", "sdk ops/s", "sdk vs raw", "", "", "", "");
    for (size_t wi = 0; wi < sizeof(ws) / sizeof(ws[0]); wi++) {
        workload *w = &ws[wi];
        long ops_per_burst = burst; /* commands; pipeline divides calls */
        long calls = ops_per_burst / w->burst_scale;
        if (calls < 10) calls = 10;
        uint32_t *lat_raw = malloc(sizeof(uint32_t) * (size_t)(calls * rounds));
        uint32_t *lat_sdk = malloc(sizeof(uint32_t) * (size_t)(calls * rounds));
        size_t nlat_raw = 0, nlat_sdk = 0;
        double t_raw = 0, t_sdk = 0;
        long err_raw = 0, err_sdk = 0, idx_base = 0;
        /* warmup */
        for (long i = 0; i < 200; i++) { w->raw(NULL, i); w->sdk(NULL, i); }
        for (int r = 0; r < rounds; r++) {
            for (int side = 0; side < 2; side++) {
                int is_sdk = (r % 2 == 0) ? side : 1 - side;
                if (strcmp(w->name, "del-existing") == 0) {
                    /* re-seed this burst's keys untimed via pipeline */
                    for (long i = 0; i < calls; i += 100) {
                        beat_cmd cmds[100]; char keys[100][32];
                        long m = calls - i < 100 ? calls - i : 100;
                        for (long j = 0; j < m; j++) {
                            snprintf(keys[j], 32, "delkey%ld", idx_base + i + j);
                            cmds[j] = beat_cmd_set(keys[j], "v");
                        }
                        size_t done;
                        beat_pipeline(sdk.c, cmds, (size_t)m, sdk.results, &done);
                    }
                }
                int64_t t0 = now_ns();
                for (long i = 0; i < calls; i++) {
                    int64_t s = now_ns();
                    int rc = is_sdk ? w->sdk(NULL, idx_base + i)
                                    : w->raw(NULL, idx_base + i);
                    int64_t e = now_ns();
                    if (rc != 0) { if (is_sdk) err_sdk++; else err_raw++; }
                    uint32_t us = (uint32_t)((e - s) / 1000);
                    if (is_sdk) lat_sdk[nlat_sdk++] = us;
                    else lat_raw[nlat_raw++] = us;
                }
                double dt = (now_ns() - t0) / 1e9;
                if (is_sdk) t_sdk += dt; else t_raw += dt;
                idx_base += calls;
            }
        }
        double ops_raw = (double)(calls * rounds * w->burst_scale) / t_raw;
        double ops_sdk = (double)(calls * rounds * w->burst_scale) / t_sdk;
        qsort(lat_raw, nlat_raw, 4, cmp_u32);
        qsort(lat_sdk, nlat_sdk, 4, cmp_u32);
        printf("%-16s %12.0f %12.0f %+8.1f%% | %8.1f %9.1f | %8.1f %9.1f | raw %ld sdk %ld\n",
               w->name, ops_raw, ops_sdk, (ops_sdk / ops_raw - 1.0) * 100.0,
               pct(lat_raw, nlat_raw, 0.50), pct(lat_raw, nlat_raw, 0.99),
               pct(lat_sdk, nlat_sdk, 0.50), pct(lat_sdk, nlat_sdk, 0.99),
               err_raw, err_sdk);
        fflush(stdout);
        free(lat_raw); free(lat_sdk);
    }
    printf("client RSS %ld kB, CPU %.0f ms\n", rss_kb(), cpu_ms());
    beat_close(sdk.c);
    close(raw.fd);
    free(sdk.results);
    return 0;
}

/* ---------- ramp worker ---------- */
/* Latency histogram: log2 buckets of microseconds, 0..2^24. */
#define HIST_N 25
typedef struct {
    uint64_t buckets[HIST_N];
    uint64_t n;
} hist;
static void hist_add(hist *h, uint64_t us) {
    int b = us ? 63 - __builtin_clzll(us) : 0;
    if (b >= HIST_N) b = HIST_N - 1;
    h->buckets[b]++; h->n++;
}
static double hist_pct(hist *h, double q) {
    if (!h->n) return 0;
    uint64_t target = (uint64_t)(q * (double)h->n);
    uint64_t acc = 0;
    for (int b = 0; b < HIST_N; b++) {
        acc += h->buckets[b];
        if (acc > target) return (double)(1u << b); /* bucket floor, us */
    }
    return (double)(1u << (HIST_N - 1));
}

/* Destination IP for connection i of worker id: 127.<id+1>.<hi>.<lo>
 * keeps tuples unique past the ~28k ephemeral-port ceiling. */
static void dest_ip(char *buf, size_t n, int id, long i) {
    snprintf(buf, n, "127.%d.%ld.%ld", id + 1, (i >> 8) & 0xff, (i & 0xff) + 1);
}

/* SDK ramp: T threads round-robin over disjoint client subsets. */
typedef struct {
    beat_client **clients;
    long n;
    int64_t deadline_ns;
    uint64_t ops, errors;
    int first_err;
    hist h;
} sdk_worker;
static void *sdk_worker_main(void *arg) {
    sdk_worker *w = arg;
    long i = 0;
    char val[64];
    while (now_ns() < w->deadline_ns) {
        beat_client *c = w->clients[i % w->n];
        int found; int64_t total;
        int64_t t0 = now_ns();
        beat_status st;
        switch ((i / w->n + i) % 5) {
        case 0: st = beat_ping(c); break;
        case 1: st = beat_get(c, "benchkey", val, sizeof(val), &found); break;
        case 2: st = beat_set(c, "benchkey", "benchvalue"); break;
        case 3: st = beat_incr(c, "benchcounter", &total); break;
        default: st = beat_hasset(c, "benchset", "member1", &found); break;
        }
        hist_add(&w->h, (uint64_t)((now_ns() - t0) / 1000));
        if (st == BEAT_OK) w->ops++;
        else if (now_ns() < w->deadline_ns) {
            w->errors++;
            if (!w->first_err) w->first_err = (int)st;
        } /* else: op straddled the deadline; not a measured error */
        i++;
    }
    return NULL;
}

static int ramp_sdk(int port, long conns, double secs, int threads, int id) {
    beat_client **clients = calloc((size_t)conns, sizeof(*clients));
    long held = 0, conn_errors = 0;
    int64_t c0 = now_ns();
    for (long i = 0; i < conns; i++) {
        char ip[32]; dest_ip(ip, sizeof(ip), id, i);
        beat_client *c = NULL;
        beat_status st = BEAT_ERR_IO;
        for (int attempt = 0; attempt < 50 && st != BEAT_OK; attempt++) {
            st = beat_connect(ip, port, 10000, &c);
            if (st != BEAT_OK) usleep(20000);
        }
        if (st == BEAT_OK) clients[held++] = c;
        else conn_errors++;
    }
    double connect_s = (now_ns() - c0) / 1e9;
    if (held == 0) {
        printf("{\"side\":\"sdk\",\"held\":0,\"conn_errors\":%ld,\"ops\":0,\"errors\":0}\n", conn_errors);
        return 1;
    }
    if (threads > held) threads = (int)held;
    pthread_t *th = calloc((size_t)threads, sizeof(*th));
    sdk_worker *ws = calloc((size_t)threads, sizeof(*ws));
    int64_t deadline = now_ns() + (int64_t)(secs * 1e9);
    double cpu0 = cpu_ms();
    int64_t t0 = now_ns();
    for (int t = 0; t < threads; t++) {
        long start = held * t / threads, end = held * (t + 1) / threads;
        ws[t].clients = clients + start;
        ws[t].n = end - start;
        ws[t].deadline_ns = deadline;
        pthread_create(&th[t], NULL, sdk_worker_main, &ws[t]);
    }
    uint64_t ops = 0, errors = 0;
    int first_err = 0;
    hist h = {0};
    for (int t = 0; t < threads; t++) {
        pthread_join(th[t], NULL);
        ops += ws[t].ops; errors += ws[t].errors;
        if (!first_err) first_err = ws[t].first_err;
        for (int b = 0; b < HIST_N; b++) h.buckets[b] += ws[t].h.buckets[b];
        h.n += ws[t].h.n;
    }
    double wall = (now_ns() - t0) / 1e9;
    printf("{\"side\":\"sdk\",\"held\":%ld,\"conn_errors\":%ld,\"connect_s\":%.2f,"
           "\"ops\":%llu,\"errors\":%llu,\"wall_s\":%.2f,\"ops_s\":%.0f,"
           "\"p50_us\":%.0f,\"p99_us\":%.0f,\"rss_kb\":%ld,\"cpu_ms\":%.0f,\"threads\":%d,\"first_err\":\"%s\"}\n",
           held, conn_errors, connect_s, (unsigned long long)ops,
           (unsigned long long)errors, wall, ops / wall,
           hist_pct(&h, 0.50), hist_pct(&h, 0.99), rss_kb(),
           cpu_ms() - cpu0, threads, beat_status_str((beat_status)first_err));
    for (long i = 0; i < held; i++) beat_close(clients[i]);
    free(clients); free(th); free(ws);
    return errors ? 2 : 0;
}

/* Raw ramp: one epoll loop, one outstanding mixed op per connection. */
typedef struct {
    int fd;
    int state; /* 0 connecting, 1 want-write, 2 want-read */
    long seq;
    size_t woff;
    char rbuf[512];
    size_t rlen;
    int64_t sent_ns;
} raw_conn;

static int ramp_raw(int port, long conns, double secs, int id) {
    int ep = epoll_create1(0);
    raw_conn *cs = calloc((size_t)conns, sizeof(*cs));
    long held = 0, conn_errors = 0;
    int64_t c0 = now_ns();
    for (long i = 0; i < conns; i++) {
        int fd = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK, 0);
        if (fd < 0) { conn_errors++; continue; }
        int one = 1;
        setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
        char ip[32]; dest_ip(ip, sizeof(ip), id, i);
        struct sockaddr_in a = { .sin_family = AF_INET, .sin_port = htons((uint16_t)port) };
        inet_pton(AF_INET, ip, &a.sin_addr);
        int r = connect(fd, (struct sockaddr *)&a, sizeof(a));
        if (r != 0 && errno != EINPROGRESS) { close(fd); conn_errors++; continue; }
        raw_conn *c = &cs[held];
        c->fd = fd; c->state = 0; c->seq = i % 5;
        struct epoll_event ev = { .events = EPOLLOUT | EPOLLIN, .data.ptr = c };
        epoll_ctl(ep, EPOLL_CTL_ADD, fd, &ev);
        held++;
    }
    /* Wait for connects to settle (bounded). */
    int64_t connect_deadline = now_ns() + 120LL * 1000000000LL;
    long connecting = held;
    struct epoll_event evs[1024];
    while (connecting > 0 && now_ns() < connect_deadline) {
        int n = epoll_wait(ep, evs, 1024, 1000);
        for (int i = 0; i < n; i++) {
            raw_conn *c = evs[i].data.ptr;
            if (c->state != 0) continue;
            int err = 0; socklen_t el = sizeof(err);
            getsockopt(c->fd, SOL_SOCKET, SO_ERROR, &err, &el);
            if (err != 0) { c->state = -1; conn_errors++; }
            else c->state = 1;
            connecting--;
        }
    }
    long live = 0;
    for (long i = 0; i < held; i++) if (cs[i].state == 1) live++;
    double connect_s = (now_ns() - c0) / 1e9;
    uint64_t ops = 0, errors = 0;
    hist h = {0};
    int64_t deadline = now_ns() + (int64_t)(secs * 1e9);
    double cpu0 = cpu_ms();
    int64_t t0 = now_ns();
    /* Kick off first op on every live connection. */
    for (long i = 0; i < held; i++) {
        raw_conn *c = &cs[i];
        if (c->state != 1) continue;
        const char *line = mixed_lines[c->seq % 5];
        ssize_t n = send(c->fd, line, strlen(line), MSG_NOSIGNAL);
        if (n > 0) { c->state = 2; c->sent_ns = now_ns(); }
    }
    while (now_ns() < deadline) {
        int n = epoll_wait(ep, evs, 1024, 100);
        for (int i = 0; i < n; i++) {
            raw_conn *c = evs[i].data.ptr;
            if (c->state != 2) continue;
            ssize_t r = recv(c->fd, c->rbuf + c->rlen, sizeof(c->rbuf) - c->rlen, 0);
            if (r <= 0) {
                if (r < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) continue;
                errors++; c->state = -1;
                epoll_ctl(ep, EPOLL_CTL_DEL, c->fd, NULL);
                close(c->fd);
                continue;
            }
            c->rlen += (size_t)r;
            char *nl = memchr(c->rbuf, '\n', c->rlen);
            if (!nl) continue;
            if (c->rbuf[0] == '-') errors++;
            else ops++;
            hist_add(&h, (uint64_t)((now_ns() - c->sent_ns) / 1000));
            size_t used = (size_t)(nl - c->rbuf) + 1;
            memmove(c->rbuf, c->rbuf + used, c->rlen - used);
            c->rlen -= used;
            c->seq++;
            const char *line = mixed_lines[c->seq % 5];
            ssize_t wn = send(c->fd, line, strlen(line), MSG_NOSIGNAL);
            if (wn <= 0 && errno != EAGAIN) { errors++; c->state = -1; continue; }
            c->sent_ns = now_ns();
            c->state = 2;
        }
    }
    double wall = (now_ns() - t0) / 1e9;
    printf("{\"side\":\"raw\",\"held\":%ld,\"conn_errors\":%ld,\"connect_s\":%.2f,"
           "\"ops\":%llu,\"errors\":%llu,\"wall_s\":%.2f,\"ops_s\":%.0f,"
           "\"p50_us\":%.0f,\"p99_us\":%.0f,\"rss_kb\":%ld,\"cpu_ms\":%.0f,\"threads\":1}\n",
           live, conn_errors, connect_s, (unsigned long long)ops,
           (unsigned long long)errors, wall, ops / wall,
           hist_pct(&h, 0.50), hist_pct(&h, 0.99), rss_kb(), cpu_ms() - cpu0);
    for (long i = 0; i < held; i++) if (cs[i].state >= 0) close(cs[i].fd);
    close(ep);
    free(cs);
    return errors ? 2 : 0;
}

int main(int argc, char **argv) {
    signal(SIGPIPE, SIG_IGN);
    if (argc < 2) { fprintf(stderr, "usage: bench paired|ramp ...\n"); return 2; }
    int port = 18103, rounds = 10, threads = 8, id = 0;
    long burst = 2000, conns = 100;
    double secs = 3;
    const char *side = "sdk";
    for (int i = 2; i < argc; i++) {
        if (!strcmp(argv[i], "--port")) port = atoi(argv[++i]);
        else if (!strcmp(argv[i], "--rounds")) rounds = atoi(argv[++i]);
        else if (!strcmp(argv[i], "--burst")) burst = atol(argv[++i]);
        else if (!strcmp(argv[i], "--conns")) conns = atol(argv[++i]);
        else if (!strcmp(argv[i], "--secs")) secs = atof(argv[++i]);
        else if (!strcmp(argv[i], "--threads")) threads = atoi(argv[++i]);
        else if (!strcmp(argv[i], "--id")) id = atoi(argv[++i]);
        else if (!strcmp(argv[i], "--side")) side = argv[++i];
        else { fprintf(stderr, "unknown arg %s\n", argv[i]); return 2; }
    }
    if (!strcmp(argv[1], "paired")) return run_paired(port, rounds, burst);
    if (!strcmp(argv[1], "ramp"))
        return !strcmp(side, "sdk") ? ramp_sdk(port, conns, secs, threads, id)
                                    : ramp_raw(port, conns, secs, id);
    fprintf(stderr, "unknown mode %s\n", argv[1]);
    return 2;
}
