/* beat-erlang C client. See beat_client.h and docs/sdk.md.
 * POSIX sockets; optional OpenSSL mTLS with -DBEAT_WITH_TLS;
 * pool uses pthreads (-lpthread).
 *
 * Hot path (raw-C parity goal, sdk/c/bench): prepared-line cache
 * per command kind and for the last pipeline (repeats skip token
 * validation and formatting, like the Go SDK), replies parsed in
 * place from a 1 KiB read buffer (a heap spill buffer is allocated
 * only when a line outgrows it, e.g. a 4096-byte GET value), one
 * send + one recv per operation in the common case, TCP_NODELAY.
 * Per-connection footprint stays ~1.5 KiB so tens of thousands of
 * held clients cost tens of MB, not hundreds. */
#define _POSIX_C_SOURCE 200809L
#include "beat_client.h"

#include <errno.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <sys/time.h>
#include <time.h>
#include <unistd.h>

#ifdef BEAT_WITH_TLS
#include <openssl/err.h>
#include <openssl/ssl.h>
#include <openssl/x509v3.h>
#endif

#define BEAT_CMD_KINDS 14
#define MAX_LINE 8192 /* protocol cap, excluding terminator */

struct prep_entry {
    char *key, *value; /* owned copies the cached line was built from */
    int64_t num;
    char *line;
    size_t len;
    int valid;
};
struct pipe_sig {
    beat_cmd_kind kind;
    int64_t num;
    char *key, *value;
};

struct beat_client {
    int fd;
    int timeout_ms;
    int closed;
    char rbuf[1024];
    size_t rlen, roff; /* buffered bytes [roff, rlen) */
    char *spill;       /* heap buffer for lines longer than rbuf */
    size_t spill_cap, spill_len, spill_off;
    char *wbuf;        /* reused pipeline write buffer */
    size_t wcap;
    struct prep_entry prep[BEAT_CMD_KINDS];
    struct pipe_sig *pipe_sig; /* last pipeline signature */
    size_t pipe_n, pipe_cap;
    char *pipe_line;
    size_t pipe_len, pipe_line_cap;
    char last_error[256];
    /* Connection identity, kept for beat_reconnect. */
    char *host;
    int port;
    int has_tls;
    char *tls_ca, *tls_cert, *tls_key, *tls_server_name;
    int tls_insecure;
    void *ssl;     /* SSL* when BEAT_WITH_TLS and has_tls */
    void *ssl_ctx; /* SSL_CTX* */
};

static int64_t now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (int64_t)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

static char *dup_str(const char *s) {
    if (!s) return NULL;
    size_t n = strlen(s) + 1;
    char *p = malloc(n);
    if (p) memcpy(p, s, n);
    return p;
}

const char *beat_status_str(beat_status s) {
    switch (s) {
    case BEAT_OK: return "ok";
    case BEAT_ERR_INVALID_TOKEN: return "invalid_token";
    case BEAT_ERR_SERVER: return "server";
    case BEAT_ERR_IO: return "io";
    case BEAT_ERR_TIMEOUT: return "timeout";
    case BEAT_ERR_CLOSED: return "closed";
    case BEAT_ERR_NOMEM: return "nomem";
    case BEAT_ERR_PROTOCOL: return "protocol";
    case BEAT_ERR_POOL_EXHAUSTED: return "pool_exhausted";
    case BEAT_ERR_TLS: return "tls";
    }
    return "unknown";
}

int beat_dial_retryable(beat_status s) {
    return s == BEAT_ERR_IO || s == BEAT_ERR_TIMEOUT;
}

beat_backoff beat_backoff_default(void) {
    beat_backoff b = { 5, 100, 5000, 2.0, 0.25 };
    return b;
}

static beat_backoff backoff_normalized(const beat_backoff *in) {
    beat_backoff b = in ? *in : (beat_backoff){ 1, 0, 0, 0, 0 };
    if (b.max_attempts < 1) b.max_attempts = 1;
    if (b.initial_ms <= 0) b.initial_ms = 100;
    if (b.max_ms <= 0) b.max_ms = 5000;
    if (b.multiplier < 1.0) b.multiplier = 2.0;
    if (b.jitter < 0) b.jitter = 0;
    if (b.jitter > 1) b.jitter = 1;
    return b;
}

static int backoff_delay_ms(const beat_backoff *b, int n) {
    double d = b->initial_ms;
    for (int i = 1; i < n; i++) {
        d *= b->multiplier;
        if (d >= b->max_ms) { d = b->max_ms; break; }
    }
    if (d > b->max_ms) d = b->max_ms;
    if (b->jitter > 0) {
        static _Atomic uint64_t counter;
        uint64_t z = (uint64_t)now_ms() * 0x9E3779B97F4A7C15ull
                   ^ ((uint64_t)getpid() << 32)
                   ^ (++counter * 0xBF58476D1CE4E5B9ull);
        z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ull;
        z = (z ^ (z >> 27)) * 0x94D049BB133111EBull;
        z = z ^ (z >> 31);
        double frac = (double)(z >> 11) / (double)(1ull << 53);
        d *= 1.0 - b->jitter + 2.0 * b->jitter * frac;
    }
    return d < 1 ? 1 : (int)d;
}

static void sleep_ms(int ms) {
    struct timespec ts = { ms / 1000, (long)(ms % 1000) * 1000000L };
    while (nanosleep(&ts, &ts) != 0 && errno == EINTR) { }
}

/* Validate a token and return its length, or -1. Single pass:
 * callers use the length for formatting without a second strlen. */
static long token_len(const char *t, size_t max) {
    if (!t) return -1;
    size_t n = 0;
    for (;;) {
        unsigned char ch = (unsigned char)t[n];
        if (ch == '\0') break;
        if (ch < 0x21 || ch > 0x7e) return -1;
        if (++n > max) return -1;
    }
    return n == 0 ? -1 : (long)n;
}

/* Close fd/SSL without QUIT. Idempotent. */
static void close_transport(beat_client *c) {
#ifdef BEAT_WITH_TLS
    if (c->ssl) {
        SSL_set_quiet_shutdown((SSL *)c->ssl, 1);
        SSL_free((SSL *)c->ssl);
        c->ssl = NULL;
    }
    if (c->ssl_ctx) {
        SSL_CTX_free((SSL_CTX *)c->ssl_ctx);
        c->ssl_ctx = NULL;
    }
#endif
    if (c->fd >= 0) { close(c->fd); c->fd = -1; }
}

static beat_status fail_io(beat_client *c) {
    c->closed = 1;
    close_transport(c);
    return BEAT_ERR_IO;
}

/* A timeout desyncs the reply stream (a late reply would be read as
 * the next operation's answer), so the connection is dead, exactly
 * like an IO failure. The Go SDK does the same. */
static beat_status fail_timeout(beat_client *c) {
    c->closed = 1;
    close_transport(c);
    return BEAT_ERR_TIMEOUT;
}

static beat_status wait_ready(beat_client *c, short events, int64_t deadline) {
    for (;;) {
        int tmo = -1;
        if (deadline >= 0) {
            int64_t left = deadline - now_ms();
            if (left <= 0) return BEAT_ERR_TIMEOUT;
            tmo = left > 60000 ? 60000 : (int)left;
        }
        struct pollfd pfd = { .fd = c->fd, .events = events };
        int r = poll(&pfd, 1, tmo);
        if (r > 0) return BEAT_OK;
        if (r == 0) return BEAT_ERR_TIMEOUT;
        if (errno != EINTR) return BEAT_ERR_IO;
    }
}

static int64_t deadline_of(beat_client *c) {
    /* Plain sockets enforce the timeout via SO_RCVTIMEO/SNDTIMEO;
     * only the TLS poll loop needs a computed deadline. */
    return c->has_tls && c->timeout_ms > 0 ? now_ms() + c->timeout_ms : -1;
}

static beat_status io_write(beat_client *c, const char *buf, size_t len,
                            int64_t deadline, size_t *sent) {
#ifdef BEAT_WITH_TLS
    if (c->ssl) {
        for (;;) {
            int n = SSL_write((SSL *)c->ssl, buf, (int)len);
            if (n > 0) { *sent = (size_t)n; return BEAT_OK; }
            int e = SSL_get_error((SSL *)c->ssl, n);
            if (e == SSL_ERROR_WANT_READ || e == SSL_ERROR_WANT_WRITE) {
                beat_status s = wait_ready(c, e == SSL_ERROR_WANT_READ ? POLLIN : POLLOUT, deadline);
                if (s == BEAT_ERR_TIMEOUT) return fail_timeout(c);
                if (s != BEAT_OK) return fail_io(c);
                continue;
            }
            return fail_io(c);
        }
    }
#endif
    (void)deadline; /* plain path: SO_SNDTIMEO enforces it */
    for (;;) {
        ssize_t n = send(c->fd, buf, len, MSG_NOSIGNAL);
        if (n > 0) { *sent = (size_t)n; return BEAT_OK; }
        if (n < 0 && errno == EINTR) continue;
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK))
            return fail_timeout(c); /* SO_SNDTIMEO expiry */
        return fail_io(c);
    }
}

static beat_status io_read(beat_client *c, char *buf, size_t len,
                           int64_t deadline, size_t *got) {
#ifdef BEAT_WITH_TLS
    if (c->ssl) {
        for (;;) {
            int n = SSL_read((SSL *)c->ssl, buf, (int)len);
            if (n > 0) { *got = (size_t)n; return BEAT_OK; }
            int e = SSL_get_error((SSL *)c->ssl, n);
            if (e == SSL_ERROR_WANT_READ || e == SSL_ERROR_WANT_WRITE) {
                beat_status s = wait_ready(c, e == SSL_ERROR_WANT_READ ? POLLIN : POLLOUT, deadline);
                if (s == BEAT_ERR_TIMEOUT) return fail_timeout(c);
                if (s != BEAT_OK) return fail_io(c);
                continue;
            }
            return fail_io(c);
        }
    }
#endif
    (void)deadline; /* plain path: SO_RCVTIMEO enforces it */
    for (;;) {
        ssize_t n = recv(c->fd, buf, len, 0);
        if (n > 0) { *got = (size_t)n; return BEAT_OK; }
        if (n == 0) return fail_io(c); /* server closed */
        if (errno == EINTR) continue;
        if (errno == EAGAIN || errno == EWOULDBLOCK)
            return fail_timeout(c); /* SO_RCVTIMEO expiry */
        return fail_io(c);
    }
}

static beat_status send_all(beat_client *c, const char *buf, size_t len, int64_t deadline) {
    size_t off = 0;
    while (off < len) {
        size_t sent = 0;
        beat_status s = io_write(c, buf + off, len - off, deadline, &sent);
        if (s != BEAT_OK) return s;
        off += sent;
    }
    return BEAT_OK;
}

/* Next reply line as a slice into the read/spill buffer (no copy,
 * no NUL). The slice is valid until the next read on this client.
 * Trailing \r is stripped. Lines over the protocol cap are a
 * protocol error. */
static beat_status next_line(beat_client *c, int64_t deadline,
                             const char **ptr, size_t *len) {
    for (;;) {
        if (c->spill_len > c->spill_off) {
            char *base = c->spill + c->spill_off;
            size_t avail = c->spill_len - c->spill_off;
            char *nl = memchr(base, '\n', avail);
            if (nl) {
                size_t ll = (size_t)(nl - base);
                c->spill_off += ll + 1;
                if (c->spill_off == c->spill_len) c->spill_off = c->spill_len = 0;
                if (ll > 0 && base[ll - 1] == '\r') ll--;
                *ptr = base; *len = ll;
                return BEAT_OK;
            }
            if (avail > MAX_LINE) return BEAT_ERR_PROTOCOL;
            if (c->spill_off > 0) {
                memmove(c->spill, base, avail);
                c->spill_len = avail; c->spill_off = 0;
            }
            if (c->spill_len == c->spill_cap) {
                size_t ncap = c->spill_cap ? c->spill_cap * 2 : 8192;
                char *nb = realloc(c->spill, ncap);
                if (!nb) return BEAT_ERR_NOMEM;
                c->spill = nb; c->spill_cap = ncap;
            }
            size_t got = 0;
            beat_status s = io_read(c, c->spill + c->spill_len,
                                    c->spill_cap - c->spill_len, deadline, &got);
            if (s != BEAT_OK) return s;
            c->spill_len += got;
            continue;
        }
        char *base = c->rbuf + c->roff;
        size_t avail = c->rlen - c->roff;
        char *nl = memchr(base, '\n', avail);
        if (nl) {
            size_t ll = (size_t)(nl - base);
            c->roff += ll + 1;
            if (c->roff == c->rlen) c->roff = c->rlen = 0;
            if (ll > 0 && base[ll - 1] == '\r') ll--;
            *ptr = base; *len = ll;
            return BEAT_OK;
        }
        if (avail == sizeof(c->rbuf)) {
            /* Line outgrows the inline buffer: spill to heap. */
            if (!c->spill) {
                c->spill = malloc(8192);
                if (!c->spill) return BEAT_ERR_NOMEM;
                c->spill_cap = 8192;
            }
            memcpy(c->spill, base, avail);
            c->spill_len = avail; c->spill_off = 0;
            c->roff = c->rlen = 0;
            continue;
        }
        if (c->roff > 0) {
            memmove(c->rbuf, base, avail);
            c->rlen = avail; c->roff = 0;
        }
        size_t got = 0;
        beat_status s = io_read(c, c->rbuf + c->rlen,
                                sizeof(c->rbuf) - c->rlen, deadline, &got);
        if (s != BEAT_OK) return s;
        c->rlen += got;
    }
}

/* Parse a signed 64-bit integer reply body (after ':'). */
static int parse_i64(const char *p, size_t len, int64_t *out) {
    if (len == 0) return -1;
    size_t i = 0;
    int neg = 0;
    if (p[0] == '-') { neg = 1; i = 1; if (len == 1) return -1; }
    uint64_t v = 0;
    for (; i < len; i++) {
        if (p[i] < '0' || p[i] > '9') return -1;
        unsigned d = (unsigned)(p[i] - '0');
        if (v > (UINT64_MAX - d) / 10) return -1;
        v = v * 10 + d;
    }
    if (neg) {
        if (v > (uint64_t)INT64_MAX + 1) return -1;
        *out = v == (uint64_t)INT64_MAX + 1 ? INT64_MIN : -(int64_t)v;
    } else {
        if (v > (uint64_t)INT64_MAX) return -1;
        *out = (int64_t)v;
    }
    return 0;
}

/* Parse one reply slice into result. Only fields are set (no 4 KiB
 * memset of the value buffer on every reply). */
static beat_status parse_reply(beat_client *c, const char *line, size_t len,
                               beat_cmd_kind kind, beat_result *res) {
    res->status = BEAT_OK;
    res->found = 0;
    res->total = 0;
    res->value_len = 0;
    res->value[0] = '\0';
    if (len == 0) goto proto;
    if (line[0] == '-') { /* -ERR message */
        const char *msg = line + 1;
        size_t mlen = len - 1;
        if (mlen >= 4 && memcmp(msg, "ERR ", 4) == 0) { msg += 4; mlen -= 4; }
        if (mlen > sizeof(c->last_error) - 1) mlen = sizeof(c->last_error) - 1;
        memcpy(c->last_error, msg, mlen);
        c->last_error[mlen] = '\0';
        res->status = BEAT_ERR_SERVER;
        return BEAT_ERR_SERVER;
    }
    switch (kind) {
    case BEAT_CMD_PING:
        if (len != 5 || memcmp(line, "+PONG", 5) != 0) goto proto;
        break;
    case BEAT_CMD_SET:
    case BEAT_CMD_ADDSET:
        if (len != 3 || memcmp(line, "+OK", 3) != 0) goto proto;
        break;
    case BEAT_CMD_GET:
        if (len == 3 && memcmp(line, "$-1", 3) == 0) { res->found = 0; break; }
        if (line[0] != '$' || len - 1 > 4096) goto proto;
        res->found = 1;
        res->value_len = len - 1;
        memcpy(res->value, line + 1, len - 1);
        res->value[len - 1] = '\0';
        break;
    case BEAT_CMD_DEL:
    case BEAT_CMD_HASSET:
    case BEAT_CMD_DELSET:
    case BEAT_CMD_EXPIRE:
        if (len == 2 && line[0] == ':' && (line[1] == '0' || line[1] == '1'))
            res->found = line[1] - '0';
        else goto proto;
        break;
    case BEAT_CMD_INCR:
    case BEAT_CMD_INCRBY:
    case BEAT_CMD_DECR:
    case BEAT_CMD_CARD:
    case BEAT_CMD_TTL:
    case BEAT_CMD_PUBLISH:
        if (line[0] != ':' || parse_i64(line + 1, len - 1, &res->total) != 0)
            goto proto;
        break;
    }
    return BEAT_OK;
proto:
    res->status = BEAT_ERR_PROTOCOL;
    return BEAT_ERR_PROTOCOL;
}

/* Command shape: verb, arg pattern. value_max is the byte cap for
 * the value/member/message argument (4096 for SET/PUBLISH). */
struct cmd_shape { const char *verb; int two; int numeric; size_t value_max; };
static const struct cmd_shape shapes[BEAT_CMD_KINDS] = {
    [BEAT_CMD_PING]    = { "PING", 0, 0, 0 },
    [BEAT_CMD_GET]     = { "GET", 0, 0, 0 },
    [BEAT_CMD_SET]     = { "SET", 1, 0, 4096 },
    [BEAT_CMD_DEL]     = { "DEL", 0, 0, 0 },
    [BEAT_CMD_INCR]    = { "INCR", 0, 0, 0 },
    [BEAT_CMD_ADDSET]  = { "ADDSET", 1, 0, 256 },
    [BEAT_CMD_HASSET]  = { "HASSET", 1, 0, 256 },
    [BEAT_CMD_DELSET]  = { "DELSET", 1, 0, 256 },
    [BEAT_CMD_CARD]    = { "CARD", 0, 0, 0 },
    [BEAT_CMD_EXPIRE]  = { "EXPIRE", 0, 1, 0 },
    [BEAT_CMD_TTL]     = { "TTL", 0, 0, 0 },
    [BEAT_CMD_INCRBY]  = { "INCRBY", 0, 1, 0 },
    [BEAT_CMD_DECR]    = { "DECR", 0, 1, 0 },
    [BEAT_CMD_PUBLISH] = { "PUBLISH", 1, 0, 4096 },
};

/* Validate + format one command into buf. Returns length or -1.
 * Caller guarantees buf holds the worst case (verb + 256 + 4096 +
 * separators + 20-digit number + newline < 4400). */
static long format_cmd(const beat_cmd *cmd, char *buf) {
    if ((unsigned)cmd->kind >= BEAT_CMD_KINDS) return -1;
    const struct cmd_shape *sh = &shapes[cmd->kind];
    size_t len = strlen(sh->verb);
    memcpy(buf, sh->verb, len);
    if (cmd->kind == BEAT_CMD_PING) { buf[len++] = '\n'; return (long)len; }
    long klen = token_len(cmd->key, 256);
    if (klen < 0) return -1;
    buf[len++] = ' ';
    memcpy(buf + len, cmd->key, (size_t)klen);
    len += (size_t)klen;
    if (sh->two) {
        long vlen = token_len(cmd->value, sh->value_max);
        if (vlen < 0) return -1;
        buf[len++] = ' ';
        memcpy(buf + len, cmd->value, (size_t)vlen);
        len += (size_t)vlen;
    }
    if (sh->numeric) {
        if (cmd->kind == BEAT_CMD_DECR && cmd->num < 0) return -1;
        if (cmd->kind == BEAT_CMD_EXPIRE &&
            (cmd->num < 0 || cmd->num > 2147483647LL)) return -1;
        int n = snprintf(buf + len, 24, " %lld", (long long)cmd->num);
        len += (size_t)n;
    }
    buf[len++] = '\n';
    return (long)len;
}

static int str_eq(const char *a, const char *b) {
    if (a == b) return 1;
    if (!a || !b) return 0;
    return strcmp(a, b) == 0;
}

/* Prepared line for a single command: cache hit skips validation
 * and formatting entirely. On miss, format into stack buf (caller
 * provided, 4400 bytes) and refresh the cache entry. Returns the
 * line to send, or NULL on invalid token. */
static const char *prepared_line(beat_client *c, const beat_cmd *cmd,
                                 char *stack_buf, size_t *out_len) {
    struct prep_entry *e = &c->prep[cmd->kind];
    if (e->valid && e->num == cmd->num &&
        str_eq(e->key, cmd->key) && str_eq(e->value, cmd->value)) {
        *out_len = e->len;
        return e->line;
    }
    long n = format_cmd(cmd, stack_buf);
    if (n < 0) return NULL;
    /* Refresh cache (best effort): one allocation holds line+key+
     * value, so a cached client costs one malloc per kind used,
     * not three. e->line is the block base; key/value point inside. */
    size_t klen = cmd->key ? strlen(cmd->key) + 1 : 0;
    size_t vlen = cmd->value ? strlen(cmd->value) + 1 : 0;
    char *block = malloc((size_t)n + klen + vlen);
    if (block) {
        memcpy(block, stack_buf, (size_t)n);
        char *key = NULL, *value = NULL;
        if (klen) { key = block + n; memcpy(key, cmd->key, klen); }
        if (vlen) { value = block + n + klen; memcpy(value, cmd->value, vlen); }
        free(e->line);
        e->key = key; e->value = value; e->line = block;
        e->num = cmd->num; e->len = (size_t)n; e->valid = 1;
    }
    *out_len = (size_t)n;
    return stack_buf;
}

/* Send one command, return the reply slice (valid until next read).
 * -ERR replies are converted here: last_error set, BEAT_ERR_SERVER. */
static beat_status one_slice(beat_client *c, beat_cmd cmd,
                             const char **reply, size_t *rlen) {
    if (!c || c->closed) return BEAT_ERR_CLOSED;
    char stack_buf[4400];
    size_t len = 0;
    const char *line = prepared_line(c, &cmd, stack_buf, &len);
    if (!line) return BEAT_ERR_INVALID_TOKEN;
    int64_t deadline = deadline_of(c);
    beat_status s = send_all(c, line, len, deadline);
    if (s != BEAT_OK) return s;
    s = next_line(c, deadline, reply, rlen);
    if (s != BEAT_OK) return s;
    if (*rlen > 0 && (*reply)[0] == '-') {
        beat_result r;
        return parse_reply(c, *reply, *rlen, cmd.kind, &r);
    }
    return BEAT_OK;
}

static beat_status one_ok(beat_client *c, beat_cmd cmd, const char *want) {
    const char *reply; size_t rlen;
    beat_status s = one_slice(c, cmd, &reply, &rlen);
    if (s != BEAT_OK) return s;
    size_t wl = strlen(want);
    return rlen == wl && memcmp(reply, want, wl) == 0 ? BEAT_OK
                                                       : BEAT_ERR_PROTOCOL;
}
static beat_status one_flag(beat_client *c, beat_cmd cmd, int *flag) {
    const char *reply; size_t rlen;
    beat_status s = one_slice(c, cmd, &reply, &rlen);
    if (s != BEAT_OK) return s;
    if (rlen == 2 && reply[0] == ':' && (reply[1] == '0' || reply[1] == '1')) {
        *flag = reply[1] - '0';
        return BEAT_OK;
    }
    return BEAT_ERR_PROTOCOL;
}
static beat_status one_total(beat_client *c, beat_cmd cmd, int64_t *total) {
    const char *reply; size_t rlen;
    beat_status s = one_slice(c, cmd, &reply, &rlen);
    if (s != BEAT_OK) return s;
    if (rlen > 0 && reply[0] == ':' &&
        parse_i64(reply + 1, rlen - 1, total) == 0)
        return BEAT_OK;
    return BEAT_ERR_PROTOCOL;
}

beat_status beat_pipeline(beat_client *c, const beat_cmd *cmds, size_t n,
                          beat_result *results, size_t *completed) {
    if (completed) *completed = 0;
    if (!c || c->closed) return BEAT_ERR_CLOSED;
    if (n == 0) return BEAT_OK;
    /* Last-pipeline cache: identical shape+args reuses the built
     * bytes (already validated when built). */
    const char *buf = NULL;
    size_t len = 0;
    if (c->pipe_n == n && c->pipe_line) {
        size_t i;
        for (i = 0; i < n; i++) {
            const struct pipe_sig *sg = &c->pipe_sig[i];
            if (sg->kind != cmds[i].kind || sg->num != cmds[i].num ||
                !str_eq(sg->key, cmds[i].key) ||
                !str_eq(sg->value, cmds[i].value))
                break;
        }
        if (i == n) { buf = c->pipe_line; len = c->pipe_len; }
    }
    if (!buf) {
        size_t cap = n * 4400 + 64;
        if (cap > c->wcap) {
            char *nb = realloc(c->wbuf, cap);
            if (!nb) return BEAT_ERR_NOMEM;
            c->wbuf = nb;
            c->wcap = cap;
        }
        len = 0;
        for (size_t i = 0; i < n; i++) {
            long w = format_cmd(&cmds[i], c->wbuf + len);
            if (w < 0) return BEAT_ERR_INVALID_TOKEN; /* nothing sent */
            len += (size_t)w;
        }
        buf = c->wbuf;
        /* Refresh the pipeline cache (best effort). */
        if (n > c->pipe_cap) {
            struct pipe_sig *ns = realloc(c->pipe_sig, n * sizeof(*ns));
            if (ns) {
                for (size_t i = c->pipe_cap; i < n; i++)
                    ns[i] = (struct pipe_sig){ 0, 0, NULL, NULL };
                c->pipe_sig = ns;
                c->pipe_cap = n;
            }
        }
        if (c->pipe_cap >= n) {
            if (len > c->pipe_line_cap) {
                char *nb = realloc(c->pipe_line, len);
                if (nb) { c->pipe_line = nb; c->pipe_line_cap = len; }
            }
            if (c->pipe_line_cap >= len) {
                int ok = 1;
                for (size_t i = 0; i < n && ok; i++) {
                    char *key = dup_str(cmds[i].key);
                    char *value = dup_str(cmds[i].value);
                    if ((cmds[i].key && !key) || (cmds[i].value && !value)) {
                        free(key); free(value); ok = 0; break;
                    }
                    free(c->pipe_sig[i].key);
                    free(c->pipe_sig[i].value);
                    c->pipe_sig[i] = (struct pipe_sig){
                        cmds[i].kind, cmds[i].num, key, value };
                }
                if (ok) {
                    memcpy(c->pipe_line, buf, len);
                    c->pipe_len = len;
                    c->pipe_n = n;
                } else {
                    c->pipe_n = 0;
                }
            }
        }
    }
    int64_t deadline = deadline_of(c);
    beat_status s = send_all(c, buf, len, deadline);
    if (s != BEAT_OK) return s;
    for (size_t i = 0; i < n; i++) {
        const char *reply;
        size_t rlen;
        s = next_line(c, deadline, &reply, &rlen);
        if (s != BEAT_OK) return s; /* results[0..*completed) valid */
        parse_reply(c, reply, rlen, cmds[i].kind, &results[i]);
        if (completed) *completed = i + 1;
    }
    return BEAT_OK;
}

#ifdef BEAT_WITH_TLS
static beat_status tls_handshake(beat_client *c, int64_t deadline) {
    SSL_CTX *ctx = SSL_CTX_new(TLS_client_method());
    if (!ctx) return BEAT_ERR_TLS;
    c->ssl_ctx = ctx;
    SSL_CTX_set_min_proto_version(ctx, TLS1_2_VERSION);
    if (c->tls_insecure) {
        SSL_CTX_set_verify(ctx, SSL_VERIFY_NONE, NULL);
    } else {
        SSL_CTX_set_verify(ctx, SSL_VERIFY_PEER, NULL);
        int ok = c->tls_ca
            ? SSL_CTX_load_verify_locations(ctx, c->tls_ca, NULL)
            : SSL_CTX_set_default_verify_paths(ctx);
        if (!ok) goto tls_fail;
    }
    if ((c->tls_cert == NULL) != (c->tls_key == NULL)) goto tls_fail;
    if (c->tls_cert) {
        if (SSL_CTX_use_certificate_chain_file(ctx, c->tls_cert) != 1) goto tls_fail;
        if (SSL_CTX_use_PrivateKey_file(ctx, c->tls_key, SSL_FILETYPE_PEM) != 1) goto tls_fail;
        if (SSL_CTX_check_private_key(ctx) != 1) goto tls_fail;
    }
    SSL *ssl = SSL_new(ctx);
    if (!ssl) goto tls_fail;
    c->ssl = ssl;
    const char *name = c->tls_server_name ? c->tls_server_name : c->host;
    SSL_set_tlsext_host_name(ssl, name); /* SNI */
    if (!c->tls_insecure) {
        SSL_set1_host(ssl, name);
        SSL_set_hostflags(ssl, X509_CHECK_FLAG_NO_PARTIAL_WILDCARDS);
    }
    if (SSL_set_fd(ssl, c->fd) != 1) goto tls_fail;
    for (;;) {
        int r = SSL_connect(ssl);
        if (r == 1) return BEAT_OK;
        int e = SSL_get_error(ssl, r);
        if (e == SSL_ERROR_WANT_READ || e == SSL_ERROR_WANT_WRITE) {
            beat_status s = wait_ready(c, e == SSL_ERROR_WANT_READ ? POLLIN : POLLOUT, deadline);
            if (s == BEAT_ERR_TIMEOUT) {
                c->closed = 1;
                close_transport(c);
                return BEAT_ERR_TIMEOUT;
            }
            if (s != BEAT_OK) goto tls_fail;
            continue;
        }
        goto tls_fail;
    }
tls_fail: {
        unsigned long err = ERR_get_error();
        if (err) {
            snprintf(c->last_error, sizeof(c->last_error), "%s",
                     ERR_reason_error_string(err));
        }
        c->closed = 1;
        close_transport(c);
        return BEAT_ERR_TLS;
    }
}
#endif /* BEAT_WITH_TLS */

static beat_status dial_into(beat_client *c) {
    char port_str[16];
    snprintf(port_str, sizeof(port_str), "%d", c->port);
    struct addrinfo hints = { .ai_family = AF_UNSPEC, .ai_socktype = SOCK_STREAM };
    struct addrinfo *addrs = NULL;
    if (getaddrinfo(c->host, port_str, &hints, &addrs) != 0) return BEAT_ERR_IO;
    beat_status status = BEAT_ERR_IO;
    int64_t deadline = deadline_of(c);
    for (struct addrinfo *ai = addrs; ai; ai = ai->ai_next) {
        int fd = socket(ai->ai_family, ai->ai_socktype, ai->ai_protocol);
        if (fd < 0) continue;
        int flags = fcntl(fd, F_GETFL, 0);
        fcntl(fd, F_SETFL, flags | O_NONBLOCK);
        int r = connect(fd, ai->ai_addr, ai->ai_addrlen);
        if (r != 0 && errno == EINPROGRESS) {
            c->fd = fd;
            status = wait_ready(c, POLLOUT, deadline);
            if (status == BEAT_OK) {
                int err = 0; socklen_t elen = sizeof(err);
                if (getsockopt(fd, SOL_SOCKET, SO_ERROR, &err, &elen) != 0 || err != 0)
                    status = BEAT_ERR_IO;
            }
            if (status != BEAT_OK) { close(fd); c->fd = -1; continue; }
        } else if (r != 0) {
            close(fd);
            status = BEAT_ERR_IO;
            continue;
        } else {
            c->fd = fd;
        }
        status = BEAT_OK;
        break;
    }
    freeaddrinfo(addrs);
    if (status != BEAT_OK) { c->closed = 1; return status; }
    int one = 1;
    setsockopt(c->fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
    if (!c->has_tls) {
        /* Blocking fd + SO_RCVTIMEO/SNDTIMEO: one send + one recv
         * per op, no poll wakeup (the Go SDK's blocking-fd fast
         * path). TLS keeps the nonblocking fd SSL_* expects. */
        int flags = fcntl(c->fd, F_GETFL, 0);
        fcntl(c->fd, F_SETFL, flags & ~O_NONBLOCK);
        struct timeval tv = { c->timeout_ms / 1000,
                              (c->timeout_ms % 1000) * 1000 };
        setsockopt(c->fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
        setsockopt(c->fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
    }
    c->rlen = 0;
    c->roff = 0;
    c->spill_len = 0;
    c->spill_off = 0;
    c->closed = 0;
    if (c->has_tls) {
#ifdef BEAT_WITH_TLS
        return tls_handshake(c, deadline);
#else
        c->closed = 1;
        close_transport(c);
        return BEAT_ERR_TLS; /* built without BEAT_WITH_TLS */
#endif
    }
    return BEAT_OK;
}

static beat_status dial_with_backoff(beat_client *c, const beat_backoff *policy) {
    beat_backoff b = backoff_normalized(policy);
    beat_status s = BEAT_ERR_IO;
    for (int attempt = 1; attempt <= b.max_attempts; attempt++) {
        s = dial_into(c);
        if (s == BEAT_OK) return BEAT_OK;
        if (attempt == b.max_attempts || !beat_dial_retryable(s)) return s;
        sleep_ms(backoff_delay_ms(&b, attempt));
    }
    return s;
}

static beat_status client_alloc(const char *host, int port, int timeout_ms,
                                const beat_tls_options *tls, beat_client **out) {
    beat_client *c = calloc(1, sizeof(*c));
    if (!c) return BEAT_ERR_NOMEM;
    c->fd = -1;
    c->closed = 1;
    c->timeout_ms = timeout_ms;
    c->port = port;
    c->host = dup_str(host);
    if (tls) {
        c->has_tls = 1;
        c->tls_ca = dup_str(tls->ca_file);
        c->tls_cert = dup_str(tls->cert_file);
        c->tls_key = dup_str(tls->key_file);
        c->tls_server_name = dup_str(tls->server_name);
        c->tls_insecure = tls->insecure_skip_verify;
    }
    if (!c->host) { beat_close(c); return BEAT_ERR_NOMEM; }
    *out = c;
    return BEAT_OK;
}

beat_status beat_connect_ex(const char *host, int port, int timeout_ms,
                            const beat_tls_options *tls,
                            const beat_backoff *backoff,
                            beat_client **out) {
    *out = NULL;
    beat_client *c = NULL;
    beat_status s = client_alloc(host, port, timeout_ms, tls, &c);
    if (s != BEAT_OK) return s;
    s = dial_with_backoff(c, backoff);
    if (s != BEAT_OK) { beat_close(c); return s; }
    *out = c;
    return BEAT_OK;
}

beat_status beat_connect(const char *host, int port, int timeout_ms, beat_client **out) {
    return beat_connect_ex(host, port, timeout_ms, NULL, NULL, out);
}

beat_status beat_connect_retry(const char *host, int port, int timeout_ms,
                               const beat_backoff *backoff, beat_client **out) {
    return beat_connect_ex(host, port, timeout_ms, NULL, backoff, out);
}

beat_status beat_connect_tls(const char *host, int port, int timeout_ms,
                             const beat_tls_options *tls, beat_client **out) {
    return beat_connect_ex(host, port, timeout_ms, tls, NULL, out);
}

beat_status beat_reconnect(beat_client *c, const beat_backoff *backoff) {
    if (!c || !c->host) return BEAT_ERR_CLOSED;
    close_transport(c);
    c->closed = 1;
    c->rlen = 0;
    c->roff = 0;
    c->spill_len = 0;
    c->spill_off = 0;
    c->last_error[0] = '\0';
    return dial_with_backoff(c, backoff);
}

void beat_close(beat_client *c) {
    if (!c) return;
    if (!c->closed && c->fd >= 0) {
        /* QUIT has no reply (docs/protocol.md); send and close. */
        send_all(c, "QUIT\n", 5, deadline_of(c));
    }
    close_transport(c);
    free(c->spill);
    free(c->wbuf);
    for (int i = 0; i < BEAT_CMD_KINDS; i++)
        free(c->prep[i].line); /* key/value live inside the block */
    for (size_t i = 0; i < c->pipe_cap; i++) {
        free(c->pipe_sig[i].key);
        free(c->pipe_sig[i].value);
    }
    free(c->pipe_sig);
    free(c->pipe_line);
    free(c->host);
    free(c->tls_ca);
    free(c->tls_cert);
    free(c->tls_key);
    free(c->tls_server_name);
    free(c);
}

const char *beat_last_error(beat_client *c) { return c ? c->last_error : ""; }
int beat_is_closed(beat_client *c) { return !c || c->closed; }
void beat_set_timeout(beat_client *c, int timeout_ms) {
    if (!c) return;
    c->timeout_ms = timeout_ms;
    if (c->fd >= 0 && !c->has_tls) {
        struct timeval tv = { timeout_ms / 1000, (timeout_ms % 1000) * 1000 };
        setsockopt(c->fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
        setsockopt(c->fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
    }
}

beat_status beat_ping(beat_client *c) {
    return one_ok(c, beat_cmd_ping(), "+PONG");
}
beat_status beat_get(beat_client *c, const char *key, char *buf, size_t buf_len, int *found) {
    const char *reply; size_t rlen;
    beat_status s = one_slice(c, beat_cmd_get(key), &reply, &rlen);
    if (s != BEAT_OK) return s;
    if (rlen == 3 && memcmp(reply, "$-1", 3) == 0) { *found = 0; return BEAT_OK; }
    if (rlen == 0 || reply[0] != '$' || rlen - 1 > 4096)
        return BEAT_ERR_PROTOCOL;
    *found = 1;
    if (buf_len < rlen) return BEAT_ERR_PROTOCOL; /* value + NUL */
    memcpy(buf, reply + 1, rlen - 1);
    buf[rlen - 1] = '\0';
    return BEAT_OK;
}
beat_status beat_set(beat_client *c, const char *key, const char *value) {
    return one_ok(c, beat_cmd_set(key, value), "+OK");
}
beat_status beat_del(beat_client *c, const char *key, int *existed) {
    return one_flag(c, beat_cmd_del(key), existed);
}
beat_status beat_incr(beat_client *c, const char *key, int64_t *total) {
    return one_total(c, beat_cmd_incr(key), total);
}
beat_status beat_incrby(beat_client *c, const char *key, int64_t delta, int64_t *total) {
    return one_total(c, beat_cmd_incrby(key, delta), total);
}
beat_status beat_decr(beat_client *c, const char *key, int64_t delta, int64_t *total) {
    return one_total(c, beat_cmd_decr(key, delta), total);
}
beat_status beat_addset(beat_client *c, const char *key, const char *member) {
    return one_ok(c, beat_cmd_addset(key, member), "+OK");
}
beat_status beat_hasset(beat_client *c, const char *key, const char *member, int *present) {
    return one_flag(c, beat_cmd_hasset(key, member), present);
}
beat_status beat_delset(beat_client *c, const char *key, const char *member, int *removed) {
    return one_flag(c, beat_cmd_delset(key, member), removed);
}
beat_status beat_card(beat_client *c, const char *key, int64_t *count) {
    return one_total(c, beat_cmd_card(key), count);
}
beat_status beat_expire(beat_client *c, const char *key, int64_t seconds, int *existed) {
    return one_flag(c, beat_cmd_expire(key, seconds), existed);
}
beat_status beat_ttl(beat_client *c, const char *key, int64_t *seconds) {
    return one_total(c, beat_cmd_ttl(key), seconds);
}
beat_status beat_publish(beat_client *c, const char *channel, const char *message,
                         int64_t *queued) {
    int64_t n = 0;
    beat_status s = one_total(c, beat_cmd_publish(channel, message), &n);
    if (s == BEAT_OK && queued) *queued = n;
    return s;
}

beat_status beat_members(beat_client *c, const char *key,
                         beat_member_cb cb, void *ctx, int64_t *count) {
    if (!c || c->closed) return BEAT_ERR_CLOSED;
    char stack_buf[4400];
    size_t len = 0;
    /* MEMBERS is not a pipeline kind; format directly. */
    long klen = token_len(key, 256);
    if (klen < 0) return BEAT_ERR_INVALID_TOKEN;
    memcpy(stack_buf, "MEMBERS ", 8);
    memcpy(stack_buf + 8, key, (size_t)klen);
    len = 8 + (size_t)klen;
    stack_buf[len++] = '\n';
    int64_t deadline = deadline_of(c);
    beat_status s = send_all(c, stack_buf, len, deadline);
    if (s != BEAT_OK) return s;
    const char *line;
    size_t llen;
    s = next_line(c, deadline, &line, &llen);
    if (s != BEAT_OK) return s;
    if (llen > 0 && line[0] == '-') {
        beat_result r;
        return parse_reply(c, line, llen, BEAT_CMD_CARD, &r);
    }
    int64_t n = 0;
    if (llen == 0 || line[0] != '*' || parse_i64(line + 1, llen - 1, &n) != 0 || n < 0)
        return BEAT_ERR_PROTOCOL;
    if (count) *count = n;
    int stop = 0;
    for (int64_t i = 0; i < n; i++) {
        s = next_line(c, deadline, &line, &llen);
        if (s != BEAT_OK) return s;
        if (llen == 0 || line[0] != '$' || llen - 1 > 256)
            return BEAT_ERR_PROTOCOL;
        if (cb && !stop) {
            char member[257];
            memcpy(member, line + 1, llen - 1);
            member[llen - 1] = '\0';
            if (cb(ctx, member) != 0) stop = 1;
        }
    }
    return BEAT_OK;
}

/* ---------- connection pool ---------- */

struct beat_pool {
    pthread_mutex_t mu;
    pthread_cond_t cond; /* CLOCK_MONOTONIC */
    beat_client **idle;
    size_t size;
    size_t idle_n;
    size_t out_n;        /* checked out (including slots being dialed) */
    int destroying;
    int ping_on_acquire;
    char *host;
    int port;
    int timeout_ms;
    int has_tls;
    beat_tls_options tls; /* strings owned below */
    char *tls_ca, *tls_cert, *tls_key, *tls_server_name;
};

beat_status beat_pool_create_ex(const char *host, int port, int timeout_ms,
                                size_t size, const beat_tls_options *tls,
                                beat_pool **out) {
    *out = NULL;
    if (size == 0) size = 8;
    beat_pool *p = calloc(1, sizeof(*p));
    if (!p) return BEAT_ERR_NOMEM;
    p->idle = calloc(size, sizeof(*p->idle));
    p->host = dup_str(host);
    if (!p->idle || !p->host) {
        free(p->idle); free(p->host); free(p);
        return BEAT_ERR_NOMEM;
    }
    p->size = size;
    p->port = port;
    p->timeout_ms = timeout_ms;
    if (tls) {
        p->has_tls = 1;
        p->tls_ca = dup_str(tls->ca_file);
        p->tls_cert = dup_str(tls->cert_file);
        p->tls_key = dup_str(tls->key_file);
        p->tls_server_name = dup_str(tls->server_name);
        p->tls.ca_file = p->tls_ca;
        p->tls.cert_file = p->tls_cert;
        p->tls.key_file = p->tls_key;
        p->tls.server_name = p->tls_server_name;
        p->tls.insecure_skip_verify = tls->insecure_skip_verify;
    }
    pthread_mutex_init(&p->mu, NULL);
    pthread_condattr_t attr;
    pthread_condattr_init(&attr);
    pthread_condattr_setclock(&attr, CLOCK_MONOTONIC);
    pthread_cond_init(&p->cond, &attr);
    pthread_condattr_destroy(&attr);
    *out = p;
    return BEAT_OK;
}

beat_status beat_pool_create(const char *host, int port, int timeout_ms,
                             size_t size, beat_pool **out) {
    return beat_pool_create_ex(host, port, timeout_ms, size, NULL, out);
}

static void pool_free(beat_pool *p) {
    pthread_mutex_destroy(&p->mu);
    pthread_cond_destroy(&p->cond);
    free(p->idle);
    free(p->host);
    free(p->tls_ca);
    free(p->tls_cert);
    free(p->tls_key);
    free(p->tls_server_name);
    free(p);
}

static beat_status pool_dial(beat_pool *p, beat_client **out) {
    beat_client *c = NULL;
    beat_status s = beat_connect_ex(p->host, p->port, p->timeout_ms,
                                    p->has_tls ? &p->tls : NULL, NULL, &c);
    if (s != BEAT_OK) {
        pthread_mutex_lock(&p->mu);
        p->out_n--;
        pthread_cond_signal(&p->cond);
        pthread_mutex_unlock(&p->mu);
        return s;
    }
    *out = c;
    return BEAT_OK;
}

beat_status beat_pool_acquire(beat_pool *p, int wait_ms, beat_client **out) {
    *out = NULL;
    int64_t deadline = wait_ms > 0 ? now_ms() + wait_ms : -1;
    pthread_mutex_lock(&p->mu);
    for (;;) {
        if (p->destroying) {
            pthread_mutex_unlock(&p->mu);
            return BEAT_ERR_CLOSED;
        }
        if (p->idle_n > 0) {
            beat_client *c = p->idle[--p->idle_n];
            p->out_n++;
            int ping = p->ping_on_acquire;
            pthread_mutex_unlock(&p->mu);
            if (beat_is_closed(c) || (ping && beat_ping(c) != BEAT_OK)) {
                beat_close(c);
                return pool_dial(p, out);
            }
            *out = c;
            return BEAT_OK;
        }
        if (p->out_n < p->size) {
            p->out_n++; /* reserve slot, dial without the lock */
            pthread_mutex_unlock(&p->mu);
            return pool_dial(p, out);
        }
        if (wait_ms == 0) {
            pthread_mutex_unlock(&p->mu);
            return BEAT_ERR_POOL_EXHAUSTED;
        }
        if (wait_ms < 0) {
            pthread_cond_wait(&p->cond, &p->mu);
        } else {
            int64_t left = deadline - now_ms();
            if (left <= 0) {
                pthread_mutex_unlock(&p->mu);
                return BEAT_ERR_TIMEOUT;
            }
            struct timespec ts;
            clock_gettime(CLOCK_MONOTONIC, &ts);
            ts.tv_sec += left / 1000;
            ts.tv_nsec += (long)(left % 1000) * 1000000L;
            if (ts.tv_nsec >= 1000000000L) { ts.tv_sec++; ts.tv_nsec -= 1000000000L; }
            pthread_cond_timedwait(&p->cond, &p->mu, &ts);
        }
    }
}

void beat_pool_release(beat_pool *p, beat_client *c) {
    if (!p || !c) return;
    pthread_mutex_lock(&p->mu);
    p->out_n--;
    int discard = p->destroying || beat_is_closed(c);
    int free_pool = p->destroying && p->out_n == 0;
    if (!discard) p->idle[p->idle_n++] = c;
    pthread_cond_signal(&p->cond);
    pthread_mutex_unlock(&p->mu);
    if (discard) beat_close(c);
    if (free_pool) pool_free(p);
}

void beat_pool_set_ping_on_acquire(beat_pool *p, int on) {
    pthread_mutex_lock(&p->mu);
    p->ping_on_acquire = on;
    pthread_mutex_unlock(&p->mu);
}

size_t beat_pool_size(beat_pool *p) { return p->size; }

size_t beat_pool_idle(beat_pool *p) {
    pthread_mutex_lock(&p->mu);
    size_t n = p->idle_n;
    pthread_mutex_unlock(&p->mu);
    return n;
}

void beat_pool_destroy(beat_pool *p) {
    if (!p) return;
    pthread_mutex_lock(&p->mu);
    p->destroying = 1;
    size_t n = p->idle_n;
    beat_client **idle = p->idle;
    p->idle_n = 0;
    int free_pool = p->out_n == 0;
    pthread_cond_broadcast(&p->cond);
    pthread_mutex_unlock(&p->mu);
    for (size_t i = 0; i < n; i++) beat_close(idle[i]);
    if (free_pool) pool_free(p);
    /* else: last beat_pool_release frees the pool */
}
