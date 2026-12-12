/* beat-erlang C client. See beat_client.h and docs/sdk.md.
 * POSIX sockets; optional OpenSSL mTLS with -DBEAT_WITH_TLS;
 * pool uses pthreads (-lpthread). */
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
#include <time.h>
#include <unistd.h>

#ifdef BEAT_WITH_TLS
#include <openssl/err.h>
#include <openssl/ssl.h>
#include <openssl/x509v3.h>
#endif

struct beat_client {
    int fd;
    int timeout_ms;
    int closed;
    char rbuf[8192 + 512];
    size_t rlen; /* bytes buffered, may hold partial/next reply */
    size_t roff; /* start of unconsumed bytes in rbuf */
    char *wbuf;  /* reused pipeline write buffer */
    size_t wcap;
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

/* Sleep after failed attempt n (1-based), with jitter. */
static int backoff_delay_ms(const beat_backoff *b, int n) {
    double d = b->initial_ms;
    for (int i = 1; i < n; i++) {
        d *= b->multiplier;
        if (d >= b->max_ms) { d = b->max_ms; break; }
    }
    if (d > b->max_ms) d = b->max_ms;
    if (b->jitter > 0) {
        /* splitmix64 over time+pid: no global rand state to race on. */
        static _Atomic uint64_t counter;
        uint64_t z = (uint64_t)now_ms() * 0x9E3779B97F4A7C15ull
                   ^ ((uint64_t)getpid() << 32)
                   ^ (++counter * 0xBF58476D1CE4E5B9ull);
        z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ull;
        z = (z ^ (z >> 27)) * 0x94D049BB133111EBull;
        z = z ^ (z >> 31);
        double frac = (double)(z >> 11) / (double)(1ull << 53); /* [0,1) */
        d *= 1.0 - b->jitter + 2.0 * b->jitter * frac;
    }
    return d < 1 ? 1 : (int)d;
}

static void sleep_ms(int ms) {
    struct timespec ts = { ms / 1000, (long)(ms % 1000) * 1000000L };
    while (nanosleep(&ts, &ts) != 0 && errno == EINTR) { }
}

static int valid_token(const char *t) {
    if (!t) return 0;
    size_t n = strlen(t);
    if (n == 0 || n > 256) return 0;
    for (size_t i = 0; i < n; i++) {
        unsigned char ch = (unsigned char)t[i];
        if (ch < 0x21 || ch > 0x7e) return 0;
    }
    return 1;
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

/* Wait until fd is ready for `events` or deadline passes.
 * Does not close anything; callers decide (connect vs operation). */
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
    return c->timeout_ms > 0 ? now_ms() + c->timeout_ms : -1;
}

/* One transport write. Returns BEAT_OK with *sent > 0, or a failure
 * status (connection already marked dead). */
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
    for (;;) {
        ssize_t n = send(c->fd, buf, len, MSG_NOSIGNAL);
        if (n > 0) { *sent = (size_t)n; return BEAT_OK; }
        if (n < 0 && errno == EINTR) continue;
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            beat_status s = wait_ready(c, POLLOUT, deadline);
            if (s == BEAT_ERR_TIMEOUT) return fail_timeout(c);
            if (s != BEAT_OK) return fail_io(c);
            continue;
        }
        return fail_io(c);
    }
}

/* One transport read. BEAT_OK with *got > 0, or a failure status. */
static beat_status io_read(beat_client *c, char *buf, size_t len,
                           int64_t deadline, size_t *got) {
#ifdef BEAT_WITH_TLS
    if (c->ssl) {
        /* Buffered plaintext first: SSL_pending bytes must not wait
         * for poll on the raw fd. */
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
            return fail_io(c); /* ZERO_RETURN (server closed) or error */
        }
    }
#endif
    for (;;) {
        ssize_t n = recv(c->fd, buf, len, 0);
        if (n > 0) { *got = (size_t)n; return BEAT_OK; }
        if (n == 0) return fail_io(c); /* server closed */
        if (errno == EINTR) continue;
        if (errno == EAGAIN || errno == EWOULDBLOCK) {
            beat_status s = wait_ready(c, POLLIN, deadline);
            if (s == BEAT_ERR_TIMEOUT) return fail_timeout(c);
            if (s != BEAT_OK) return fail_io(c);
            continue;
        }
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

/* Read one \n-terminated reply line into out (without \n, NUL-terminated).
 * Leftover bytes stay buffered for the next reply (pipelining). */
static beat_status read_line(beat_client *c, char *out, size_t out_len, int64_t deadline) {
    for (;;) {
        char *nl = memchr(c->rbuf + c->roff, '\n', c->rlen - c->roff);
        if (nl) {
            size_t line_len = (size_t)(nl - (c->rbuf + c->roff));
            if (line_len >= out_len) return BEAT_ERR_PROTOCOL;
            memcpy(out, c->rbuf + c->roff, line_len);
            out[line_len] = '\0';
            if (line_len > 0 && out[line_len - 1] == '\r') out[line_len - 1] = '\0';
            c->roff += line_len + 1;
            if (c->roff == c->rlen) { c->roff = 0; c->rlen = 0; }
            return BEAT_OK;
        }
        if (c->roff > 0) { /* compact once, only when no full line */
            memmove(c->rbuf, c->rbuf + c->roff, c->rlen - c->roff);
            c->rlen -= c->roff;
            c->roff = 0;
        }
        if (c->rlen == sizeof(c->rbuf)) return BEAT_ERR_PROTOCOL;
        size_t got = 0;
        beat_status s = io_read(c, c->rbuf + c->rlen,
                                sizeof(c->rbuf) - c->rlen, deadline, &got);
        if (s != BEAT_OK) return s;
        c->rlen += got;
    }
}

/* Parse one reply line into result. Returns BEAT_OK / SERVER / PROTOCOL. */
static beat_status parse_reply(beat_client *c, const char *line, beat_cmd_kind kind, beat_result *res) {
    memset(res, 0, sizeof(*res));
    if (line[0] == '-') { /* -ERR message */
        snprintf(c->last_error, sizeof(c->last_error), "%.255s",
                 strncmp(line, "-ERR ", 5) == 0 ? line + 5 : line + 1);
        res->status = BEAT_ERR_SERVER;
        return BEAT_ERR_SERVER;
    }
    switch (kind) {
    case BEAT_CMD_PING:
        if (strcmp(line, "+PONG") != 0) goto proto;
        break;
    case BEAT_CMD_SET:
    case BEAT_CMD_ADDSET:
        if (strcmp(line, "+OK") != 0) goto proto;
        break;
    case BEAT_CMD_GET:
        if (strcmp(line, "$-1") == 0) { res->found = 0; break; }
        if (line[0] != '$' || strlen(line + 1) > 256) goto proto;
        res->found = 1;
        strcpy(res->value, line + 1);
        break;
    case BEAT_CMD_DEL:
    case BEAT_CMD_HASSET:
        if (strcmp(line, ":1") == 0) res->found = 1;
        else if (strcmp(line, ":0") == 0) res->found = 0;
        else goto proto;
        break;
    case BEAT_CMD_INCR: {
        if (line[0] != ':') goto proto;
        char *end = NULL;
        long long v = strtoll(line + 1, &end, 10);
        if (!end || *end != '\0') goto proto;
        res->total = (int64_t)v;
        break;
    }
    }
    res->status = BEAT_OK;
    return BEAT_OK;
proto:
    res->status = BEAT_ERR_PROTOCOL;
    return BEAT_ERR_PROTOCOL;
}

/* Format one command line. Returns length or -1 on invalid token. */
static int append_str(char *buf, size_t buf_len, size_t *len, const char *s) {
    size_t n = strlen(s);
    if (*len + n > buf_len) return -1;
    memcpy(buf + *len, s, n);
    *len += n;
    return 0;
}

static int format_cmd(const beat_cmd *cmd, char *buf, size_t buf_len) {
    size_t len = 0;
    const char *verb = NULL;
    int two = 0;
    switch (cmd->kind) {
    case BEAT_CMD_PING: return append_str(buf, buf_len, &len, "PING\n") ? -1 : (int)len;
    case BEAT_CMD_GET: verb = "GET "; break;
    case BEAT_CMD_DEL: verb = "DEL "; break;
    case BEAT_CMD_INCR: verb = "INCR "; break;
    case BEAT_CMD_SET: verb = "SET "; two = 1; break;
    case BEAT_CMD_ADDSET: verb = "ADDSET "; two = 1; break;
    case BEAT_CMD_HASSET: verb = "HASSET "; two = 1; break;
    }
    if (!valid_token(cmd->key) || (two && !valid_token(cmd->value))) return -1;
    if (append_str(buf, buf_len, &len, verb) ||
        append_str(buf, buf_len, &len, cmd->key)) return -1;
    if (two && (append_str(buf, buf_len, &len, " ") ||
                append_str(buf, buf_len, &len, cmd->value))) return -1;
    if (append_str(buf, buf_len, &len, "\n")) return -1;
    return (int)len;
}

beat_status beat_pipeline(beat_client *c, const beat_cmd *cmds, size_t n,
                          beat_result *results, size_t *completed) {
    if (completed) *completed = 0;
    if (!c || c->closed) return BEAT_ERR_CLOSED;
    if (n == 0) return BEAT_OK;
    /* Build the whole pipeline first: invalid token => nothing sent. */
    size_t cap = n * 560 + 64, len = 0;
    if (cap > c->wcap) {
        char *nb = realloc(c->wbuf, cap);
        if (!nb) return BEAT_ERR_NOMEM;
        c->wbuf = nb;
        c->wcap = cap;
    }
    char *buf = c->wbuf;
    for (size_t i = 0; i < n; i++) {
        int w = format_cmd(&cmds[i], buf + len, cap - len);
        if (w < 0) return BEAT_ERR_INVALID_TOKEN;
        len += (size_t)w;
    }
    int64_t deadline = deadline_of(c);
    beat_status s = send_all(c, buf, len, deadline);
    if (s != BEAT_OK) return s;
    char line[1024];
    for (size_t i = 0; i < n; i++) {
        s = read_line(c, line, sizeof(line), deadline);
        if (s != BEAT_OK) return s; /* results[0..*completed) valid */
        parse_reply(c, line, cmds[i].kind, &results[i]);
        if (completed) *completed = i + 1;
    }
    return BEAT_OK;
}

static beat_status one(beat_client *c, beat_cmd cmd, beat_result *res) {
    size_t done = 0;
    beat_status s = beat_pipeline(c, &cmd, 1, res, &done);
    if (s != BEAT_OK) return s;
    return res->status;
}

#ifdef BEAT_WITH_TLS
/* TLS handshake on the connected nonblocking fd. On failure the
 * transport is closed and BEAT_ERR_TLS / BEAT_ERR_TIMEOUT returned;
 * detail lands in last_error. */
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

/* Dial c->host:c->port into c (identity fields already set).
 * On success c->closed=0 and buffers are reset. */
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
    c->rlen = 0;
    c->roff = 0;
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

/* Dial with bounded backoff; retries only dial-retryable failures. */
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
    c->last_error[0] = '\0';
    return dial_with_backoff(c, backoff);
}

void beat_close(beat_client *c) {
    if (!c) return;
    if (!c->closed && c->fd >= 0) {
        send_all(c, "QUIT\n", 5, deadline_of(c));
        char line[64];
        read_line(c, line, sizeof(line), deadline_of(c)); /* +OK, best effort */
    }
    close_transport(c);
    free(c->wbuf);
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
    if (c) c->timeout_ms = timeout_ms;
}

beat_status beat_ping(beat_client *c) {
    beat_result r; return one(c, beat_cmd_ping(), &r);
}
beat_status beat_get(beat_client *c, const char *key, char *buf, size_t buf_len, int *found) {
    beat_result r;
    beat_status s = one(c, beat_cmd_get(key), &r);
    if (s != BEAT_OK) return s;
    *found = r.found;
    if (r.found) {
        if (buf_len < strlen(r.value) + 1) return BEAT_ERR_PROTOCOL;
        strcpy(buf, r.value);
    }
    return BEAT_OK;
}
beat_status beat_set(beat_client *c, const char *key, const char *value) {
    beat_result r; return one(c, beat_cmd_set(key, value), &r);
}
beat_status beat_del(beat_client *c, const char *key, int *existed) {
    beat_result r;
    beat_status s = one(c, beat_cmd_del(key), &r);
    if (s == BEAT_OK) *existed = r.found;
    return s;
}
beat_status beat_incr(beat_client *c, const char *key, int64_t *total) {
    beat_result r;
    beat_status s = one(c, beat_cmd_incr(key), &r);
    if (s == BEAT_OK) *total = r.total;
    return s;
}
beat_status beat_addset(beat_client *c, const char *key, const char *member) {
    beat_result r; return one(c, beat_cmd_addset(key, member), &r);
}
beat_status beat_hasset(beat_client *c, const char *key, const char *member, int *present) {
    beat_result r;
    beat_status s = one(c, beat_cmd_hasset(key, member), &r);
    if (s == BEAT_OK) *present = r.found;
    return s;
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

/* Dial a replacement for a slot already counted in out_n.
 * On failure the slot is returned and waiters woken. */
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
