/* beat-erlang C client. See beat_client.h and docs/sdk.md. POSIX sockets. */
#define _POSIX_C_SOURCE 200809L
#include "beat_client.h"

#include <errno.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <time.h>
#include <unistd.h>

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
};

static int64_t now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (int64_t)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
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

static beat_status fail_io(beat_client *c) {
    c->closed = 1;
    if (c->fd >= 0) { close(c->fd); c->fd = -1; }
    return BEAT_ERR_IO;
}

/* Wait until fd is ready for `events` or deadline passes. */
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
        if (errno != EINTR) return fail_io(c);
    }
}

static beat_status send_all(beat_client *c, const char *buf, size_t len, int64_t deadline) {
    size_t off = 0;
    while (off < len) {
        ssize_t n = send(c->fd, buf + off, len - off, MSG_NOSIGNAL);
        if (n > 0) { off += (size_t)n; continue; }
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            beat_status s = wait_ready(c, POLLOUT, deadline);
            if (s != BEAT_OK) return s == BEAT_ERR_TIMEOUT ? s : fail_io(c);
            continue;
        }
        if (n < 0 && errno == EINTR) continue;
        return fail_io(c);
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
        ssize_t n = recv(c->fd, c->rbuf + c->rlen, sizeof(c->rbuf) - c->rlen, 0);
        if (n > 0) { c->rlen += (size_t)n; continue; }
        if (n == 0) return fail_io(c); /* server closed */
        if (errno == EINTR) continue;
        if (errno == EAGAIN || errno == EWOULDBLOCK) {
            beat_status s = wait_ready(c, POLLIN, deadline);
            if (s != BEAT_OK) return s == BEAT_ERR_TIMEOUT ? s : fail_io(c);
            continue;
        }
        return fail_io(c);
    }
}

static int64_t deadline_of(beat_client *c) {
    return c->timeout_ms > 0 ? now_ms() + c->timeout_ms : -1;
}

/* Parse one reply line into result. Returns BEAT_OK / SERVER / PROTOCOL. */
static beat_status parse_reply(beat_client *c, const char *line, beat_cmd_kind kind, beat_result *res) {
    memset(res, 0, sizeof(*res));
    if (line[0] == '-') { /* -ERR message */
        snprintf(c->last_error, sizeof(c->last_error), "%s",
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

beat_status beat_connect(const char *host, int port, int timeout_ms, beat_client **out) {
    char port_str[16];
    snprintf(port_str, sizeof(port_str), "%d", port);
    struct addrinfo hints = { .ai_family = AF_UNSPEC, .ai_socktype = SOCK_STREAM };
    struct addrinfo *addrs = NULL;
    if (getaddrinfo(host, port_str, &hints, &addrs) != 0) return BEAT_ERR_IO;
    beat_client *c = calloc(1, sizeof(*c));
    if (!c) { freeaddrinfo(addrs); return BEAT_ERR_NOMEM; }
    c->fd = -1;
    c->timeout_ms = timeout_ms;
    beat_status status = BEAT_ERR_IO;
    for (struct addrinfo *ai = addrs; ai; ai = ai->ai_next) {
        int fd = socket(ai->ai_family, ai->ai_socktype, ai->ai_protocol);
        if (fd < 0) continue;
        int flags = fcntl(fd, F_GETFL, 0);
        fcntl(fd, F_SETFL, flags | O_NONBLOCK);
        int r = connect(fd, ai->ai_addr, ai->ai_addrlen);
        if (r != 0 && errno == EINPROGRESS) {
            c->fd = fd;
            status = wait_ready(c, POLLOUT, deadline_of(c));
            if (status == BEAT_OK) {
                int err = 0; socklen_t elen = sizeof(err);
                if (getsockopt(fd, SOL_SOCKET, SO_ERROR, &err, &elen) != 0 || err != 0)
                    status = BEAT_ERR_IO;
            }
            if (status != BEAT_OK) { close(fd); c->fd = -1; continue; }
        } else if (r != 0) {
            close(fd);
            continue;
        } else {
            c->fd = fd;
        }
        status = BEAT_OK;
        break;
    }
    freeaddrinfo(addrs);
    if (status != BEAT_OK) { free(c); return status; }
    int one = 1;
    setsockopt(c->fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
    *out = c;
    return BEAT_OK;
}

void beat_close(beat_client *c) {
    if (!c) return;
    if (!c->closed && c->fd >= 0) {
        send_all(c, "QUIT\n", 5, deadline_of(c));
        char line[64];
        read_line(c, line, sizeof(line), deadline_of(c)); /* +OK, best effort */
        close(c->fd);
    }
    free(c->wbuf);
    free(c);
}

const char *beat_last_error(beat_client *c) { return c ? c->last_error : ""; }
beat_status beat_ping(beat_client *c) {
    beat_result r; return one(c, (beat_cmd){ BEAT_CMD_PING, NULL, NULL }, &r);
}
beat_status beat_get(beat_client *c, const char *key, char *buf, size_t buf_len, int *found) {
    beat_result r;
    beat_status s = one(c, (beat_cmd){ BEAT_CMD_GET, key, NULL }, &r);
    if (s != BEAT_OK) return s;
    *found = r.found;
    if (r.found) {
        if (buf_len < strlen(r.value) + 1) return BEAT_ERR_PROTOCOL;
        strcpy(buf, r.value);
    }
    return BEAT_OK;
}
beat_status beat_set(beat_client *c, const char *key, const char *value) {
    beat_result r; return one(c, (beat_cmd){ BEAT_CMD_SET, key, value }, &r);
}
beat_status beat_del(beat_client *c, const char *key, int *existed) {
    beat_result r;
    beat_status s = one(c, (beat_cmd){ BEAT_CMD_DEL, key, NULL }, &r);
    if (s == BEAT_OK) *existed = r.found;
    return s;
}
beat_status beat_incr(beat_client *c, const char *key, int64_t *total) {
    beat_result r;
    beat_status s = one(c, (beat_cmd){ BEAT_CMD_INCR, key, NULL }, &r);
    if (s == BEAT_OK) *total = r.total;
    return s;
}
beat_status beat_addset(beat_client *c, const char *key, const char *member) {
    beat_result r; return one(c, (beat_cmd){ BEAT_CMD_ADDSET, key, member }, &r);
}
beat_status beat_hasset(beat_client *c, const char *key, const char *member, int *present) {
    beat_result r;
    beat_status s = one(c, (beat_cmd){ BEAT_CMD_HASSET, key, member }, &r);
    if (s == BEAT_OK) *present = r.found;
    return s;
}
