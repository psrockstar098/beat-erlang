/* Tiny epoll mock server for client-overhead isolation: replies
 * canned lines per verb, pipeline-aware. NOT a beat-zig substitute
 * for correctness or server numbers; it exists so raw-vs-SDK client
 * cost can be measured when the shared VM is too loaded for the
 * real server to give a clean signal. Usage: mock_server <port> */
#define _GNU_SOURCE
#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/tcp.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <unistd.h>

typedef struct {
    int fd;
    char in[65536];
    size_t in_len;
    char out[262144];
    size_t out_len, out_off;
} conn;

static const char *reply_for(const char *line, size_t len, size_t *rlen) {
    static const struct { const char *verb, *reply; } map[] = {
        { "PING", "+PONG\n" }, { "SET", "+OK\n" }, { "ADDSET", "+OK\n" },
        { "GET benchmiss", "$-1\n" }, { "GET", "$benchvalue\n" },
        { "DEL", ":1\n" }, { "INCR", ":42\n" }, { "HASSET", ":1\n" },
        { "QUIT", "" },
    };
    for (size_t i = 0; i < sizeof(map) / sizeof(map[0]); i++) {
        size_t vl = strlen(map[i].verb);
        if (len >= vl && memcmp(line, map[i].verb, vl) == 0) {
            *rlen = strlen(map[i].reply);
            return map[i].reply;
        }
    }
    *rlen = 18;
    return "-ERR unknown cmd\n";
}

int main(int argc, char **argv) {
    signal(SIGPIPE, SIG_IGN);
    int port = argc > 1 ? atoi(argv[1]) : 18104;
    int ls = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK, 0);
    int one = 1;
    setsockopt(ls, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
    struct sockaddr_in a = { .sin_family = AF_INET, .sin_port = htons((uint16_t)port) };
    a.sin_addr.s_addr = htonl(INADDR_ANY);
    if (bind(ls, (struct sockaddr *)&a, sizeof(a)) || listen(ls, 4096)) {
        perror("bind/listen");
        return 1;
    }
    int ep = epoll_create1(0);
    struct epoll_event ev = { .events = EPOLLIN, .data.ptr = NULL };
    epoll_ctl(ep, EPOLL_CTL_ADD, ls, &ev);
    printf("mock listening on %d\n", port);
    fflush(stdout);
    struct epoll_event evs[256];
    for (;;) {
        int n = epoll_wait(ep, evs, 256, -1);
        for (int i = 0; i < n; i++) {
            if (!evs[i].data.ptr) {
                for (;;) {
                    int fd = accept4(ls, NULL, NULL, SOCK_NONBLOCK);
                    if (fd < 0) break;
                    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
                    conn *c = calloc(1, sizeof(*c));
                    c->fd = fd;
                    struct epoll_event e = { .events = EPOLLIN, .data.ptr = c };
                    epoll_ctl(ep, EPOLL_CTL_ADD, fd, &e);
                }
                continue;
            }
            conn *c = evs[i].data.ptr;
            int dead = 0;
            if (evs[i].events & EPOLLIN) {
                for (;;) {
                    ssize_t r = recv(c->fd, c->in + c->in_len,
                                     sizeof(c->in) - c->in_len, 0);
                    if (r > 0) { c->in_len += (size_t)r; continue; }
                    if (r == 0) dead = 1;
                    break;
                }
                size_t off = 0;
                char *nl;
                while ((nl = memchr(c->in + off, '\n', c->in_len - off))) {
                    size_t ll = (size_t)(nl - (c->in + off));
                    size_t rlen;
                    const char *rep = reply_for(c->in + off, ll, &rlen);
                    if (c->out_len + rlen < sizeof(c->out)) {
                        memcpy(c->out + c->out_len, rep, rlen);
                        c->out_len += rlen;
                    }
                    off += ll + 1;
                }
                memmove(c->in, c->in + off, c->in_len - off);
                c->in_len -= off;
            }
            while (c->out_off < c->out_len) {
                ssize_t w = send(c->fd, c->out + c->out_off,
                                 c->out_len - c->out_off, MSG_NOSIGNAL);
                if (w > 0) { c->out_off += (size_t)w; continue; }
                break;
            }
            if (c->out_off == c->out_len) c->out_off = c->out_len = 0;
            struct epoll_event e = {
                .events = EPOLLIN | (c->out_len ? EPOLLOUT : 0),
                .data.ptr = c
            };
            epoll_ctl(ep, EPOLL_CTL_MOD, c->fd, &e);
            if (dead) {
                epoll_ctl(ep, EPOLL_CTL_DEL, c->fd, NULL);
                close(c->fd);
                free(c);
            }
        }
    }
}
