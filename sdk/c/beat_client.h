/* beat-erlang C client SDK. Protocol: docs/sdk.md.
 * One connection per client; not thread-safe (one client per thread).
 * No hidden retries: a failed write may or may not have applied. */
#ifndef BEAT_CLIENT_H
#define BEAT_CLIENT_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct beat_client beat_client;

typedef enum {
    BEAT_OK = 0,
    BEAT_ERR_INVALID_TOKEN, /* key/value/member not printable ASCII 0x21..0x7e, 1..256 bytes */
    BEAT_ERR_SERVER,        /* server replied -ERR; see beat_last_error() */
    BEAT_ERR_IO,            /* connect/send/recv failure; connection is dead */
    BEAT_ERR_TIMEOUT,
    BEAT_ERR_CLOSED,
    BEAT_ERR_NOMEM,
    BEAT_ERR_PROTOCOL       /* reply did not match the spec */
} beat_status;

/* timeout_ms applies to connect and to each operation (0 = no timeout). */
beat_status beat_connect(const char *host, int port, int timeout_ms, beat_client **out);
void beat_close(beat_client *c); /* sends QUIT best-effort, frees c */
const char *beat_last_error(beat_client *c); /* server -ERR message, or "" */

beat_status beat_ping(beat_client *c);
/* On BEAT_OK: *found=1 and value copied to buf (NUL-terminated), or
 * *found=0 when missing. buf must hold 257 bytes. */
beat_status beat_get(beat_client *c, const char *key, char *buf, size_t buf_len, int *found);
beat_status beat_set(beat_client *c, const char *key, const char *value);
beat_status beat_del(beat_client *c, const char *key, int *existed);
beat_status beat_incr(beat_client *c, const char *key, int64_t *total);
beat_status beat_addset(beat_client *c, const char *key, const char *member);
beat_status beat_hasset(beat_client *c, const char *key, const char *member, int *present);

/* Pipelining: send N commands in one write, read N replies in order. */
typedef enum { BEAT_CMD_PING, BEAT_CMD_GET, BEAT_CMD_SET, BEAT_CMD_DEL,
               BEAT_CMD_INCR, BEAT_CMD_ADDSET, BEAT_CMD_HASSET } beat_cmd_kind;
typedef struct {
    beat_cmd_kind kind;
    const char *key;    /* NULL for PING */
    const char *value;  /* SET value / ADDSET+HASSET member, else NULL */
} beat_cmd;
typedef struct {
    beat_status status; /* per-command outcome */
    int found;          /* GET/DEL/HASSET */
    int64_t total;      /* INCR */
    char value[257];    /* GET value when found */
} beat_result;
/* Returns BEAT_OK when every reply was read (check per-command status),
 * or an IO/timeout status with results[0..*completed) filled. */
beat_status beat_pipeline(beat_client *c, const beat_cmd *cmds, size_t n,
                          beat_result *results, size_t *completed);

#ifdef __cplusplus
}
#endif
#endif
