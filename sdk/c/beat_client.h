/* beat-erlang C client SDK. Protocol + patterns: docs/sdk.md and
 * docs/protocol.md. One connection per client; a client is not
 * thread-safe (one per thread, or check clients out of a beat_pool).
 * No hidden retries: a failed write may or may not have applied.
 * Reconnect is explicit and opt-in (beat_reconnect /
 * beat_connect_retry) and retries only dialing, never an operation.
 *
 * Plain TCP build has no dependencies:
 *   cc -O2 your.c beat_client.c
 * mTLS (beat_connect_tls / beat_tls_options) needs OpenSSL:
 *   cc -O2 -DBEAT_WITH_TLS your.c beat_client.c -lssl -lcrypto -lpthread
 * Pooling (beat_pool) needs -lpthread.
 *
 * Tokens: keys/channels/members/fields are printable ASCII
 * 0x21..0x7e, 1..256 bytes; v1 SET values and PUBLISH messages
 * 1..4096 bytes (HELLO 2 lifts values/messages to 0..1MiB binary).
 * The client validates locally and sends nothing on a bad token. */
#ifndef BEAT_CLIENT_H
#define BEAT_CLIENT_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct beat_client beat_client;
typedef struct beat_pool beat_pool;

/* Error taxonomy, in lockstep with the Go SDK (docs/sdk.md parity
 * table). Values are append-only; existing values never change. */
typedef enum {
    BEAT_OK = 0,
    BEAT_ERR_INVALID_TOKEN, /* key/value/member not printable ASCII, or over its byte cap */
    BEAT_ERR_SERVER,        /* server replied -ERR; see beat_last_error() */
    BEAT_ERR_IO,            /* connect/send/recv failure; connection is dead */
    BEAT_ERR_TIMEOUT,
    BEAT_ERR_CLOSED,        /* local client/pool closed */
    BEAT_ERR_NOMEM,
    BEAT_ERR_PROTOCOL,      /* reply did not match the spec */
    BEAT_ERR_POOL_EXHAUSTED,/* beat_pool_acquire with wait_ms=0, none free */
    BEAT_ERR_TLS            /* TLS setup/handshake/verify failure */
} beat_status;

/* Stable token for a status: "ok", "invalid_token", "server", "io",
 * "timeout", "closed", "nomem", "protocol", "pool_exhausted", "tls".
 * Same strings as Go beat.ErrorKind.String(). */
const char *beat_status_str(beat_status s);
/* 1 when a connect failure is worth redialing after backoff
 * (BEAT_ERR_IO / BEAT_ERR_TIMEOUT). Never a reason to replay a write. */
int beat_dial_retryable(beat_status s);

/* Bounded exponential backoff for dialing only. Zero struct = single
 * attempt, no retry. beat_backoff_default(): 5 attempts, 100ms
 * doubling to a 5s cap, +/-25% jitter. */
typedef struct {
    int max_attempts;   /* total dial attempts; <=1 = no retry */
    int initial_ms;     /* first sleep (default 100 when retrying) */
    int max_ms;         /* sleep cap (default 5000 when retrying) */
    double multiplier;  /* growth per attempt (default 2) */
    double jitter;      /* 0..1 randomization fraction */
} beat_backoff;
beat_backoff beat_backoff_default(void);

/* mTLS options (needs BEAT_WITH_TLS build; without it, passing TLS
 * options returns BEAT_ERR_TLS). Server requires a client cert when
 * started with --tls-cert/--tls-key/--tls-ca. */
typedef struct {
    const char *ca_file;     /* CA bundle to verify server; NULL = system defaults */
    const char *cert_file;   /* client certificate (with key_file) */
    const char *key_file;    /* client private key (with cert_file) */
    const char *server_name; /* SNI + hostname verify; NULL = host */
    int insecure_skip_verify;/* 1 = do not verify server cert (dangerous) */
} beat_tls_options;

/* timeout_ms applies to connect and to each operation (0 = no timeout).
 * beat_connect_ex is the unified form: tls and/or backoff may be NULL.
 * beat_connect_retry retries dialing per backoff; beat_connect_tls is
 * mTLS with a single attempt. */
beat_status beat_connect(const char *host, int port, int timeout_ms, beat_client **out);
beat_status beat_connect_ex(const char *host, int port, int timeout_ms,
                            const beat_tls_options *tls,
                            const beat_backoff *backoff,
                            beat_client **out);
beat_status beat_connect_retry(const char *host, int port, int timeout_ms,
                               const beat_backoff *backoff, beat_client **out);
beat_status beat_connect_tls(const char *host, int port, int timeout_ms,
                             const beat_tls_options *tls, beat_client **out);
/* Redial a broken client in place (same host/port/timeout/TLS it was
 * connected with), bounded by backoff (NULL = single attempt). Does
 * not replay the failed operation: re-issuing is the caller's call
 * (idempotent SET/GET yes; INCR/DEL need a check first). On failure
 * the client stays closed and beat_reconnect may be called again. */
beat_status beat_reconnect(beat_client *c, const beat_backoff *backoff);
void beat_close(beat_client *c); /* sends QUIT best-effort, frees c */
const char *beat_last_error(beat_client *c); /* server -ERR message, or "" */
int beat_is_closed(beat_client *c); /* 1 after IO/timeout failure or close */
/* Change the per-operation timeout (deadline pattern: set a short
 * timeout before a call that must not block, restore after).
 * 0 = no timeout. Takes effect on the next operation. */
void beat_set_timeout(beat_client *c, int timeout_ms);

beat_status beat_ping(beat_client *c);
/* On BEAT_OK: *found=1 and value copied to buf (NUL-terminated), or
 * *found=0 when missing. buf must hold 4097 bytes for a max-size
 * value; a smaller buf that cannot hold the value returns
 * BEAT_ERR_PROTOCOL (the reply was consumed; connection stays open). */
beat_status beat_get(beat_client *c, const char *key, char *buf, size_t buf_len, int *found);
beat_status beat_set(beat_client *c, const char *key, const char *value);
beat_status beat_del(beat_client *c, const char *key, int *existed);
beat_status beat_incr(beat_client *c, const char *key, int64_t *total);
beat_status beat_incrby(beat_client *c, const char *key, int64_t delta, int64_t *total);
/* DECR: delta is a non-negative magnitude (0..2^63-1); a negative
 * delta is rejected locally with BEAT_ERR_INVALID_TOKEN. */
beat_status beat_decr(beat_client *c, const char *key, int64_t delta, int64_t *total);
beat_status beat_addset(beat_client *c, const char *key, const char *member);
beat_status beat_hasset(beat_client *c, const char *key, const char *member, int *present);
beat_status beat_delset(beat_client *c, const char *key, const char *member, int *removed);
beat_status beat_card(beat_client *c, const char *key, int64_t *count);
/* MEMBERS: cb is called once per member (sorted bytewise); the
 * member is NUL-terminated and valid only during the call.
 * *count (may be NULL) receives the member count. */
typedef void (*beat_member_cb)(void *ctx, const char *member, size_t member_len);
beat_status beat_members(beat_client *c, const char *key,
                         beat_member_cb cb, void *ctx, size_t *count);
/* EXPIRE: seconds 0..2147483647 (0 deletes immediately). *existed is
 * 1 iff the key existed. Out-of-range seconds: BEAT_ERR_INVALID_TOKEN. */
beat_status beat_expire(beat_client *c, const char *key, int64_t seconds, int *existed);
/* TTL: *seconds is -2 (no key), -1 (no expiry), or seconds remaining. */
beat_status beat_ttl(beat_client *c, const char *key, int64_t *seconds);

/* HELLO 2: binary-safe framing (values/messages 0..1MiB any
 * bytes). Call once after connect; beat_reconnect renegotiates.
 * Typed verbs below work in both protocols; in v1 values must
 * be printable 1..4096. beat_pipeline also frames in v2. */
beat_status beat_hello2(beat_client *c);
beat_status beat_set_bytes(beat_client *c, const char *key,
                           const void *value, size_t value_len);
/* BEAT_ERR_PROTOCOL with *value_len set when buf_cap too small. */
beat_status beat_get_bytes(beat_client *c, const char *key, void *buf,
                           size_t buf_cap, size_t *value_len, int *found);
/* *receivers (may be NULL) = local subscribers queued to only
 * (cross-node delivery is at-most-once, not counted). */
beat_status beat_publish(beat_client *c, const char *channel,
                         const void *message, size_t message_len,
                         int64_t *receivers);
beat_status beat_hset(beat_client *c, const char *key, const char *field,
                      const void *value, size_t value_len, int *is_new);
beat_status beat_hget(beat_client *c, const char *key, const char *field,
                      void *buf, size_t buf_cap, size_t *value_len,
                      int *found);
beat_status beat_hdel(beat_client *c, const char *key, const char *field,
                      int *removed);
beat_status beat_hlen(beat_client *c, const char *key, int64_t *count);
beat_status beat_hincrby(beat_client *c, const char *key,
                         const char *field, int64_t delta, int64_t *total);
typedef void (*beat_hash_cb)(void *ctx, const char *field, size_t field_len,
                             const char *value, size_t value_len);
beat_status beat_hgetall(beat_client *c, const char *key,
                         beat_hash_cb cb, void *ctx, size_t *pairs);
typedef void (*beat_channel_cb)(void *ctx, const char *channel,
                                size_t channel_len);
/* pattern may be NULL for all channels. */
beat_status beat_channels(beat_client *c, const char *pattern,
                          beat_channel_cb cb, void *ctx, size_t *count);
/* Return nonzero from cb to stop subscribing. */
typedef int (*beat_message_cb)(void *ctx, const char *channel,
                               size_t channel_len, const char *message,
                               size_t message_len);
/* Blocking subscribe loop on a dedicated connection (pattern!=0
 * for PSUBSCRIBE). Ends on cb stop (BEAT_OK), idle timeout
 * (BEAT_ERR_TIMEOUT), or server/IO error. */
beat_status beat_subscribe(beat_client *c, const char *channel,
                           int pattern, beat_message_cb cb, void *ctx);

/* Pipelining: send N commands in one write, read N replies in order.
 * Results storage is caller-owned (the C twin of Go PipelineInto):
 * reuse one beat_result array across batches to avoid allocation.
 * Invalid token anywhere => nothing is sent. MEMBERS and SUBSCRIBE
 * are not pipeline commands (multi-line / async replies). */
typedef enum { BEAT_CMD_PING, BEAT_CMD_GET, BEAT_CMD_SET, BEAT_CMD_DEL,
               BEAT_CMD_INCR, BEAT_CMD_ADDSET, BEAT_CMD_HASSET,
               /* appended kinds; numeric arg in num, or decimal
                  text in value (see constructors) */
               BEAT_CMD_DELSET, BEAT_CMD_CARD, BEAT_CMD_EXPIRE,
               BEAT_CMD_TTL, BEAT_CMD_INCRBY, BEAT_CMD_DECR,
               BEAT_CMD_PUBLISH } beat_cmd_kind;
typedef struct {
    beat_cmd_kind kind;
    const char *key;    /* key/channel; NULL for PING */
    const char *value;  /* SET value / ADDSET+HASSET+DELSET member /
                           PUBLISH message; for INCRBY/DECR/EXPIRE
                           optional decimal text (else num), else NULL */
    int64_t num;        /* INCRBY/DECR delta, EXPIRE seconds when
                           value is NULL, else 0 */
} beat_cmd;
typedef struct {
    beat_status status; /* per-command outcome */
    int found;          /* GET/DEL/HASSET/DELSET/EXPIRE; numeric
                           kinds: total != 0 */
    int64_t total;      /* INCR/INCRBY/DECR total, CARD count, TTL
                           seconds, PUBLISH receivers */
    size_t value_len;   /* GET value length when found */
    char value[4097];   /* GET value when found, NUL-terminated */
} beat_result;
/* Returns BEAT_OK when every reply was read (check per-command status),
 * or an IO/timeout status with results[0..*completed) filled. */
beat_status beat_pipeline(beat_client *c, const beat_cmd *cmds, size_t n,
                          beat_result *results, size_t *completed);

/* Command constructors (the C twin of Go's beat.Set(...) etc. and the
 * Batch builder): beat_cmd cmds[] = { beat_cmd_set("k","v"),
 * beat_cmd_get("k") }; */
static inline beat_cmd beat_cmd_ping(void) {
    beat_cmd c = { BEAT_CMD_PING, NULL, NULL, 0 }; return c;
}
static inline beat_cmd beat_cmd_get(const char *key) {
    beat_cmd c = { BEAT_CMD_GET, key, NULL, 0 }; return c;
}
static inline beat_cmd beat_cmd_set(const char *key, const char *value) {
    beat_cmd c = { BEAT_CMD_SET, key, value, 0 }; return c;
}
static inline beat_cmd beat_cmd_del(const char *key) {
    beat_cmd c = { BEAT_CMD_DEL, key, NULL, 0 }; return c;
}
static inline beat_cmd beat_cmd_incr(const char *key) {
    beat_cmd c = { BEAT_CMD_INCR, key, NULL, 0 }; return c;
}
static inline beat_cmd beat_cmd_addset(const char *key, const char *member) {
    beat_cmd c = { BEAT_CMD_ADDSET, key, member, 0 }; return c;
}
static inline beat_cmd beat_cmd_hasset(const char *key, const char *member) {
    beat_cmd c = { BEAT_CMD_HASSET, key, member, 0 }; return c;
}
static inline beat_cmd beat_cmd_delset(const char *key, const char *member) {
    beat_cmd c = { BEAT_CMD_DELSET, key, member, 0 }; return c;
}
static inline beat_cmd beat_cmd_card(const char *key) {
    beat_cmd c = { BEAT_CMD_CARD, key, NULL, 0 }; return c;
}
static inline beat_cmd beat_cmd_ttl(const char *key) {
    beat_cmd c = { BEAT_CMD_TTL, key, NULL, 0 }; return c;
}
static inline beat_cmd beat_cmd_publish(const char *channel, const char *message) {
    beat_cmd c = { BEAT_CMD_PUBLISH, channel, message, 0 }; return c;
}
/* delta/seconds as decimal text, e.g. beat_cmd_incrby(k, "5");
 * validated locally (DECR delta >= 0, EXPIRE 0..2147483647).
 * Manual construction may instead set value=NULL and num=delta. */
static inline beat_cmd beat_cmd_incrby(const char *key, const char *delta) {
    beat_cmd c = { BEAT_CMD_INCRBY, key, delta, 0 }; return c;
}
static inline beat_cmd beat_cmd_decr(const char *key, const char *delta) {
    beat_cmd c = { BEAT_CMD_DECR, key, delta, 0 }; return c;
}
static inline beat_cmd beat_cmd_expire(const char *key, const char *seconds) {
    beat_cmd c = { BEAT_CMD_EXPIRE, key, seconds, 0 }; return c;
}

/* Connection pool: bounded, thread-safe checkout for concurrent
 * callers (the C twin of Go beat.Pool). Each checked-out client is
 * exclusively yours until beat_pool_release. Broken clients are
 * discarded on release and replaced lazily on the next acquire; the
 * pool never retries an operation. Clients are dialed lazily.
 * Needs -lpthread. */
beat_status beat_pool_create(const char *host, int port, int timeout_ms,
                             size_t size, beat_pool **out);
beat_status beat_pool_create_ex(const char *host, int port, int timeout_ms,
                                size_t size, const beat_tls_options *tls,
                                beat_pool **out);
/* wait_ms: -1 wait forever, 0 return BEAT_ERR_POOL_EXHAUSTED at once,
 * >0 wait at most that long then BEAT_ERR_TIMEOUT. */
beat_status beat_pool_acquire(beat_pool *p, int wait_ms, beat_client **out);
void beat_pool_release(beat_pool *p, beat_client *c);
/* Validate idle clients with PING on acquire (discard + redial once
 * on failure). One round trip per checkout; off by default. */
void beat_pool_set_ping_on_acquire(beat_pool *p, int on);
size_t beat_pool_size(beat_pool *p);
size_t beat_pool_idle(beat_pool *p);
/* Close idle clients now; checked-out clients close on release.
 * Further acquires return BEAT_ERR_CLOSED. The pool struct is freed
 * once the last checked-out client is released, so releasing after
 * destroy is safe (and required). */
void beat_pool_destroy(beat_pool *p);

#ifdef __cplusplus
}
#endif
#endif
