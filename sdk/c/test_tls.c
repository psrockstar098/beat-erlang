/* mTLS integration test: expects a server started with
 * --tls-cert/--tls-key/--tls-ca. Usage:
 *   cc -O2 -DBEAT_WITH_TLS -o test_tls test_tls.c beat_client.c \
 *      -lssl -lcrypto -lpthread
 *   ./test_tls <port> <ca.pem> <client-cert.pem> <client-key.pem>
 * Also checks that a client without a certificate is rejected. */
#include "beat_client.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static int failures = 0;
#define CHECK(cond, msg) do { if (!(cond)) { printf("FAIL %s\n", msg); failures++; } } while (0)

int main(int argc, char **argv) {
    if (argc < 5) {
        fprintf(stderr, "usage: test_tls <port> <ca> <cert> <key>\n");
        return 2;
    }
    int port = atoi(argv[1]);
    beat_tls_options tls = { argv[2], argv[3], argv[4], "localhost", 0 };
    beat_client *c = NULL;
    beat_status s = beat_connect_tls("127.0.0.1", port, 5000, &tls, &c);
    CHECK(s == BEAT_OK && c, "mtls connect");
    if (!c) {
        printf("C TLS SDK: connect failed: %s\n", beat_status_str(s));
        return 1;
    }
    char buf[4097]; int found = 0;
    CHECK(beat_ping(c) == BEAT_OK, "mtls ping");
    CHECK(beat_set(c, "sdk-tls", "secret") == BEAT_OK, "mtls set");
    CHECK(beat_get(c, "sdk-tls", buf, sizeof(buf), &found) == BEAT_OK &&
          found == 1 && strcmp(buf, "secret") == 0, "mtls get");
    beat_cmd cmds[] = { beat_cmd_set("sdk-tls-p", "one"), beat_cmd_get("sdk-tls-p") };
    beat_result res[2]; size_t done = 0;
    CHECK(beat_pipeline(c, cmds, 2, res, &done) == BEAT_OK && done == 2 &&
          strcmp(res[1].value, "one") == 0, "mtls pipeline");
    /* Reconnect keeps TLS identity. */
    beat_backoff bo = beat_backoff_default();
    CHECK(beat_reconnect(c, &bo) == BEAT_OK, "mtls reconnect");
    CHECK(beat_ping(c) == BEAT_OK, "mtls ping after reconnect");
    beat_close(c);

    /* No client certificate: server must reject the handshake. */
    beat_tls_options nocert = { argv[2], NULL, NULL, "localhost", 0 };
    c = NULL;
    s = beat_connect_tls("127.0.0.1", port, 5000, &nocert, &c);
    /* TLS 1.3: the server may only fail the connection after the
     * client-side handshake completes, so rejection can surface on
     * the first operation instead of at connect. Either way the
     * no-cert client must not be able to run commands. */
    if (s == BEAT_OK && c) {
        CHECK(beat_ping(c) != BEAT_OK, "no-cert client rejected");
        beat_close(c);
    } else {
        CHECK(!c, "no-cert client rejected");
    }

    printf(failures ? "C TLS SDK: %d FAILURES\n" : "C TLS SDK: ALL PASSED\n", failures);
    return failures ? 1 : 0;
}
