package beat;

import java.io.IOException;

/**
 * Typed error for every SDK failure, in lockstep with the Go/C/JS
 * taxonomy (docs/sdk.md). {@link #kind()} is the stable classifier;
 * the message is for humans. A failed write may or may not have
 * applied on the server — the SDK never retries an operation, so
 * this exception is the caller's signal to decide.
 */
public class BeatException extends IOException {
    public enum Kind {
        INVALID_TOKEN("invalid_token"),
        SERVER("server"),
        IO("io"),
        TIMEOUT("timeout"),
        CLOSED("closed"),
        PROTOCOL("protocol"),
        POOL_EXHAUSTED("pool_exhausted"),
        TLS("tls"),
        CANCELED("canceled");

        private final String token;
        Kind(String token) { this.token = token; }
        /** Same string token as Go {@code beat.Kind} / C {@code beat_status_str}. */
        public String token() { return token; }
    }

    private final Kind kind;

    public BeatException(Kind kind, String message) {
        super(message);
        this.kind = kind;
    }

    public BeatException(Kind kind, String message, Throwable cause) {
        super(message, cause);
        this.kind = kind;
    }

    public Kind kind() { return kind; }

    /** Classify any throwable; non-Beat throwables map to IO. */
    public static Kind kindOf(Throwable t) {
        return t instanceof BeatException be ? be.kind : Kind.IO;
    }

    /**
     * Whether redialing could plausibly succeed: only IO/timeout.
     * TLS verify failures, invalid tokens and server errors stop
     * reconnect immediately (same rule as Go/C/JS).
     */
    public static boolean dialRetryable(Throwable t) {
        Kind k = kindOf(t);
        return k == Kind.IO || k == Kind.TIMEOUT;
    }

    static BeatException invalidToken(String what) {
        return new BeatException(Kind.INVALID_TOKEN,
            what + " must be printable ASCII (0x21..0x7e), within its length limit");
    }
    static BeatException io(String msg, Throwable cause) {
        return new BeatException(Kind.IO, msg, cause);
    }
    static BeatException timeout(String msg, Throwable cause) {
        return new BeatException(Kind.TIMEOUT, msg, cause);
    }
    static BeatException closed(String msg) {
        return new BeatException(Kind.CLOSED, msg);
    }
    static BeatException protocol(String msg) {
        return new BeatException(Kind.PROTOCOL, msg);
    }
}
