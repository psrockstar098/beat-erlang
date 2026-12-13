package beat.v2;

import java.util.Map;

/**
 * BEAT Protocol v2.2.1 typed errors. Every error carries an
 * {@link ExecutionState} (spec section 22): the contract retry logic
 * keys on. MAYBE_COMMITTED mutations are never auto-retried by this
 * SDK; retryable never overrides execution state.
 */
public class BeatException extends RuntimeException {
    public enum ExecutionState {
        NOT_EXECUTED, MAYBE_COMMITTED, EXECUTED_PARTIAL, EXECUTED_FAILED
    }

    private final ExecutionState executionState;

    public BeatException(String message, ExecutionState state) {
        super(message);
        this.executionState = state;
    }

    public ExecutionState executionState() { return executionState; }
    public boolean maybeCommitted() {
        return executionState == ExecutionState.MAYBE_COMMITTED;
    }
    public boolean retryable() { return false; }

    /** Client-side validation; nothing was sent. */
    public static final class Invalid extends BeatException {
        public Invalid(String m) { super(m, ExecutionState.NOT_EXECUTED); }
    }

    /** Feature not negotiated in HELLO (spec 15); nothing was sent. */
    public static final class Feature extends BeatException {
        public Feature(String m) { super(m, ExecutionState.NOT_EXECUTED); }
    }

    public static final class Closed extends BeatException {
        public Closed(String m) { super(m, ExecutionState.NOT_EXECUTED); }
    }

    /** Framing violation; connection closed, no resync (spec 3.1). */
    public static final class Protocol extends BeatException {
        public Protocol(String m) { super(m, ExecutionState.MAYBE_COMMITTED); }
    }

    public static final class Io extends BeatException {
        public Io(String m, ExecutionState s) { super(m, s); }
    }

    public static final class Timeout extends BeatException {
        public Timeout(String m, ExecutionState s) { super(m, s); }
    }

    /** Structured server ERROR reply (spec 22). */
    public static final class Server extends BeatException {
        private final int code;
        private final boolean retryableFlag;
        private final Map<String, Object> details;

        public Server(int code, ExecutionState state, boolean retryable,
                      String message, Map<String, Object> details) {
            super(name(code) + ": " + message, state);
            this.code = code;
            this.retryableFlag = retryable;
            this.details = details;
        }

        public int code() { return code; }
        public String errorName() { return name(code); }
        public Map<String, Object> details() { return details; }

        /** MSET/BATCH partial outcome: positions definitely applied. */
        public Integer appliedCount() {
            Object v = details.get("applied_count");
            return v instanceof Integer i ? i : null;
        }

        /** MSET partial outcome bitmap, LSB-first per byte (spec 17). */
        public byte[] outcomeBitmap() {
            Object v = details.get("outcome_bitmap");
            return v instanceof byte[] b ? b : null;
        }

        @Override public boolean retryable() {
            return retryableFlag && !maybeCommitted();
        }

        public static String name(int code) {
            return switch (code) {
                case 1 -> "MALFORMED"; case 2 -> "UNKNOWN_OP";
                case 3 -> "UNKNOWN_EXTENSION"; case 4 -> "VERSION";
                case 5 -> "FEATURE"; case 6 -> "NOT_NEGOTIATED";
                case 7 -> "ALREADY_NEGOTIATED"; case 8 -> "UNAUTHENTICATED";
                case 9 -> "FORBIDDEN"; case 10 -> "TOO_LARGE";
                case 11 -> "OVERLOADED"; case 12 -> "DEADLINE_EXCEEDED";
                case 13 -> "CANCELLED"; case 14 -> "TYPE_ERROR";
                case 15 -> "OVERFLOW"; case 16 -> "IDEMPOTENCY_CONFLICT";
                case 17 -> "IN_PROGRESS"; case 18 -> "DURABILITY_UNSUPPORTED";
                case 19 -> "CURSOR_EXPIRED"; case 20 -> "UNAVAILABLE";
                case 21 -> "INTERNAL"; default -> "UNKNOWN_" + code;
            };
        }
    }
}
