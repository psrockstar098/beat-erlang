package beat.v2;

/**
 * Per-operation options (spec sections 5, 14, 18, 19, 20).
 * Durability levels: 0 APPLIED_MEMORY, 1 WAL_BUFFERED, 2 WAL_WRITTEN,
 * 3 WAL_FSYNCED. Idempotency keys are single-key/single-shard only.
 */
public final class OpOptions {
    public final Boolean quiet;
    public final Integer durability;
    public final Integer deadlineMs;
    public final byte[] idempotencyKey;
    public final byte[] traceId;

    private OpOptions(Builder b) {
        this.quiet = b.quiet;
        this.durability = b.durability;
        this.deadlineMs = b.deadlineMs;
        this.idempotencyKey = b.idempotencyKey;
        this.traceId = b.traceId;
    }

    public static final OpOptions NONE = builder().build();
    public static Builder builder() { return new Builder(); }
    public static OpOptions quiet() { return builder().quiet(true).build(); }
    public static OpOptions durability(int level) {
        return builder().durability(level).build();
    }

    public static final class Builder {
        private Boolean quiet;
        private Integer durability;
        private Integer deadlineMs;
        private byte[] idempotencyKey;
        private byte[] traceId;

        public Builder quiet(boolean v) { quiet = v; return this; }
        public Builder durability(int v) { durability = v; return this; }
        public Builder deadlineMs(int v) { deadlineMs = v; return this; }
        public Builder idempotencyKey(byte[] v) { idempotencyKey = v; return this; }
        public Builder traceId(byte[] v) { traceId = v; return this; }
        public OpOptions build() { return new OpOptions(this); }
    }
}
