package beat;

import java.util.List;

/**
 * One pipeline / generic-command outcome, in command order.
 * Exactly one shape is set: {@link #status()} ({@code +OK}),
 * {@link #integer()} ({@code :42}), {@link #bulk()} ({@code $v},
 * null = missing), {@link #array()} ({@code *n} + items), or
 * {@link #error()}. Server {@code -ERR} replies and partial-pipeline
 * IO failures land in {@link #error()} per command instead of
 * throwing, so results already received stay visible.
 */
public final class Result {
    public enum Type { STATUS, INTEGER, BULK, ARRAY, ERROR }

    private Type type;
    private String status;
    private long integer;
    private String bulk;
    private List<String> array;
    private BeatException error;

    private Result(Type type, String status, long integer, String bulk,
                   List<String> array, BeatException error) {
        this.type = type; this.status = status; this.integer = integer;
        this.bulk = bulk; this.array = array; this.error = error;
    }

    static Result status(String s) { return new Result(Type.STATUS, s, 0, null, null, null); }
    static Result integer(long v) { return new Result(Type.INTEGER, null, v, null, null, null); }
    static Result bulk(String s) { return new Result(Type.BULK, null, 0, s, null, null); }
    static Result array(List<String> a) { return new Result(Type.ARRAY, null, 0, null, a, null); }
    static Result error(BeatException e) { return new Result(Type.ERROR, null, 0, null, null, e); }

    /** Overwrite in place (pipelineInto reuse: zero per-batch allocation). */
    void setFrom(Result o) {
        type = o.type; status = o.status; integer = o.integer;
        bulk = o.bulk; array = o.array; error = o.error;
    }
    static Result blank() { return new Result(Type.STATUS, null, 0, null, null, null); }
    void setStatus(String s) { type = Type.STATUS; status = s; error = null; }
    void setInteger(long v) { type = Type.INTEGER; integer = v; error = null; }
    void setBulk(String s) { type = Type.BULK; bulk = s; error = null; }
    void setArray(List<String> a) { type = Type.ARRAY; array = a; error = null; }
    void setError(BeatException e) { type = Type.ERROR; error = e; }

    public Type type() { return type; }
    public boolean ok() { return type != Type.ERROR; }
    public String status() { return status; }
    public long integer() { return integer; }
    /** Bulk value, or null when the key is missing ({@code $-1}). */
    public String bulk() { return bulk; }
    public List<String> array() { return array; }
    public BeatException error() { return error; }

    @Override public String toString() {
        return switch (type) {
            case STATUS -> "+" + status;
            case INTEGER -> ":" + integer;
            case BULK -> bulk == null ? "$-1" : "$" + bulk;
            case ARRAY -> "*" + array.size() + array;
            case ERROR -> "ERR(" + error.kind().token() + ": " + error.getMessage() + ")";
        };
    }
}
