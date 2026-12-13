package beat;

import java.util.ArrayList;
import java.util.List;

/**
 * Reusable pipeline builder. Commands are stored, not sent, until
 * {@link Client#pipelineBatch(Batch)}; building validates every
 * token before anything is written, so an invalid token anywhere
 * sends nothing. Repeating the same unmodified batch hits the
 * client's prepared-pipeline cache (built bytes reused).
 * Not thread-safe; build on one thread, then share read-only.
 */
public final class Batch {
    private record Cmd(byte[] verb, String a, String b, long n, boolean hasN,
                       int aMax, int bMax) {}

    private final List<Cmd> cmds = new ArrayList<>();
    private int modCount;

    public int size() { return cmds.size(); }
    int modCount() { return modCount; }
    public Batch clear() { cmds.clear(); modCount++; return this; }

    private Batch add(byte[] verb, String a, String b, long n, boolean hasN,
                      int aMax, int bMax) {
        cmds.add(new Cmd(verb, a, b, n, hasN, aMax, bMax));
        modCount++;
        return this;
    }

    public Batch ping() { return add(Client.verbBytes("PING"), null, null, 0, false, 0, 0); }
    public Batch get(String key) { return add(Client.verbBytes("GET"), key, null, 0, false, 256, 0); }
    public Batch set(String key, String value) { return add(Client.verbBytes("SET"), key, value, 0, false, 256, 4096); }
    public Batch del(String key) { return add(Client.verbBytes("DEL"), key, null, 0, false, 256, 0); }
    public Batch incr(String key) { return add(Client.verbBytes("INCR"), key, null, 0, false, 256, 0); }
    public Batch incrBy(String key, long delta) { return add(Client.verbBytes("INCRBY"), key, null, delta, true, 256, 0); }
    public Batch decr(String key) { return add(Client.verbBytes("DECR"), key, null, 0, false, 256, 0); }
    public Batch decr(String key, long delta) {
        if (delta < 0) throw new IllegalArgumentException("decrement delta must not be negative");
        return add(Client.verbBytes("DECR"), key, null, delta, true, 256, 0);
    }
    public Batch addSet(String key, String member) { return add(Client.verbBytes("ADDSET"), key, member, 0, false, 256, 256); }
    public Batch hasSet(String key, String member) { return add(Client.verbBytes("HASSET"), key, member, 0, false, 256, 256); }
    public Batch delSet(String key, String member) { return add(Client.verbBytes("DELSET"), key, member, 0, false, 256, 256); }
    public Batch card(String key) { return add(Client.verbBytes("CARD"), key, null, 0, false, 256, 0); }
    public Batch members(String key) { return add(Client.verbBytes("MEMBERS"), key, null, 0, false, 256, 0); }
    public Batch expire(String key, long seconds) {
        if (seconds < 0 || seconds > 2_147_483_647L)
            throw new IllegalArgumentException("expire seconds 0..2147483647");
        return add(Client.verbBytes("EXPIRE"), key, null, seconds, true, 256, 0);
    }
    public Batch ttl(String key) { return add(Client.verbBytes("TTL"), key, null, 0, false, 256, 0); }
    public Batch publish(String channel, String message) {
        return add(Client.verbBytes("PUBLISH"), channel, message, 0, false, 256, 4096);
    }

    /** Generic verb with value-validated arguments. */
    public Batch command(String name, String... args) {
        // Stored as verb=name, a=joined args pre-validated at build time
        // via aMax=0 marker: a holds args joined by space, each checked.
        String joined = String.join(" ", args);
        return add(Client.verbBytes(name), args.length == 0 ? null : joined,
                   null, 0, false, -1, 0);
    }

    void buildInto(Client c) throws BeatException {
        // Validate everything first: invalid anywhere sends nothing.
        for (Cmd cmd : cmds) {
            if (cmd.aMax() == -1) { // generic: each arg a value token
                if (cmd.a() != null)
                    for (String a : cmd.a().split(" ")) Client.checkValue(a);
            } else {
                if (cmd.a() != null) Client.checkToken(cmd.a(), cmd.aMax(), "key");
                if (cmd.b() != null)
                    Client.checkToken(cmd.b(), cmd.bMax(), cmd.bMax() > 256 ? "value" : "key");
            }
        }
        c.batchReset();
        for (Cmd cmd : cmds) {
            c.batchVerb(cmd.verb());
            if (cmd.a() != null) c.batchArg(cmd.a());
            if (cmd.b() != null) c.batchArg(cmd.b());
            if (cmd.hasN()) c.batchLong(cmd.n());
            c.batchNl();
        }
    }
}
