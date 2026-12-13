package beat.v2;

import beat.v2.BeatException.ExecutionState;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.net.StandardProtocolFamily;
import java.nio.ByteBuffer;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.SocketChannel;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.locks.ReentrantLock;
import javax.net.ssl.SNIHostName;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;

/**
 * BEAT Protocol v2.2.1 client. Zero dependencies. Thread-safe:
 * operations are serialized on the connection (FIFO); use
 * {@link Pool} for parallel throughput, {@link #pipeline} /
 * {@link #batch} for depth on one connection, and the {@code *Async}
 * twins (virtual threads) for CompletableFuture style.
 *
 * <p>No hidden retries: MAYBE_COMMITTED mutations are never
 * auto-retried. {@link #reconnect()} redials + re-HELLOs +
 * resubscribes; it never replays writes. BATCH is an envelope, not a
 * transaction. Values are binary-safe {@code byte[]} up to the
 * negotiated 1MB cap.
 */
public final class Client implements AutoCloseable {
    private final Options opts;
    private final ReentrantLock lock = new ReentrantLock();
    private SocketChannel channel;      // plain TCP path
    private Socket socket;              // TLS path
    private InputStream in;
    private OutputStream out;
    private byte[] rbuf = new byte[65_536];
    private int roff = 0; // valid bytes are rbuf[roff..rlen)
    private int rlen = 0;
    private byte[] wbuf = new byte[8192];
    private int lastSoTimeout = -1;
    // Prepared-frame cache: last validated wire per hot op. A hit
    // (same key, and same value bytes for SET) skips validation and
    // frame building, exactly like the v1 client's prepared lines.
    private String prepGetKey; private byte[] prepGetWire;
    private String prepIncrKey; private byte[] prepIncrWire;
    private String prepDelKey; private byte[] prepDelWire;
    private String prepSetKey; private byte[] prepSetVal; private byte[] prepSetWire;
    private String prepPubChan; private byte[] prepPubVal; private byte[] prepPubWire;
    // Prepared pipeline/batch wire for a reused Cmd list (identity +
    // element-identity verified, so mutation cannot go stale).
    private List<Cmd> prepCmds; private Cmd[] prepCmdSnapshot;
    private byte[] prepPipeWire; private byte[] prepBatchWire;
    private volatile boolean closed = true;
    private Codec.Hello hello;
    private int protocolVersion = 2;
    private beat.Client v1;
    private final ArrayDeque<Codec.Push> pushes = new ArrayDeque<>();
    private final Map<String, Boolean> subs = new HashMap<>(); // channel -> pattern?
    private static final ExecutorService ASYNC =
        Executors.newVirtualThreadPerTaskExecutor();

    private Client(Options opts) { this.opts = opts; }

    public static Client connect(Options opts) {
        Client c = new Client(opts);
        c.dial();
        return c;
    }

    public boolean isClosed() { return closed && v1 == null; }
    public int protocolVersion() { return protocolVersion; }
    public boolean isV1() { return protocolVersion == 1; }
    public Codec.Hello hello() { return hello; }

    private void dial() {
        if (opts.authToken != null && opts.tlsContext == null
                && !opts.allowInsecureAuth) {
            throw new BeatException.Invalid(
                "AUTH refused on plaintext (spec 23); configure TLS or allowInsecureAuth");
        }
        // Resolve first, then open the socket in the resolved
        // address's family (same discipline as the v1 client): a
        // default dual-stack socket connecting to an IPv4 literal is
        // blackholed on some hosts (observed on an IPv6-intercepted
        // VM: connect succeeds, data never arrives).
        InetAddress[] addrs;
        try {
            addrs = InetAddress.getAllByName(opts.host);
        } catch (IOException e) {
            throw new BeatException.Io("resolve " + opts.host + ": "
                + e.getMessage(), ExecutionState.NOT_EXECUTED);
        }
        IOException last = null;
        for (InetAddress addr : addrs) {
            try {
                socket = connectOne(addr);
                in = socket.getInputStream();
                out = socket.getOutputStream();
                last = null;
                break;
            } catch (IOException e) {
                last = e;
                closeQuietly();
            }
        }
        if (last != null) {
            throw new BeatException.Io("dial " + opts.host + ":" + opts.port
                + ": " + last.getMessage(), ExecutionState.NOT_EXECUTED);
        }
        roff = 0; rlen = 0;
        closed = false;
        try {
            negotiate();
        } catch (BeatException e) {
            closeQuietly();
            if (opts.fallbackV1 && opts.authToken == null) {
                fallbackToV1();
                return;
            }
            throw e;
        }
        if (opts.authToken != null) {
            call(OpName.AUTH, new Object[]{opts.authToken}, OpOptions.NONE);
        }
    }

    private Socket connectOne(InetAddress addr) throws IOException {
        channel = SocketChannel.open(addr instanceof Inet4Address
            ? StandardProtocolFamily.INET : StandardProtocolFamily.INET6);
        Socket raw = channel.socket();
        raw.setTcpNoDelay(true);
        channel.configureBlocking(false);
        if (!channel.connect(new InetSocketAddress(addr, opts.port))) {
            try (Selector sel = Selector.open()) {
                channel.register(sel, SelectionKey.OP_CONNECT);
                int ready = opts.timeoutMs > 0 ? sel.select(opts.timeoutMs)
                                               : sel.select();
                if (ready == 0)
                    throw new SocketTimeoutException("connect timed out");
            }
            channel.finishConnect();
        }
        channel.configureBlocking(true);
        if (opts.timeoutMs > 0) raw.setSoTimeout(opts.timeoutMs);
        if (opts.tlsContext != null) {
            String name = opts.serverName != null ? opts.serverName : opts.host;
            SSLSocket ssl = (SSLSocket) opts.tlsContext.getSocketFactory()
                .createSocket(raw, name, opts.port, true);
            SSLParameters params = ssl.getSSLParameters();
            params.setServerNames(List.of(new SNIHostName(name)));
            params.setEndpointIdentificationAlgorithm("HTTPS");
            params.setProtocols(new String[] {"TLSv1.3", "TLSv1.2"});
            ssl.setSSLParameters(params);
            ssl.setTcpNoDelay(true);
            if (opts.timeoutMs > 0) ssl.setSoTimeout(opts.timeoutMs);
            ssl.startHandshake();
            return ssl;
        }
        return raw;
    }

    private void negotiate() {
        byte[] wire = Codec.frame(Codec.Op.HELLO, new byte[0], Codec.helloBody(opts));
        writeAll(wire, ExecutionState.NOT_EXECUTED);
        Codec.Frame fr = readFrame(opts.helloTimeoutMs, ExecutionState.NOT_EXECUTED, true);
        if (fr.type() == 0x07) throw Codec.decodeError(fr);
        if (fr.type() != 0x00)
            throw new BeatException.Protocol("HELLO reply type " + fr.type());
        hello = Codec.parseHelloReply(fr.body());
        if (hello.proto() != 2)
            throw new BeatException.Protocol("proto_selected " + hello.proto() + " != 2");
    }

    private void fallbackToV1() {
        beat.Options.Builder b = beat.Options.builder(opts.host, opts.port)
            .timeoutMs(opts.timeoutMs);
        if (opts.tlsContext != null) b.tls(opts.tlsContext);
        try {
            v1 = beat.Client.connect(b.build());
        } catch (IOException e) {
            throw new BeatException.Io("v1 fallback dial: " + e.getMessage(),
                                       ExecutionState.NOT_EXECUTED);
        }
        protocolVersion = 1;
        closed = false;
    }

    /** Redial + HELLO + resubscribe. Never replays writes. */
    public void reconnect() {
        lock.lock();
        try {
            Map<String, Boolean> saved = new HashMap<>(subs);
            closeQuietly();
            if (v1 != null) { v1.close(); v1 = null; }
            protocolVersion = 2;
            hello = null;
            dial();
            if (!isV1()) {
                saved.forEach((ch, pattern) -> {
                    if (pattern) psubscribe(ch); else subscribe(ch);
                });
            }
        } finally { lock.unlock(); }
    }

    @Override public void close() {
        lock.lock();
        try {
            if (closed && v1 == null) return;
            if (!isV1() && !closed) {
                try {
                    socket.setSoTimeout(Math.min(opts.timeoutMs, 250));
                    callLocked(OpName.QUIT, new Object[0], OpOptions.NONE);
                } catch (Exception ignored) {
                    // QUIT ack must not stall close
                }
            }
            if (v1 != null) { v1.close(); v1 = null; }
            closeQuietly();
        } finally { lock.unlock(); }
    }

    private void closeQuietly() {
        try { if (channel != null) channel.close(); } catch (IOException ignored) {}
        try { if (socket != null) socket.close(); } catch (IOException ignored) {}
        channel = null; socket = null; in = null; out = null;
        closed = true;
    }

    // ---- transport ----

    private void writeAll(byte[] wire, ExecutionState stateOnError) {
        writeAll(wire, wire.length, stateOnError);
    }

    private void writeAll(byte[] wire, int len, ExecutionState stateOnError) {
        if (closed || out == null) throw new BeatException.Closed("client closed");
        try {
            out.write(wire, 0, len);
            out.flush();
        } catch (IOException e) {
            closeQuietly();
            throw new BeatException.Io("write: " + e.getMessage(), stateOnError);
        }
    }

    private Codec.Frame readFrame(int timeoutMs, ExecutionState state, boolean helloPhase) {
        int maxBody = hello != null ? hello.maxFrameBody() : Codec.MAX_FRAME_BODY;
        int[] consumed = new int[1];
        long deadline = System.nanoTime() + timeoutMs * 1_000_000L;
        while (true) {
            Codec.Frame fr;
            try {
                fr = Codec.parseFrame(rbuf, roff, rlen - roff, maxBody, consumed);
            } catch (BeatException.Protocol e) {
                closeQuietly();
                throw e;
            }
            if (fr != null) {
                roff += consumed[0];
                if (roff == rlen) { roff = 0; rlen = 0; }
                return fr;
            }
            if (helloPhase && rlen > roff && rbuf[roff] == '-')
                throw new BeatException.Protocol("server replied v1 error to HELLO (no v2)");
            long remainingMs = (deadline - System.nanoTime()) / 1_000_000L;
            if (remainingMs <= 0) {
                closeQuietly();
                throw new BeatException.Timeout("read timeout", state);
            }
            try {
                setSoTimeoutCached((int) Math.max(1, remainingMs));
                compactReadBuf();
                int n = in.read(rbuf, rlen, rbuf.length - rlen);
                if (n < 0) {
                    closeQuietly();
                    throw new BeatException.Io("connection closed by server", state);
                }
                rlen += n;
            } catch (SocketTimeoutException e) {
                closeQuietly();
                throw new BeatException.Timeout("read timeout", state);
            } catch (IOException e) {
                closeQuietly();
                throw new BeatException.Io("read: " + e.getMessage(), state);
            }
        }
    }

    private void setSoTimeoutCached(int ms) throws IOException {
        if (ms != lastSoTimeout) {
            socket.setSoTimeout(ms);
            lastSoTimeout = ms;
        }
    }

    private void compactReadBuf() {
        if (roff > 0) {
            System.arraycopy(rbuf, roff, rbuf, 0, rlen - roff);
            rlen -= roff;
            roff = 0;
        }
        if (rlen == rbuf.length) rbuf = Arrays.copyOf(rbuf, rbuf.length * 2);
    }

    static int u32le(byte[] b, int off) {
        return (b[off] & 0xFF) | ((b[off + 1] & 0xFF) << 8)
            | ((b[off + 2] & 0xFF) << 16) | (b[off + 3] << 24);
    }

    static long i64le(byte[] b, int off) {
        return (u32le(b, off) & 0xFFFF_FFFFL) | ((long) u32le(b, off + 4) << 32);
    }

    /**
     * Fast reply decode: OK/VALUE/INT/BOOL/NULL without ext are
     * decoded in place from the read buffer (VALUE copies out, as it
     * must). Anything else (PUSH, ERROR, ARRAY/MAP, HAS_EXT/HAS_ID)
     * falls through to the generic frame path. Caller holds lock.
     */
    private Object readReplyFast() {
        while (true) {
            int avail = rlen - roff;
            if (avail >= 8) {
                int type = rbuf[roff] & 0xFF;
                int flags = rbuf[roff + 1] & 0xFF;
                int bodyLen = u32le(rbuf, roff + 4);
                if ((flags & 0xE8) != 0 || bodyLen < 0
                        || bodyLen > (hello != null ? hello.maxFrameBody()
                                                    : Codec.MAX_FRAME_BODY)) {
                    closeQuietly();
                    throw new BeatException.Protocol("bad reply header");
                }
                if (flags == 0 && type <= 0x04) {
                    if (avail < 8 + bodyLen) {
                        // incomplete: fall to read below
                    } else {
                        int bodyOff = roff + 8;
                        roff += 8 + bodyLen;
                        if (roff == rlen) { roff = 0; rlen = 0; }
                        switch (type) {
                            case 0x00: return Boolean.TRUE;
                            case 0x01: {
                                byte[] v = new byte[bodyLen];
                                System.arraycopy(rbuf, bodyOff, v, 0, bodyLen);
                                return v;
                            }
                            case 0x02:
                                if (bodyLen != 8) {
                                    closeQuietly();
                                    throw new BeatException.Protocol("INT body != 8");
                                }
                                return i64le(rbuf, bodyOff);
                            case 0x03:
                                if (bodyLen != 1 || rbuf[bodyOff] > 1) {
                                    closeQuietly();
                                    throw new BeatException.Protocol("BOOL body invalid");
                                }
                                return rbuf[bodyOff] == 1;
                            default: return null; // NULL
                        }
                    }
                } else if (avail >= 8 + ((flags & 0x02) != 0 ? 4 : 0) + bodyLen) {
                    return readReply(false);
                }
            }
            try {
                setSoTimeoutCached(opts.timeoutMs);
                compactReadBuf();
                int n = in.read(rbuf, rlen, rbuf.length - rlen);
                if (n < 0) {
                    closeQuietly();
                    throw new BeatException.Io("connection closed by server",
                                               ExecutionState.MAYBE_COMMITTED);
                }
                rlen += n;
            } catch (SocketTimeoutException e) {
                closeQuietly();
                throw new BeatException.Timeout("read timeout",
                                                ExecutionState.MAYBE_COMMITTED);
            } catch (IOException e) {
                closeQuietly();
                throw new BeatException.Io("read: " + e.getMessage(),
                                           ExecutionState.MAYBE_COMMITTED);
            }
        }
    }

    private Object readReply(boolean cursor) {
        while (true) {
            Codec.Frame fr = readFrame(opts.timeoutMs,
                                       ExecutionState.MAYBE_COMMITTED, false);
            if (fr.type() == 0x08) {
                Codec.Push push = Codec.decodePush(fr.body());
                if (opts.onPush != null) opts.onPush.accept(push);
                else pushes.add(push);
                continue;
            }
            return Codec.decodeReply(fr, cursor, true);
        }
    }

    /** Next queued PUSH (blocks up to timeoutMs). */
    public Codec.Push nextPush(int timeoutMs) {
        lock.lock();
        try {
            if (!pushes.isEmpty()) return pushes.poll();
            // Fast path: PUSH frame already buffered or arriving
            // whole; decode in place (spec 21 layout).
            while (true) {
                int avail = rlen - roff;
                if (avail >= 8 && rbuf[roff] == 0x08 && rbuf[roff + 1] == 0) {
                    int bodyLen = u32le(rbuf, roff + 4);
                    if (bodyLen < 0 || bodyLen > (hello != null
                            ? hello.maxFrameBody() : Codec.MAX_FRAME_BODY)) {
                        closeQuietly();
                        throw new BeatException.Protocol("bad PUSH header");
                    }
                    if (avail >= 8 + bodyLen) {
                        int p = roff + 8;
                        int end = p + bodyLen;
                        int clen = (rbuf[p] & 0xFF) | ((rbuf[p + 1] & 0xFF) << 8);
                        p += 2;
                        if (p + clen + 2 > end) {
                            closeQuietly();
                            throw new BeatException.Protocol("PUSH channel overrun");
                        }
                        byte[] channel = Arrays.copyOfRange(rbuf, p, p + clen);
                        p += clen;
                        int plen = (rbuf[p] & 0xFF) | ((rbuf[p + 1] & 0xFF) << 8);
                        p += 2;
                        if (p + plen + 16 > end) {
                            closeQuietly();
                            throw new BeatException.Protocol("PUSH pattern overrun");
                        }
                        byte[] pattern = plen > 0
                            ? Arrays.copyOfRange(rbuf, p, p + plen) : null;
                        p += plen;
                        long seq = i64le(rbuf, p), epoch = i64le(rbuf, p + 8);
                        p += 16;
                        byte[] payload = Arrays.copyOfRange(rbuf, p, end);
                        roff = end;
                        if (roff == rlen) { roff = 0; rlen = 0; }
                        Codec.Push push = new Codec.Push(channel, pattern,
                                                         seq, epoch, payload);
                        if (opts.onPush != null) opts.onPush.accept(push);
                        return push;
                    }
                } else if (avail >= 8) {
                    break; // generic path validates/handles
                }
                try {
                    setSoTimeoutCached(timeoutMs);
                    compactReadBuf();
                    int n = in.read(rbuf, rlen, rbuf.length - rlen);
                    if (n < 0) {
                        closeQuietly();
                        throw new BeatException.Io("connection closed by server",
                                                   ExecutionState.NOT_EXECUTED);
                    }
                    rlen += n;
                } catch (SocketTimeoutException e) {
                    throw new BeatException.Timeout("push wait timeout",
                                                    ExecutionState.NOT_EXECUTED);
                } catch (IOException e) {
                    closeQuietly();
                    throw new BeatException.Io("read: " + e.getMessage(),
                                               ExecutionState.NOT_EXECUTED);
                }
            }
            if (closed) throw new BeatException.Closed("client closed");
            Codec.Frame fr = readFrame(timeoutMs, ExecutionState.NOT_EXECUTED, false);
            if (fr.type() != 0x08)
                throw new BeatException.Protocol("unexpected reply while waiting for PUSH");
            Codec.Push push = Codec.decodePush(fr.body());
            if (opts.onPush != null) opts.onPush.accept(push);
            return push;
        } finally { lock.unlock(); }
    }

    // ---- op machinery ----

    enum OpName {
        PING(Codec.Op.PING), GET(Codec.Op.GET), SET(Codec.Op.SET),
        DEL(Codec.Op.DEL), INCR(Codec.Op.INCR), INCRBY(Codec.Op.INCRBY),
        DECRBY(Codec.Op.DECRBY), SETCTR(Codec.Op.SETCTR),
        ADDSET(Codec.Op.ADDSET), DELSET(Codec.Op.DELSET),
        HASSET(Codec.Op.HASSET), CARD(Codec.Op.CARD),
        MEMBERS(Codec.Op.MEMBERS), EXPIRE(Codec.Op.EXPIRE),
        TTL(Codec.Op.TTL), SETEX(Codec.Op.SETEX),
        ADDSETEX(Codec.Op.ADDSETEX), PUBLISH(Codec.Op.PUBLISH),
        SUBSCRIBE(Codec.Op.SUBSCRIBE), PSUBSCRIBE(Codec.Op.PSUBSCRIBE),
        UNSUBSCRIBE(Codec.Op.UNSUBSCRIBE), CHANNELS(Codec.Op.CHANNELS),
        STATS(Codec.Op.STATS), AUTH(Codec.Op.AUTH), QUIT(Codec.Op.QUIT),
        CANCEL(Codec.Op.CANCEL), HSET(Codec.Op.HSET), HGET(Codec.Op.HGET),
        HDEL(Codec.Op.HDEL), HGETALL(Codec.Op.HGETALL),
        HLEN(Codec.Op.HLEN), HINCRBY(Codec.Op.HINCRBY),
        SCAN(Codec.Op.SCAN), MGET(Codec.Op.MGET), MSET(Codec.Op.MSET);

        final int opcode;
        OpName(int opcode) { this.opcode = opcode; }

        boolean isWrite() {
            return switch (this) {
                case SET, DEL, INCR, INCRBY, DECRBY, SETCTR, ADDSET, DELSET,
                     EXPIRE, SETEX, ADDSETEX, HSET, HDEL, HINCRBY, MSET -> true;
                default -> false;
            };
        }

        boolean idempotentOk() {
            return isWrite() && this != MSET;
        }
    }

    record Built(byte[] wire, boolean quiet, boolean cursor) {}

    private Object call(OpName op, Object[] args, OpOptions o) {
        lock.lock();
        try {
            return callLocked(op, args, o);
        } finally { lock.unlock(); }
    }

    private Object callLocked(OpName op, Object[] args, OpOptions o) {
        if (isV1()) return v1Call(op, args);
        Built built = buildOp(op, args, o, false);
        ExecutionState state = (op.isWrite() || op == OpName.PUBLISH)
            ? ExecutionState.MAYBE_COMMITTED : ExecutionState.NOT_EXECUTED;
        writeAll(built.wire(), state);
        if (built.quiet()) return Boolean.TRUE;
        return readReply(built.cursor());
    }

    Built buildOp(OpName op, Object[] args, OpOptions o, boolean inBatch) {
        if (closed) throw new BeatException.Closed("client closed");
        if (inBatch && (op == OpName.QUIT || op == OpName.SUBSCRIBE
                || op == OpName.PSUBSCRIBE || op == OpName.UNSUBSCRIBE))
            throw new BeatException.Invalid(op + " illegal inside BATCH (spec 9A)");
        validateOpts(op, o);
        Object[] encoded = encodeArgs(op, args);
        byte[] key = (byte[]) encoded[0];
        byte[] argBytes = (byte[]) encoded[1];
        boolean cursor = (Boolean) encoded[2];
        boolean quiet = o != null && Boolean.TRUE.equals(o.quiet);
        byte[] wire = Codec.frame(op.opcode, key, argBytes, quiet,
                                  Codec.extBlock(o), null);
        return new Built(wire, quiet, cursor);
    }

    private void validateOpts(OpName op, OpOptions o) {
        if (o == null) return;
        if (Boolean.TRUE.equals(o.quiet)) {
            if (!op.isWrite() && op != OpName.PUBLISH)
                throw new BeatException.Invalid("QUIET illegal on " + op + " (spec 5)");
            featureCheck(Codec.Feature.QUIET, "QUIET");
        }
        if (o.durability != null) {
            if (o.durability < 0 || o.durability > 3)
                throw new BeatException.Invalid("durability must be 0..3");
            featureCheck(Codec.Feature.DURABILITY_LEVELS, "DURABILITY_LEVELS");
            if (hello != null && o.durability > hello.maxDurability())
                throw new BeatException.Invalid(
                    "durability " + o.durability + " > max_durability " + hello.maxDurability());
        }
        if (o.deadlineMs != null) {
            if (o.deadlineMs < 0 || o.deadlineMs > 600_000)
                throw new BeatException.Invalid("deadlineMs must be 0..600000");
            featureCheck(Codec.Feature.DEADLINE, "DEADLINE");
        }
        if (o.idempotencyKey != null) {
            if (!op.idempotentOk())
                throw new BeatException.Invalid(
                    "idempotency key illegal on " + op + " (single-shard W only, spec 18)");
            if (o.idempotencyKey.length != 16)
                throw new BeatException.Invalid("idempotencyKey must be 16 bytes");
            featureCheck(Codec.Feature.IDEMPOTENCY, "IDEMPOTENCY");
        }
        if (o.traceId != null && o.traceId.length != 16)
            throw new BeatException.Invalid("traceId must be 16 bytes");
        switch (op) {
            case HSET, HGET, HDEL, HGETALL, HLEN, HINCRBY ->
                featureCheck(Codec.Feature.HASH_OPS, "HASH_OPS");
            case MGET, MSET -> featureCheck(Codec.Feature.MGET_MSET, "MGET_MSET");
            default -> {}
        }
    }

    private void featureCheck(int bit, String name) {
        if (hello != null && !hello.feature(bit))
            throw new BeatException.Feature(name + " not negotiated");
    }

    private byte[] checkKey(Object key) {
        byte[] k = toBytes(key);
        int max = hello != null ? hello.maxKey() : Codec.MAX_KEY;
        if (k.length == 0) throw new BeatException.Invalid("key empty");
        if (k.length > max)
            throw new BeatException.Invalid("key " + k.length + " > max_key " + max);
        return k;
    }

    private byte[] checkValue(Object value) {
        byte[] v = toBytes(value);
        int max = hello != null ? hello.maxValueToServer() : Codec.MAX_VALUE;
        if (v.length > max)
            throw new BeatException.Invalid("value " + v.length + " > max_value " + max);
        return v;
    }

    static byte[] toBytes(Object o) {
        if (o == null) return new byte[0];
        if (o instanceof byte[] b) return b;
        return o.toString().getBytes(StandardCharsets.UTF_8);
    }

    private static byte[] member(Object m) {
        byte[] b = toBytes(m);
        if (b.length > 65_535) throw new BeatException.Invalid("member > 65535");
        ByteBuffer buf = Codec.le(2 + b.length);
        buf.putShort((short) b.length).put(b);
        return buf.array();
    }

    private static byte[] ttlBytes(long ttlMs) {
        if (ttlMs < 1 || ttlMs > Integer.MAX_VALUE)
            throw new BeatException.Invalid("ttl_ms must be 1..2^31-1 (spec 23)");
        return Codec.le(8).putLong(ttlMs).array();
    }

    private static byte[] i64(long v) {
        return Codec.le(8).putLong(v).array();
    }

    private static byte[] concat(byte[]... parts) {
        int len = 0;
        for (byte[] p : parts) len += p.length;
        ByteBuffer b = Codec.le(len);
        for (byte[] p : parts) b.put(p);
        return b.array();
    }

    private Object[] encodeArgs(OpName op, Object[] a) {
        switch (op) {
            case PING: return new Object[]{new byte[0],
                a.length > 0 && a[0] != null ? toBytes(a[0]) : new byte[0], false};
            case GET, DEL, INCR, CARD, TTL, HGETALL, HLEN:
                return new Object[]{checkKey(a[0]), new byte[0], false};
            case SET: return new Object[]{checkKey(a[0]), checkValue(a[1]), false};
            case INCRBY, DECRBY, SETCTR:
                return new Object[]{checkKey(a[0]), i64(((Number) a[1]).longValue()), false};
            case ADDSET, DELSET, HASSET, HGET, HDEL:
                return new Object[]{checkKey(a[0]), member(a[1]), false};
            case MEMBERS, SCAN: {
                long cursor = ((Number) a[1]).longValue();
                int count = ((Number) a[2]).intValue();
                if (count < 1 || count > 10_000)
                    throw new BeatException.Invalid("count must be 1..10000 (spec 16)");
                ByteBuffer args = Codec.le(12);
                args.putLong(cursor).putInt(count);
                return new Object[]{checkKey(a[0]), args.array(), true};
            }
            case EXPIRE:
                return new Object[]{checkKey(a[0]),
                    ttlBytes(((Number) a[1]).longValue()), false};
            case SETEX:
                return new Object[]{checkKey(a[0]),
                    concat(ttlBytes(((Number) a[1]).longValue()), checkValue(a[2])), false};
            case ADDSETEX:
                return new Object[]{checkKey(a[0]),
                    concat(ttlBytes(((Number) a[1]).longValue()), member(a[2])), false};
            case PUBLISH: {
                byte[] msg = toBytes(a[1]);
                int cap = hello != null ? hello.maxPushPayload() : 262_144;
                if (msg.length > cap)
                    throw new BeatException.Invalid(
                        "publish payload > max_push_payload " + cap);
                return new Object[]{checkKey(a[0]), msg, false};
            }
            case SUBSCRIBE, PSUBSCRIBE:
                return new Object[]{checkKey(a[0]), new byte[0], false};
            case UNSUBSCRIBE, CHANNELS:
                return new Object[]{a.length > 0 && a[0] != null
                    ? checkKey(a[0]) : new byte[0], new byte[0], false};
            case STATS, QUIT:
                return new Object[]{new byte[0], new byte[0], false};
            case AUTH: {
                byte[] tok = toBytes(a[0]);
                if (tok.length > 4096)
                    throw new BeatException.Invalid("auth token > 4096");
                return new Object[]{new byte[0], tok, false};
            }
            case CANCEL:
                return new Object[]{new byte[0],
                    Codec.le(4).putInt(((Number) a[0]).intValue()).array(), false};
            case HSET:
                return new Object[]{checkKey(a[0]),
                    concat(member(a[1]), checkValue(a[2])), false};
            case HINCRBY:
                return new Object[]{checkKey(a[0]),
                    concat(member(a[1]), i64(((Number) a[2]).longValue())), false};
            case MGET: {
                List<?> keys = (List<?>) a[0];
                if (keys.isEmpty() || keys.size() > 10_000)
                    throw new BeatException.Invalid("mget count 1..10000");
                List<byte[]> parts = new ArrayList<>();
                parts.add(Codec.le(4).putInt(keys.size()).array());
                for (Object k : keys) {
                    byte[] kb = checkKey(k);
                    parts.add(Codec.le(2).putShort((short) kb.length).array());
                    parts.add(kb);
                }
                return new Object[]{new byte[0],
                    concat(parts.toArray(new byte[0][])), false};
            }
            case MSET: {
                List<?> pairs = (List<?>) a[0];
                if (pairs.isEmpty() || pairs.size() > 10_000)
                    throw new BeatException.Invalid("mset count 1..10000");
                List<byte[]> parts = new ArrayList<>();
                parts.add(Codec.le(4).putInt(pairs.size()).array());
                for (Object p : pairs) {
                    Object[] pair = (Object[]) p;
                    byte[] kb = checkKey(pair[0]);
                    byte[] vb = checkValue(pair[1]);
                    parts.add(Codec.le(2).putShort((short) kb.length).array());
                    parts.add(kb);
                    parts.add(Codec.le(4).putInt(vb.length).array());
                    parts.add(vb);
                }
                return new Object[]{new byte[0],
                    concat(parts.toArray(new byte[0][])), false};
            }
            default: throw new BeatException.Invalid("unknown op " + op);
        }
    }

    // ---- public operations ----

    public Object ping() { return call(OpName.PING, new Object[0], OpOptions.NONE); }
    public byte[] ping(byte[] payload) {
        return (byte[]) call(OpName.PING, new Object[]{payload}, OpOptions.NONE);
    }
    public byte[] get(String key) { return get(key, OpOptions.NONE); }
    public byte[] get(String key, OpOptions o) {
        if (o != OpOptions.NONE || isV1())
            return (byte[]) call(OpName.GET, new Object[]{key}, o);
        lock.lock();
        try {
            if (closed) throw new BeatException.Closed("client closed");
            byte[] wire = prepGetWire;
            if (wire == null || !key.equals(prepGetKey)) {
                wire = Codec.frame(Codec.Op.GET, checkKey(key), new byte[0]);
                prepGetKey = key; prepGetWire = wire;
            }
            writeAll(wire, ExecutionState.NOT_EXECUTED);
            return (byte[]) readReplyFast();
        } finally { lock.unlock(); }
    }
    public String getString(String key) {
        byte[] v = get(key);
        return v == null ? null : new String(v, StandardCharsets.UTF_8);
    }
    public void set(String key, byte[] value) { set(key, value, OpOptions.NONE); }
    public void set(String key, String value) {
        set(key, value.getBytes(StandardCharsets.UTF_8), OpOptions.NONE);
    }
    public void set(String key, byte[] value, OpOptions o) {
        if (o != OpOptions.NONE || isV1()) {
            call(OpName.SET, new Object[]{key, value}, o);
            return;
        }
        lock.lock();
        try {
            if (closed) throw new BeatException.Closed("client closed");
            byte[] wire = prepSetWire;
            if (wire == null || !key.equals(prepSetKey)
                    || !Arrays.equals(value, prepSetVal)) {
                wire = Codec.frame(Codec.Op.SET, checkKey(key), checkValue(value));
                prepSetKey = key;
                prepSetVal = Arrays.copyOf(value, value.length);
                prepSetWire = wire;
            }
            writeAll(wire, ExecutionState.MAYBE_COMMITTED);
            readReplyFast();
        } finally { lock.unlock(); }
    }
    public long del(String key) {
        if (isV1()) return (Long) call(OpName.DEL, new Object[]{key}, OpOptions.NONE);
        lock.lock();
        try {
            if (closed) throw new BeatException.Closed("client closed");
            byte[] wire = prepDelWire;
            if (wire == null || !key.equals(prepDelKey)) {
                wire = Codec.frame(Codec.Op.DEL, checkKey(key), new byte[0]);
                prepDelKey = key; prepDelWire = wire;
            }
            writeAll(wire, ExecutionState.MAYBE_COMMITTED);
            return (Long) readReplyFast();
        } finally { lock.unlock(); }
    }
    public long incr(String key) { return incr(key, OpOptions.NONE); }
    public long incr(String key, OpOptions o) {
        if (o != OpOptions.NONE || isV1())
            return (Long) call(OpName.INCR, new Object[]{key}, o);
        lock.lock();
        try {
            if (closed) throw new BeatException.Closed("client closed");
            byte[] wire = prepIncrWire;
            if (wire == null || !key.equals(prepIncrKey)) {
                wire = Codec.frame(Codec.Op.INCR, checkKey(key), new byte[0]);
                prepIncrKey = key; prepIncrWire = wire;
            }
            writeAll(wire, ExecutionState.MAYBE_COMMITTED);
            return (Long) readReplyFast();
        } finally { lock.unlock(); }
    }
    public long incrBy(String key, long delta) {
        return (Long) call(OpName.INCRBY, new Object[]{key, delta}, OpOptions.NONE);
    }
    public long decrBy(String key, long delta) {
        return (Long) call(OpName.DECRBY, new Object[]{key, delta}, OpOptions.NONE);
    }
    public void setCtr(String key, long value) {
        call(OpName.SETCTR, new Object[]{key, value}, OpOptions.NONE);
    }
    public long addSet(String key, String member) {
        return (Long) call(OpName.ADDSET, new Object[]{key, member}, OpOptions.NONE);
    }
    public long delSet(String key, String member) {
        return (Long) call(OpName.DELSET, new Object[]{key, member}, OpOptions.NONE);
    }
    public boolean hasSet(String key, String member) {
        return (Boolean) call(OpName.HASSET, new Object[]{key, member}, OpOptions.NONE);
    }
    public long card(String key) {
        return (Long) call(OpName.CARD, new Object[]{key}, OpOptions.NONE);
    }
    public Codec.CursorPage members(String key, long cursor, int count) {
        return (Codec.CursorPage) call(OpName.MEMBERS,
            new Object[]{key, cursor, count}, OpOptions.NONE);
    }
    public boolean expire(String key, long ttlMs) {
        return (Boolean) call(OpName.EXPIRE, new Object[]{key, ttlMs}, OpOptions.NONE);
    }
    public long ttl(String key) {
        return (Long) call(OpName.TTL, new Object[]{key}, OpOptions.NONE);
    }
    public void setEx(String key, long ttlMs, byte[] value) {
        call(OpName.SETEX, new Object[]{key, ttlMs, value}, OpOptions.NONE);
    }
    public void addSetEx(String key, long ttlMs, String member) {
        call(OpName.ADDSETEX, new Object[]{key, ttlMs, member}, OpOptions.NONE);
    }
    public long publish(String channel, byte[] message) {
        return publish(channel, message, OpOptions.NONE);
    }
    public long publish(String channel, byte[] message, OpOptions o) {
        if (o != OpOptions.NONE || isV1()) {
            Object r = call(OpName.PUBLISH, new Object[]{channel, message}, o);
            return r instanceof Long l ? l : -1;
        }
        lock.lock();
        try {
            if (closed) throw new BeatException.Closed("client closed");
            byte[] wire = prepPubWire;
            if (wire == null || !channel.equals(prepPubChan)
                    || !Arrays.equals(message, prepPubVal)) {
                int cap = hello != null ? hello.maxPushPayload() : 262_144;
                if (message.length > cap)
                    throw new BeatException.Invalid(
                        "publish payload > max_push_payload " + cap);
                wire = Codec.frame(Codec.Op.PUBLISH, checkKey(channel), message);
                prepPubChan = channel;
                prepPubVal = Arrays.copyOf(message, message.length);
                prepPubWire = wire;
            }
            writeAll(wire, ExecutionState.MAYBE_COMMITTED);
            Object r = readReplyFast();
            return r instanceof Long l ? l : -1;
        } finally { lock.unlock(); }
    }
    public void subscribe(String channel) {
        call(OpName.SUBSCRIBE, new Object[]{channel}, OpOptions.NONE);
        subs.put(channel, false);
    }
    public void psubscribe(String pattern) {
        call(OpName.PSUBSCRIBE, new Object[]{pattern}, OpOptions.NONE);
        subs.put(pattern, true);
    }
    public void unsubscribe(String channel) {
        call(OpName.UNSUBSCRIBE, new Object[]{channel}, OpOptions.NONE);
        if (channel == null) subs.clear(); else subs.remove(channel);
    }
    @SuppressWarnings("unchecked")
    public List<Object> channels(String pattern) {
        return (List<Object>) call(OpName.CHANNELS, new Object[]{pattern}, OpOptions.NONE);
    }
    @SuppressWarnings("unchecked")
    public Map<String, Object> stats() {
        return (Map<String, Object>) call(OpName.STATS, new Object[0], OpOptions.NONE);
    }
    public long cancel(int targetId) {
        return (Long) call(OpName.CANCEL, new Object[]{targetId}, OpOptions.NONE);
    }
    public void hset(String key, String field, byte[] value) {
        call(OpName.HSET, new Object[]{key, field, value}, OpOptions.NONE);
    }
    public byte[] hget(String key, String field) {
        return (byte[]) call(OpName.HGET, new Object[]{key, field}, OpOptions.NONE);
    }
    public long hdel(String key, String field) {
        return (Long) call(OpName.HDEL, new Object[]{key, field}, OpOptions.NONE);
    }
    @SuppressWarnings("unchecked")
    public Map<String, Object> hgetAll(String key) {
        return (Map<String, Object>) call(OpName.HGETALL, new Object[]{key}, OpOptions.NONE);
    }
    public long hlen(String key) {
        return (Long) call(OpName.HLEN, new Object[]{key}, OpOptions.NONE);
    }
    public long hincrBy(String key, String field, long delta) {
        return (Long) call(OpName.HINCRBY, new Object[]{key, field, delta}, OpOptions.NONE);
    }
    public Codec.CursorPage scan(String prefix, long cursor, int count) {
        return (Codec.CursorPage) call(OpName.SCAN,
            new Object[]{prefix, cursor, count}, OpOptions.NONE);
    }
    @SuppressWarnings("unchecked")
    public List<Object> mget(List<String> keys) {
        return (List<Object>) call(OpName.MGET, new Object[]{keys}, OpOptions.NONE);
    }
    public long mset(List<Object[]> pairs) {
        return mset(pairs, OpOptions.NONE);
    }
    public long mset(List<Object[]> pairs, OpOptions o) {
        return (Long) call(OpName.MSET, new Object[]{pairs}, o);
    }

    // ---- pipeline / batch ----

    /** One command for pipeline/batch: name + args + options. */
    public record Cmd(String name, Object[] args, OpOptions opts) {
        public Cmd(String name, Object... args) {
            this(name, args, OpOptions.NONE);
        }
    }

    private Built buildCmd(Cmd cmd, boolean inBatch) {
        OpName op = OpName.valueOf(cmd.name().toUpperCase());
        return buildOp(op, cmd.args(), cmd.opts(), inBatch);
    }

    /** N frames, one write, FIFO replies. Quiet cmds yield Boolean.TRUE. */
    public List<Object> pipeline(List<Cmd> cmds) {
        lock.lock();
        try {
            if (isV1()) {
                List<Object> out = new ArrayList<>();
                for (Cmd c : cmds)
                    out.add(v1Call(OpName.valueOf(c.name().toUpperCase()), c.args()));
                return out;
            }
            byte[] prepared = preparedWire(cmds, false);
            if (prepared != null) {
                writeAll(prepared, ExecutionState.MAYBE_COMMITTED);
                List<Object> results = new ArrayList<>(cmds.size());
                for (int i = 0; i < cmds.size(); i++)
                    results.add(readReplyFast());
                return results;
            }
            List<Built> built = new ArrayList<>(cmds.size());
            int total = 0;
            for (Cmd c : cmds) {
                Built b = buildCmd(c, false);
                built.add(b);
                total += b.wire().length;
            }
            ByteBuffer wire = ByteBuffer.allocate(total);
            for (Built b : built) wire.put(b.wire());
            writeAll(wire.array(), ExecutionState.MAYBE_COMMITTED);
            List<Object> results = new ArrayList<>(cmds.size());
            for (Built b : built)
                results.add(b.quiet() ? Boolean.TRUE : readReply(b.cursor()));
            return results;
        } finally { lock.unlock(); }
    }

    /**
     * BATCH envelope (spec 9A): one frame, per-op results/errors in
     * place (Server exceptions returned as values, never hidden).
     * Not a transaction.
     */
    public List<Object> batch(List<Cmd> cmds) {
        return batch(cmds, OpOptions.NONE);
    }

    public List<Object> batch(List<Cmd> cmds, OpOptions outer) {
        lock.lock();
        try {
            if (isV1()) throw new BeatException.Invalid("BATCH unavailable on v1 fallback");
            featureCheck(Codec.Feature.BATCH, "BATCH");
            if (hello != null && cmds.size() > hello.maxBatchOps())
                throw new BeatException.Invalid(
                    "batch " + cmds.size() + " > max_batch_ops " + hello.maxBatchOps());
            byte[] prepared = outer == OpOptions.NONE
                ? preparedWire(cmds, true) : null;
            List<Built> built = null;
            if (prepared != null) {
                writeAll(prepared, ExecutionState.MAYBE_COMMITTED);
                return readBatchFast(cmds.size());
            } else {
                built = new ArrayList<>(cmds.size());
                int total = 0;
                for (Cmd c : cmds) {
                    Built b = buildCmd(c, true);
                    built.add(b);
                    total += b.wire().length;
                }
                ByteBuffer subs = ByteBuffer.allocate(total);
                for (Built b : built) subs.put(b.wire());
                byte[] wire = Codec.frame(Codec.Op.BATCH, new byte[0], subs.array(),
                                          false, Codec.extBlock(outer), null);
                writeAll(wire, ExecutionState.MAYBE_COMMITTED);
            }
            List<Codec.Frame> slots = new ArrayList<>();
            while (true) {
                Codec.Frame fr = readFrame(opts.timeoutMs,
                                           ExecutionState.MAYBE_COMMITTED, false);
                if (fr.type() == 0x08) {
                    Codec.Push push = Codec.decodePush(fr.body());
                    if (opts.onPush != null) opts.onPush.accept(push);
                    else pushes.add(push);
                    continue;
                }
                if (fr.type() != 0x09)
                    throw new BeatException.Protocol("expected BATCH_REPLY, got " + fr.type());
                slots.addAll(Codec.decodeBatchReply(fr.body()));
                if ((fr.flags() & 0x04) == 0) break; // MORE (spec 16)
            }
            int expectedCount = built == null ? cmds.size()
                : (int) built.stream().filter(b -> !b.quiet()).count();
            if (slots.size() != expectedCount)
                throw new BeatException.Protocol(
                    "BATCH_REPLY slots " + slots.size() + " != non-quiet ops " + expectedCount);
            List<Object> results = new ArrayList<>(slots.size());
            if (built == null) {
                for (Codec.Frame slot : slots)
                    results.add(Codec.decodeReply(slot, false, false));
            } else {
                List<Built> expected = built.stream().filter(b -> !b.quiet()).toList();
                for (int i = 0; i < slots.size(); i++)
                    results.add(Codec.decodeReply(slots.get(i), expected.get(i).cursor(), false));
            }
            return results;
        } finally { lock.unlock(); }
    }

    /**
     * BATCH_REPLY decode in place: slots decoded straight from the
     * read buffer; ERROR/ext slots fall back to generic decode.
     * Caller holds lock, envelope already written.
     */
    private List<Object> readBatchFast(int expectedCount) {
        List<Object> results = new ArrayList<>(expectedCount);
        while (true) {
            int avail = rlen - roff;
            if (avail >= 8) {
                int type = rbuf[roff] & 0xFF;
                int flags = rbuf[roff + 1] & 0xFF;
                int bodyLen = u32le(rbuf, roff + 4);
                if ((flags & 0xE8) != 0 || bodyLen < 0
                        || bodyLen > (hello != null ? hello.maxFrameBody()
                                                    : Codec.MAX_FRAME_BODY)) {
                    closeQuietly();
                    throw new BeatException.Protocol("bad BATCH_REPLY header");
                }
                int idLen = (flags & 0x02) != 0 ? 4 : 0;
                if (avail >= 8 + idLen + bodyLen) {
                    if (type == 0x08) {
                        Codec.Frame fr = readFrame(opts.timeoutMs,
                            ExecutionState.MAYBE_COMMITTED, false);
                        Codec.Push push = Codec.decodePush(fr.body());
                        if (opts.onPush != null) opts.onPush.accept(push);
                        else pushes.add(push);
                        continue;
                    }
                    if (type != 0x09)
                        throw new BeatException.Protocol(
                            "expected BATCH_REPLY, got " + type);
                    int p = roff + 8 + idLen;
                    int end = p + bodyLen;
                    if ((flags & 0x10) != 0) {
                        int extLen = (rbuf[p] & 0xFF)
                            | ((rbuf[p + 1] & 0xFF) << 8);
                        if (extLen < 2 || extLen > bodyLen) {
                            closeQuietly();
                            throw new BeatException.Protocol("ext_len invalid");
                        }
                        p += extLen;
                    }
                    while (p < end) {
                        if (p + 8 > end) {
                            closeQuietly();
                            throw new BeatException.Protocol("slot truncated");
                        }
                        int stype = rbuf[p] & 0xFF;
                        int sflags = rbuf[p + 1] & 0xFF;
                        int sbody = u32le(rbuf, p + 4);
                        int sidLen = (sflags & 0x02) != 0 ? 4 : 0;
                        int slotTotal = 8 + sidLen + sbody;
                        if (sbody < 0 || p + slotTotal > end) {
                            closeQuietly();
                            throw new BeatException.Protocol("slot overrun");
                        }
                        if (sflags == 0 && stype <= 0x04) {
                            int bp = p + 8;
                            switch (stype) {
                                case 0x00 -> results.add(Boolean.TRUE);
                                case 0x01 -> results.add(
                                    Arrays.copyOfRange(rbuf, bp, bp + sbody));
                                case 0x02 -> {
                                    if (sbody != 8) {
                                        closeQuietly();
                                        throw new BeatException.Protocol("INT body != 8");
                                    }
                                    results.add(i64le(rbuf, bp));
                                }
                                case 0x03 -> {
                                    if (sbody != 1 || rbuf[bp] > 1) {
                                        closeQuietly();
                                        throw new BeatException.Protocol("BOOL body invalid");
                                    }
                                    results.add(rbuf[bp] == 1);
                                }
                                default -> results.add(null);
                            }
                        } else {
                            int[] consumed = new int[1];
                            Codec.Frame slot = Codec.parseFrame(rbuf, p,
                                slotTotal, Codec.MAX_FRAME_BODY, consumed);
                            if (slot.type() == 0x09)
                                throw new BeatException.Protocol("nested BATCH_REPLY");
                            results.add(Codec.decodeReply(slot, false, false));
                        }
                        p += slotTotal;
                    }
                    roff = end;
                    if (roff == rlen) { roff = 0; rlen = 0; }
                    if ((flags & 0x04) == 0) break; // MORE (spec 16)
                    continue;
                }
            }
            try {
                setSoTimeoutCached(opts.timeoutMs);
                compactReadBuf();
                int n = in.read(rbuf, rlen, rbuf.length - rlen);
                if (n < 0) {
                    closeQuietly();
                    throw new BeatException.Io("connection closed by server",
                                               ExecutionState.MAYBE_COMMITTED);
                }
                rlen += n;
            } catch (SocketTimeoutException e) {
                closeQuietly();
                throw new BeatException.Timeout("read timeout",
                                                ExecutionState.MAYBE_COMMITTED);
            } catch (IOException e) {
                closeQuietly();
                throw new BeatException.Io("read: " + e.getMessage(),
                                           ExecutionState.MAYBE_COMMITTED);
            }
        }
        if (results.size() != expectedCount)
            throw new BeatException.Protocol("BATCH_REPLY slots "
                + results.size() + " != non-quiet ops " + expectedCount);
        return results;
    }

    /**
     * Prepared wire for a reused Cmd list of hot ops (get/set/incr/
     * del, no per-op options): built+validated once, reused while
     * the same list holds the same Cmd objects. Returns null when
     * any cmd is not a hot op (generic path). For batch, the wire is
     * the BATCH envelope around the same sub-frames.
     */
    private byte[] preparedWire(List<Cmd> cmds, boolean batch) {
        if (prepCmds == cmds && prepCmdSnapshot != null
                && prepCmdSnapshot.length == cmds.size()) {
            boolean same = true;
            for (int i = 0; i < cmds.size(); i++)
                if (prepCmdSnapshot[i] != cmds.get(i)) { same = false; break; }
            if (same) {
                byte[] w = batch ? prepBatchWire : prepPipeWire;
                if (w != null) return w;
            }
        }
        int total = 0;
        byte[][] frames = new byte[cmds.size()][];
        for (int i = 0; i < cmds.size(); i++) {
            Cmd c = cmds.get(i);
            if (c.opts() != OpOptions.NONE) return null;
            byte[] f = switch (c.name()) {
                case "get" -> Codec.frame(Codec.Op.GET,
                    checkKey(c.args()[0]), new byte[0]);
                case "del" -> Codec.frame(Codec.Op.DEL,
                    checkKey(c.args()[0]), new byte[0]);
                case "incr" -> Codec.frame(Codec.Op.INCR,
                    checkKey(c.args()[0]), new byte[0]);
                case "set" -> Codec.frame(Codec.Op.SET,
                    checkKey(c.args()[0]), checkValue(c.args()[1]));
                default -> null;
            };
            if (f == null) return null;
            frames[i] = f;
            total += f.length;
        }
        byte[] pipe = new byte[total];
        int off = 0;
        for (byte[] f : frames) {
            System.arraycopy(f, 0, pipe, off, f.length);
            off += f.length;
        }
        byte[] batchWire = Codec.frame(Codec.Op.BATCH, new byte[0], pipe);
        prepCmds = cmds;
        prepCmdSnapshot = cmds.toArray(new Cmd[0]);
        prepPipeWire = pipe;
        prepBatchWire = batchWire;
        return batch ? batchWire : pipe;
    }

    // ---- async twins (virtual threads) ----

    public CompletableFuture<byte[]> getAsync(String key) {
        return CompletableFuture.supplyAsync(() -> get(key), ASYNC);
    }

    public CompletableFuture<Void> setAsync(String key, byte[] value) {
        return CompletableFuture.runAsync(() -> set(key, value), ASYNC);
    }

    public CompletableFuture<Long> incrAsync(String key) {
        return CompletableFuture.supplyAsync(() -> incr(key), ASYNC);
    }

    public CompletableFuture<List<Object>> pipelineAsync(List<Cmd> cmds) {
        return CompletableFuture.supplyAsync(() -> pipeline(cmds), ASYNC);
    }

    public CompletableFuture<List<Object>> batchAsync(List<Cmd> cmds) {
        return CompletableFuture.supplyAsync(() -> batch(cmds), ASYNC);
    }

    // ---- v1 fallback adapter (common ops only) ----

    private Object v1Call(OpName op, Object[] a) {
        try {
            return switch (op) {
                case PING -> { v1.ping(); yield Boolean.TRUE; }
                case GET -> {
                    String v = v1.get((String) a[0]);
                    yield v == null ? null : v.getBytes(StandardCharsets.UTF_8);
                }
                case SET -> {
                    v1.set((String) a[0],
                           new String(toBytes(a[1]), StandardCharsets.UTF_8));
                    yield Boolean.TRUE;
                }
                case DEL -> v1.del((String) a[0]) ? 1L : 0L;
                case INCR -> v1.incr((String) a[0]);
                case INCRBY -> v1.incrBy((String) a[0], ((Number) a[1]).longValue());
                case ADDSET -> { v1.addSet((String) a[0], (String) a[1]); yield 1L; }
                case HASSET -> v1.hasSet((String) a[0], (String) a[1]);
                case CARD -> v1.card((String) a[0]);
                case MEMBERS -> new Codec.CursorPage(0,
                    new ArrayList<>(v1.members((String) a[0])));
                case PUBLISH -> v1.publish((String) a[0],
                    new String(toBytes(a[1]), StandardCharsets.UTF_8));
                default -> throw new BeatException.Invalid(
                    op + " unavailable on v1 fallback connection");
            };
        } catch (IOException e) {
            throw new BeatException.Io(e.getMessage(), ExecutionState.MAYBE_COMMITTED);
        }
    }

}
