package beat;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.StandardProtocolFamily;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.SocketChannel;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.locks.ReentrantLock;
import javax.net.ssl.SNIHostName;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;

/**
 * One connection to a Beat server. Zero dependencies (java.net /
 * javax.net.ssl only), protocol-exact with docs/protocol.md.
 *
 * <p>Thread-safe: operations are serialized on the connection
 * (per-connection FIFO is the protocol's guarantee). For parallel
 * throughput use {@link Pool}; for depth on one connection use
 * {@link #pipelineBatch(Batch)}.
 *
 * <p>No hidden retries: a failed write may or may not have applied.
 * {@link #reconnect(Backoff)} redials only, never replays. A timeout
 * or IO failure mid-operation kills the connection (the reply stream
 * can no longer be trusted in sync); the client then reports
 * {@code closed} until reconnected or discarded by its pool.
 *
 * <p>Fast path: prepared-line cache (a repeated command skips
 * validation and building), reused write/read buffers, in-place
 * reply parsing, one write syscall per operation or pipeline.
 */
public final class Client implements AutoCloseable {
    // Host resolution cache: many-connection clients (pool prewarm,
    // virtual-thread fleets) should not re-resolve per dial.
    private static final java.util.concurrent.ConcurrentHashMap<String, InetAddress[]>
        RESOLVED = new java.util.concurrent.ConcurrentHashMap<>();

    private final Options opts;
    private Socket socket;
    private InputStream in;
    private OutputStream out;
    private volatile boolean closed;
    private volatile boolean broken;
    // ReentrantLock, not synchronized: a virtual thread blocked on
    // socket IO while holding a monitor pins its carrier thread
    // (Java 21), which serializes pool/many-connection workloads.
    // A ReentrantLock holder unmounts instead.
    private final ReentrantLock lock = new ReentrantLock();

    private byte[] rbuf = new byte[8_192]; // grows if a reply line needs it
    private int rpos, rend;
    private byte[] wbuf = new byte[4_096]; // grows for pipelines/big values
    private int curSoTimeout;
    private long deadlineNanos; // 0 = none, for the op in flight

    private final ConcurrentLinkedDeque<Delivery> pendingDeliveries = new ConcurrentLinkedDeque<>();

    /** A pub/sub delivery: {@code ! <channel> <message>}. */
    public record Delivery(String channel, String message) {}

    // Prepared-line cache: last command per verb, built+validated.
    private static final class Prepared {
        String a, b; long n; boolean hasN; byte[] line;
    }
    private final Prepared[] prepared = new Prepared[20];
    private Batch preparedBatch;
    private int preparedBatchMod = -1;
    private byte[] preparedBatchLine;

    private Client(Options opts) { this.opts = opts; }

    public static Client connect(Options opts) throws IOException {
        Client c = new Client(opts);
        c.dial();
        return c;
    }

    public static Client connect(String host, int port) throws IOException {
        return connect(Options.of(host, port));
    }

    /** Dial with bounded backoff. Only dialing is retried. */
    public static Client connectWithBackoff(Options opts, Backoff backoff) throws IOException {
        IOException last = null;
        for (int attempt = 1; attempt <= backoff.attempts(); attempt++) {
            try {
                return connect(opts);
            } catch (IOException e) {
                last = e;
                if (!BeatException.dialRetryable(e) || attempt == backoff.attempts()) throw e;
                sleep(backoff.delayMs(attempt));
            }
        }
        throw last; // unreachable
    }

    /**
     * Redial after a failure (or close), keeping options/TLS identity.
     * Never replays the failed operation — re-issuing an idempotent
     * SET/GET is safe; INCR/DEL need a check first.
     */
    public void reconnect(Backoff backoff) throws IOException {
        lock.lock();
        try {
        closeSocketQuietly();
        IOException last = null;
        for (int attempt = 1; attempt <= backoff.attempts(); attempt++) {
            try {
                dial();
                return;
            } catch (IOException e) {
                last = e;
                if (!BeatException.dialRetryable(e) || attempt == backoff.attempts()) throw e;
                sleep(backoff.delayMs(attempt));
            }
        }
        throw last; // unreachable
        } finally { lock.unlock(); }
    }

    private static void sleep(long ms) throws IOException {
        if (ms <= 0) return;
        try { Thread.sleep(ms); }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new BeatException(BeatException.Kind.CANCELED, "interrupted during backoff", e);
        }
    }

    private void dial() throws IOException {
        // Resolve first, then open the socket in the resolved
        // address's family. A default dual-stack socket connecting
        // to an IPv4 literal is blackholed on some hosts (observed
        // on an IPv6-intercepted VM: connect succeeds, data never
        // arrives); family-matched sockets avoid that class of
        // failure. Addresses are tried in resolver order; the
        // connect timeout applies per address.
        InetAddress[] addrs = RESOLVED.get(opts.host);
        try {
            if (addrs == null) {
                addrs = InetAddress.getAllByName(opts.host);
                RESOLVED.put(opts.host, addrs);
            }
        } catch (IOException e) {
            throw BeatException.io("resolve " + opts.host + ": " + e.getMessage(), e);
        }
        IOException last = null;
        for (InetAddress addr : addrs) {
            try {
                Socket s = connectOne(addr);
                socket = s;
                in = s.getInputStream();
                out = s.getOutputStream();
                rpos = rend = 0;
                curSoTimeout = opts.timeoutMs;
                broken = false;
                closed = false;
                pendingDeliveries.clear();
                return;
            } catch (IOException e) {
                last = e;
                if (e instanceof BeatException be
                        && be.kind() == BeatException.Kind.TLS) throw e;
            }
        }
        throw last;
    }

    private Socket connectOne(InetAddress addr) throws IOException {
        SocketChannel ch = SocketChannel.open(addr instanceof Inet4Address
            ? StandardProtocolFamily.INET : StandardProtocolFamily.INET6);
        Socket s = ch.socket();
        try {
            s.setTcpNoDelay(true);
            ch.configureBlocking(false);
            if (!ch.connect(new InetSocketAddress(addr, opts.port))) {
                try (Selector sel = Selector.open()) {
                    ch.register(sel, SelectionKey.OP_CONNECT);
                    int ready = opts.timeoutMs > 0 ? sel.select(opts.timeoutMs)
                                                   : sel.select();
                    if (ready == 0)
                        throw BeatException.timeout("connect timed out", null);
                }
                ch.finishConnect();
            }
            ch.configureBlocking(true);
            if (opts.timeoutMs > 0) s.setSoTimeout(opts.timeoutMs);
            if (opts.tlsContext != null) {
                String name = opts.serverName != null ? opts.serverName : opts.host;
                SSLSocket ssl = (SSLSocket) opts.tlsContext.getSocketFactory()
                        .createSocket(s, name, opts.port, true);
                ssl.setTcpNoDelay(true);
                if (opts.timeoutMs > 0) ssl.setSoTimeout(opts.timeoutMs);
                SSLParameters p = ssl.getSSLParameters();
                p.setServerNames(List.of(new SNIHostName(name)));
                p.setEndpointIdentificationAlgorithm("HTTPS");
                p.setProtocols(new String[] {"TLSv1.3", "TLSv1.2"});
                ssl.setSSLParameters(p);
                ssl.startHandshake();
                return ssl;
            }
            return s;
        } catch (BeatException e) {
            closeQuietly(s);
            throw e;
        } catch (SocketTimeoutException e) {
            closeQuietly(s);
            throw BeatException.timeout("connect timed out", e);
        } catch (SSLException e) {
            closeQuietly(s);
            throw new BeatException(BeatException.Kind.TLS, "TLS: " + e.getMessage(), e);
        } catch (IOException e) {
            closeQuietly(s);
            throw BeatException.io("connect: " + e.getMessage(), e);
        }
    }

    public boolean isClosed() { return closed; }
    /** True after an IO/timeout/protocol failure; pool discards these. */
    public boolean isBroken() { return broken || closed; }
    public Options options() { return opts; }

    @Override public void close() {
        // No lock: closing the socket is what unblocks an in-flight
        // operation or subscription read holding the lock.
        closed = true;
        closeSocketQuietly();
    }

    private void closeSocketQuietly() {
        if (socket != null) closeQuietly(socket);
        socket = null; in = null; out = null;
    }
    private static void closeQuietly(Socket s) {
        try { s.close(); } catch (IOException ignored) {}
    }

    /** Mark dead after a stream-desyncing failure; next op reports closed. */
    private BeatException kill(BeatException e) {
        broken = true;
        closeSocketQuietly();
        return e;
    }

    // ---------- validation (mirrors the server, fails locally) ----------

    static void checkToken(String s, int max, String what) throws BeatException {
        if (s == null || s.isEmpty() || s.length() > max) throw BeatException.invalidToken(what);
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c < 0x21 || c > 0x7e) throw BeatException.invalidToken(what);
        }
    }
    static void checkKey(String key) throws BeatException { checkToken(key, 256, "key"); }
    static void checkValue(String v) throws BeatException { checkToken(v, 4096, "value"); }

    // ---------- command building ----------

    private int wlen;
    private void wReset() { wlen = 0; }
    private void wEnsure(int extra) {
        if (wlen + extra > wbuf.length) {
            byte[] nb = new byte[Math.max(wbuf.length * 2, wlen + extra)];
            System.arraycopy(wbuf, 0, nb, 0, wlen);
            wbuf = nb;
        }
    }
    private void wBytes(byte[] b) {
        wEnsure(b.length);
        System.arraycopy(b, 0, wbuf, wlen, b.length);
        wlen += b.length;
    }
    private void wAscii(String s) {
        wEnsure(s.length());
        for (int i = 0; i < s.length(); i++) wbuf[wlen++] = (byte) s.charAt(i);
    }
    private void wLong(long v) { wAscii(Long.toString(v)); }
    private void wSpace() { wEnsure(1); wbuf[wlen++] = ' '; }
    private void wNl() { wEnsure(1); wbuf[wlen++] = '\n'; }

    private static byte[] verb(String v) { return v.getBytes(StandardCharsets.US_ASCII); }
    private static final byte[] V_PING = verb("PING"), V_GET = verb("GET"),
        V_SET = verb("SET"), V_DEL = verb("DEL"), V_INCR = verb("INCR"),
        V_INCRBY = verb("INCRBY"), V_DECR = verb("DECR"), V_ADDSET = verb("ADDSET"),
        V_HASSET = verb("HASSET"), V_DELSET = verb("DELSET"), V_CARD = verb("CARD"),
        V_MEMBERS = verb("MEMBERS"), V_EXPIRE = verb("EXPIRE"), V_TTL = verb("TTL"),
        V_PUBLISH = verb("PUBLISH"), V_SUBSCRIBE = verb("SUBSCRIBE");

    // verb slots for the prepared cache
    private static final int S_PING = 0, S_GET = 1, S_SET = 2, S_DEL = 3,
        S_INCR = 4, S_INCRBY = 5, S_DECR = 6, S_ADDSET = 7, S_HASSET = 8,
        S_DELSET = 9, S_CARD = 10, S_MEMBERS = 11, S_EXPIRE = 12, S_TTL = 13,
        S_PUBLISH = 14;

    /**
     * Build (or fetch prepared) line for a typed command into wbuf.
     * Validation happens on cache miss only — a hit means these exact
     * arguments already validated once.
     */
    private void buildLine(int slot, byte[] verb, String a, String b,
                           long n, boolean hasN, int aMax, int bMax) throws BeatException {
        Prepared p = prepared[slot];
        if (p != null && p.hasN == hasN && (!hasN || p.n == n)
                && sameArg(p.a, a) && sameArg(p.b, b)) {
            wReset(); wBytes(p.line);
            return;
        }
        if (a != null) checkToken(a, aMax, aMax > 256 ? "value" : "key");
        if (b != null) checkToken(b, bMax, bMax > 256 ? "value" : "key");
        wReset(); wBytes(verb);
        if (a != null) { wSpace(); wAscii(a); }
        if (b != null) { wSpace(); wAscii(b); }
        if (hasN) { wSpace(); wLong(n); }
        wNl();
        if (p == null) { p = new Prepared(); prepared[slot] = p; }
        p.a = a; p.b = b; p.n = n; p.hasN = hasN;
        p.line = java.util.Arrays.copyOf(wbuf, wlen);
    }
    private static boolean sameArg(String x, String y) {
        return x == y || (x != null && x.equals(y));
    }

    // ---------- wire IO ----------

    private void beginOp() throws BeatException {
        if (closed || socket == null) throw BeatException.closed("client is closed");
        deadlineNanos = opts.timeoutMs > 0
            ? System.nanoTime() + opts.timeoutMs * 1_000_000L : 0;
    }

    private void writeAll(byte[] buf, int len) throws BeatException {
        try {
            out.write(buf, 0, len);
        } catch (SocketTimeoutException e) {
            throw kill(BeatException.timeout("write timed out (may or may not have applied)", e));
        } catch (SSLException e) {
            throw kill(new BeatException(BeatException.Kind.TLS, "TLS write: " + e.getMessage(), e));
        } catch (IOException e) {
            throw kill(BeatException.io("write: " + e.getMessage() + " (may or may not have applied)", e));
        }
    }

    /** One blocking read into rbuf; adjusts SoTimeout to the op deadline. */
    private void fill() throws BeatException {
        if (rpos > 0) {
            System.arraycopy(rbuf, rpos, rbuf, 0, rend - rpos);
            rend -= rpos; rpos = 0;
        }
        if (rend == rbuf.length) {
            if (rbuf.length >= 1 << 20) throw kill(BeatException.protocol("reply line too long"));
            byte[] nb = new byte[rbuf.length * 2];
            System.arraycopy(rbuf, 0, nb, 0, rend);
            rbuf = nb;
        }
        if (deadlineNanos != 0) {
            long remainMs = (deadlineNanos - System.nanoTime()) / 1_000_000L;
            if (remainMs <= 0)
                throw kill(BeatException.timeout("operation timed out (may or may not have applied)", null));
            if (remainMs < curSoTimeout - 1) {
                try { socket.setSoTimeout((int) Math.max(1, remainMs)); }
                catch (IOException ignored) {}
                curSoTimeout = (int) Math.max(1, remainMs);
            }
        }
        int n;
        try {
            n = in.read(rbuf, rend, rbuf.length - rend);
        } catch (SocketTimeoutException e) {
            throw kill(BeatException.timeout("read timed out (may or may not have applied)", e));
        } catch (SSLException e) {
            throw kill(new BeatException(BeatException.Kind.TLS, "TLS read: " + e.getMessage(), e));
        } catch (IOException e) {
            throw kill(BeatException.io("read: " + e.getMessage(), e));
        }
        if (n < 0) throw kill(BeatException.io("connection closed by server", null));
        rend += n;
    }

    // Last line read: [lineOff, lineOff+lineLen) in rbuf, terminator stripped.
    private int lineOff, lineLen;

    private void readLine() throws BeatException {
        for (;;) {
            for (int i = rpos; i < rend; i++) {
                if (rbuf[i] == '\n') {
                    lineOff = rpos;
                    lineLen = i - rpos;
                    if (lineLen > 0 && rbuf[i - 1] == '\r') lineLen--;
                    rpos = i + 1;
                    return;
                }
            }
            fill();
        }
    }

    private String lineString(int off, int len) {
        // Tokens are printable ASCII; Latin-1 decode is the
        // compact-string fast path and identical for 0x21..0x7e.
        return new String(rbuf, off, len, StandardCharsets.ISO_8859_1);
    }

    private long parseLong(int off, int len) throws BeatException {
        if (len == 0) throw kill(BeatException.protocol("empty integer reply"));
        int i = off, end = off + len;
        boolean neg = false;
        if (rbuf[i] == '-') { neg = true; i++; }
        if (i == end) throw kill(BeatException.protocol("bad integer reply"));
        long v = 0;
        for (; i < end; i++) {
            int d = rbuf[i] - '0';
            if (d < 0 || d > 9) throw kill(BeatException.protocol("bad integer reply"));
            v = v * 10 - d; // accumulate negative: covers Long.MIN_VALUE
            if (v > 0) throw kill(BeatException.protocol("integer reply out of range"));
        }
        if (!neg) {
            if (v == Long.MIN_VALUE) throw kill(BeatException.protocol("integer reply out of range"));
            v = -v;
        }
        return v;
    }

    /**
     * Read one reply. {@code !} deliveries interleaved on this
     * connection are queued for {@link #pollDelivery()} and reading
     * continues to the actual reply. Server {@code -ERR} becomes a
     * {@link ServerError} inside the Result (callers decide throw vs
     * per-command); stream failures throw and kill the connection.
     */
    private Result readReply() throws BeatException {
        for (;;) {
            readLine();
            if (lineLen == 0) throw kill(BeatException.protocol("empty reply line"));
            byte p = rbuf[lineOff];
            switch (p) {
                case '+' -> {
                    // Hot statuses without allocating.
                    if (lineLen == 3 && rbuf[lineOff + 1] == 'O' && rbuf[lineOff + 2] == 'K')
                        return Result.status("OK");
                    if (lineLen == 5 && rbuf[lineOff + 1] == 'P')
                        return Result.status("PONG");
                    return Result.status(lineString(lineOff + 1, lineLen - 1));
                }
                case '-' -> {
                    String msg = lineLen > 5 && rbuf[lineOff + 4] == ' '
                        ? lineString(lineOff + 5, lineLen - 5)
                        : lineString(lineOff + 1, lineLen - 1);
                    return Result.error(new ServerError(msg));
                }
                case ':' -> { return Result.integer(parseLong(lineOff + 1, lineLen - 1)); }
                case '$' -> {
                    if (lineLen == 3 && rbuf[lineOff + 1] == '-' && rbuf[lineOff + 2] == '1')
                        return Result.bulk(null);
                    return Result.bulk(lineString(lineOff + 1, lineLen - 1));
                }
                case '*' -> {
                    long n = parseLong(lineOff + 1, lineLen - 1);
                    if (n < 0 || n > 1_000_000)
                        throw kill(BeatException.protocol("bad array header"));
                    List<String> items = new ArrayList<>((int) n);
                    for (long i = 0; i < n; i++) {
                        Result item = readReply();
                        if (item.type() != Result.Type.BULK)
                            throw kill(BeatException.protocol("array item is not bulk"));
                        items.add(item.bulk());
                    }
                    return Result.array(items);
                }
                case '!' -> pendingDeliveries.addLast(parseDelivery());
                default -> throw kill(BeatException.protocol(
                    "unknown reply prefix: " + (char) p));
            }
        }
    }

    /** readReply into a caller-owned Result (pipeline hot path). */
    private void readReplyInto(Result target) throws BeatException {
        for (;;) {
            readLine();
            if (lineLen == 0) throw kill(BeatException.protocol("empty reply line"));
            byte p = rbuf[lineOff];
            switch (p) {
                case '+' -> {
                    target.setStatus((lineLen == 3 && rbuf[lineOff + 1] == 'O') ? "OK"
                        : (lineLen == 5 && rbuf[lineOff + 1] == 'P') ? "PONG"
                        : lineString(lineOff + 1, lineLen - 1));
                    return;
                }
                case '-' -> {
                    target.setError(new ServerError(lineLen > 5
                        ? lineString(lineOff + 5, lineLen - 5)
                        : lineString(lineOff + 1, lineLen - 1)));
                    return;
                }
                case ':' -> { target.setInteger(parseLong(lineOff + 1, lineLen - 1)); return; }
                case '$' -> {
                    target.setBulk((lineLen == 3 && rbuf[lineOff + 1] == '-'
                        && rbuf[lineOff + 2] == '1')
                        ? null : lineString(lineOff + 1, lineLen - 1));
                    return;
                }
                case '*' -> {
                    long n = parseLong(lineOff + 1, lineLen - 1);
                    if (n < 0 || n > 1_000_000)
                        throw kill(BeatException.protocol("bad array header"));
                    List<String> items = new ArrayList<>((int) n);
                    Result item = Result.blank();
                    for (long i = 0; i < n; i++) {
                        readReplyInto(item);
                        if (item.type() != Result.Type.BULK)
                            throw kill(BeatException.protocol("array item is not bulk"));
                        items.add(item.bulk());
                    }
                    target.setArray(items);
                    return;
                }
                case '!' -> pendingDeliveries.addLast(parseDelivery());
                default -> throw kill(BeatException.protocol(
                    "unknown reply prefix: " + (char) p));
            }
        }
    }

    private Delivery parseDelivery() throws BeatException {
        // "! <channel> <message>" — neither token contains spaces.
        int sp = -1;
        for (int i = lineOff + 2; i < lineOff + lineLen; i++)
            if (rbuf[i] == ' ') { sp = i; break; }
        if (sp < 0) throw kill(BeatException.protocol("malformed delivery line"));
        return new Delivery(
            lineString(lineOff + 2, sp - lineOff - 2),
            lineString(sp + 1, lineOff + lineLen - sp - 1));
    }

    /** Next queued pub/sub delivery on this connection, or null. */
    public Delivery pollDelivery() { return pendingDeliveries.pollFirst(); }

    // ---------- single operations ----------

// Zero-allocation single-op reply parse (no Result object).
    private Result.Type fType;
    private long fInt;
    private String fBulk, fStatus;
    private List<String> fArray;

    private void readFast() throws BeatException {
        for (;;) {
            readLine();
            if (lineLen == 0) throw kill(BeatException.protocol("empty reply line"));
            byte p = rbuf[lineOff];
            switch (p) {
                case '+' -> {
                    fType = Result.Type.STATUS;
                    fStatus = (lineLen == 3 && rbuf[lineOff + 1] == 'O') ? "OK"
                        : (lineLen == 5 && rbuf[lineOff + 1] == 'P') ? "PONG"
                        : lineString(lineOff + 1, lineLen - 1);
                    return;
                }
                case '-' -> throw new ServerError(lineLen > 5
                    ? lineString(lineOff + 5, lineLen - 5)
                    : lineString(lineOff + 1, lineLen - 1));
                case ':' -> { fType = Result.Type.INTEGER; fInt = parseLong(lineOff + 1, lineLen - 1); return; }
                case '$' -> {
                    fType = Result.Type.BULK;
                    fBulk = (lineLen == 3 && rbuf[lineOff + 1] == '-'
                             && rbuf[lineOff + 2] == '1')
                        ? null : lineString(lineOff + 1, lineLen - 1);
                    return;
                }
                case '*' -> {
                    long n = parseLong(lineOff + 1, lineLen - 1);
                    if (n < 0 || n > 1_000_000)
                        throw kill(BeatException.protocol("bad array header"));
                    List<String> items = new ArrayList<>((int) n);
                    for (long i = 0; i < n; i++) {
                        readFast();
                        if (fType != Result.Type.BULK)
                            throw kill(BeatException.protocol("array item is not bulk"));
                        items.add(fBulk);
                    }
                    fType = Result.Type.ARRAY; fArray = items;
                    return;
                }
                case '!' -> pendingDeliveries.addLast(parseDelivery());
                default -> throw kill(BeatException.protocol(
                    "unknown reply prefix: " + (char) p));
            }
        }
    }

    private void execFast(int slot, byte[] verb, String a, String b,
                          long n, boolean hasN, int aMax, int bMax) throws IOException {
        lock.lock();
        try {
            beginOp();
            buildLine(slot, verb, a, b, n, hasN, aMax, bMax);
            writeAll(wbuf, wlen);
            readFast();
        } finally { lock.unlock(); }
    }

    private long execInt(int slot, byte[] verb, String a, String b,
                         long n, boolean hasN, int aMax, int bMax) throws IOException {
        execFast(slot, verb, a, b, n, hasN, aMax, bMax);
        if (fType != Result.Type.INTEGER)
            throw kill(BeatException.protocol("expected integer reply"));
        return fInt;
    }

    public void ping() throws IOException {
        execFast(S_PING, V_PING, null, null, 0, false, 0, 0);
        if (fType != Result.Type.STATUS)
            throw kill(BeatException.protocol("expected +PONG"));
    }

    /** Value or null when missing. */
    public String get(String key) throws IOException {
        execFast(S_GET, V_GET, key, null, 0, false, 256, 0);
        if (fType != Result.Type.BULK)
            throw kill(BeatException.protocol("expected bulk reply"));
        return fBulk;
    }

    /**
     * Zero-allocation GET: copies the value into {@code dst}, returns
     * its length, or -1 when missing. Throws IllegalArgumentException
     * if {@code dst} is too small (reply is still consumed cleanly).
     */
    public int getBytes(String key, byte[] dst) throws IOException {
        lock.lock();
        try {
            beginOp();
            buildLine(S_GET, V_GET, key, null, 0, false, 256, 0);
            writeAll(wbuf, wlen);
            for (;;) {
                readLine();
                if (lineLen == 0) throw kill(BeatException.protocol("empty reply line"));
                byte p = rbuf[lineOff];
                if (p == '!') { pendingDeliveries.addLast(parseDelivery()); continue; }
                if (p == '-') {
                    String msg = lineLen > 5 ? lineString(lineOff + 5, lineLen - 5) : "";
                    throw new ServerError(msg);
                }
                if (p != '$') throw kill(BeatException.protocol("expected bulk reply"));
                if (lineLen == 3 && rbuf[lineOff + 1] == '-' && rbuf[lineOff + 2] == '1')
                    return -1;
                int len = lineLen - 1;
                if (len > dst.length)
                    throw new IllegalArgumentException(
                        "dst too small: need " + len + ", have " + dst.length);
                System.arraycopy(rbuf, lineOff + 1, dst, 0, len);
                return len;
            }
        } finally { lock.unlock(); }
    }

    public void set(String key, String value) throws IOException {
        execFast(S_SET, V_SET, key, value, 0, false, 256, 4096);
    }

    /** True iff the key existed. */
    public boolean del(String key) throws IOException {
        return execInt(S_DEL, V_DEL, key, null, 0, false, 256, 0) != 0;
    }

    public long incr(String key) throws IOException {
        return execInt(S_INCR, V_INCR, key, null, 0, false, 256, 0);
    }

    public long incrBy(String key, long delta) throws IOException {
        return execInt(S_INCRBY, V_INCRBY, key, null, delta, true, 256, 0);
    }

    public long decr(String key) throws IOException {
        return execInt(S_DECR, V_DECR, key, null, 0, false, 256, 0);
    }

    /** {@code delta} is a non-negative magnitude (protocol rule). */
    public long decr(String key, long delta) throws IOException {
        if (delta < 0) throw BeatException.invalidToken("decrement delta must not be negative");
        return execInt(S_DECR, V_DECR, key, null, delta, true, 256, 0);
    }

    public void addSet(String key, String member) throws IOException {
        execFast(S_ADDSET, V_ADDSET, key, member, 0, false, 256, 256);
    }

    public boolean hasSet(String key, String member) throws IOException {
        return execInt(S_HASSET, V_HASSET, key, member, 0, false, 256, 256) != 0;
    }

    /** True iff the member was present and removed. */
    public boolean delSet(String key, String member) throws IOException {
        return execInt(S_DELSET, V_DELSET, key, member, 0, false, 256, 256) != 0;
    }

    public long card(String key) throws IOException {
        return execInt(S_CARD, V_CARD, key, null, 0, false, 256, 0);
    }

    /** Sorted members; empty when no set. */
    public List<String> members(String key) throws IOException {
        execFast(S_MEMBERS, V_MEMBERS, key, null, 0, false, 256, 0);
        if (fType != Result.Type.ARRAY)
            throw kill(BeatException.protocol("expected array reply"));
        return fArray;
    }

    /** True iff the key exists; {@code seconds} 0 deletes immediately. */
    public boolean expire(String key, long seconds) throws IOException {
        if (seconds < 0 || seconds > 2_147_483_647L)
            throw BeatException.invalidToken("expire seconds 0..2147483647");
        return execInt(S_EXPIRE, V_EXPIRE, key, null, seconds, true, 256, 0) != 0;
    }

    /** -2 no key, -1 no expiry, else seconds remaining (rounded up). */
    public long ttl(String key) throws IOException {
        return execInt(S_TTL, V_TTL, key, null, 0, false, 256, 0);
    }

    /** Number of local subscribers the message was queued to. */
    public long publish(String channel, String message) throws IOException {
        return execInt(S_PUBLISH, V_PUBLISH, channel, message, 0, false, 256, 4096);
    }

    /**
     * Generic command escape hatch: any protocol verb, reply parsed
     * generically. Arguments are validated as values (1..4096).
     * Server {@code -ERR} throws {@link ServerError}.
     */
    public Result command(String name, String... args) throws IOException {
        lock.lock();
        try {
            beginOp();
            checkToken(name, 32, "command");
            wReset(); wAscii(name);
            for (String a : args) { checkValue(a); wSpace(); wAscii(a); }
            wNl();
            writeAll(wbuf, wlen);
            Result r = readReply();
            if (r.type() == Result.Type.ERROR) throw r.error();
            return r;
        } finally { lock.unlock(); }
    }

    // ---------- pipeline ----------

    /**
     * Run a batch as one write, replies read in order. Invalid token
     * anywhere ⇒ nothing is sent. Server errors and partial-pipeline
     * IO failures come back as per-command error Results (results
     * already received stay valid); only local validation and
     * closed-client failures throw. Repeating the same unmodified
     * {@link Batch} hits the prepared-pipeline cache.
     */
    public List<Result> pipelineBatch(Batch batch) throws IOException {
        Result[] out = new Result[batch.size()];
        pipelineInto(batch, out);
        return java.util.Arrays.asList(out);
    }

    /** Caller-owned results variant: no per-batch list allocation. */
    public void pipelineInto(Batch batch, Result[] out) throws IOException {
        if (out.length < batch.size())
            throw new IllegalArgumentException("out smaller than batch");
        lock.lock();
        try {
            beginOp();
            byte[] line;
            int len;
            if (preparedBatch == batch && preparedBatchMod == batch.modCount()
                    && preparedBatchLine != null) {
                line = preparedBatchLine;
                len = line.length;
            } else {
                batch.buildInto(this); // validates all, builds into wbuf
                line = wbuf;
                len = wlen;
                preparedBatch = batch;
                preparedBatchMod = batch.modCount();
                preparedBatchLine = java.util.Arrays.copyOf(wbuf, wlen);
            }
            try {
                writeAll(line, len);
            } catch (BeatException e) {
                fillErrors(out, 0, batch.size(), e);
                return;
            }
            for (int i = 0; i < batch.size(); i++) {
                if (out[i] == null) out[i] = Result.blank();
                try {
                    readReplyInto(out[i]);
                } catch (BeatException e) {
                    fillErrors(out, i, batch.size(), e);
                    return;
                }
            }
        } finally { lock.unlock(); }
    }

    private static void fillErrors(Result[] out, int from, int n, BeatException e) {
        for (int i = from; i < n; i++) {
            if (out[i] == null) out[i] = Result.error(e);
            else out[i].setFrom(Result.error(e));
        }
    }

    // Package-private hooks for Batch building / Subscription.
    void batchReset() { wReset(); }
    void batchVerb(byte[] v) { wBytes(v); }
    void batchArg(String s) { wSpace(); wAscii(s); }
    void batchLong(long v) { wSpace(); wLong(v); }
    void batchNl() { wNl(); }
    static byte[] verbBytes(String v) { return verb(v); }

    /** Subscribe on this connection; caller owns reads afterwards. */
    int subscribeRaw(String channel) throws IOException {
        lock.lock();
        try {
        beginOp();
        checkToken(channel, 256, "channel");
        wReset(); wBytes(V_SUBSCRIBE); wSpace(); wAscii(channel); wNl();
        writeAll(wbuf, wlen);
        Result r = readReply();
        if (r.type() == Result.Type.ERROR) throw r.error();
        if (r.type() != Result.Type.STATUS)
            throw kill(BeatException.protocol("expected +OK <n>, got " + r));
        String s = r.status(); // "OK <n>"
        int sp = s.indexOf(' ');
        return sp < 0 ? 1 : Integer.parseInt(s.substring(sp + 1));
        } finally { lock.unlock(); }
    }

    /** Blocking read of the next delivery (Subscription reader thread). */
    Delivery readDelivery() throws IOException {
        lock.lock();
        try {
            Delivery d = pendingDeliveries.pollFirst();
            if (d != null) return d;
            deadlineNanos = 0; // subscription reads block until close
            for (;;) {
                readLine();
                if (lineLen > 0 && rbuf[lineOff] == '!') return parseDelivery();
                throw kill(BeatException.protocol("unexpected line on subscription connection"));
            }
        } finally { lock.unlock(); }
    }
}
