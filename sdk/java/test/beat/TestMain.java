package beat;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Integration tests against the real server (BEAT_ADDR=host:port),
 * plus in-process mock sockets for timeout / partial-pipeline /
 * protocol failure paths a healthy server won't produce.
 * mTLS section runs when BEAT_TLS_ADDR + BEAT_TLS_TRUSTSTORE +
 * BEAT_TLS_KEYSTORE (+ *_PASSWORD) are set.
 * Exit code 0 = all pass. No test framework: zero dependencies.
 */
public final class TestMain {
    static int passed, failed;
    static String p; // unique key prefix per run

    static void check(String name, boolean cond) {
        if (cond) { passed++; System.out.println("ok   " + name); }
        else { failed++; System.out.println("FAIL " + name); }
    }
    static void eq(String name, Object want, Object got) {
        boolean ok = want == null ? got == null : want.equals(got);
        if (!ok) System.out.println("     want=" + want + " got=" + got);
        check(name, ok);
    }
    interface Throwing { void run() throws Exception; }
    static BeatException.Kind kindOf(Throwing t) {
        try { t.run(); return null; }
        catch (BeatException e) { return e.kind(); }
        catch (Exception e) { throw new AssertionError("wrong exception", e); }
    }

    public static void main(String[] args) throws Exception {
        String addr = System.getenv().getOrDefault("BEAT_ADDR", "127.0.0.1:5555");
        p = "java-test-" + System.nanoTime() + "-";
        Options opts = Options.addr(addr);
        // rebuild with timeout via builder on same host/port
        opts = Options.builder(opts.host(), opts.port()).timeoutMs(30_000).build();

        try (Client c = Client.connect(opts)) {
            basic(c);
            setsAndExpiry(c);
            pipeline(c);
            errors(c);
            pubsub(opts, c);
        }
        pool(opts);
        reconnect(opts);
        mockPaths();
        tlsSection();

        System.out.printf("%n%d passed, %d failed%n", passed, failed);
        if (failed > 0) System.exit(1);
    }

    static void basic(Client c) throws Exception {
        c.ping(); check("ping", true);
        eq("get missing", null, c.get(p + "nope"));
        c.set(p + "greeting", "hello");
        eq("get hit", "hello", c.get(p + "greeting"));
        byte[] dst = new byte[64];
        int n = c.getBytes(p + "greeting", dst);
        eq("getBytes", "hello", new String(dst, 0, n));
        eq("getBytes missing", -1, c.getBytes(p + "nope", dst));
        check("del existed", c.del(p + "greeting"));
        check("del missing", !c.del(p + "greeting"));

        eq("incr", 1L, c.incr(p + "n"));
        eq("incrBy", 11L, c.incrBy(p + "n", 10));
        eq("incrBy negative", 4L, c.incrBy(p + "n", -7));
        eq("decr", 3L, c.decr(p + "n"));
        eq("decr delta", 0L, c.decr(p + "n", 3));
        eq("counter via get", "0", c.get(p + "n"));

        // Namespaces are independent: SET does not disturb counter.
        c.set(p + "n", "str");
        eq("set over counter keeps string", "str", c.get(p + "n"));
        eq("counter survives set", 1L, c.incr(p + "n"));

        // 4096-byte value and 256-byte key round-trip.
        String big = "x".repeat(4096);
        c.set(p + "big", big);
        eq("4096-byte value", big, c.get(p + "big"));
        String longKey = p + "k".repeat(256 - p.length());
        c.set(longKey, "v");
        eq("256-byte key", "v", c.get(longKey));

        // Generic command escape hatch.
        eq("command GET", "v", c.command("GET", longKey).bulk());
        eq("command unknown -> server error",
           BeatException.Kind.SERVER, kindOf(() -> c.command("NOSUCHCMD")));
    }

    static void setsAndExpiry(Client c) throws Exception {
        c.addSet(p + "tags", "b");
        c.addSet(p + "tags", "a");
        c.addSet(p + "tags", "a");
        check("hasSet hit", c.hasSet(p + "tags", "a"));
        check("hasSet miss", !c.hasSet(p + "tags", "z"));
        eq("card", 2L, c.card(p + "tags"));
        eq("members sorted", List.of("a", "b"), c.members(p + "tags"));
        check("delSet present", c.delSet(p + "tags", "a"));
        check("delSet absent", !c.delSet(p + "tags", "a"));
        eq("card after delSet", 1L, c.card(p + "tags"));
        eq("members no set", List.of(), c.members(p + "noset"));
        eq("card no set", 0L, c.card(p + "noset"));

        c.set(p + "exp", "v");
        eq("ttl no expiry", -1L, c.ttl(p + "exp"));
        check("expire existing", c.expire(p + "exp", 60));
        long ttl = c.ttl(p + "exp");
        check("ttl in range", ttl > 0 && ttl <= 60);
        check("expire missing", !c.expire(p + "nope", 60));
        eq("ttl missing", -2L, c.ttl(p + "nope"));
        check("expire 0 deletes", c.expire(p + "exp", 0));
        eq("expired gone", null, c.get(p + "exp"));
    }

    static void pipeline(Client c) throws Exception {
        Batch b = new Batch()
            .set(p + "a", "1").get(p + "a").incr(p + "cnt")
            .addSet(p + "s", "m1").addSet(p + "s", "m2")
            .members(p + "s").card(p + "s").ping().get(p + "missing");
        List<Result> r = c.pipelineBatch(b);
        eq("pipeline size", 9, r.size());
        eq("pipeline set", "OK", r.get(0).status());
        eq("pipeline get", "1", r.get(1).bulk());
        eq("pipeline incr", 1L, r.get(2).integer());
        eq("pipeline members", List.of("m1", "m2"), r.get(5).array());
        eq("pipeline card", 2L, r.get(6).integer());
        eq("pipeline ping", "PONG", r.get(7).status());
        eq("pipeline missing bulk", null, r.get(8).bulk());
        // Prepared-pipeline cache: same unmodified batch again.
        List<Result> r2 = c.pipelineBatch(b);
        eq("pipeline repeat incr", 2L, r2.get(2).integer());

        // Per-command server error; neighbours still succeed.
        List<Result> r3 = c.pipelineBatch(new Batch()
            .set(p + "x", "1").command("NOSUCHCMD").get(p + "x"));
        check("pipeline err neighbour ok", r3.get(0).ok() && r3.get(2).ok());
        eq("pipeline err kind", BeatException.Kind.SERVER, r3.get(1).error().kind());

        // Invalid token anywhere sends nothing.
        c.set(p + "guard", "before");
        eq("pipeline invalid token", BeatException.Kind.INVALID_TOKEN,
           kindOf(() -> c.pipelineBatch(new Batch().set(p + "guard", "after").get("bad key"))));
        eq("pipeline invalid sent nothing", "before", c.get(p + "guard"));

        // Caller-owned results.
        Result[] out = new Result[2];
        c.pipelineInto(new Batch().ping().ping(), out);
        check("pipelineInto", out[0].ok() && out[1].ok());
    }

    static void errors(Client c) throws Exception {
        eq("invalid key space", BeatException.Kind.INVALID_TOKEN,
           kindOf(() -> c.get("bad key")));
        eq("invalid key empty", BeatException.Kind.INVALID_TOKEN,
           kindOf(() -> c.get("")));
        eq("invalid key 257", BeatException.Kind.INVALID_TOKEN,
           kindOf(() -> c.get("k".repeat(257))));
        eq("invalid value 4097", BeatException.Kind.INVALID_TOKEN,
           kindOf(() -> c.set(p + "v", "x".repeat(4097))));
        eq("invalid value non-ascii", BeatException.Kind.INVALID_TOKEN,
           kindOf(() -> c.set(p + "v", "héllo")));
        eq("invalid expire negative", BeatException.Kind.INVALID_TOKEN,
           kindOf(() -> c.expire(p + "v", -1)));
        eq("invalid decr negative", BeatException.Kind.INVALID_TOKEN,
           kindOf(() -> c.decr(p + "v", -1)));
        // Client still usable after local validation failures.
        c.ping(); check("usable after invalid token", true);

        // Server error message preserved.
        try {
            c.command("GET");
            check("wrong args throws", false);
        } catch (ServerError e) {
            eq("server message", "wrong number of arguments for GET", e.serverMessage());
        }
        // Counter overflow is a server error, value unchanged.
        c.incrBy(p + "ovf", Long.MAX_VALUE);
        eq("overflow kind", BeatException.Kind.SERVER, kindOf(() -> c.incr(p + "ovf")));
        eq("overflow unchanged", Long.MAX_VALUE, c.incrBy(p + "ovf", 0));
    }

    static void pubsub(Options opts, Client c) throws Exception {
        String chan = p + "news";
        try (Subscription sub = Subscription.subscribe(opts, chan)) {
            eq("publish receivers", 1L, c.publish(chan, "hello"));
            Client.Delivery d = sub.next(3_000);
            check("delivery received", d != null);
            if (d != null) {
                eq("delivery channel", chan, d.channel());
                eq("delivery message", "hello", d.message());
            }
            eq("publish no subscribers", 0L, c.publish(p + "empty-chan", "x"));
        }
    }

    static void pool(Options opts) throws Exception {
        try (Pool pool = new Pool(opts, 4, true, true)) {
            eq("pool doWith", "v", pool.doWith(c -> { c.set(p + "pool", "v"); return c.get(p + "pool"); }));
            Client a = pool.acquire(), b = pool.acquire(),
                   d = pool.acquire(), e = pool.acquire();
            eq("pool exhausted", BeatException.Kind.POOL_EXHAUSTED,
               kindOf(pool::tryAcquire));
            eq("pool acquire timeout", BeatException.Kind.TIMEOUT,
               kindOf(() -> pool.acquire(150)));
            pool.release(a); pool.release(b); pool.release(d); pool.release(e);
            // Broken client discarded on release, replaced lazily.
            Client broken = pool.acquire();
            broken.close();
            pool.release(broken);
            eq("pool replaces broken", "v", pool.doWith(c -> c.get(p + "pool")));
        }
        // Concurrent virtual-thread callers through a bounded pool.
        try (Pool pool = new Pool(opts, 16)) {
            AtomicInteger errors = new AtomicInteger();
            try (var exec = Executors.newVirtualThreadPerTaskExecutor()) {
                for (int i = 0; i < 200; i++) {
                    int id = i;
                    exec.submit(() -> {
                        try {
                            pool.doWith(c -> {
                                c.set(p + "conc-" + id, "v" + id);
                                if (!("v" + id).equals(c.get(p + "conc-" + id)))
                                    errors.incrementAndGet();
                                return null;
                            });
                        } catch (IOException ex) { errors.incrementAndGet(); }
                    });
                }
            }
            eq("pool concurrent errors", 0, errors.get());
        }
    }

    static void reconnect(Options opts) throws Exception {
        Client c = Client.connect(opts);
        c.set(p + "rc", "1");
        c.close();
        eq("closed client op", BeatException.Kind.CLOSED, kindOf(c::ping));
        c.reconnect(Backoff.defaults());
        eq("reconnect works, no replay needed", "1", c.get(p + "rc"));
        c.close();

        // Dial-only backoff to a dead port: IO, after bounded attempts.
        int deadPort;
        try (ServerSocket ss = new ServerSocket(0)) { deadPort = ss.getLocalPort(); }
        long t0 = System.nanoTime();
        eq("connectWithBackoff dead port", BeatException.Kind.IO,
           kindOf(() -> Client.connectWithBackoff(
               Options.builder("127.0.0.1", deadPort).timeoutMs(500).build(),
               new Backoff(3, 50, 200, 0))));
        check("backoff actually waited", (System.nanoTime() - t0) / 1_000_000 >= 100);
    }

    /** Mock sockets: paths a healthy server won't produce. */
    static void mockPaths() throws Exception {
        // Timeout: server accepts, never replies.
        try (ServerSocket ss = new ServerSocket(0)) {
            Thread t = Thread.ofVirtual().start(() -> {
                try (Socket s = ss.accept()) { Thread.sleep(5_000); }
                catch (Exception ignored) {}
            });
            Client c = Client.connect(
                Options.builder("127.0.0.1", ss.getLocalPort()).timeoutMs(300).build());
            eq("read timeout kind", BeatException.Kind.TIMEOUT, kindOf(c::ping));
            check("timeout kills connection", c.isBroken());
            c.close(); t.interrupt();
        }
        // Partial pipeline: 1 reply of 3, then close.
        try (ServerSocket ss = new ServerSocket(0)) {
            Thread.ofVirtual().start(() -> {
                try (Socket s = ss.accept()) {
                    InputStream in = s.getInputStream();
                    byte[] buf = new byte[4096];
                    in.read(buf); // swallow the pipeline write
                    OutputStream out = s.getOutputStream();
                    out.write("+PONG\n".getBytes());
                    out.flush();
                } catch (Exception ignored) {}
            });
            try (Client c = Client.connect(
                    Options.builder("127.0.0.1", ss.getLocalPort()).timeoutMs(2_000).build())) {
                List<Result> r = c.pipelineBatch(new Batch().ping().ping().ping());
                check("partial pipeline first ok", r.get(0).ok());
                check("partial pipeline rest error",
                      !r.get(1).ok() && !r.get(2).ok()
                      && r.get(1).error().kind() == BeatException.Kind.IO);
            }
        }
        // Protocol garbage.
        try (ServerSocket ss = new ServerSocket(0)) {
            Thread.ofVirtual().start(() -> {
                try (Socket s = ss.accept()) {
                    s.getInputStream().read(new byte[1024]);
                    s.getOutputStream().write("?what\n".getBytes());
                    s.getOutputStream().flush();
                    Thread.sleep(1_000);
                } catch (Exception ignored) {}
            });
            try (Client c = Client.connect(
                    Options.builder("127.0.0.1", ss.getLocalPort()).timeoutMs(2_000).build())) {
                eq("protocol garbage kind", BeatException.Kind.PROTOCOL, kindOf(c::ping));
            }
        }
    }

    static void tlsSection() throws Exception {
        String addr = System.getenv("BEAT_TLS_ADDR");
        if (addr == null) { System.out.println("skip mTLS (BEAT_TLS_ADDR unset)"); return; }
        Options base = Options.addr(addr);
        char[] trustPw = env("BEAT_TLS_TRUSTSTORE_PASSWORD");
        char[] keyPw = env("BEAT_TLS_KEYSTORE_PASSWORD");
        Options mtls = Options.builder(base.host(), base.port())
            .timeoutMs(30_000)
            .serverName(System.getenv().getOrDefault("BEAT_TLS_SERVER_NAME", "localhost"))
            .mtls(Path.of(System.getenv("BEAT_TLS_TRUSTSTORE")), trustPw,
                  Path.of(System.getenv("BEAT_TLS_KEYSTORE")), keyPw)
            .build();
        try (Client c = Client.connect(mtls)) {
            c.ping(); check("mTLS ping", true);
            c.set(p + "tls", "secret");
            eq("mTLS round-trip", "secret", c.get(p + "tls"));
        }
        // No client certificate: must not be able to run commands
        // (failure may land at connect or first op with TLS 1.3).
        Options noCert = Options.builder(base.host(), base.port())
            .timeoutMs(30_000)
            .serverName(System.getenv().getOrDefault("BEAT_TLS_SERVER_NAME", "localhost"))
            .mtls(Path.of(System.getenv("BEAT_TLS_TRUSTSTORE")), trustPw, null, null)
            .build();
        boolean refused = false;
        try (Client c = Client.connect(noCert)) {
            c.ping();
        } catch (IOException e) { refused = true; }
        check("mTLS no-cert refused", refused);
        // Plain TCP to a TLS port must not succeed.
        boolean plainRefused = false;
        try (Client c = Client.connect(
                Options.builder(base.host(), base.port()).timeoutMs(2_000).build())) {
            c.ping();
        } catch (IOException e) { plainRefused = true; }
        check("plain to TLS port refused", plainRefused);
    }

    static char[] env(String name) {
        String v = System.getenv(name);
        return v == null ? null : v.toCharArray();
    }
}
