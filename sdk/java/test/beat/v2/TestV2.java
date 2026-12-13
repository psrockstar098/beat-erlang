package beat.v2;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;

/**
 * BEAT v2.2.1 Java SDK tests: golden vectors (shared across lane-4
 * SDKs), spec-faithful mock v2 server, v1 fallback mock, optional
 * real server via BEAT_V2_ADDR (skipped + stated when unset; no v2
 * server on origin/main yet).
 */
public final class TestV2 {
    static int pass = 0, fail = 0, skip = 0;

    interface Body { void run() throws Exception; }

    static void check(String name, Body body) {
        try {
            body.run();
            pass++;
            System.out.println("ok - " + name);
        } catch (Throwable e) {
            fail++;
            System.out.println("FAIL - " + name + ": " + e);
            e.printStackTrace(System.out);
        }
    }

    static void assertTrue(boolean cond, String msg) {
        if (!cond) throw new AssertionError(msg);
    }

    static void assertEq(Object exp, Object act) {
        if (!java.util.Objects.equals(exp, act))
            throw new AssertionError("expected " + exp + ", got " + act);
    }

    static void assertBytes(byte[] exp, byte[] act) {
        if (!Arrays.equals(exp, act))
            throw new AssertionError("expected " + Arrays.toString(exp)
                + ", got " + Arrays.toString(act));
    }

    static byte[] hex(String s) {
        byte[] out = new byte[s.length() / 2];
        for (int i = 0; i < out.length; i++)
            out[i] = (byte) Integer.parseInt(s.substring(i * 2, i * 2 + 2), 16);
        return out;
    }

    static byte[] b(String s) { return s.getBytes(StandardCharsets.UTF_8); }
    static String s(byte[] v) { return v == null ? null : new String(v, StandardCharsets.UTF_8); }

    public static void main(String[] args) throws Exception {
        goldenEncode();
        goldenDecode();
        MockV2 mock = new MockV2(0x3FF, 16_777_216, false);
        String addr = "127.0.0.1:" + mock.port;
        String pfx = "jv2" + ProcessHandle.current().pid();

        check("mock v2: HELLO + full op suite", () -> {
            Client c = Client.connect(Options.builderAddr(addr).timeoutMs(30000).build());
            assertEq(2, c.protocolVersion());
            assertTrue(c.hello().feature(Codec.Feature.BATCH), "batch feature");
            assertEq(1024, c.hello().maxKey());
            opSuite(c, pfx);
            // structured errors + partial (mock triggers)
            try {
                c.set("overloaded", b("x"));
                throw new AssertionError("expected Server error");
            } catch (BeatException.Server e) {
                assertEq(11, e.code());
                assertEq(BeatException.ExecutionState.NOT_EXECUTED, e.executionState());
                assertTrue(e.retryable(), "OVERLOADED retryable");
            }
            try {
                c.mset(List.of(new Object[]{pfx + ":x1", b("1")},
                               new Object[]{"boom", b("2")},
                               new Object[]{pfx + ":x2", b("3")}));
                throw new AssertionError("expected partial error");
            } catch (BeatException.Server e) {
                assertEq(BeatException.ExecutionState.EXECUTED_PARTIAL, e.executionState());
                assertEq(1, e.appliedCount());
                assertBytes(new byte[]{1}, e.outcomeBitmap());
            }
            assertEq("1", s(c.get(pfx + ":x1")));
            assertEq(null, c.get(pfx + ":x2"));
            List<Object> res = c.batch(List.of(
                new Client.Cmd("set", pfx + ":bp", b("1")),
                new Client.Cmd("set", "overloaded", b("x")),
                new Client.Cmd("get", pfx + ":bp")));
            assertEq(Boolean.TRUE, res.get(0));
            assertTrue(res.get(1) instanceof BeatException.Server se && se.code() == 11,
                       "batch slot error in place");
            assertEq("1", s((byte[]) res.get(2)));
            c.close();
        });

        check("mock v2: pub/sub + reconnect resubscribe", () -> {
            Client sub = Client.connect(Options.builderAddr(addr).timeoutMs(30000).build());
            Client pub = Client.connect(Options.builderAddr(addr).timeoutMs(30000).build());
            sub.subscribe(pfx + ":news");
            assertEq(1L, pub.publish(pfx + ":news", b("hello")));
            assertEq(1L, pub.publish(pfx + ":news", b("world")));
            Codec.Push p1 = sub.nextPush(2000);
            Codec.Push p2 = sub.nextPush(2000);
            assertEq("hello", s(p1.payload())); assertEq(1L, p1.seq());
            assertEq("world", s(p2.payload())); assertEq(2L, p2.seq());
            assertTrue(pub.channels(null).stream()
                .anyMatch(ch -> (pfx + ":news").equals(s((byte[]) ch))), "channels");
            sub.unsubscribe(pfx + ":news");
            assertEq(0L, pub.publish(pfx + ":news", b("gone")));
            sub.subscribe(pfx + ":rc");
            sub.reconnect();
            assertEq(1L, pub.publish(pfx + ":rc", b("back")));
            assertEq("back", s(sub.nextPush(2000).payload()));
            sub.close(); pub.close();
        });

        check("mock v2: pool + async", () -> {
            Pool pool = new Pool(Options.builderAddr(addr).timeoutMs(30000).build(), 4);
            List<java.util.concurrent.Future<String>> futs = new ArrayList<>();
            var exec = java.util.concurrent.Executors.newFixedThreadPool(8);
            for (int i = 0; i < 8; i++) {
                int w = i;
                futs.add(exec.submit(() -> pool.withClient(c -> {
                    c.set(pfx + ":pool" + w, b(String.valueOf(w)));
                    return s(c.get(pfx + ":pool" + w));
                })));
            }
            for (int i = 0; i < 8; i++) assertEq(String.valueOf(i), futs.get(i).get());
            exec.shutdown();
            pool.close();
            Client c = Client.connect(Options.builderAddr(addr).timeoutMs(30000).build());
            c.setAsync(pfx + ":async", b("v")).join();
            assertEq("v", s(c.getAsync(pfx + ":async").join()));
            c.close();
        });

        check("validation + feature gating", () -> {
            Client c = Client.connect(Options.builderAddr(addr).timeoutMs(30000).build());
            expectInvalid(() -> c.get("k", OpOptions.quiet()));
            expectInvalid(() -> c.mset(List.of(new Object[][]{{"a", b("1")}}),
                OpOptions.builder().idempotencyKey(new byte[16]).build()));
            expectInvalid(() -> c.set("k", b("v"), OpOptions.durability(9)));
            expectInvalid(() -> c.set("k".repeat(2000), b("v")));
            expectInvalid(() -> c.expire("k", 0));
            expectInvalid(() -> c.batch(List.of(new Client.Cmd("subscribe", "x"))));
            c.close();
            MockV2 noQuiet = new MockV2(0x3FF & ~Codec.Feature.QUIET, 16_777_216, false);
            Client c2 = Client.connect(Options.builderAddr("127.0.0.1:" + noQuiet.port).timeoutMs(30000).build());
            try {
                c2.set("k", b("v"), OpOptions.quiet());
                throw new AssertionError("expected Feature error");
            } catch (BeatException.Feature expected) { /* ok */ }
            c2.close();
            noQuiet.stop();
            try {
                Client.connect(Options.builderAddr(addr)
                    .featuresRequired(1 << 20).build());
                throw new AssertionError("expected FEATURE server error");
            } catch (BeatException.Server e) {
                assertEq(5, e.code());
            }
        });

        check("mock v2: BATCH_REPLY MORE splitting", () -> {
            MockV2 small = new MockV2(0x3FF, 64, false);
            Client c = Client.connect(Options.builderAddr("127.0.0.1:" + small.port).timeoutMs(30000).build());
            assertEq(64, c.hello().maxFrameBody());
            c.set("a", b("x".repeat(32)));
            List<Client.Cmd> cmds = new ArrayList<>();
            for (int i = 0; i < 6; i++) cmds.add(new Client.Cmd("get", "a"));
            List<Object> res = c.batch(cmds);
            assertEq(6, res.size());
            for (Object r : res) assertEq("x".repeat(32), s((byte[]) r));
            c.close();
            small.stop();
        });

        check("auth: plaintext refused; token flow", () -> {
            try {
                Client.connect(Options.builderAddr(addr).authToken("secret").build());
                throw new AssertionError("expected Invalid");
            } catch (BeatException.Invalid expected) { /* ok */ }
            MockV2 authMock = new MockV2(0x3FF, 16_777_216, true);
            String aaddr = "127.0.0.1:" + authMock.port;
            Client c = Client.connect(Options.builderAddr(aaddr)
                .authToken("secret").allowInsecureAuth(true).build());
            assertTrue(c.hello().authRequired(), "auth_required");
            c.set("k", b("v"));
            c.close();
            try {
                Client.connect(Options.builderAddr(aaddr)
                    .authToken("wrong").allowInsecureAuth(true).build());
                throw new AssertionError("expected UNAUTHENTICATED");
            } catch (BeatException.Server e) {
                assertEq(8, e.code());
            }
            authMock.stop();
        });

        check("v1 fallback: only when allowed", () -> {
            MockV1 v1 = new MockV1();
            String vaddr = "127.0.0.1:" + v1.port;
            try {
                Client.connect(Options.builderAddr(vaddr).helloTimeoutMs(10000).timeoutMs(30000).build());
                throw new AssertionError("expected HELLO failure");
            } catch (BeatException expected) { /* ok */ }
            Client c = Client.connect(Options.builderAddr(vaddr)
                .fallbackV1(true).helloTimeoutMs(10000).timeoutMs(30000).build());
            assertEq(1, c.protocolVersion());
            c.set("k", b("v"));
            assertEq("v", s(c.get("k")));
            assertEq(1L, c.incr("n"));
            expectInvalid(() -> c.hset("h", "f", b("v")));
            c.close();
            v1.stop();
        });

        String real = System.getenv("BEAT_V2_ADDR");
        if (real != null && !real.isEmpty()) {
            check("real v2 server op suite (" + real + ")", () -> {
                Client c = Client.connect(Options.builderAddr(real).timeoutMs(30000).build());
                opSuite(c, pfx + "real");
                c.close();
            });
        } else {
            skip++;
            System.out.println("skip - real v2 server (BEAT_V2_ADDR unset; "
                + "no v2 server on origin/main yet)");
        }

        mock.stop();
        System.out.printf("%d passed, %d failed, %d skipped%n", pass, fail, skip);
        System.exit(fail == 0 ? 0 : 1);
    }

    static void expectInvalid(Runnable r) {
        try {
            r.run();
        } catch (BeatException.Invalid expected) {
            return;
        }
        throw new AssertionError("expected Invalid error");
    }

    static void opSuite(Client c, String pfx) {
        assertEq(Boolean.TRUE, c.ping());
        assertEq("echo", s(c.ping(b("echo"))));
        c.set(pfx + ":k", new byte[]{'v', 0, (byte) 0xFF});
        assertBytes(new byte[]{'v', 0, (byte) 0xFF}, c.get(pfx + ":k"));
        assertEq(null, c.get(pfx + ":missing"));
        c.set(pfx + ":empty", new byte[0]);
        assertBytes(new byte[0], c.get(pfx + ":empty"));
        assertEq(1L, c.incr(pfx + ":n"));
        assertEq(6L, c.incrBy(pfx + ":n", 5));
        assertEq(4L, c.decrBy(pfx + ":n", 2));
        c.setCtr(pfx + ":n", 100);
        assertEq(101L, c.incr(pfx + ":n"));
        assertEq(1L, c.addSet(pfx + ":s", "a"));
        assertEq(0L, c.addSet(pfx + ":s", "a"));
        assertTrue(c.hasSet(pfx + ":s", "a"), "hasset");
        assertEq(1L, c.card(pfx + ":s"));
        c.addSet(pfx + ":s", "b");
        Codec.CursorPage page = c.members(pfx + ":s", 0, 1);
        assertEq(1, page.items().size());
        assertTrue(page.nextCursor() != 0, "members cursor");
        assertEq(1, c.members(pfx + ":s", page.nextCursor(), 10).items().size());
        assertEq(1L, c.delSet(pfx + ":s", "a"));
        assertTrue(c.expire(pfx + ":k", 60_000), "expire");
        assertEq(-2L, c.ttl(pfx + ":nope"));
        c.setEx(pfx + ":ex", 60_000, b("x"));
        assertEq("x", s(c.get(pfx + ":ex")));
        c.addSetEx(pfx + ":sx", 60_000, "m");
        assertEq(1L, c.del(pfx + ":ex"));
        assertEq(0L, c.del(pfx + ":ex"));
        c.hset(pfx + ":h", "f1", b("v1"));
        assertEq("v1", s(c.hget(pfx + ":h", "f1")));
        assertEq(null, c.hget(pfx + ":h", "nope"));
        assertEq("v1", s((byte[]) c.hgetAll(pfx + ":h").get("f1")));
        assertEq(1L, c.hlen(pfx + ":h"));
        assertEq(3L, c.hincrBy(pfx + ":h", "n", 3));
        assertEq(1L, c.hdel(pfx + ":h", "f1"));
        assertEq(2L, c.mset(List.of(new Object[]{pfx + ":m1", b("1")},
                                    new Object[]{pfx + ":m2", b("2")})));
        List<Object> mg = c.mget(List.of(pfx + ":m1", pfx + ":zz", pfx + ":m2"));
        assertEq("1", s((byte[]) mg.get(0)));
        assertEq(null, mg.get(1));
        assertEq("2", s((byte[]) mg.get(2)));
        assertTrue(c.scan(pfx + ":m", 0, 10).items().stream()
            .anyMatch(k -> (pfx + ":m1").equals(s((byte[]) k))), "scan");
        assertTrue(c.stats().containsKey("keys") || c.stats().containsKey("ops_total"), "stats");
        List<Object> pipe = c.pipeline(List.of(
            new Client.Cmd("set", pfx + ":p", b("1")),
            new Client.Cmd("get", pfx + ":p"),
            new Client.Cmd("incr", pfx + ":pn")));
        assertEq(Boolean.TRUE, pipe.get(0));
        assertEq("1", s((byte[]) pipe.get(1)));
        assertEq(1L, pipe.get(2));
        List<Object> batch = c.batch(List.of(
            new Client.Cmd("set", pfx + ":b", b("1")),
            new Client.Cmd("get", pfx + ":b"),
            new Client.Cmd("incr", pfx + ":bn")));
        assertEq(Boolean.TRUE, batch.get(0));
        assertEq("1", s((byte[]) batch.get(1)));
        assertEq(1L, batch.get(2));
        c.set(pfx + ":q", b("qv"), OpOptions.quiet());
        assertEq("qv", s(c.get(pfx + ":q")));
        byte[] idem = new byte[16];
        java.util.Arrays.fill(idem, (byte) 7);
        c.set(pfx + ":d", b("1"), OpOptions.builder().durability(2)
            .deadlineMs(5000).idempotencyKey(idem).traceId(idem).build());
    }

    static void goldenEncode() {
        check("golden: request encodings", () -> {
            assertBytes(hex("02000300030000006b6579"),
                Codec.frame(Codec.Op.GET, b("key"), new byte[0]));
            assertBytes(hex("0302010002000000443322116b76"),
                Codec.frame(Codec.Op.SET, b("k"), b("v"), false, null, 0x11223344));
            assertBytes(hex("03110100080000000600010100026b76"),
                Codec.frame(Codec.Op.SET, b("k"), b("v"), true,
                    Codec.extBlock(OpOptions.durability(2)), null));
            byte[] idem = new byte[16], trace = new byte[16];
            for (int i = 0; i < 16; i++) { idem[i] = (byte) i; trace[i] = (byte) (16 + i); }
            assertBytes(hex("05100100300000002f0002040088130000031000000102030405060708090a0b0c0d0e0f041000101112131415161718191a1b1c1d1e1f6e"),
                Codec.frame(Codec.Op.INCR, b("n"), new byte[0], false,
                    Codec.extBlock(OpOptions.builder().deadlineMs(5000)
                        .idempotencyKey(idem).traceId(trace).build()), null));
            byte[] sub = concat(
                Codec.frame(Codec.Op.SET, b("a"), b("1")),
                Codec.frame(Codec.Op.GET, b("a"), new byte[0]));
            assertBytes(hex("170400001300000003000100020000006131020001000100000061"),
                Codec.frame(Codec.Op.BATCH, new byte[0], sub));
            assertBytes(hex("1b000000040000004d000000"),
                Codec.frame(Codec.Op.CANCEL, new byte[0],
                    Codec.le(4).putInt(77).array()));
        });
    }

    static void goldenDecode() {
        check("golden: reply decodings", () -> {
            int[] consumed = new int[1];
            byte[] helloWire = hex("00000000400000000200ff03000000040000000010000000000110270000000400000000000100000400010300000807060504030201005c26054304000000000144040000001000");
            Codec.Frame hf = Codec.parseFrame(helloWire, 0, helloWire.length,
                                              Codec.MAX_FRAME_BODY, consumed);
            Codec.Hello h = Codec.parseHelloReply(hf.body());
            assertEq(2, h.proto()); assertEq(0x3FF, h.features());
            assertEq(1024, h.maxKey()); assertEq(1_048_576, h.maxValue());
            assertEq(16_777_216, h.maxFrameBody()); assertEq(10_000, h.maxBatchOps());
            assertEq(262_144, h.maxPushPayload()); assertEq(1, h.defaultDurability());
            assertEq(3, h.maxDurability()); assertEq(false, h.authRequired());
            assertEq(0x0102030405060708L, h.serverEpoch());
            assertEq(86_400_000, h.idempotencyWindowMs());
            assertEq(16_777_216, h.maxFrameBodyToServer());
            assertEq(1_048_576, h.maxValueToServer());

            byte[] intWire = hex("020200000800000044332211feffffffffffffff");
            Codec.Frame intF = Codec.parseFrame(intWire, 0, intWire.length,
                                                Codec.MAX_FRAME_BODY, consumed);
            assertEq(0x11223344, intF.id());
            assertEq(-2L, Codec.decodeReply(intF, false, true));
            assertBytes(new byte[0], (byte[]) decode(hex("0100000000000000")));
            assertEq(null, decode(hex("0400000000000000")));
            assertEq(Boolean.TRUE, decode(hex("030000000100000001")));
            List<?> arr = (List<?>) decode(hex("050000002200000004000000010100000061000000000002080000000700000000000000030100000001"));
            assertEq("a", s((byte[]) arr.get(0)));
            assertEq(null, arr.get(1));
            assertEq(7L, arr.get(2));
            assertEq(Boolean.TRUE, arr.get(3));
            byte[] memWire = hex("0500000018000000630000000000000002000000010100000061010100000062");
            Codec.Frame memF = Codec.parseFrame(memWire, 0, memWire.length,
                                                Codec.MAX_FRAME_BODY, consumed);
            Codec.CursorPage page = (Codec.CursorPage) Codec.decodeReply(memF, true, true);
            assertEq(99L, page.nextCursor());
            assertEq(2, page.items().size());
            Map<?, ?> map = (Map<?, ?>) decode(hex("06000000140000000100000001006b02080000000300000000000000"));
            assertEq(3L, map.get("k"));
            Object err = decode(hex("0700000018000000140002010b0001040002000000060100057061727469616c"), false);
            assertTrue(err instanceof BeatException.Server, "error type");
            BeatException.Server se = (BeatException.Server) err;
            assertEq(20, se.code());
            assertEq(BeatException.ExecutionState.EXECUTED_PARTIAL, se.executionState());
            assertEq(2, se.appliedCount());
            assertBytes(new byte[]{5}, se.outcomeBitmap());
            Codec.Push push = (Codec.Push) decode(hex("080000001a00000004006e65777300002a0000000000000007000000000000006869"));
            assertEq("news", s(push.channel()));
            assertEq(null, push.pattern());
            assertEq(42L, push.seq());
            assertEq(7L, push.epoch());
            assertEq("hi", s(push.payload()));
            byte[] durWire = hex("021000000e0000000600410100030500000000000000");
            Codec.Frame durF = Codec.parseFrame(durWire, 0, durWire.length,
                                                Codec.MAX_FRAME_BODY, consumed);
            assertEq(3, durF.ext().get("durability_achieved"));
            assertEq(5L, Codec.decodeReply(durF, false, true));
            // incomplete + reserved flags
            assertEq(null, Codec.parseFrame(new byte[]{2, 0, 3}, 0, 3,
                                            Codec.MAX_FRAME_BODY, consumed));
            try {
                byte[] bad = hex("02080300030000006b6579");
                Codec.parseFrame(bad, 0, bad.length, Codec.MAX_FRAME_BODY, consumed);
                throw new AssertionError("expected Protocol error");
            } catch (BeatException.Protocol expected) { /* ok */ }
        });
    }

    static Object decode(byte[] wire) { return decode(wire, true); }

    static Object decode(byte[] wire, boolean raise) {
        int[] consumed = new int[1];
        Codec.Frame fr = Codec.parseFrame(wire, 0, wire.length,
                                          Codec.MAX_FRAME_BODY, consumed);
        return Codec.decodeReply(fr, false, raise);
    }

    static byte[] concat(byte[]... parts) {
        int len = 0;
        for (byte[] p : parts) len += p.length;
        ByteBuffer buf = ByteBuffer.allocate(len);
        for (byte[] p : parts) buf.put(p);
        return buf.array();
    }

    // ---- mock v2 server (spec subset) ----
    static final class MockV2 {
        final int port;
        final ServerSocket server;
        final int features;
        final int sendCap;
        final boolean authRequired;
        final Map<String, Object> store = new ConcurrentHashMap<>();
        final Map<String, Set<Socket>> subs = new ConcurrentHashMap<>();
        final Map<String, Long> seq = new ConcurrentHashMap<>();

        MockV2(int features, int sendCap, boolean authRequired) throws IOException {
            this.features = features;
            this.sendCap = sendCap;
            this.authRequired = authRequired;
            server = new ServerSocket(0);
            port = server.getLocalPort();
            Thread t = new Thread(() -> {
                while (!server.isClosed()) {
                    try {
                        Socket sock = server.accept();
                        sock.setTcpNoDelay(true);
                        new Thread(() -> serve(sock)).start();
                    } catch (IOException e) {
                        return;
                    }
                }
            });
            t.setDaemon(true);
            t.start();
        }

        void stop() throws IOException { server.close(); }

        void serve(Socket sock) {
            try {
                InputStream in = sock.getInputStream();
                OutputStream out = sock.getOutputStream();
                byte[] buf = new byte[65_536];
                int len = 0;
                boolean negotiated = false;
                boolean authed = !authRequired;
                int[] consumed = new int[1];
                while (true) {
                    Codec.Frame fr = null;
                    try {
                        fr = Codec.parseFrame(buf, 0, len, Codec.MAX_FRAME_BODY, consumed);
                    } catch (BeatException.Protocol e) {
                        System.err.println("mock protocol close: " + e.getMessage());
                        return;
                    }
                    if (fr == null) {
                        if (len == buf.length) buf = Arrays.copyOf(buf, buf.length * 2);
                        int n = in.read(buf, len, buf.length - len);
                        if (n < 0) return;
                        len += n;
                        continue;
                    }
                    len -= consumed[0];
                    System.arraycopy(buf, consumed[0], buf, 0, len);
                    int klen = fr.hint();
                    byte[] key = Arrays.copyOfRange(fr.body(), 0, klen);
                    byte[] args = Arrays.copyOfRange(fr.body(), klen, fr.body().length);
                    boolean quiet = (fr.flags() & 0x01) != 0;
                    if (fr.type() == Codec.Op.HELLO) {
                        if (negotiated) {
                            out.write(errReply(7, 0, 0, "already negotiated", fr.id(), null));
                        } else {
                            byte[] reply = helloReply(fr);
                            negotiated = reply[0] == 0x00;
                            out.write(reply);
                        }
                        out.flush();
                        continue;
                    }
                    if (!negotiated) {
                        out.write(errReply(6, 0, 0, "not negotiated", fr.id(), null));
                        out.flush();
                        return;
                    }
                    if (!authed && fr.type() != Codec.Op.AUTH
                            && fr.type() != Codec.Op.PING && fr.type() != Codec.Op.QUIT) {
                        if (!quiet) out.write(errReply(8, 0, 0, "unauthenticated", fr.id(), null));
                        out.flush();
                        continue;
                    }
                    if (fr.type() == Codec.Op.BATCH) {
                        out.write(runBatch(sock, fr));
                        out.flush();
                        continue;
                    }
                    byte[] reply = exec(sock, fr.type(), key, args, fr.id());
                    if (fr.type() == Codec.Op.AUTH && reply[0] == 0x00) authed = true;
                    if (!quiet) out.write(reply);
                    out.flush();
                    if (fr.type() == Codec.Op.QUIT) return;
                }
            } catch (Throwable e) {
                System.err.println("mock serve error: " + e);
                e.printStackTrace();
            } finally {
                subs.values().forEach(set -> set.remove(sock));
                try { sock.close(); } catch (IOException ignored) {}
            }
        }

        byte[] helloReply(Codec.Frame fr) {
            ByteBuffer body = ByteBuffer.wrap(fr.body()).order(ByteOrder.LITTLE_ENDIAN);
            body.getShort(); body.getShort();
            int supported = body.getInt(), required = body.getInt();
            int maxFbRecv = body.getInt(), maxValRecv = body.getInt();
            int maxPushRecv = body.getInt();
            int missing = required & ~features;
            if (missing != 0) {
                byte[] detail = Codec.tlv(0x02, Codec.le(4).putInt(missing).array());
                return errReply(5, 0, 0, "missing features", fr.id(), detail);
            }
            ByteBuffer fixed = Codec.le(50);
            fixed.putShort((short) 2).putInt(supported & features)
                .putInt(1024).putInt(Math.min(maxValRecv, 1_048_576))
                .putInt(Math.min(maxFbRecv, sendCap)).putInt(10_000)
                .putInt(1024).putInt(16_777_216)
                .putInt(Math.min(maxPushRecv, 262_144))
                .put((byte) 1).put((byte) 3)
                .put((byte) (authRequired ? 1 : 0)).put((byte) 0)
                .putLong(7).putInt(86_400_000);
            byte[] tlvs = concat(Codec.tlv(0x41, b("mock")),
                Codec.tlv(0x43, Codec.le(4).putInt(16_777_216).array()),
                Codec.tlv(0x44, Codec.le(4).putInt(1_048_576).array()));
            return reply(0x00, concat(fixed.array(), tlvs), 0, fr.id());
        }

        byte[] runBatch(Socket sock, Codec.Frame fr) {
            List<byte[]> slots = new ArrayList<>();
            int off = 0;
            int[] consumed = new int[1];
            byte[] body = fr.body();
            while (off < body.length) {
                Codec.Frame sub = Codec.parseFrame(body, off, body.length - off,
                                                   Codec.MAX_FRAME_BODY, consumed);
                if (sub == null) return errReply(1, 0, 0, "batch tiling", fr.id(), null);
                off += consumed[0];
                boolean quiet = (sub.flags() & 0x01) != 0;
                byte[] out;
                if (sub.type() == Codec.Op.HELLO || sub.type() == Codec.Op.QUIT
                        || sub.type() == Codec.Op.SUBSCRIBE
                        || sub.type() == Codec.Op.PSUBSCRIBE
                        || sub.type() == Codec.Op.BATCH) {
                    out = errReply(1, 0, 0, "illegal in batch", sub.id(), null);
                } else {
                    byte[] key = Arrays.copyOfRange(sub.body(), 0, sub.hint());
                    byte[] args = Arrays.copyOfRange(sub.body(), sub.hint(), sub.body().length);
                    out = exec(sock, sub.type(), key, args, sub.id());
                }
                if (!quiet) slots.add(out);
            }
            List<byte[]> chunks = new ArrayList<>();
            ByteArrayAcc cur = new ByteArrayAcc();
            for (byte[] slot : slots) {
                if (cur.len > 0 && cur.len + slot.length > sendCap) {
                    chunks.add(cur.bytes());
                    cur = new ByteArrayAcc();
                }
                cur.add(slot);
            }
            chunks.add(cur.bytes());
            ByteArrayAcc all = new ByteArrayAcc();
            for (int i = 0; i < chunks.size(); i++)
                all.add(reply(0x09, chunks.get(i),
                              i < chunks.size() - 1 ? 0x04 : 0, fr.id()));
            return all.bytes();
        }

        static final class ByteArrayAcc {
            byte[] buf = new byte[1024];
            int len = 0;
            void add(byte[] b) {
                if (len + b.length > buf.length)
                    buf = Arrays.copyOf(buf, Math.max(buf.length * 2, len + b.length));
                System.arraycopy(b, 0, buf, len, b.length);
                len += b.length;
            }
            byte[] bytes() { return Arrays.copyOf(buf, len); }
        }

        byte[] reply(int type, byte[] body, int flags, Integer id) {
            byte[] w = Codec.frame(type, new byte[0], body, false, null, id);
            return withFlags(w, flags);
        }

        byte[] withFlags(byte[] wire, int extraFlags) {
            if (extraFlags != 0) wire[1] |= (byte) extraFlags;
            return wire;
        }

        byte[] errReply(int code, int state, int retry, String msg,
                        Integer id, byte[] details) {
            byte[] det = details == null ? new byte[0] : details;
            ByteBuffer body = Codec.le(6 + det.length + msg.length());
            body.putShort((short) code).put((byte) state).put((byte) retry)
                .putShort((short) det.length).put(det).put(b(msg));
            return reply(0x07, body.array(), 0, id);
        }

        @SuppressWarnings("unchecked")
        byte[] exec(Socket sock, int op, byte[] keyB, byte[] args, Integer id) {
            String key = s(keyB);
            switch (op) {
                case Codec.Op.PING:
                    return args.length == 0 ? reply(0x00, new byte[0], 0, id)
                                            : reply(0x01, args, 0, id);
                case Codec.Op.GET: {
                    Object v = store.get(key);
                    return v instanceof byte[] bv ? reply(0x01, bv, 0, id)
                                                  : reply(0x04, new byte[0], 0, id);
                }
                case Codec.Op.SET:
                    if (key.equals("overloaded"))
                        return errReply(11, 0, 1, "overloaded", id, null);
                    store.put(key, args);
                    return reply(0x00, new byte[0], 0, id);
                case Codec.Op.DEL: {
                    boolean existed = store.remove(key) != null;
                    return intReply(existed ? 1 : 0, id);
                }
                case Codec.Op.INCR: return incr(key, 1, id);
                case Codec.Op.INCRBY:
                    return incr(key, ByteBuffer.wrap(args).order(ByteOrder.LITTLE_ENDIAN).getLong(), id);
                case Codec.Op.DECRBY:
                    return incr(key, -ByteBuffer.wrap(args).order(ByteOrder.LITTLE_ENDIAN).getLong(), id);
                case Codec.Op.SETCTR: {
                    long v = ByteBuffer.wrap(args).order(ByteOrder.LITTLE_ENDIAN).getLong();
                    store.put(key, b(String.valueOf(v)));
                    return reply(0x00, new byte[0], 0, id);
                }
                case Codec.Op.ADDSET: {
                    String m = member(args);
                    Set<String> set = (Set<String>) store.computeIfAbsent(key,
                        k -> ConcurrentHashMap.newKeySet());
                    return intReply(set.add(m) ? 1 : 0, id);
                }
                case Codec.Op.DELSET: {
                    Set<String> set = (Set<String>) store.getOrDefault(key, Set.of());
                    return intReply(set.remove(member(args)) ? 1 : 0, id);
                }
                case Codec.Op.HASSET: {
                    Set<String> set = (Set<String>) store.getOrDefault(key, Set.of());
                    return reply(0x03, new byte[]{(byte) (set.contains(member(args)) ? 1 : 0)}, 0, id);
                }
                case Codec.Op.CARD: {
                    Set<String> set = (Set<String>) store.getOrDefault(key, Set.of());
                    return intReply(set.size(), id);
                }
                case Codec.Op.MEMBERS: {
                    ByteBuffer a = ByteBuffer.wrap(args).order(ByteOrder.LITTLE_ENDIAN);
                    long cursor = a.getLong();
                    int count = a.getInt();
                    Set<String> set = (Set<String>) store.getOrDefault(key, Set.of());
                    List<String> all = new ArrayList<>(new TreeSet<>(set));
                    List<String> page = all.subList(
                        (int) Math.min(cursor, all.size()),
                        (int) Math.min(cursor + count, all.size()));
                    long next = cursor + page.size() < all.size() ? cursor + page.size() : 0;
                    List<Object> vals = new ArrayList<>();
                    page.forEach(m -> vals.add(b(m)));
                    return reply(0x05, concat(Codec.le(8).putLong(next).array(),
                                              arrayBody(vals)), 0, id);
                }
                case Codec.Op.EXPIRE:
                    return reply(0x03, new byte[]{(byte) (store.containsKey(key) ? 1 : 0)}, 0, id);
                case Codec.Op.TTL:
                    return intReply(store.containsKey(key) ? -1 : -2, id);
                case Codec.Op.SETEX:
                    store.put(key, Arrays.copyOfRange(args, 8, args.length));
                    return reply(0x00, new byte[0], 0, id);
                case Codec.Op.ADDSETEX: {
                    String m = member(Arrays.copyOfRange(args, 8, args.length));
                    Set<String> set = (Set<String>) store.computeIfAbsent(key,
                        k -> ConcurrentHashMap.newKeySet());
                    int added = set.add(m) ? 1 : 0;
                    return intReply(added, id);
                }
                case Codec.Op.PUBLISH: {
                    long seqNo = seq.merge(key, 1L, Long::sum);
                    Set<Socket> targets = subs.getOrDefault(key, Set.of());
                    ByteBuffer push = Codec.le(2 + keyB.length + 2 + 16 + args.length);
                    push.putShort((short) keyB.length).put(keyB)
                        .putShort((short) 0).putLong(seqNo).putLong(7).put(args);
                    byte[] wire = reply(0x08, push.array(), 0, null);
                    int delivered = 0;
                    for (Socket t : targets) {
                        try {
                            synchronized (t) {
                                t.getOutputStream().write(wire);
                                t.getOutputStream().flush();
                            }
                            delivered++;
                        } catch (IOException ignored) {}
                    }
                    return intReply(delivered, id);
                }
                case Codec.Op.SUBSCRIBE, Codec.Op.PSUBSCRIBE:
                    subs.computeIfAbsent(key, k -> ConcurrentHashMap.newKeySet()).add(sock);
                    return reply(0x00, new byte[0], 0, id);
                case Codec.Op.UNSUBSCRIBE:
                    if (key.isEmpty()) subs.values().forEach(set -> set.remove(sock));
                    else subs.getOrDefault(key, Set.of()).remove(sock);
                    return reply(0x00, new byte[0], 0, id);
                case Codec.Op.CHANNELS: {
                    List<Object> vals = new ArrayList<>();
                    subs.keySet().stream().sorted().forEach(ch -> vals.add(b(ch)));
                    return reply(0x05, arrayBody(vals), 0, id);
                }
                case Codec.Op.STATS: {
                    ByteBuffer body = Codec.le(4 + 2 + 4 + 13);
                    body.putInt(1).putShort((short) 4).put(b("keys"))
                        .put((byte) 2).putInt(8).putLong(store.size());
                    return reply(0x06, body.array(), 0, id);
                }
                case Codec.Op.AUTH:
                    return s(args).equals("secret")
                        ? reply(0x00, new byte[0], 0, id)
                        : errReply(8, 0, 0, "unauthenticated", id, null);
                case Codec.Op.QUIT:
                    return reply(0x00, new byte[0], 0, id);
                case Codec.Op.CANCEL:
                    return intReply(0, id);
                case Codec.Op.HSET: {
                    String f = member(args);
                    int flen = ByteBuffer.wrap(args, 0, 2).order(ByteOrder.LITTLE_ENDIAN)
                        .getShort() & 0xFFFF;
                    Map<String, byte[]> h = (Map<String, byte[]>) store.computeIfAbsent(key,
                        k -> new ConcurrentHashMap<>());
                    h.put(f, Arrays.copyOfRange(args, 2 + flen, args.length));
                    return reply(0x00, new byte[0], 0, id);
                }
                case Codec.Op.HGET: {
                    Map<String, byte[]> h = (Map<String, byte[]>) store.getOrDefault(key, Map.of());
                    byte[] v = h.get(member(args));
                    return v == null ? reply(0x04, new byte[0], 0, id)
                                     : reply(0x01, v, 0, id);
                }
                case Codec.Op.HDEL: {
                    Map<String, byte[]> h = (Map<String, byte[]>) store.getOrDefault(key, Map.of());
                    return intReply(h.remove(member(args)) != null ? 1 : 0, id);
                }
                case Codec.Op.HGETALL: {
                    Map<String, byte[]> h = (Map<String, byte[]>) store.getOrDefault(key, Map.of());
                    ByteArrayAcc acc = new ByteArrayAcc();
                    acc.add(Codec.le(4).putInt(h.size()).array());
                    h.forEach((k, v) -> {
                        acc.add(Codec.le(2).putShort((short) b(k).length).array());
                        acc.add(b(k));
                        acc.add(new byte[]{1});
                        acc.add(Codec.le(4).putInt(v.length).array());
                        acc.add(v);
                    });
                    return reply(0x06, acc.bytes(), 0, id);
                }
                case Codec.Op.HLEN: {
                    Map<String, byte[]> h = (Map<String, byte[]>) store.getOrDefault(key, Map.of());
                    return intReply(h.size(), id);
                }
                case Codec.Op.HINCRBY: {
                    String f = member(args);
                    int flen = ByteBuffer.wrap(args, 0, 2).order(ByteOrder.LITTLE_ENDIAN)
                        .getShort() & 0xFFFF;
                    long delta = ByteBuffer.wrap(args, 2 + flen, 8)
                        .order(ByteOrder.LITTLE_ENDIAN).getLong();
                    Map<String, byte[]> h = (Map<String, byte[]>) store.computeIfAbsent(key,
                        k -> new ConcurrentHashMap<>());
                    long cur = Long.parseLong(s(h.getOrDefault(f, b("0")))) + delta;
                    h.put(f, b(String.valueOf(cur)));
                    return intReply(cur, id);
                }
                case Codec.Op.SCAN: {
                    ByteBuffer a = ByteBuffer.wrap(args).order(ByteOrder.LITTLE_ENDIAN);
                    long cursor = a.getLong();
                    int count = a.getInt();
                    List<String> all = store.keySet().stream()
                        .filter(k -> k.startsWith(key)
                            && store.get(k) instanceof byte[])
                        .sorted().toList();
                    List<String> page = all.subList(
                        (int) Math.min(cursor, all.size()),
                        (int) Math.min(cursor + count, all.size()));
                    long next = cursor + page.size() < all.size() ? cursor + page.size() : 0;
                    List<Object> vals = new ArrayList<>();
                    page.forEach(k -> vals.add(b(k)));
                    return reply(0x05, concat(Codec.le(8).putLong(next).array(),
                                              arrayBody(vals)), 0, id);
                }
                case Codec.Op.MGET: {
                    int count = ByteBuffer.wrap(args, 0, 4)
                        .order(ByteOrder.LITTLE_ENDIAN).getInt();
                    int off = 4;
                    List<Object> vals = new ArrayList<>();
                    for (int i = 0; i < count; i++) {
                        int klen = ByteBuffer.wrap(args, off, 2)
                            .order(ByteOrder.LITTLE_ENDIAN).getShort() & 0xFFFF;
                        String k = s(Arrays.copyOfRange(args, off + 2, off + 2 + klen));
                        off += 2 + klen;
                        Object v = store.get(k);
                        vals.add(v instanceof byte[] bv ? bv : null);
                    }
                    return reply(0x05, arrayBody(vals), 0, id);
                }
                case Codec.Op.MSET: {
                    int count = ByteBuffer.wrap(args, 0, 4)
                        .order(ByteOrder.LITTLE_ENDIAN).getInt();
                    int off = 4;
                    List<Object[]> pairs = new ArrayList<>();
                    for (int i = 0; i < count; i++) {
                        int klen = ByteBuffer.wrap(args, off, 2)
                            .order(ByteOrder.LITTLE_ENDIAN).getShort() & 0xFFFF;
                        String k = s(Arrays.copyOfRange(args, off + 2, off + 2 + klen));
                        off += 2 + klen;
                        int vlen = ByteBuffer.wrap(args, off, 4)
                            .order(ByteOrder.LITTLE_ENDIAN).getInt();
                        byte[] v = Arrays.copyOfRange(args, off + 4, off + 4 + vlen);
                        off += 4 + vlen;
                        pairs.add(new Object[]{k, v});
                    }
                    if (pairs.stream().anyMatch(p -> p[0].equals("boom"))) {
                        int applied = 0, bitmap = 0;
                        for (int i = 0; i < pairs.size(); i++) {
                            if (pairs.get(i)[0].equals("boom")) break;
                            store.put((String) pairs.get(i)[0], pairs.get(i)[1]);
                            applied++;
                            bitmap |= (1 << i);
                        }
                        byte[] details = concat(
                            Codec.tlv(0x01, Codec.le(4).putInt(applied).array()),
                            Codec.tlv(0x06, new byte[]{(byte) bitmap}));
                        return errReply(20, 2, 1, "partial", id, details);
                    }
                    pairs.forEach(p -> store.put((String) p[0], p[1]));
                    return intReply(count, id);
                }
                default:
                    return errReply(2, 0, 0, "unknown op", id, null);
            }
        }

        byte[] intReply(long v, Integer id) {
            return reply(0x02, Codec.le(8).putLong(v).array(), 0, id);
        }

        byte[] incr(String key, long delta, Integer id) {
            long cur = store.get(key) instanceof byte[] bv
                ? Long.parseLong(s(bv)) : 0;
            long total = cur + delta;
            store.put(key, b(String.valueOf(total)));
            return intReply(total, id);
        }

        String member(byte[] args) {
            int len = ByteBuffer.wrap(args, 0, 2).order(ByteOrder.LITTLE_ENDIAN)
                .getShort() & 0xFFFF;
            return s(Arrays.copyOfRange(args, 2, 2 + len));
        }

        byte[] arrayBody(List<Object> vals) {
            ByteArrayAcc acc = new ByteArrayAcc();
            acc.add(Codec.le(4).putInt(vals.size()).array());
            for (Object v : vals) {
                if (v == null) {
                    acc.add(new byte[]{0});
                    acc.add(Codec.le(4).putInt(0).array());
                } else {
                    byte[] bv = (byte[]) v;
                    acc.add(new byte[]{1});
                    acc.add(Codec.le(4).putInt(bv.length).array());
                    acc.add(bv);
                }
            }
            return acc.bytes();
        }
    }

    // ---- mock v1 line server ----
    static final class MockV1 {
        final int port;
        final ServerSocket server;
        final Map<String, String> store = new ConcurrentHashMap<>();

        MockV1() throws IOException {
            server = new ServerSocket(0);
            port = server.getLocalPort();
            Thread t = new Thread(() -> {
                while (!server.isClosed()) {
                    try {
                        Socket sock = server.accept();
                        sock.setTcpNoDelay(true);
                        new Thread(() -> serve(sock)).start();
                    } catch (IOException e) {
                        return;
                    }
                }
            });
            t.setDaemon(true);
            t.start();
        }

        void stop() throws IOException { server.close(); }

        void serve(Socket sock) {
            try {
                var reader = new java.io.BufferedReader(
                    new java.io.InputStreamReader(sock.getInputStream(),
                        StandardCharsets.ISO_8859_1));
                OutputStream out = sock.getOutputStream();
                boolean first = true;
                String line;
                while ((line = reader.readLine()) != null) {
                    if (first && !line.isEmpty() && line.charAt(0) == 0) {
                        out.write(b("-ERR unknown command\n"));
                        out.flush();
                        first = false;
                        continue;
                    }
                    first = false;
                    String[] p = line.trim().split(" ");
                    switch (p[0]) {
                        case "PING" -> out.write(b("+PONG\n"));
                        case "SET" -> { store.put(p[1], p[2]); out.write(b("+OK\n")); }
                        case "GET" -> {
                            String v = store.get(p[1]);
                            out.write(b(v == null ? "$-1\n" : "$" + v + "\n"));
                        }
                        case "INCR" -> {
                            long n = Long.parseLong(store.getOrDefault(p[1], "0")) + 1;
                            store.put(p[1], String.valueOf(n));
                            out.write(b(":" + n + "\n"));
                        }
                        case "QUIT" -> { out.write(b("+OK\n")); out.flush(); return; }
                        default -> out.write(b("-ERR unknown command\n"));
                    }
                    out.flush();
                }
            } catch (IOException ignored) {
            } finally {
                try { sock.close(); } catch (IOException ignored) {}
            }
        }
    }
}
