package beat.v2;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.StandardProtocolFamily;
import java.nio.channels.SocketChannel;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

/**
 * BEAT v2 Java bench: SDK vs raw hand-written v2 frame client, same
 * run, 10 workloads (seqGET seqSET seqINCR mixed pipe10 pipe100
 * batch100 concurrent pool pubsub). Raw is competent: prebuilt
 * frames, buffered in-place header parse, values collected (copied)
 * like a real client must. In-process mock server by default (no v2
 * server on origin/main yet): measures client codec + loopback
 * against a spec-faithful mock, NOT the real Zig server.
 * Real server: BEAT_V2_ADDR=host:port.
 * 3 reps alternating order, median ops/s; win = sdk > raw.
 */
public final class BenchV2 {
    static int OPS = 20_000;
    static final byte[] VAL = "xxxxxxxxxxxxxxxx".getBytes(StandardCharsets.UTF_8);
    static String host;
    static int port;

    record Result(double opsS, double p50, double p99, double cpuS,
                  double rssMb, int errors) {}

    public static void main(String[] args) throws Exception {
        if (args.length > 0) OPS = Integer.parseInt(args[0]);
        TestV2.MockV2 mock = new TestV2.MockV2(0x3FF, 16_777_216, false);
        String real = System.getenv("BEAT_V2_ADDR");
        if (real != null && !real.isEmpty()) {
            int i = real.lastIndexOf(':');
            host = real.substring(0, i);
            port = Integer.parseInt(real.substring(i + 1));
        } else {
            host = "127.0.0.1";
            port = mock.port;
        }
        System.out.printf("BEAT v2 Java bench, %d ops/workload, value 16B, "
            + "server=%s, 3 reps alternating, median%n",
            OPS, real != null ? real : "in-process mock (loopback)");
        Client seed = Client.connect(opts());
        seed.set("bench:k", VAL);
        seed.close();

        int wins = 0;
        wins += pair("seqGET", () -> sdkSeq(0), () -> rawSeq(0));
        wins += pair("seqSET", () -> sdkSeq(1), () -> rawSeq(1));
        wins += pair("seqINCR", () -> sdkSeq(2), () -> rawSeq(2));
        wins += pair("mixed", () -> sdkSeq(3), () -> rawSeq(3));
        wins += pair("pipe10", () -> sdkPipeline(10), () -> rawPipeline(10));
        wins += pair("pipe100", () -> sdkPipeline(100), () -> rawPipeline(100));
        wins += pair("batch100", () -> sdkBatch(100), () -> rawBatch(100));
        wins += pair("concurrent", BenchV2::sdkConcurrent, BenchV2::rawConcurrent);
        wins += pair("pool", BenchV2::sdkPool, BenchV2::rawPool);
        wins += pair("pubsub", BenchV2::sdkPubSub, BenchV2::rawPubSub);
        System.out.printf("WINS %d/10%n", wins);
        mock.stop();
    }

    static Options opts() {
        return Options.builder(host, port).timeoutMs(30_000).build();
    }

    static int pair(String name, Callable<List<Long>> sdk,
                    Callable<List<Long>> raw) throws Exception {
        List<Result> sdkRes = new ArrayList<>(), rawRes = new ArrayList<>();
        for (int rep = 0; rep < 3; rep++) {
            if (rep % 2 == 0) {
                sdkRes.add(measure(sdk));
                rawRes.add(measure(raw));
            } else {
                rawRes.add(measure(raw));
                sdkRes.add(measure(sdk));
            }
        }
        Result s = median(sdkRes), r = median(rawRes);
        report("sdk " + name, s);
        report("raw v2 " + name, r);
        boolean win = s.opsS() > r.opsS() && s.errors() == 0;
        System.out.printf("  -> %s %.2fx raw%n", win ? "WIN" : "LOSS",
                          s.opsS() / r.opsS());
        return win ? 1 : 0;
    }

    static Result median(List<Result> res) {
        res.sort((a, b) -> Double.compare(a.opsS(), b.opsS()));
        return res.get(1);
    }

    static Result measure(Callable<List<Long>> fn) {
        long cpu0 = cpuTimeMs();
        long t0 = System.nanoTime();
        List<Long> lat;
        int errors = 0;
        try {
            lat = fn.call();
        } catch (Exception e) {
            System.out.println("  ERROR " + e);
            lat = List.of();
            errors = 1;
        }
        double dt = (System.nanoTime() - t0) / 1e9;
        double cpuS = (cpuTimeMs() - cpu0) / 1000.0;
        long[] sorted = lat.stream().mapToLong(Long::longValue).sorted().toArray();
        double p50 = sorted.length == 0 ? 0 : sorted[sorted.length / 2];
        double p99 = sorted.length == 0 ? 0
            : sorted[(int) (sorted.length * 0.99)];
        double rssMb = (Runtime.getRuntime().totalMemory()
            - Runtime.getRuntime().freeMemory()) / 1048576.0;
        return new Result(OPS / dt, p50, p99, cpuS, rssMb, errors);
    }

    static long cpuTimeMs() {
        var bean = java.lang.management.ManagementFactory
            .getPlatformMXBean(com.sun.management.OperatingSystemMXBean.class);
        return bean.getProcessCpuTime() / 1_000_000;
    }

    static void report(String name, Result r) {
        System.out.printf("%-28s %9.0f ops/s  p50 %7.1fus p99 %8.1fus  "
            + "cpu %.2fs heap %.0fMB errors %d%n",
            name, r.opsS(), r.p50(), r.p99(), r.cpuS(), r.rssMb(), r.errors());
    }

    // ---- SDK workloads ----
    // kind: 0 GET, 1 SET, 2 INCR, 3 mixed GET/SET/INCR cycle
    static List<Long> sdkSeq(int kind) {
        Client c = Client.connect(opts());
        List<Long> lat = new ArrayList<>();
        for (int i = 0; i < OPS; i++) {
            long t = System.nanoTime();
            switch (kind == 3 ? i % 3 : kind) {
                case 0 -> c.get("bench:k");
                case 1 -> c.set("bench:k", VAL);
                default -> c.incr("bench:ctr");
            }
            if (i % 10 == 0) lat.add((System.nanoTime() - t) / 1000);
        }
        c.close();
        return lat;
    }

    static List<Client.Cmd> cmds(int depth) {
        List<Client.Cmd> cmds = new ArrayList<>();
        for (int i = 0; i < depth; i++)
            cmds.add(i % 2 == 0 ? new Client.Cmd("get", "bench:k")
                                : new Client.Cmd("set", "bench:k", VAL));
        return cmds;
    }

    static List<Long> sdkPipeline(int depth) {
        Client c = Client.connect(opts());
        List<Client.Cmd> cmds = cmds(depth);
        List<Long> lat = new ArrayList<>();
        for (int i = 0; i < OPS / depth; i++) {
            long t = System.nanoTime();
            c.pipeline(cmds);
            lat.add((System.nanoTime() - t) / 1000 / depth);
        }
        c.close();
        return lat;
    }

    static List<Long> sdkBatch(int depth) {
        Client c = Client.connect(opts());
        List<Client.Cmd> cmds = cmds(depth);
        List<Long> lat = new ArrayList<>();
        for (int i = 0; i < OPS / depth; i++) {
            long t = System.nanoTime();
            c.batch(cmds);
            lat.add((System.nanoTime() - t) / 1000 / depth);
        }
        c.close();
        return lat;
    }

    static List<Long> sdkConcurrent() throws Exception {
        var exec = Executors.newFixedThreadPool(8);
        List<Future<?>> futs = new ArrayList<>();
        int per = OPS / 8;
        for (int w = 0; w < 8; w++) {
            futs.add(exec.submit(() -> {
                Client c = Client.connect(opts());
                for (int i = 0; i < per; i++) {
                    if (i % 2 == 0) c.get("bench:k");
                    else c.set("bench:k", VAL);
                }
                c.close();
                return null;
            }));
        }
        for (Future<?> f : futs) f.get();
        exec.shutdown();
        return List.of(0L);
    }

    static List<Long> sdkPool() throws Exception {
        Pool pool = new Pool(opts(), 8, 60_000);
        var exec = Executors.newFixedThreadPool(32);
        List<Future<?>> futs = new ArrayList<>();
        int per = OPS / 32;
        for (int w = 0; w < 32; w++) {
            futs.add(exec.submit(() -> {
                for (int i = 0; i < per; i++) {
                    int j = i;
                    pool.withClient(c -> {
                        if (j % 2 == 0) c.get("bench:k");
                        else c.set("bench:k", VAL);
                        return null;
                    });
                }
                return null;
            }));
        }
        for (Future<?> f : futs) f.get();
        exec.shutdown();
        pool.close();
        return List.of(0L);
    }

    static List<Long> sdkPubSub() throws Exception {
        Client sub = Client.connect(opts());
        sub.subscribe("bench:chan");
        Client pub = Client.connect(opts());
        List<Long> lat = new ArrayList<>();
        Thread reader = new Thread(() -> {
            for (int i = 0; i < OPS; i++) sub.nextPush(30_000);
        });
        reader.start();
        for (int i = 0; i < OPS; i++) {
            long t = System.nanoTime();
            pub.publish("bench:chan", VAL);
            if (i % 10 == 0) lat.add((System.nanoTime() - t) / 1000);
        }
        reader.join(30_000);
        pub.close();
        sub.close();
        return lat;
    }

    // Family-matched socket (dual-stack to IPv4 literal blackholes
    // on IPv6-intercepted hosts; same fix as the SDK dial).
    static Socket rawSocket(String host, int port) throws IOException {
        InetAddress addr = InetAddress.getByName(host);
        SocketChannel ch = SocketChannel.open(addr instanceof Inet4Address
            ? StandardProtocolFamily.INET : StandardProtocolFamily.INET6);
        ch.connect(new InetSocketAddress(addr, port));
        return ch.socket();
    }

    // ---- raw v2 workloads ----
    static final class Raw {
        Socket sock;
        InputStream in;
        OutputStream out;
        byte[] buf = new byte[65_536];
        int off = 0, len = 0;

        Raw() throws IOException {
            sock = rawSocket(host, port);
            sock.setTcpNoDelay(true);
            sock.setSoTimeout(30_000);
            in = sock.getInputStream();
            out = sock.getOutputStream();
            out.write(Codec.frame(Codec.Op.HELLO, new byte[0],
                                  Codec.helloBody(opts())));
            out.flush();
            readReply();
        }

        // Collect the reply value like a real client: VALUE copied,
        // INT/BOOL decoded, PUSH payload copied.
        Object readReply() throws IOException {
            while (true) {
                int avail = len - off;
                if (avail >= 8) {
                    int type = buf[off] & 0xFF;
                    int flags = buf[off + 1] & 0xFF;
                    int bodyLen = Client.u32le(buf, off + 4);
                    int idLen = (flags & 0x02) != 0 ? 4 : 0;
                    int total = 8 + idLen + bodyLen;
                    if (avail >= total) {
                        int bodyOff = off + 8 + idLen;
                        int blen = bodyLen;
                        if ((flags & 0x10) != 0) {
                            int extLen = (buf[bodyOff] & 0xFF)
                                | ((buf[bodyOff + 1] & 0xFF) << 8);
                            bodyOff += extLen;
                            blen -= extLen;
                        }
                        Object v = switch (type) {
                            case 0x00 -> Boolean.TRUE;
                            case 0x01, 0x08 -> Arrays.copyOfRange(
                                buf, bodyOff, bodyOff + blen);
                            case 0x02 -> Client.i64le(buf, bodyOff);
                            case 0x03 -> buf[bodyOff] == 1;
                            case 0x09 -> decodeSlots(bodyOff, blen);
                            default -> null;
                        };
                        off += total;
                        if (off == len) { off = 0; len = 0; }
                        return v;
                    }
                }
                if (off > 0) {
                    System.arraycopy(buf, off, buf, 0, len - off);
                    len -= off;
                    off = 0;
                }
                if (len == buf.length) buf = Arrays.copyOf(buf, buf.length * 2);
                int n = in.read(buf, len, buf.length - len);
                if (n < 0) throw new IOException("closed");
                len += n;
            }
        }

        List<Object> decodeSlots(int bodyOff, int blen) {
            List<Object> slots = new ArrayList<>();
            int p = bodyOff, end = bodyOff + blen;
            while (p < end) {
                int type = buf[p] & 0xFF;
                int flags = buf[p + 1] & 0xFF;
                int slotBody = Client.u32le(buf, p + 4);
                int idLen = (flags & 0x02) != 0 ? 4 : 0;
                int bOff = p + 8 + idLen;
                int bLen = slotBody;
                if ((flags & 0x10) != 0) {
                    int extLen = (buf[bOff] & 0xFF) | ((buf[bOff + 1] & 0xFF) << 8);
                    bOff += extLen;
                    bLen -= extLen;
                }
                slots.add(switch (type) {
                    case 0x00 -> Boolean.TRUE;
                    case 0x01 -> Arrays.copyOfRange(buf, bOff, bOff + bLen);
                    case 0x02 -> Client.i64le(buf, bOff);
                    case 0x03 -> buf[bOff] == 1;
                    default -> null;
                });
                p += 8 + idLen + slotBody;
            }
            return slots;
        }

        void close() throws IOException { sock.close(); }
    }

    static final byte[] GET_F = Codec.frame(Codec.Op.GET,
        "bench:k".getBytes(StandardCharsets.UTF_8), new byte[0]);
    static final byte[] SET_F = Codec.frame(Codec.Op.SET,
        "bench:k".getBytes(StandardCharsets.UTF_8), VAL);
    static final byte[] INCR_F = Codec.frame(Codec.Op.INCR,
        "bench:ctr".getBytes(StandardCharsets.UTF_8), new byte[0]);
    static final byte[] PUB_F = Codec.frame(Codec.Op.PUBLISH,
        "bench:chan".getBytes(StandardCharsets.UTF_8), VAL);
    static final byte[] SUB_F = Codec.frame(Codec.Op.SUBSCRIBE,
        "bench:chan".getBytes(StandardCharsets.UTF_8), new byte[0]);

    static List<Long> rawSeq(int kind) throws IOException {
        Raw r = new Raw();
        List<Long> lat = new ArrayList<>();
        for (int i = 0; i < OPS; i++) {
            long t = System.nanoTime();
            r.out.write(switch (kind == 3 ? i % 3 : kind) {
                case 0 -> GET_F;
                case 1 -> SET_F;
                default -> INCR_F;
            });
            r.out.flush();
            r.readReply();
            if (i % 10 == 0) lat.add((System.nanoTime() - t) / 1000);
        }
        r.close();
        return lat;
    }

    static byte[] pipeWire(int depth) {
        byte[] wire = new byte[(GET_F.length + SET_F.length) * depth / 2];
        int off = 0;
        for (int i = 0; i < depth; i++) {
            byte[] f = i % 2 == 0 ? GET_F : SET_F;
            System.arraycopy(f, 0, wire, off, f.length);
            off += f.length;
        }
        return wire;
    }

    static List<Long> rawPipeline(int depth) throws IOException {
        Raw r = new Raw();
        byte[] wire = pipeWire(depth);
        List<Long> lat = new ArrayList<>();
        for (int i = 0; i < OPS / depth; i++) {
            long t = System.nanoTime();
            r.out.write(wire);
            r.out.flush();
            for (int j = 0; j < depth; j++) r.readReply();
            lat.add((System.nanoTime() - t) / 1000 / depth);
        }
        r.close();
        return lat;
    }

    static List<Long> rawBatch(int depth) throws IOException {
        Raw r = new Raw();
        byte[] wire = Codec.frame(Codec.Op.BATCH, new byte[0], pipeWire(depth));
        List<Long> lat = new ArrayList<>();
        for (int i = 0; i < OPS / depth; i++) {
            long t = System.nanoTime();
            r.out.write(wire);
            r.out.flush();
            r.readReply(); // BATCH_REPLY slots collected
            lat.add((System.nanoTime() - t) / 1000 / depth);
        }
        r.close();
        return lat;
    }

    static List<Long> rawConcurrent() throws Exception {
        var exec = Executors.newFixedThreadPool(8);
        List<Future<?>> futs = new ArrayList<>();
        int per = OPS / 8;
        for (int w = 0; w < 8; w++) {
            futs.add(exec.submit(() -> {
                Raw r = new Raw();
                for (int i = 0; i < per; i++) {
                    r.out.write(i % 2 == 0 ? GET_F : SET_F);
                    r.out.flush();
                    r.readReply();
                }
                r.close();
                return null;
            }));
        }
        for (Future<?> f : futs) f.get();
        exec.shutdown();
        return List.of(0L);
    }

    static List<Long> rawPool() throws Exception {
        var queue = new ArrayBlockingQueue<Raw>(8);
        for (int i = 0; i < 8; i++) queue.add(new Raw());
        var exec = Executors.newFixedThreadPool(32);
        List<Future<?>> futs = new ArrayList<>();
        int per = OPS / 32;
        for (int w = 0; w < 32; w++) {
            futs.add(exec.submit(() -> {
                for (int i = 0; i < per; i++) {
                    Raw r = queue.take();
                    try {
                        r.out.write(i % 2 == 0 ? GET_F : SET_F);
                        r.out.flush();
                        r.readReply();
                    } finally {
                        queue.add(r);
                    }
                }
                return null;
            }));
        }
        for (Future<?> f : futs) f.get();
        exec.shutdown();
        Raw r;
        while ((r = queue.poll()) != null) r.close();
        return List.of(0L);
    }

    static List<Long> rawPubSub() throws Exception {
        Raw sub = new Raw();
        sub.out.write(SUB_F);
        sub.out.flush();
        sub.readReply();
        Raw pub = new Raw();
        List<Long> lat = new ArrayList<>();
        Thread reader = new Thread(() -> {
            try {
                for (int i = 0; i < OPS; i++) sub.readReply();
            } catch (IOException ignored) {}
        });
        reader.start();
        for (int i = 0; i < OPS; i++) {
            long t = System.nanoTime();
            pub.out.write(PUB_F);
            pub.out.flush();
            pub.readReply();
            if (i % 10 == 0) lat.add((System.nanoTime() - t) / 1000);
        }
        reader.join(30_000);
        pub.close();
        sub.close();
        return lat;
    }
}
