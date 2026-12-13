package beat;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * SDK vs competent raw Java socket client, same server, interleaved
 * rounds, median reported. Raw baseline is deliberately strong:
 * prebuilt command lines (prebuilt pipeline blob), TCP_NODELAY,
 * direct socket write, own 8 KiB scan buffer, prefix-only reply
 * check, zero allocation. The SDK does validation (cached),
 * typed parsing and error taxonomy on top of the same syscalls.
 *
 *   BEAT_ADDR=127.0.0.1:5555 java -cp out beat.Bench          # shapes
 *   BEAT_ADDR=127.0.0.1:5555 java -cp out beat.Bench -ramp    # conn ramp
 *
 * Absolute ops/s on a shared VM move with load; ratios within a run
 * are the signal. Ramp caps where this box caps (fd limit 4096,
 * client+server same machine) — reported as measured.
 */
public final class Bench {
    static String host;
    static int port;
    static final String P = "java-bench-";

    // ---------- raw baseline ----------
    static final class Raw implements AutoCloseable {
        final Socket socket;
        final InputStream in;
        final OutputStream out;
        final byte[] buf = new byte[8192];
        int pos, end;
        long checksum;

        Raw() throws IOException {
            // Family-matched channel, same as the SDK: a default
            // dual-stack socket to an IPv4 literal is blackholed
            // on this VM, which would hang the baseline, not test it.
            java.net.InetAddress addr = java.net.InetAddress.getByName(host);
            java.nio.channels.SocketChannel ch = java.nio.channels.SocketChannel.open(
                addr instanceof java.net.Inet4Address
                    ? java.net.StandardProtocolFamily.INET
                    : java.net.StandardProtocolFamily.INET6);
            socket = ch.socket();
            socket.setTcpNoDelay(true);
            ch.configureBlocking(false);
            if (!ch.connect(new InetSocketAddress(addr, port))) {
                try (java.nio.channels.Selector sel =
                         java.nio.channels.Selector.open()) {
                    ch.register(sel, java.nio.channels.SelectionKey.OP_CONNECT);
                    if (sel.select(10_000) == 0) throw new IOException("connect timeout");
                }
                ch.finishConnect();
            }
            ch.configureBlocking(true);
            socket.setSoTimeout(30_000);
            in = socket.getInputStream();
            out = socket.getOutputStream();
        }
        void send(byte[] line) throws IOException { out.write(line); }
        /** Read one reply line, return its prefix byte. */
        int reply() throws IOException {
            for (;;) {
                for (int i = pos; i < end; i++) {
                    if (buf[i] == '\n') {
                        int prefix = buf[pos];
                        checksum += i - pos;
                        pos = i + 1;
                        return prefix;
                    }
                }
                if (pos > 0) {
                    System.arraycopy(buf, pos, buf, 0, end - pos);
                    end -= pos; pos = 0;
                }
                int n = in.read(buf, end, buf.length - end);
                if (n < 0) throw new IOException("eof");
                end += n;
            }
        }
        void op(byte[] line) throws IOException {
            send(line);
            int p = reply();
            if (p == '-') throw new IOException("server error");
        }
        @Override public void close() throws IOException { socket.close(); }
    }

    static byte[] line(String s) { return (s + "\n").getBytes(StandardCharsets.US_ASCII); }

    interface Body { long run() throws Exception; } // returns ops done

    record Shape(String name, Body sdk, Body raw) {}

    public static void main(String[] args) throws Exception {
        Options base = Options.addr(System.getenv().getOrDefault("BEAT_ADDR", "127.0.0.1:5555"));
        host = base.host(); port = base.port();
        System.out.printf("server %s:%d  java %s  load %s%n", host, port,
            System.getProperty("java.version"), loadAvg());
        if (args.length > 0 && args[0].equals("-ramp")) { ramp(); return; }
        shapes();
    }

    static String loadAvg() {
        try { return Files.readString(Path.of("/proc/loadavg")).split(" ")[0]; }
        catch (Exception e) { return "?"; }
    }
    static long rssMb() {
        try {
            for (String l : Files.readAllLines(Path.of("/proc/self/status")))
                if (l.startsWith("VmRSS:"))
                    return Long.parseLong(l.replaceAll("[^0-9]", "")) / 1024;
        } catch (Exception ignored) {}
        return -1;
    }

    static Options opts() {
        return Options.builder(host, port).timeoutMs(30_000).build();
    }

    static void shapes() throws Exception {
        // Seed keys.
        try (Client c = Client.connect(opts())) {
            c.set(P + "get", "value");
            c.addSet(P + "set", "m");
        }
        int seq = 5_000;
        List<Shape> shapes = new ArrayList<>();

        shapes.add(new Shape("seq 1conn PING",
            () -> { try (Client c = Client.connect(opts())) {
                        for (int i = 0; i < seq; i++) c.ping(); return seq; } },
            () -> { try (Raw r = new Raw()) {
                        byte[] l = line("PING");
                        for (int i = 0; i < seq; i++) r.op(l); return seq; } }));
        shapes.add(new Shape("seq 1conn GET hit",
            () -> { try (Client c = Client.connect(opts())) {
                        long s = 0;
                        for (int i = 0; i < seq; i++) s += c.get(P + "get").length();
                        if (s != (long) seq * 5) throw new AssertionError(s);
                        return seq; } },
            () -> { try (Raw r = new Raw()) {
                        byte[] l = line("GET " + P + "get");
                        for (int i = 0; i < seq; i++) r.op(l); return seq; } }));
        shapes.add(new Shape("seq 1conn SET",
            () -> { try (Client c = Client.connect(opts())) {
                        for (int i = 0; i < seq; i++) c.set(P + "set-k", "value");
                        return seq; } },
            () -> { try (Raw r = new Raw()) {
                        byte[] l = line("SET " + P + "set-k value");
                        for (int i = 0; i < seq; i++) r.op(l); return seq; } }));
        shapes.add(new Shape("seq 1conn INCR",
            () -> { try (Client c = Client.connect(opts())) {
                        for (int i = 0; i < seq; i++) c.incr(P + "cnt");
                        return seq; } },
            () -> { try (Raw r = new Raw()) {
                        byte[] l = line("INCR " + P + "cnt");
                        for (int i = 0; i < seq; i++) r.op(l); return seq; } }));

        for (int depth : new int[] {10, 100}) {
            int batches = 20_000 / depth;
            shapes.add(new Shape("pipeline " + depth + " mixed", () -> {
                try (Client c = Client.connect(opts())) {
                    Batch b = new Batch();
                    for (int i = 0; i < depth; i++) mixedBatch(b);
                    Result[] out = new Result[b.size()];
                    for (int i = 0; i < batches; i++) {
                        c.pipelineInto(b, out);
                        if (!out[0].ok()) throw new AssertionError(out[0]);
                    }
                    return (long) batches * b.size();
                }
            }, () -> {
                try (Raw r = new Raw()) {
                    StringBuilder sb = new StringBuilder();
                    for (int i = 0; i < depth; i++) sb.append(mixedLines());
                    byte[] blob = sb.toString().getBytes(StandardCharsets.US_ASCII);
                    int per = depth * 4;
                    for (int i = 0; i < batches; i++) {
                        r.send(blob);
                        for (int j = 0; j < per; j++)
                            if (r.reply() == '-') throw new IOException("err");
                    }
                    return (long) batches * per;
                }
            }));
        }

        shapes.add(new Shape("pool32 vs 32 raw sockets mixed",
            () -> concurrent(32, 500, true),
            () -> concurrent(32, 500, false)));
        shapes.add(new Shape("128 conns x 100 GET (virtual threads)",
            () -> manyConns(128, 100, true),
            () -> manyConns(128, 100, false)));

        System.out.printf("%-42s %12s %12s %8s%n", "shape", "SDK ops/s", "raw ops/s", "ratio");
        String only = System.getenv("BENCH_ONLY");
        for (Shape s : shapes) {
            if (only != null && !s.name().contains(only)) continue;
            // Warmup both sides once (JIT + server caches), uncounted.
            runOnce(s.sdk()); runOnce(s.raw());
            int rounds = 3;
            double[] sdkRates = new double[rounds], rawRates = new double[rounds];
            for (int i = 0; i < rounds; i++) {
                if (i % 2 == 0) {
                    sdkRates[i] = rate(s.sdk());
                    rawRates[i] = rate(s.raw());
                } else {
                    rawRates[i] = rate(s.raw());
                    sdkRates[i] = rate(s.sdk());
                }
            }
            double sdk = median(sdkRates), raw = median(rawRates);
            System.out.printf("%-42s %12.0f %12.0f %7.2fx%n", s.name(), sdk, raw, sdk / raw);
        }
        System.out.println("bench process RSS MB: " + rssMb());
    }

    static void mixedBatch(Batch b) {
        b.set(P + "mix", "value").get(P + "mix").incr(P + "mix-cnt").hasSet(P + "set", "m");
    }
    static String mixedLines() {
        return "SET " + P + "mix value\nGET " + P + "mix\nINCR " + P + "mix-cnt\n"
             + "HASSET " + P + "set m\n";
    }

    static long concurrent(int workers, int opsEach, boolean sdk) throws Exception {
        AtomicLong ops = new AtomicLong();
        AtomicInteger errors = new AtomicInteger();
        Pool pool = sdk ? new Pool(opts(), workers, true, false) : null;
        try (var exec = Executors.newVirtualThreadPerTaskExecutor()) {
            CountDownLatch done = new CountDownLatch(workers);
            for (int w = 0; w < workers; w++) {
                exec.submit(() -> {
                    try {
                        if (sdk) {
                            for (int i = 0; i < opsEach / 4; i++)
                                pool.doWith(c -> {
                                    c.set(P + "mix", "value"); c.get(P + "mix");
                                    c.incr(P + "mix-cnt"); c.hasSet(P + "set", "m");
                                    return null;
                                });
                        } else {
                            try (Raw r = new Raw()) {
                                byte[][] ls = {line("SET " + P + "mix value"),
                                    line("GET " + P + "mix"), line("INCR " + P + "mix-cnt"),
                                    line("HASSET " + P + "set m")};
                                for (int i = 0; i < opsEach; i++) r.op(ls[i % 4]);
                            }
                        }
                        ops.addAndGet(opsEach);
                    } catch (Exception e) { errors.incrementAndGet(); }
                    done.countDown();
                });
            }
            done.await();
        } finally {
            if (pool != null) pool.close();
        }
        if (errors.get() > 0) throw new AssertionError("errors=" + errors.get());
        return ops.get();
    }

    static long manyConns(int conns, int opsEach, boolean sdk) throws Exception {
        AtomicLong ops = new AtomicLong();
        AtomicInteger errors = new AtomicInteger();
        try (var exec = Executors.newVirtualThreadPerTaskExecutor()) {
            CountDownLatch done = new CountDownLatch(conns);
            for (int w = 0; w < conns; w++) {
                exec.submit(() -> {
                    try {
                        if (sdk) {
                            try (Client c = Client.connect(opts())) {
                                for (int i = 0; i < opsEach; i++) c.get(P + "get");
                            }
                        } else {
                            try (Raw r = new Raw()) {
                                byte[] l = line("GET " + P + "get");
                                for (int i = 0; i < opsEach; i++) r.op(l);
                            }
                        }
                        ops.addAndGet(opsEach);
                    } catch (Exception e) { errors.incrementAndGet(); }
                    done.countDown();
                });
            }
            done.await();
        }
        if (errors.get() > 0) throw new AssertionError("errors=" + errors.get());
        return ops.get();
    }

    static void runOnce(Body b) throws Exception { b.run(); }
    static double rate(Body b) throws Exception {
        long t0 = System.nanoTime();
        long ops = b.run();
        return ops / ((System.nanoTime() - t0) / 1e9);
    }
    static double median(double[] a) {
        double[] s = a.clone(); Arrays.sort(s);
        return s[s.length / 2];
    }

    // ---------- connection ramp ----------
    static void ramp() throws Exception {
        try (Client c = Client.connect(opts())) {
            c.set(P + "get", "value"); c.addSet(P + "set", "m");
        }
        int[] levels = {100, 500, 1000, 2000, 3000};
        System.out.printf("%-8s %-6s %8s %8s %12s %10s %10s %10s%n",
            "conns", "side", "held", "errors", "ops/s", "p50 ms", "p99 ms", "RSS MB");
        for (int level : levels) {
            for (boolean sdk : new boolean[] {true, false}) {
                rampLevel(level, sdk);
                System.gc();
                Thread.sleep(500);
            }
        }
    }

    static void rampLevel(int conns, boolean sdk) throws Exception {
        int opsEach = 20;
        long[] lat = new long[conns * opsEach];
        AtomicInteger held = new AtomicInteger(), errors = new AtomicInteger();
        CountDownLatch connected = new CountDownLatch(conns);
        CountDownLatch go = new CountDownLatch(1);
        long rssBefore = rssMb();
        long t0 = System.nanoTime();
        try (var exec = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int w = 0; w < conns; w++) {
                int id = w;
                exec.submit(() -> {
                    try {
                        if (sdk) {
                            try (Client c = Client.connect(opts())) {
                                held.incrementAndGet(); connected.countDown(); go.await();
                                for (int i = 0; i < opsEach; i++) {
                                    long s = System.nanoTime();
                                    switch (i % 4) {
                                        case 0 -> c.set(P + "r" + id, "value");
                                        case 1 -> c.get(P + "r" + id);
                                        case 2 -> c.incr(P + "rc" + id);
                                        default -> c.hasSet(P + "set", "m");
                                    }
                                    lat[id * opsEach + i] = System.nanoTime() - s;
                                }
                            }
                        } else {
                            try (Raw r = new Raw()) {
                                held.incrementAndGet(); connected.countDown(); go.await();
                                byte[][] ls = {line("SET " + P + "r" + id + " value"),
                                    line("GET " + P + "r" + id), line("INCR " + P + "rc" + id),
                                    line("HASSET " + P + "set m")};
                                for (int i = 0; i < opsEach; i++) {
                                    long s = System.nanoTime();
                                    r.op(ls[i % 4]);
                                    lat[id * opsEach + i] = System.nanoTime() - s;
                                }
                            }
                        }
                    } catch (Exception e) {
                        errors.incrementAndGet();
                        connected.countDown();
                    }
                });
            }
            connected.await();
            long rssHeld = rssMb();
            go.countDown();
            exec.close();
            double secs = (System.nanoTime() - t0) / 1e9;
            long[] sorted = lat.clone(); Arrays.sort(sorted);
            int n = held.get() * opsEach;
            double p50 = sorted[Math.max(0, n / 2 - 1)] / 1e6;
            double p99 = sorted[Math.max(0, (int) (n * 0.99) - 1)] / 1e6;
            System.out.printf("%-8d %-6s %8d %8d %12.0f %10.2f %10.2f %10d  (delta %+d MB, %.1f KB/conn)%n",
                conns, sdk ? "SDK" : "raw", held.get(), errors.get(),
                n / secs, p50, p99, rssHeld, rssHeld - rssBefore,
                held.get() == 0 ? 0 : (rssHeld - rssBefore) * 1024.0 / held.get());
        }
    }
}
