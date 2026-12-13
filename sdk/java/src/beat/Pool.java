package beat;

import java.io.IOException;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Bounded connection pool, exclusive checkout, lazy dial,
 * broken-client discard — same semantics as Go/JS. The pool never
 * retries an operation; a broken client is discarded on release and
 * replaced lazily on a later acquire. Size the pool to the
 * concurrency you want against the server; each in-flight operation
 * holds one connection. With Java 21 virtual threads, thousands of
 * callers can block on acquire cheaply — the pool size, not the
 * thread count, bounds connections.
 */
public final class Pool implements AutoCloseable {
    @FunctionalInterface
    public interface Task<T> { T run(Client client) throws IOException; }

    private final Options opts;
    private final int size;
    private final boolean pingOnAcquire;
    private final ArrayBlockingQueue<Client> idle;
    private final AtomicInteger created = new AtomicInteger();
    private final AtomicBoolean closed = new AtomicBoolean();

    public Pool(Options opts, int size) throws IOException {
        this(opts, size, false, false);
    }

    public Pool(Options opts, int size, boolean prewarm, boolean pingOnAcquire)
            throws IOException {
        if (size < 1) throw new IllegalArgumentException("size >= 1");
        this.opts = opts; this.size = size; this.pingOnAcquire = pingOnAcquire;
        this.idle = new ArrayBlockingQueue<>(size);
        if (prewarm) {
            try {
                for (int i = 0; i < size; i++) {
                    idle.add(Client.connect(opts));
                    created.incrementAndGet();
                }
            } catch (IOException e) {
                close();
                throw e;
            }
        }
    }

    /** Blocking acquire (waits indefinitely for a free connection). */
    public Client acquire() throws IOException { return acquire(-1); }

    /**
     * Acquire waiting at most {@code waitMs} (-1 = forever, 0 = no
     * wait). Expiry throws {@code pool_exhausted} (0) or
     * {@code timeout} (&gt;0), matching the shared pool contract.
     */
    public Client acquire(long waitMs) throws IOException {
        long deadline = waitMs > 0 ? System.nanoTime() + waitMs * 1_000_000L : 0;
        for (;;) {
            if (closed.get()) throw BeatException.closed("pool is closed");
            Client c = idle.poll();
            if (c != null) {
                if (c.isBroken()) { created.decrementAndGet(); continue; }
                if (pingOnAcquire) {
                    try { c.ping(); }
                    catch (IOException e) {
                        c.close(); created.decrementAndGet(); continue;
                    }
                }
                return c;
            }
            int cur = created.get();
            if (cur < size && created.compareAndSet(cur, cur + 1)) {
                try {
                    return Client.connect(opts);
                } catch (IOException e) {
                    created.decrementAndGet();
                    throw e;
                }
            }
            // Full: wait for a release.
            try {
                if (waitMs == 0)
                    throw new BeatException(BeatException.Kind.POOL_EXHAUSTED,
                        "pool exhausted (size " + size + ")");
                long remainMs = waitMs < 0 ? 100
                    : Math.max(1, (deadline - System.nanoTime()) / 1_000_000L);
                c = idle.poll(Math.min(remainMs, 100), TimeUnit.MILLISECONDS);
                if (c == null && waitMs > 0 && System.nanoTime() >= deadline)
                    throw BeatException.timeout("pool acquire timed out", null);
                if (c != null) idle.offer(c); // loop re-validates it
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new BeatException(BeatException.Kind.CANCELED,
                    "interrupted waiting for pool", e);
            }
        }
    }

    /** Non-blocking acquire; {@code pool_exhausted} when full. */
    public Client tryAcquire() throws IOException { return acquire(0); }

    /** Return a client; broken clients and post-close releases are closed. */
    public void release(Client c) {
        if (c == null) return;
        if (closed.get() || c.isBroken() || !idle.offer(c)) {
            c.close();
            created.decrementAndGet();
        }
    }

    /** Acquire, run, release (broken discard automatic). */
    public <T> T doWith(Task<T> task) throws IOException {
        Client c = acquire();
        try {
            return task.run(c);
        } finally {
            release(c);
        }
    }

    public int size() { return size; }
    /** Connections currently created (idle + checked out). */
    public int createdCount() { return created.get(); }

    /** Idle clients close now; checked-out clients close on release. */
    @Override public void close() {
        if (!closed.compareAndSet(false, true)) return;
        Client c;
        while ((c = idle.poll()) != null) {
            c.close();
            created.decrementAndGet();
        }
    }
}
