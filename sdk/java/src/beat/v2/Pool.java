package beat.v2;

import java.util.ArrayDeque;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Function;

/**
 * Bounded connection pool, exclusive checkout. The pool never
 * retries an operation; broken clients are discarded on checkin.
 */
public final class Pool implements AutoCloseable {
    private final Options opts;
    private final int size;
    private final long acquireTimeoutMs;
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition available = lock.newCondition();
    private final ArrayDeque<Client> idle = new ArrayDeque<>();
    private int created = 0;
    private boolean closed = false;

    public Pool(Options opts, int size) {
        this(opts, size, 5_000);
    }

    public Pool(Options opts, int size, long acquireTimeoutMs) {
        this.opts = opts;
        this.size = size;
        this.acquireTimeoutMs = acquireTimeoutMs;
    }

    public Client checkout() {
        long deadline = System.nanoTime() + acquireTimeoutMs * 1_000_000L;
        lock.lock();
        try {
            while (true) {
                if (closed) throw new BeatException.Closed("pool closed");
                Client c = idle.poll();
                if (c != null) return c;
                if (created < size) {
                    created++;
                    break;
                }
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0)
                    throw new BeatException.Timeout("pool acquire timeout",
                        BeatException.ExecutionState.NOT_EXECUTED);
                try {
                    available.awaitNanos(remaining);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new BeatException.Io("pool acquire interrupted",
                        BeatException.ExecutionState.NOT_EXECUTED);
                }
            }
        } finally { lock.unlock(); }
        try {
            return Client.connect(opts);
        } catch (RuntimeException e) {
            lock.lock();
            try { created--; available.signal(); } finally { lock.unlock(); }
            throw e;
        }
    }

    public void checkin(Client c) {
        lock.lock();
        try {
            if (closed || c.isClosed()) {
                created--;
                c.close();
            } else {
                idle.add(c);
            }
            available.signal();
        } finally { lock.unlock(); }
    }

    public <T> T withClient(Function<Client, T> fn) {
        Client c = checkout();
        try {
            return fn.apply(c);
        } finally {
            checkin(c);
        }
    }

    @Override public void close() {
        lock.lock();
        try {
            closed = true;
            available.signalAll();
            Client c;
            while ((c = idle.poll()) != null) {
                created--;
                c.close();
            }
        } finally { lock.unlock(); }
    }
}
