package beat;

import java.util.concurrent.ThreadLocalRandom;

/**
 * Reconnect policy: bounded attempts, exponential delay with jitter.
 * Default matches Go/C/JS: 5 attempts, 100 ms doubling to a 5 s cap,
 * ±25% jitter. Only dialing is retried, never an operation.
 */
public record Backoff(int attempts, long initialDelayMs, long maxDelayMs, double jitter) {
    public Backoff {
        if (attempts < 1) throw new IllegalArgumentException("attempts >= 1");
        if (initialDelayMs < 0 || maxDelayMs < initialDelayMs)
            throw new IllegalArgumentException("bad delays");
        if (jitter < 0 || jitter > 1) throw new IllegalArgumentException("jitter 0..1");
    }

    public static Backoff defaults() { return new Backoff(5, 100, 5_000, 0.25); }

    /** Delay before retry {@code attempt} (1-based: delay after 1st failure). */
    long delayMs(int attempt) {
        long base = Math.min(maxDelayMs, initialDelayMs << Math.min(attempt - 1, 30));
        if (jitter == 0 || base == 0) return base;
        double f = 1.0 + (ThreadLocalRandom.current().nextDouble() * 2 - 1) * jitter;
        return Math.max(0, (long) (base * f));
    }
}
