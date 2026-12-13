package beat;

import java.io.IOException;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/**
 * Pub/sub on a dedicated connection (pushes would desync a
 * request/response client). Deliveries arrive on a virtual reader
 * thread into a queue; consume with {@link #next(long)} or a
 * listener (invoked on the reader thread — keep it fast, or hand
 * off). Subscriptions last until close; there is no unsubscribe in
 * the protocol, and channels are fixed at subscribe time (open
 * another Subscription for more). Publish from any normal {@link Client}; a subscribed
 * publisher receives its own message.
 */
public final class Subscription implements AutoCloseable {
    private final Client client;
    private final BlockingQueue<Client.Delivery> queue = new LinkedBlockingQueue<>();
    private volatile Consumer<Client.Delivery> listener;
    private volatile IOException failure;
    private final Thread reader;

    private Subscription(Client client) {
        this.client = client;
        this.reader = Thread.ofVirtual().name("beat-subscription").start(() -> {
            try {
                for (;;) {
                    Client.Delivery d = client.readDelivery();
                    Consumer<Client.Delivery> l = listener;
                    if (l != null) l.accept(d); else queue.offer(d);
                }
            } catch (IOException e) {
                if (!client.isClosed()) failure = e;
            }
        });
    }

    /** Connect, subscribe to each channel, start delivering. */
    public static Subscription subscribe(Options opts, String... channels) throws IOException {
        Client c = Client.connect(opts);
        try {
            for (String ch : channels) c.subscribeRaw(ch);
        } catch (IOException e) {
            c.close();
            throw e;
        }
        return new Subscription(c);
    }

    public void onMessage(Consumer<Client.Delivery> listener) { this.listener = listener; }

    /** Next delivery, waiting up to {@code timeoutMs}; null on timeout. */
    public Client.Delivery next(long timeoutMs) throws IOException {
        try {
            Client.Delivery d = queue.poll(timeoutMs, TimeUnit.MILLISECONDS);
            if (d == null && failure != null) throw failure;
            return d;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new BeatException(BeatException.Kind.CANCELED, "interrupted", e);
        }
    }

    /** Reader failure, if the connection died unexpectedly. */
    public IOException failure() { return failure; }

    @Override public void close() {
        client.close();
        reader.interrupt();
    }
}
