package beat;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;

/**
 * Connection options. {@code timeoutMs} bounds connect and each
 * operation (0 = no timeout). TLS is opt-in: supply an
 * {@link SSLContext} (full control) or use {@link Builder#mtls}
 * with PKCS12/JKS stores for the server's
 * {@code --tls-cert/--tls-key/--tls-ca} mode. Server verification
 * (CA + hostname/SNI) is on whenever TLS is on; there is no
 * skip-verify switch — pass a custom context if you truly need one.
 */
public final class Options {
    final String host;
    final int port;
    final int timeoutMs;
    final SSLContext tlsContext;   // null = plain TCP
    final String serverName;       // SNI + hostname verify; null = host

    private Options(Builder b) {
        this.host = b.host; this.port = b.port; this.timeoutMs = b.timeoutMs;
        this.tlsContext = b.tlsContext; this.serverName = b.serverName;
    }

    public static Options of(String host, int port) {
        return builder(host, port).build();
    }

    /** Parse {@code host:port} (last colon wins, so IPv6 literals work bracketed or not). */
    public static Options addr(String addr) {
        int i = addr.lastIndexOf(':');
        if (i <= 0 || i == addr.length() - 1)
            throw new IllegalArgumentException("addr must be host:port, got: " + addr);
        String host = addr.substring(0, i);
        if (host.startsWith("[") && host.endsWith("]"))
            host = host.substring(1, host.length() - 1);
        return of(host, Integer.parseInt(addr.substring(i + 1)));
    }

    public static Builder builder(String host, int port) { return new Builder(host, port); }

    public String host() { return host; }
    public int port() { return port; }
    public int timeoutMs() { return timeoutMs; }
    public boolean tls() { return tlsContext != null; }

    public static final class Builder {
        private final String host;
        private final int port;
        private int timeoutMs = 5_000;
        private SSLContext tlsContext;
        private String serverName;

        private Builder(String host, int port) {
            if (host == null || host.isEmpty()) throw new IllegalArgumentException("host");
            if (port < 1 || port > 65535) throw new IllegalArgumentException("port");
            this.host = host; this.port = port;
        }

        /** Connect + per-operation timeout; 0 disables. Default 5000. */
        public Builder timeoutMs(int ms) {
            if (ms < 0) throw new IllegalArgumentException("timeoutMs >= 0");
            this.timeoutMs = ms; return this;
        }

        /** TLS with a caller-built context (mTLS identity included there). */
        public Builder tls(SSLContext ctx) { this.tlsContext = ctx; return this; }

        /** SNI / hostname to verify; defaults to the connect host. */
        public Builder serverName(String name) { this.serverName = name; return this; }

        /**
         * mTLS from key stores: {@code trustStore} holds the CA that
         * signs the server cert, {@code keyStore} holds this client's
         * cert+key. Either may be null (trust: JVM defaults; key: no
         * client certificate — a server requiring one will refuse).
         * Store type is taken from the file extension (.p12/.pfx =
         * PKCS12, else JKS). Passwords are used once, not retained.
         */
        public Builder mtls(Path trustStore, char[] trustPassword,
                            Path keyStore, char[] keyPassword) throws IOException {
            try {
                TrustManagerFactory tmf = null;
                if (trustStore != null) {
                    tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
                    tmf.init(load(trustStore, trustPassword));
                }
                KeyManagerFactory kmf = null;
                if (keyStore != null) {
                    kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
                    kmf.init(load(keyStore, keyPassword), keyPassword);
                }
                SSLContext ctx = SSLContext.getInstance("TLS");
                ctx.init(kmf == null ? null : kmf.getKeyManagers(),
                         tmf == null ? null : tmf.getTrustManagers(), null);
                this.tlsContext = ctx;
                return this;
            } catch (GeneralSecurityException e) {
                throw new BeatException(BeatException.Kind.TLS,
                    "building TLS context: " + e.getMessage(), e);
            }
        }

        private static KeyStore load(Path p, char[] pw)
                throws IOException, GeneralSecurityException {
            String n = p.getFileName().toString().toLowerCase();
            String type = (n.endsWith(".p12") || n.endsWith(".pfx")) ? "PKCS12" : "JKS";
            KeyStore ks = KeyStore.getInstance(type);
            try (InputStream in = Files.newInputStream(p)) { ks.load(in, pw); }
            return ks;
        }

        public Options build() { return new Options(this); }
    }
}
