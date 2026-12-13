package beat.v2;

import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.util.function.Consumer;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;

/**
 * Connection options for the BEAT v2 client. TLS/mTLS via
 * {@link SSLContext} (see {@link Builder#mtls}); AUTH tokens are
 * refused on plaintext unless {@code allowInsecureAuth} (spec 23);
 * v1 fallback only when {@code fallbackV1} (spec 6, never silent,
 * never with an auth token).
 */
public final class Options {
    final String host;
    final int port;
    final int timeoutMs;
    final int helloTimeoutMs;
    final SSLContext tlsContext;
    final String serverName;
    final boolean fallbackV1;
    final String authToken;
    final boolean allowInsecureAuth;
    final byte[] clientId;
    final String clientName;
    final int featuresRequired;
    final Consumer<Codec.Push> onPush;

    private Options(Builder b) {
        this.host = b.host; this.port = b.port;
        this.timeoutMs = b.timeoutMs;
        this.helloTimeoutMs = b.helloTimeoutMs > 0 ? b.helloTimeoutMs : b.timeoutMs;
        this.tlsContext = b.tlsContext; this.serverName = b.serverName;
        this.fallbackV1 = b.fallbackV1; this.authToken = b.authToken;
        this.allowInsecureAuth = b.allowInsecureAuth;
        this.clientId = b.clientId; this.clientName = b.clientName;
        this.featuresRequired = b.featuresRequired; this.onPush = b.onPush;
    }

    public static Options of(String host, int port) {
        return builder(host, port).build();
    }

    public static Options addr(String addr) {
        int i = addr.lastIndexOf(':');
        if (i <= 0 || i == addr.length() - 1)
            throw new IllegalArgumentException("addr must be host:port, got: " + addr);
        String host = addr.substring(0, i);
        if (host.startsWith("[") && host.endsWith("]"))
            host = host.substring(1, host.length() - 1);
        return of(host, Integer.parseInt(addr.substring(i + 1)));
    }

    public static Builder builder(String host, int port) {
        return new Builder(host, port);
    }

    public static Builder builderAddr(String addr) {
        Options o = addr(addr);
        return new Builder(o.host, o.port);
    }

    public static final class Builder {
        private final String host;
        private final int port;
        private int timeoutMs = 5_000;
        private int helloTimeoutMs = 0;
        private SSLContext tlsContext;
        private String serverName;
        private boolean fallbackV1;
        private String authToken;
        private boolean allowInsecureAuth;
        private byte[] clientId;
        private String clientName;
        private int featuresRequired;
        private Consumer<Codec.Push> onPush;

        private Builder(String host, int port) { this.host = host; this.port = port; }

        public Builder timeoutMs(int v) { timeoutMs = v; return this; }
        public Builder helloTimeoutMs(int v) { helloTimeoutMs = v; return this; }
        public Builder tls(SSLContext ctx) { tlsContext = ctx; return this; }
        public Builder serverName(String v) { serverName = v; return this; }
        public Builder fallbackV1(boolean v) { fallbackV1 = v; return this; }
        public Builder authToken(String v) { authToken = v; return this; }
        public Builder allowInsecureAuth(boolean v) { allowInsecureAuth = v; return this; }
        public Builder clientId(byte[] v) { clientId = v; return this; }
        public Builder clientName(String v) { clientName = v; return this; }
        public Builder featuresRequired(int v) { featuresRequired = v; return this; }
        public Builder onPush(Consumer<Codec.Push> v) { onPush = v; return this; }

        /** mTLS from PKCS12/JKS trust + key stores (parity with v1). */
        public Builder mtls(Path trustStore, char[] trustPassword,
                            Path keyStore, char[] keyPassword) {
            try {
                KeyStore ts = loadStore(trustStore, trustPassword);
                TrustManagerFactory tmf =
                    TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
                tmf.init(ts);
                KeyManagerFactory kmf = null;
                if (keyStore != null) {
                    KeyStore ks = loadStore(keyStore, keyPassword);
                    kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
                    kmf.init(ks, keyPassword);
                }
                SSLContext ctx = SSLContext.getInstance("TLSv1.3");
                ctx.init(kmf == null ? null : kmf.getKeyManagers(),
                         tmf.getTrustManagers(), null);
                this.tlsContext = ctx;
                return this;
            } catch (GeneralSecurityException | IOException e) {
                throw new BeatException.Invalid("mTLS setup: " + e.getMessage());
            }
        }

        private static KeyStore loadStore(Path path, char[] password)
                throws GeneralSecurityException, IOException {
            String name = path.getFileName().toString().toLowerCase();
            String type = name.endsWith(".jks") ? "JKS" : "PKCS12";
            KeyStore ks = KeyStore.getInstance(type);
            try (InputStream in = Files.newInputStream(path)) {
                ks.load(in, password);
            }
            return ks;
        }

        public Options build() { return new Options(this); }
    }
}
