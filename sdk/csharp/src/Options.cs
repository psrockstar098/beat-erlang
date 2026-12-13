using System;
using System.Net.Security;
using System.Security.Cryptography.X509Certificates;

namespace Beat
{
    /// <summary>mTLS client options (server: --tls-cert/--tls-key/--tls-ca).</summary>
    public sealed class BeatTlsOptions
    {
        /// <summary>CA certificate that must sign the server cert. Null = system roots.</summary>
        public X509Certificate2? CaCertificate { get; set; }
        /// <summary>PEM/DER file for <see cref="CaCertificate"/> (loaded at dial time).</summary>
        public string? CaFile { get; set; }
        /// <summary>Client certificate (with private key) for mTLS.</summary>
        public X509Certificate2? ClientCertificate { get; set; }
        /// <summary>PEM cert file for the client certificate (.NET 5+).</summary>
        public string? CertFile { get; set; }
        /// <summary>PEM key file paired with <see cref="CertFile"/> (.NET 5+).</summary>
        public string? KeyFile { get; set; }
        /// <summary>SNI / hostname to verify. Defaults to the dial host.</summary>
        public string? ServerName { get; set; }
        /// <summary>Skip server verification. Testing only — never in production.</summary>
        public bool InsecureSkipVerify { get; set; }
        /// <summary>Full override of server-certificate validation.</summary>
        public RemoteCertificateValidationCallback? ValidationCallback { get; set; }

        internal X509CertificateCollection? BuildClientCertificates()
        {
            var cert = ClientCertificate;
            if (cert == null && CertFile != null)
            {
#if NET5_0_OR_GREATER
                cert = KeyFile != null
                    ? X509Certificate2.CreateFromPemFile(CertFile, KeyFile)
                    : X509Certificate2.CreateFromPemFile(CertFile);
#else
                throw new PlatformNotSupportedException(
                    "beat: CertFile/KeyFile need .NET 5+; pass ClientCertificate on netstandard2.1");
#endif
            }
            if (cert == null) return null;
            return new X509CertificateCollection { cert };
        }

        internal RemoteCertificateValidationCallback? BuildValidationCallback()
        {
            if (ValidationCallback != null) return ValidationCallback;
            if (InsecureSkipVerify) return (_, _, _, _) => true;
            var ca = CaCertificate;
            if (ca == null && CaFile != null)
                ca = new X509Certificate2(CaFile);
            if (ca == null) return null; // system roots + hostname, SslStream default
            var caCert = ca;
            return (_, cert, _, errors) =>
            {
                if (cert == null) return false;
                if ((errors & SslPolicyErrors.RemoteCertificateNameMismatch) != 0)
                    return false;
                if (errors == SslPolicyErrors.None) return true;
                // Chain errors only: accept iff the chain builds to our CA.
                using (var chain = new X509Chain())
                {
#if NET5_0_OR_GREATER
                    chain.ChainPolicy.TrustMode = X509ChainTrustMode.CustomRootTrust;
                    chain.ChainPolicy.CustomTrustStore.Add(caCert);
#else
                    chain.ChainPolicy.ExtraStore.Add(caCert);
#endif
                    chain.ChainPolicy.RevocationMode = X509RevocationMode.NoCheck;
                    bool ok = chain.Build(new X509Certificate2(cert));
#if NET5_0_OR_GREATER
                    return ok;
#else
                    if (!ok)
                    {
                        // netstandard: an untrusted-root-only failure whose
                        // root is exactly our CA is still a match.
                        foreach (var status in chain.ChainStatus)
                            if (status.Status != X509ChainStatusFlags.UntrustedRoot &&
                                status.Status != X509ChainStatusFlags.PartialChain)
                                return false;
                    }
                    var root = chain.ChainElements[chain.ChainElements.Count - 1].Certificate;
                    return string.Equals(root.Thumbprint, caCert.Thumbprint,
                        StringComparison.OrdinalIgnoreCase);
#endif
                }
            };
        }
    }

    /// <summary>Client connection options.</summary>
    public sealed class BeatOptions
    {
        public string Host { get; set; } = "127.0.0.1";
        public int Port { get; set; } = 5555;

        /// <summary>Convenience "host:port" (sets <see cref="Host"/>/<see cref="Port"/>).</summary>
        public string Addr
        {
            get => Host + ":" + Port;
            set
            {
                if (string.IsNullOrEmpty(value))
                    throw new ArgumentException("beat: Addr must be host:port", nameof(value));
                int i = value.LastIndexOf(':');
                if (i <= 0 || !int.TryParse(value.Substring(i + 1), out int port))
                    throw new ArgumentException("beat: Addr must be host:port", nameof(value));
                Host = value.Substring(0, i).Trim('[', ']');
                Port = port;
            }
        }

        /// <summary>
        /// Bounds connect and each operation (deadline, not per-byte).
        /// Zero (default, like Go) = no timeout. A timeout kills the
        /// connection: the reply stream can no longer be trusted in sync.
        /// </summary>
        public TimeSpan Timeout { get; set; } = TimeSpan.Zero;

        /// <summary>mTLS options; null = plaintext.</summary>
        public BeatTlsOptions? Tls { get; set; }

        /// <summary>
        /// True async IO instead of the default blocking fast path.
        /// Use for thousands of mostly-idle clients (the Go SDK's
        /// NoFastPath twin); bound concurrency with the pool otherwise.
        /// </summary>
        public bool AsyncIo { get; set; }

        /// <summary>Socket + read-buffer size. Default 4096.</summary>
        public int ReceiveBufferSize { get; set; } = 4096;

        internal BeatOptions Clone() => new BeatOptions
        {
            Host = Host,
            Port = Port,
            Timeout = Timeout,
            Tls = Tls,
            AsyncIo = AsyncIo,
            ReceiveBufferSize = ReceiveBufferSize,
        };
    }

    /// <summary>
    /// Reconnect policy: dial-only retries with bounded backoff.
    /// Default matches Go/JS: 5 attempts, 100 ms doubling to a 5 s cap,
    /// ±25% jitter. The failed operation is never replayed.
    /// </summary>
    public sealed class BeatBackoff
    {
        public int Attempts { get; set; } = 5;
        public TimeSpan Initial { get; set; } = TimeSpan.FromMilliseconds(100);
        public TimeSpan Max { get; set; } = TimeSpan.FromSeconds(5);
        public double Multiplier { get; set; } = 2.0;
        public double Jitter { get; set; } = 0.25;

        public static BeatBackoff Default => new BeatBackoff();

        private static readonly Random Rng = new Random();
        private static readonly object RngLock = new object();

        internal TimeSpan DelayFor(int attempt)
        {
            double ms = Initial.TotalMilliseconds * Math.Pow(Multiplier, attempt);
            ms = Math.Min(ms, Max.TotalMilliseconds);
            if (Jitter > 0)
            {
                double r;
                lock (RngLock) r = Rng.NextDouble();
                ms *= 1.0 + (r * 2.0 - 1.0) * Jitter;
            }
            return TimeSpan.FromMilliseconds(Math.Max(0, ms));
        }
    }
}
