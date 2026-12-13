using System;
using System.IO;
using System.Net.Sockets;

namespace Beat
{
    /// <summary>
    /// Error taxonomy, in lockstep with the C/Go/JS SDKs (docs/sdk.md).
    /// String tokens match C <c>beat_status_str</c> / Go <c>Kind.String</c>.
    /// </summary>
    public enum BeatErrorKind
    {
        Ok = 0,
        InvalidToken,
        Server,
        Io,
        Timeout,
        Closed,
        Protocol,
        PoolExhausted,
        Tls,
        Canceled,
        Unknown,
    }

    public static class BeatErrorKindExtensions
    {
        public static string ToToken(this BeatErrorKind kind)
        {
            switch (kind)
            {
                case BeatErrorKind.Ok: return "ok";
                case BeatErrorKind.InvalidToken: return "invalid_token";
                case BeatErrorKind.Server: return "server";
                case BeatErrorKind.Io: return "io";
                case BeatErrorKind.Timeout: return "timeout";
                case BeatErrorKind.Closed: return "closed";
                case BeatErrorKind.Protocol: return "protocol";
                case BeatErrorKind.PoolExhausted: return "pool_exhausted";
                case BeatErrorKind.Tls: return "tls";
                case BeatErrorKind.Canceled: return "canceled";
                default: return "unknown";
            }
        }
    }

    /// <summary>Base type for every SDK failure. <see cref="Kind"/> classifies it.</summary>
    public class BeatException : Exception
    {
        public BeatErrorKind Kind { get; }

        public BeatException(BeatErrorKind kind, string message) : base(message) => Kind = kind;

        public BeatException(BeatErrorKind kind, string message, Exception inner)
            : base(message, inner) => Kind = kind;

        internal static BeatException InvalidToken(string what) =>
            new BeatException(BeatErrorKind.InvalidToken,
                "beat: invalid token (" + what + "): printable ASCII 0x21..0x7e, no spaces");

        internal static BeatException Closed(string what) =>
            new BeatException(BeatErrorKind.Closed, "beat: " + what + " is closed");

        internal static BeatException Protocol(string what) =>
            new BeatException(BeatErrorKind.Protocol, "beat: protocol error: " + what);
    }

    /// <summary>A server <c>-ERR</c> reply; the connection stays usable.</summary>
    public sealed class BeatServerException : BeatException
    {
        /// <summary>The message after <c>-ERR </c>, preserved verbatim.</summary>
        public string ServerMessage { get; }

        public BeatServerException(string serverMessage)
            : base(BeatErrorKind.Server, "beat: server error: " + serverMessage) =>
            ServerMessage = serverMessage;
    }

    public static class BeatErrors
    {
        /// <summary>Classify any exception (null is <see cref="BeatErrorKind.Ok"/>).</summary>
        public static BeatErrorKind KindOf(Exception? ex)
        {
            switch (ex)
            {
                case null: return BeatErrorKind.Ok;
                case BeatException be: return be.Kind;
                case OperationCanceledException: return BeatErrorKind.Canceled;
                case TimeoutException: return BeatErrorKind.Timeout;
                case SocketException se:
                    return se.SocketErrorCode == SocketError.TimedOut
                        ? BeatErrorKind.Timeout
                        : BeatErrorKind.Io;
                case IOException: return BeatErrorKind.Io;
                case ObjectDisposedException: return BeatErrorKind.Closed;
                default: return BeatErrorKind.Unknown;
            }
        }

        /// <summary>
        /// True when redialing is the endorsed retry: IO/timeout on
        /// <i>connect</i>. An IO/timeout from a write operation is NOT safe
        /// to retry blindly — the write may or may not have applied.
        /// </summary>
        public static bool DialRetryable(Exception? ex)
        {
            var k = KindOf(ex);
            return k == BeatErrorKind.Io || k == BeatErrorKind.Timeout;
        }
    }
}
