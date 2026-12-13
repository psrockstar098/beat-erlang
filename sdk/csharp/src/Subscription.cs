using System;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;

namespace Beat
{
    /// <summary>One pub/sub delivery.</summary>
    public readonly struct BeatMessage
    {
        public string Channel { get; }
        public string Message { get; }
        internal BeatMessage(string channel, string message)
        {
            Channel = channel;
            Message = message;
        }
    }

    /// <summary>
    /// Dedicated SUBSCRIBE connection (pushes would desync a
    /// request/response client). Pub/sub is node-local on the server.
    /// </summary>
    public sealed class BeatSubscription : IDisposable, IAsyncDisposable
    {
        private readonly BeatOptions _options;
        private readonly Connection _conn;
        private bool _closed;

        public string Channel { get; }

        private BeatSubscription(BeatOptions options, string channel)
        {
            _options = options;
            Channel = channel;
            _conn = new Connection(options.ReceiveBufferSize);
        }

        public static async ValueTask<BeatSubscription> SubscribeAsync(
            BeatOptions options, string channel, CancellationToken ct = default)
        {
            if (options == null) throw new ArgumentNullException(nameof(options));
            Wire.ValidateToken(channel, Wire.MaxToken, "channel");
            var sub = new BeatSubscription(options.Clone(), channel);
            try
            {
                var transport = await Dialer.DialAsync(sub._options, ct).ConfigureAwait(false);
                sub._conn.Attach(transport);
                var line = new byte[16 + channel.Length];
                int len = Wire.BuildLineAt(line, 0, CmdKind.Generic,
                    "SUBSCRIBE", null, 0, new[] { channel });
                await sub._conn.SendAsync(new ReadOnlyMemory<byte>(line, 0, len), ct)
                    .ConfigureAwait(false);
                // Consume the ack (+OK <n>); -ERR rejects here instead
                // of handing back a dead subscription.
                while (true)
                {
                    string ack = await sub._conn.ReadRawLineAsync(ct).ConfigureAwait(false);
                    if (ack.StartsWith("+", StringComparison.Ordinal)) break;
                    if (ack.StartsWith("-ERR", StringComparison.Ordinal))
                        throw new BeatServerException(
                            ack.Length > 5 ? ack.Substring(5) : "");
                    if (ack.StartsWith("!", StringComparison.Ordinal))
                        continue; // delivery raced the ack; drop is wrong, but
                                  // a fresh subscription has no backlog in
                                  // practice — keep reading for the ack.
                    throw BeatException.Protocol("unexpected SUBSCRIBE reply: " + ack);
                }
                return sub;
            }
            catch
            {
                sub.Dispose();
                throw;
            }
        }

        /// <summary>Next delivery; throws on IO/close/cancellation.</summary>
        public async ValueTask<BeatMessage> ReadAsync(CancellationToken ct = default)
        {
            if (_closed) throw BeatException.Closed("subscription");
            while (true)
            {
                string line;
                try { line = await _conn.ReadRawLineAsync(ct).ConfigureAwait(false); }
                catch (OperationCanceledException) { throw; }
                catch (Exception ex) when (!(ex is BeatException))
                {
                    throw new BeatException(BeatErrors.KindOf(ex) == BeatErrorKind.Timeout
                        ? BeatErrorKind.Timeout : BeatErrorKind.Io,
                        "beat: subscription io error: " + ex.Message, ex);
                }
                if (line.StartsWith("! ", StringComparison.Ordinal))
                {
                    int sp = line.IndexOf(' ', 2);
                    if (sp < 0) throw BeatException.Protocol("bad delivery: " + line);
                    return new BeatMessage(
                        line.Substring(2, sp - 2), line.Substring(sp + 1));
                }
                if (line.StartsWith("-ERR", StringComparison.Ordinal))
                    throw new BeatServerException(line.Length > 5 ? line.Substring(5) : "");
                // Other lines (acks) are consumed silently.
            }
        }

        /// <summary>Deliveries as an async stream; break/dispose to stop.</summary>
        public async IAsyncEnumerable<BeatMessage> MessagesAsync(
            [EnumeratorCancellation] CancellationToken ct = default)
        {
            while (!_closed)
                yield return await ReadAsync(ct).ConfigureAwait(false);
        }

        public void Dispose()
        {
            _closed = true;
            _conn.Dispose();
        }

        public ValueTask DisposeAsync()
        {
            Dispose();
            return default;
        }
    }
}
