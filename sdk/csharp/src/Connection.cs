using System;
using System.IO;
using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Runtime.InteropServices;
using System.Security.Authentication;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

namespace Beat
{
    internal abstract class Transport : IDisposable
    {
        public abstract ValueTask SendAllAsync(ReadOnlyMemory<byte> data, CancellationToken ct);
        public abstract ValueTask<int> ReceiveAsync(Memory<byte> buffer, CancellationToken ct);
        // Blocking fast path: the whole operation runs inline with no
        // async state machines (nested async ValueTask layers box a
        // state machine each on this runtime — measured ~150 B/op).
        public virtual bool SupportsSync => false;
        public virtual void SendSync(ReadOnlyMemory<byte> data) =>
            throw new NotSupportedException();
        public virtual int ReceiveSync(Memory<byte> buffer) =>
            throw new NotSupportedException();
        public abstract void Close();
        public void Dispose() => Close();
    }

    /// <summary>
    /// Plain TCP. Fast path (default) does blocking Socket.Send/Receive
    /// inline — the C# twin of the Go SDK's blocking-fd transport: no
    /// async state machine, no thread-pool hop per operation, the
    /// ValueTask completes synchronously. Trade-off: the calling thread
    /// blocks on the reply, so bound concurrency with the pool.
    /// <see cref="BeatOptions.AsyncIo"/> switches to true async IO
    /// (Socket.SendAsync/ReceiveAsync) for thousands of idle clients.
    /// </summary>
    internal sealed class SocketTransport : Transport
    {
        private readonly Socket _socket;
        private readonly bool _asyncIo;
        private int _closed;

        public SocketTransport(Socket socket, bool asyncIo)
        {
            _socket = socket;
            _asyncIo = asyncIo;
        }

        public override ValueTask SendAllAsync(ReadOnlyMemory<byte> data, CancellationToken ct)
        {
            if (_asyncIo) return SendAllAsyncIo(data, ct);
            try
            {
                var span = data.Span;
                while (span.Length > 0)
                {
                    int n = _socket.Send(span, SocketFlags.None);
                    if (n <= 0) throw new IOException("beat: socket send returned 0");
                    span = span.Slice(n);
                }
                return default;
            }
            catch (Exception ex) { return new ValueTask(Task.FromException(ex)); }
        }

        private async ValueTask SendAllAsyncIo(ReadOnlyMemory<byte> data, CancellationToken ct)
        {
            while (data.Length > 0)
            {
                int n = await _socket.SendAsync(data, SocketFlags.None, ct).ConfigureAwait(false);
                if (n <= 0) throw new IOException("beat: socket send returned 0");
                data = data.Slice(n);
            }
        }

        public override ValueTask<int> ReceiveAsync(Memory<byte> buffer, CancellationToken ct)
        {
            if (_asyncIo) return _socket.ReceiveAsync(buffer, SocketFlags.None, ct);
            try { return new ValueTask<int>(_socket.Receive(buffer.Span, SocketFlags.None)); }
            catch (Exception ex) { return new ValueTask<int>(Task.FromException<int>(ex)); }
        }

        public override bool SupportsSync => !_asyncIo;

        // byte[]+offset overloads, not Span: the Span socket
        // overloads allocate ~150 B/op on this runtime (measured),
        // the array overloads allocate nothing.
        public override void SendSync(ReadOnlyMemory<byte> data)
        {
            if (!MemoryMarshal.TryGetArray<byte>(data, out var seg) || seg.Array == null)
            {
                var span = data.Span;
                while (span.Length > 0)
                {
                    int n = _socket.Send(span, SocketFlags.None);
                    if (n <= 0) throw new IOException("beat: socket send returned 0");
                    span = span.Slice(n);
                }
                return;
            }
            int sent = 0;
            while (sent < seg.Count)
            {
                int n = _socket.Send(seg.Array, seg.Offset + sent,
                    seg.Count - sent, SocketFlags.None);
                if (n <= 0) throw new IOException("beat: socket send returned 0");
                sent += n;
            }
        }

        public override int ReceiveSync(Memory<byte> buffer)
        {
            if (MemoryMarshal.TryGetArray<byte>((ReadOnlyMemory<byte>)buffer, out var seg) && seg.Array != null)
                return _socket.Receive(seg.Array, seg.Offset, seg.Count,
                    SocketFlags.None);
            return _socket.Receive(buffer.Span, SocketFlags.None);
        }

        public override void Close()
        {
            if (Interlocked.Exchange(ref _closed, 1) != 0) return;
            try { _socket.Shutdown(SocketShutdown.Both); } catch { /* already dead */ }
            try { _socket.Dispose(); } catch { /* already dead */ }
        }
    }

    /// <summary>mTLS transport over SslStream.</summary>
    internal sealed class TlsTransport : Transport
    {
        private readonly SslStream _ssl;
        private readonly TcpClient _tcp;
        private readonly bool _asyncIo;
        private int _closed;

        public TlsTransport(SslStream ssl, TcpClient tcp, bool asyncIo)
        {
            _ssl = ssl;
            _tcp = tcp;
            _asyncIo = asyncIo;
        }

        public override bool SupportsSync => !_asyncIo;
        public override void SendSync(ReadOnlyMemory<byte> data)
        {
            if (MemoryMarshal.TryGetArray<byte>(data, out var seg) && seg.Array != null)
                _ssl.Write(seg.Array, seg.Offset, seg.Count);
            else
                _ssl.Write(data.Span);
        }

        public override int ReceiveSync(Memory<byte> buffer)
        {
            if (MemoryMarshal.TryGetArray<byte>((ReadOnlyMemory<byte>)buffer, out var seg) && seg.Array != null)
                return _ssl.Read(seg.Array, seg.Offset, seg.Count);
            return _ssl.Read(buffer.Span);
        }

        public override ValueTask SendAllAsync(ReadOnlyMemory<byte> data, CancellationToken ct) =>
            _ssl.WriteAsync(data, ct);

        public override ValueTask<int> ReceiveAsync(Memory<byte> buffer, CancellationToken ct) =>
            _ssl.ReadAsync(buffer, ct);

        public override void Close()
        {
            if (Interlocked.Exchange(ref _closed, 1) != 0) return;
            try { _ssl.Dispose(); } catch { /* already dead */ }
            try { _tcp.Dispose(); } catch { /* already dead */ }
        }
    }

    internal struct Reply
    {
        public char Prefix;          // '+', '$', ':', '*'
        public long Int;             // ':' value, '*' count
        public string? Str;          // '$' value / '+' status when requested
        public bool IsNull;          // '$-1'
        public string[]? Members;    // '*' items
    }

    /// <summary>
    /// One connection: transport + reused read buffer with in-place
    /// reply parsing (no allocation except returned strings/members).
    /// Not thread-safe; concurrency goes through the pool.
    /// </summary>
    internal sealed class Connection : IDisposable
    {
        private const int MaxLine = 1 << 20;

        private Transport? _transport;
        private byte[] _rbuf;
        private int _rpos;
        private int _rlen;

        public bool Broken { get; private set; }
        public bool IsOpen => _transport != null && !Broken;

        public Connection(int receiveBufferSize)
        {
            _rbuf = new byte[Math.Max(1024, receiveBufferSize)];
        }

        public void Attach(Transport transport)
        {
            _transport = transport;
            _rpos = 0;
            _rlen = 0;
            Broken = false;
        }

        public void MarkBroken()
        {
            Broken = true;
            CloseTransport();
        }

        public void CloseTransport()
        {
            var t = _transport;
            _transport = null;
            t?.Close();
        }

        public void Dispose() => CloseTransport();

        public async ValueTask SendAsync(ReadOnlyMemory<byte> data, CancellationToken ct)
        {
            var t = _transport ?? throw BeatException.Closed("client");
            await t.SendAllAsync(data, ct).ConfigureAwait(false);
        }

        public bool SupportsSync => _transport?.SupportsSync == true;

        public void SendSync(ReadOnlyMemory<byte> data)
        {
            var t = _transport ?? throw BeatException.Closed("client");
            t.SendSync(data);
        }

        // Blocking twin of ReadLineAsync (fast path, no state machine).
        private (byte[] Buf, int Off, int Len) ReadLineSync()
        {
            var t = _transport ?? throw BeatException.Closed("client");
            while (true)
            {
                int avail = _rlen - _rpos;
                if (avail > 0)
                {
                    int nl = Array.IndexOf(_rbuf, (byte)'\n', _rpos, avail);
                    if (nl >= 0)
                    {
                        int len = nl - _rpos;
                        if (len > 0 && _rbuf[nl - 1] == (byte)'\r') len--;
                        int off = _rpos;
                        _rpos = nl + 1;
                        if (_rpos == _rlen) { _rpos = 0; _rlen = 0; }
                        return (_rbuf, off, len);
                    }
                }
                if (_rpos > 0)
                {
                    Buffer.BlockCopy(_rbuf, _rpos, _rbuf, 0, avail);
                    _rpos = 0;
                    _rlen = avail;
                }
                if (_rlen == _rbuf.Length)
                {
                    if (_rbuf.Length >= MaxLine)
                        throw BeatException.Protocol("reply line too long");
                    var bigger = new byte[Math.Min(_rbuf.Length * 2, MaxLine)];
                    Buffer.BlockCopy(_rbuf, 0, bigger, 0, _rlen);
                    _rbuf = bigger;
                }
                int n = t.ReceiveSync(
                    new Memory<byte>(_rbuf, _rlen, _rbuf.Length - _rlen));
                if (n <= 0)
                    throw new IOException("beat: connection closed by server");
                _rlen += n;
            }
        }

        // Blocking twin of ReadReplyAsync.
        public Reply ReadReplySync(bool wantString)
        {
            var (buf, off, len) = ReadLineSync();
            var reply = ParseHeader(buf, off, len, wantString);
            if (reply.Prefix == '*')
            {
                var members = new string[(int)reply.Int];
                for (int i = 0; i < members.Length; i++)
                {
                    var (b2, o2, l2) = ReadLineSync();
                    if (l2 == 0 || b2[o2] != (byte)'$')
                        throw BeatException.Protocol("array item is not a bulk string");
                    members[i] = Encoding.ASCII.GetString(b2, o2 + 1, l2 - 1);
                }
                reply.Members = members;
            }
            return reply;
        }

        // Parse one reply header line. '*' returns Int=count with
        // Members unset; the caller reads that many '$' lines.
        private static Reply ParseHeader(byte[] buf, int off, int len, bool wantString)
        {
            if (len == 0) throw BeatException.Protocol("empty reply line");
            var reply = new Reply { Prefix = (char)buf[off] };
            switch (buf[off])
            {
                case (byte)'+':
                    if (wantString)
                        reply.Str = Encoding.ASCII.GetString(buf, off + 1, len - 1);
                    return reply;
                case (byte)'$':
                    if (len == 3 && buf[off + 1] == (byte)'-' && buf[off + 2] == (byte)'1')
                    {
                        reply.IsNull = true;
                        return reply;
                    }
                    if (wantString)
                        reply.Str = Encoding.ASCII.GetString(buf, off + 1, len - 1);
                    return reply;
                case (byte)':':
                    reply.Int = ParseInt64(buf, off + 1, len - 1);
                    return reply;
                case (byte)'*':
                {
                    long count = ParseInt64(buf, off + 1, len - 1);
                    if (count < 0 || count > 1_000_000)
                        throw BeatException.Protocol("bad array reply count");
                    reply.Int = count;
                    return reply;
                }
                case (byte)'-':
                {
                    string msg = Encoding.ASCII.GetString(buf, off + 1, len - 1);
                    if (msg.StartsWith("ERR ", StringComparison.Ordinal))
                        msg = msg.Substring(4);
                    else if (msg == "ERR")
                        msg = "";
                    throw new BeatServerException(msg);
                }
                default:
                    throw BeatException.Protocol(
                        "unexpected reply prefix '" + (char)buf[off] + "'");
            }
        }

        // Returns a line slice into the read buffer (valid until the
        // next read). Long lines grow the buffer.
        private async ValueTask<(byte[] Buf, int Off, int Len)> ReadLineAsync(CancellationToken ct)
        {
            var t = _transport ?? throw BeatException.Closed("client");
            while (true)
            {
                int avail = _rlen - _rpos;
                if (avail > 0)
                {
                    int nl = Array.IndexOf(_rbuf, (byte)'\n', _rpos, avail);
                    if (nl >= 0)
                    {
                        int len = nl - _rpos;
                        if (len > 0 && _rbuf[nl - 1] == (byte)'\r') len--;
                        int off = _rpos;
                        _rpos = nl + 1;
                        if (_rpos == _rlen) { _rpos = 0; _rlen = 0; }
                        return (_rbuf, off, len);
                    }
                }
                if (_rpos > 0)
                {
                    Buffer.BlockCopy(_rbuf, _rpos, _rbuf, 0, avail);
                    _rpos = 0;
                    _rlen = avail;
                }
                if (_rlen == _rbuf.Length)
                {
                    if (_rbuf.Length >= MaxLine)
                        throw BeatException.Protocol("reply line too long");
                    var bigger = new byte[Math.Min(_rbuf.Length * 2, MaxLine)];
                    Buffer.BlockCopy(_rbuf, 0, bigger, 0, _rlen);
                    _rbuf = bigger;
                }
                int n = await t.ReceiveAsync(
                    new Memory<byte>(_rbuf, _rlen, _rbuf.Length - _rlen), ct)
                    .ConfigureAwait(false);
                if (n <= 0)
                    throw new IOException("beat: connection closed by server");
                _rlen += n;
            }
        }

        internal static long ParseInt64(byte[] buf, int off, int len)
        {
            if (len == 0) throw BeatException.Protocol("empty integer reply");
            int i = off, end = off + len;
            bool neg = false;
            if (buf[i] == (byte)'-') { neg = true; i++; }
            if (i >= end) throw BeatException.Protocol("bad integer reply");
            long v = 0;
            for (; i < end; i++)
            {
                int d = buf[i] - (byte)'0';
                if ((uint)d > 9) throw BeatException.Protocol("bad integer reply");
                v = checked(v * 10 + d);
            }
            return neg ? -v : v;
        }

        /// <summary>
        /// Read one reply. Server <c>-ERR</c> throws
        /// <see cref="BeatServerException"/> (connection stays usable);
        /// anything off-spec throws protocol (caller marks broken).
        /// <paramref name="wantString"/> skips allocating the '$'/'+'
        /// string when the caller only checks the prefix.
        /// </summary>
        public async ValueTask<Reply> ReadReplyAsync(bool wantString, CancellationToken ct)
        {
            var (buf, off, len) = await ReadLineAsync(ct).ConfigureAwait(false);
            var reply = ParseHeader(buf, off, len, wantString);
            if (reply.Prefix == '*')
            {
                var members = new string[(int)reply.Int];
                for (int i = 0; i < members.Length; i++)
                {
                    var (b2, o2, l2) = await ReadLineAsync(ct).ConfigureAwait(false);
                    if (l2 == 0 || b2[o2] != (byte)'$')
                        throw BeatException.Protocol("array item is not a bulk string");
                    members[i] = Encoding.ASCII.GetString(b2, o2 + 1, l2 - 1);
                }
                reply.Members = members;
            }
            return reply;
        }

        // Fast pipeline reply fill: scan+parse inline in the read
        // buffer, no Reply struct / tuple / header call per command.
        // Server -ERR fails only that slot; IO/protocol throws.
        public int FillPipelineSync(BeatBatch batch, BeatResult[] results)
        {
            var t = _transport ?? throw BeatException.Closed("client");
            int ok = 0;
            for (int i = 0; i < batch.Count; i++)
            {
                var kind = batch.KindAt(i);
                // Ensure one full line is buffered.
                int nl;
                while (true)
                {
                    int avail = _rlen - _rpos;
                    nl = avail > 0
                        ? Array.IndexOf(_rbuf, (byte)'\n', _rpos, avail)
                        : -1;
                    if (nl >= 0) break;
                    if (_rpos > 0)
                    {
                        Buffer.BlockCopy(_rbuf, _rpos, _rbuf, 0, avail);
                        _rpos = 0;
                        _rlen = avail;
                    }
                    if (_rlen == _rbuf.Length)
                    {
                        if (_rbuf.Length >= MaxLine)
                            throw BeatException.Protocol("reply line too long");
                        var bigger = new byte[Math.Min(_rbuf.Length * 2, MaxLine)];
                        Buffer.BlockCopy(_rbuf, 0, bigger, 0, _rlen);
                        _rbuf = bigger;
                    }
                    int n = t.ReceiveSync(new Memory<byte>(
                        _rbuf, _rlen, _rbuf.Length - _rlen));
                    if (n <= 0)
                        throw new IOException("beat: connection closed by server");
                    _rlen += n;
                }
                int off = _rpos;
                int len = nl - off;
                if (len > 0 && _rbuf[nl - 1] == (byte)'\r') len--;
                _rpos = nl + 1;
                if (_rpos == _rlen) { _rpos = 0; _rlen = 0; }
                if (len == 0) throw BeatException.Protocol("empty reply line");

                char expected = Wire.ExpectedPrefix(kind);
                byte prefix = _rbuf[off];
                if (expected != '\0' && prefix != (byte)expected &&
                    prefix != (byte)'-')
                    throw BeatException.Protocol(
                        "expected '" + expected + "' reply, got '" + (char)prefix + "'");
                switch (prefix)
                {
                    case (byte)'+':
                        results[i] = new BeatResult
                        {
                            Ok = true,
                            Value = kind == CmdKind.Generic
                                ? Encoding.ASCII.GetString(_rbuf, off + 1, len - 1)
                                : kind == CmdKind.Ping ? "PONG" : "OK",
                        };
                        ok++;
                        break;
                    case (byte)'$':
                        results[i] = new BeatResult
                        {
                            Ok = true,
                            Value = len == 3 && _rbuf[off + 1] == (byte)'-' &&
                                    _rbuf[off + 2] == (byte)'1'
                                ? null
                                : Encoding.ASCII.GetString(_rbuf, off + 1, len - 1),
                        };
                        ok++;
                        break;
                    case (byte)':':
                        results[i] = new BeatResult
                        {
                            Ok = true,
                            Int = ParseInt64(_rbuf, off + 1, len - 1),
                        };
                        ok++;
                        break;
                    case (byte)'*':
                    {
                        long count = ParseInt64(_rbuf, off + 1, len - 1);
                        if (count < 0 || count > 1_000_000)
                            throw BeatException.Protocol("bad array reply count");
                        var members = new string[(int)count];
                        for (int m = 0; m < members.Length; m++)
                        {
                            var (b2, o2, l2) = ReadLineSync();
                            if (l2 == 0 || b2[o2] != (byte)'$')
                                throw BeatException.Protocol(
                                    "array item is not a bulk string");
                            members[m] = Encoding.ASCII.GetString(b2, o2 + 1, l2 - 1);
                        }
                        results[i] = new BeatResult
                            { Ok = true, Int = count, Members = members };
                        ok++;
                        break;
                    }
                    case (byte)'-':
                    {
                        string msg = Encoding.ASCII.GetString(_rbuf, off + 1, len - 1);
                        if (msg.StartsWith("ERR ", StringComparison.Ordinal))
                            msg = msg.Substring(4);
                        else if (msg == "ERR")
                            msg = "";
                        results[i] = BeatResult.Fail(new BeatServerException(msg));
                        break;
                    }
                    default:
                        throw BeatException.Protocol(
                            "unexpected reply prefix '" + (char)prefix + "'");
                }
            }
            return ok;
        }

        // Raw line for pub/sub deliveries ("! chan msg", "+OK n" ack).
        public async ValueTask<string> ReadRawLineAsync(CancellationToken ct)
        {
            var (buf, off, len) = await ReadLineAsync(ct).ConfigureAwait(false);
            return Encoding.ASCII.GetString(buf, off, len);
        }
    }

    internal static class Dialer
    {
        public static async ValueTask<Transport> DialAsync(BeatOptions opts, CancellationToken ct)
        {
            // Pin the socket family to the resolved address. A
            // dual-mode socket connecting to ::ffff:127.0.0.1 can
            // blackhole on hosts where IPv4-mapped loopback is not
            // routed to the IPv4 listener (observed on the dev VM:
            // connect EINPROGRESS, send queued, reply never arrives).
            IPAddress[] addresses;
            if (IPAddress.TryParse(opts.Host, out var literal))
                addresses = new[] { literal };
            else
            {
#if NET5_0_OR_GREATER
                addresses = await Dns.GetHostAddressesAsync(opts.Host, ct)
                    .ConfigureAwait(false);
#else
                addresses = await Dns.GetHostAddressesAsync(opts.Host)
                    .ConfigureAwait(false);
#endif
            }
            Exception? lastError = null;
            foreach (var address in addresses)
            {
                try
                {
                    return await DialOneAsync(opts, address, ct).ConfigureAwait(false);
                }
                catch (Exception ex) when (
                    ex is BeatException be && be.Kind == BeatErrorKind.Io)
                {
                    lastError = ex; // try the next resolved address
                }
            }
            throw lastError ?? new BeatException(BeatErrorKind.Io,
                "beat: dial failed: no addresses for " + opts.Host);
        }

        private static async ValueTask<Transport> DialOneAsync(
            BeatOptions opts, IPAddress address, CancellationToken ct)
        {
            var tcp = new TcpClient(address.AddressFamily) { NoDelay = true };
            try
            {
                if (opts.ReceiveBufferSize > 0)
                    tcp.ReceiveBufferSize = opts.ReceiveBufferSize;
                if (opts.AsyncIo)
                {
#if NET5_0_OR_GREATER
                    await tcp.ConnectAsync(address, opts.Port, ct).ConfigureAwait(false);
#else
                    var connect = tcp.ConnectAsync(address, opts.Port);
                    if (ct.CanBeCanceled)
                    {
                        var done = await Task.WhenAny(connect,
                            Task.Delay(Timeout.Infinite, ct)).ConfigureAwait(false);
                        if (done != connect)
                        {
                            tcp.Dispose();
                            ct.ThrowIfCancellationRequested();
                        }
                    }
                    await connect.ConfigureAwait(false);
#endif
                }
                else
                {
                    ConnectSync(tcp.Client, address, opts.Port, ct);
                }
                if (opts.Timeout > TimeSpan.Zero)
                {
                    int ms = (int)Math.Min(opts.Timeout.TotalMilliseconds, int.MaxValue);
                    tcp.ReceiveTimeout = ms;
                    tcp.SendTimeout = ms;
                }

                if (opts.Tls == null)
                    return new SocketTransport(tcp.Client, opts.AsyncIo);

                var ssl = new SslStream(tcp.GetStream(), leaveInnerStreamOpen: false,
                    opts.Tls.BuildValidationCallback());
                try
                {
                    var auth = new SslClientAuthenticationOptions
                    {
                        TargetHost = opts.Tls.ServerName ?? opts.Host,
                        EnabledSslProtocols =
#if NET5_0_OR_GREATER
                            SslProtocols.Tls12 | SslProtocols.Tls13,
#else
                            SslProtocols.Tls12,
#endif
                        CertificateRevocationCheckMode =
                            System.Security.Cryptography.X509Certificates.X509RevocationMode.NoCheck,
                        ClientCertificates = opts.Tls.BuildClientCertificates(),
                    };
                    if (opts.AsyncIo)
                        await ssl.AuthenticateAsClientAsync(auth, ct).ConfigureAwait(false);
                    else
                    {
#if NET5_0_OR_GREATER
                        ssl.AuthenticateAsClient(auth);
#else
                        // netstandard2.1 has no sync options overload;
                        // validation callback rides the SslStream ctor.
                        ssl.AuthenticateAsClient(auth.TargetHost,
                            auth.ClientCertificates, SslProtocols.Tls12, false);
#endif
                    }
                }
                catch (Exception ex) when (!(ex is OperationCanceledException))
                {
                    ssl.Dispose();
                    throw new BeatException(BeatErrorKind.Tls,
                        "beat: TLS handshake failed: " + ex.Message, ex);
                }
                return new TlsTransport(ssl, tcp, opts.AsyncIo);
            }
            catch (BeatException) { tcp.Dispose(); throw; }
            catch (OperationCanceledException) { tcp.Dispose(); throw; }
            catch (SocketException ex)
            {
                tcp.Dispose();
                var kind = ex.SocketErrorCode == SocketError.TimedOut
                    ? BeatErrorKind.Timeout : BeatErrorKind.Io;
                throw new BeatException(kind, "beat: dial failed: " + ex.Message, ex);
            }
            catch (Exception ex)
            {
                tcp.Dispose();
                throw new BeatException(BeatErrorKind.Io, "beat: dial failed: " + ex.Message, ex);
            }
        }

        // Synchronous connect. Both ConnectAsync and a non-blocking
        // Poll connect poison the socket for the blocking fast path:
        // sync Receive afterwards is emulated with an async wait
        // (~140 B/op, measured), even after Blocking=true — .NET
        // switches the socket to async mode irreversibly. Pure
        // blocking Connect keeps Receive a plain syscall. When a
        // timeout/cancellation token applies, connect on a throwaway
        // thread (dial is rare) and close the socket to interrupt it.
        private static void ConnectSync(
            Socket socket, IPAddress address, int port, CancellationToken ct)
        {
            if (!ct.CanBeCanceled)
            {
                socket.Connect(address, port);
                return;
            }
            Exception? error = null;
            var thread = new Thread(() =>
            {
                try { socket.Connect(address, port); }
                catch (Exception ex) { error = ex; }
            }) { IsBackground = true, Name = "beat-dial" };
            thread.Start();
            while (!thread.Join(50))
            {
                if (ct.IsCancellationRequested)
                {
                    try { socket.Dispose(); } catch { /* interrupting connect */ }
                    thread.Join(1000);
                    ct.ThrowIfCancellationRequested();
                }
            }
            if (error != null) throw error;
        }
    }
}
