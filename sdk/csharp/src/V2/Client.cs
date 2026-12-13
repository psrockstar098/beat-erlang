using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Authentication;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

namespace Beat.V2
{
    /// <summary>
    /// BEAT Protocol v2.2.1 client. Zero dependencies (BCL only).
    /// One connection per client; not thread-safe — concurrency goes
    /// through <see cref="Pool"/> (exclusive checkout), depth through
    /// Pipeline/Batch. Sync core over Socket/SslStream with ValueTask
    /// async twins.
    ///
    /// No hidden retries: MAYBE_COMMITTED mutations are never
    /// auto-retried. Reconnect redials + re-HELLOs + resubscribes; it
    /// never replays writes. BATCH is an envelope, not a transaction.
    /// Values are binary-safe byte[] up to the negotiated 1MB cap.
    /// </summary>
    public sealed class Client : IDisposable
    {
        private readonly Options _opts;
        private TcpClient _tcp;
        private Stream _stream;
        private Socket _sock; // plain-TCP fast path (no Stream layer)
        private byte[] _rbuf = new byte[65536];
        private int _roff; // valid bytes are _rbuf[_roff.._rlen)
        private int _rlen;
        private int _lastReceiveTimeout = -1;
        // Prepared-frame cache: last validated wire per hot op.
        private string _prepGetKey; private byte[] _prepGetWire;
        private string _prepIncrKey; private byte[] _prepIncrWire;
        private string _prepDelKey; private byte[] _prepDelWire;
        private string _prepSetKey; private byte[] _prepSetVal;
        private byte[] _prepSetWire;
        private string _prepPubChan; private byte[] _prepPubVal;
        private byte[] _prepPubWire;
        // Prepared pipeline/batch wire for a reused Cmd list.
        private IList<Cmd> _prepCmds; private Cmd[] _prepCmdSnapshot;
        private byte[] _prepPipeWire; private byte[] _prepBatchWire;
        private bool _closed = true;
        private BeatClient _v1;
        private readonly Queue<Push> _pushes = new Queue<Push>();
        private readonly Dictionary<string, bool> _subs =
            new Dictionary<string, bool>();

        public Hello Hello { get; private set; }
        public int ProtocolVersion { get; private set; } = 2;
        public bool IsV1 => ProtocolVersion == 1;
        public bool IsClosed => _closed && _v1 == null;

        private Client(Options opts) { _opts = opts; }

        internal static long NowMs() =>
            System.Diagnostics.Stopwatch.GetTimestamp()
            * 1000L / System.Diagnostics.Stopwatch.Frequency;

        public static Client Connect(Options opts)
        {
            var c = new Client(opts);
            c.Dial();
            return c;
        }

        public static ValueTask<Client> ConnectAsync(Options opts) =>
            new ValueTask<Client>(Task.Run(() => Connect(opts)));

        private void Dial()
        {
            if (_opts.AuthToken != null && _opts.Tls == null
                    && !_opts.AllowInsecureAuth)
                throw new InvalidException(
                    "AUTH refused on plaintext (spec 23); configure Tls or AllowInsecureAuth");
            try
            {
                // Family-matched socket (same discipline as v1):
                // a dual-stack socket to an IPv4 literal blackholes
                // on IPv6-intercepted hosts.
                Exception last = null;
                foreach (var addr in Dns.GetHostAddresses(_opts.Host))
                {
                    try
                    {
                        _tcp = new TcpClient(addr.AddressFamily)
                            { NoDelay = true };
                        var connectTask = _tcp.ConnectAsync(addr, _opts.Port);
                        if (!connectTask.Wait(_opts.TimeoutMs))
                            throw new TimeoutException("dial timeout",
                                ExecutionState.NotExecuted);
                        last = null;
                        break;
                    }
                    catch (Exception e)
                    {
                        last = e;
                        try { _tcp?.Close(); } catch { }
                        _tcp = null;
                    }
                }
                if (last != null) throw last;
                Stream stream = _tcp.GetStream();
                if (_opts.Tls != null)
                {
                    var ssl = new SslStream(stream, false,
                        _opts.Tls.BuildValidationCallback());
                    string serverName = _opts.Tls.ServerName ?? _opts.Host;
#if NET5_0_OR_GREATER
                    var auth = new SslClientAuthenticationOptions
                    {
                        TargetHost = serverName,
                        ClientCertificates = _opts.Tls.BuildClientCertificates(),
                        EnabledSslProtocols = SslProtocols.Tls12 | SslProtocols.Tls13,
                    };
                    ssl.AuthenticateAsClient(auth);
#else
                    ssl.AuthenticateAsClient(serverName,
                        _opts.Tls.BuildClientCertificates(),
                        SslProtocols.Tls12, checkCertificateRevocation: false);
#endif
                    stream = ssl;
                }
                _stream = stream;
                _sock = _opts.Tls == null ? _tcp.Client : null;
                _tcp.ReceiveTimeout = _opts.TimeoutMs;
                _lastReceiveTimeout = _opts.TimeoutMs;
                _tcp.SendTimeout = _opts.TimeoutMs;
            }
            catch (BeatV2Exception) { CloseQuietly(); throw; }
            catch (Exception e)
            {
                CloseQuietly();
                throw new IoException("dial " + _opts.Host + ":" + _opts.Port
                    + ": " + e.Message, ExecutionState.NotExecuted);
            }
            _roff = 0; _rlen = 0;
            _closed = false;
            try
            {
                Negotiate();
            }
            catch (BeatV2Exception)
            {
                CloseQuietly();
                if (_opts.FallbackV1 && _opts.AuthToken == null)
                {
                    FallbackToV1();
                    return;
                }
                throw;
            }
            if (_opts.AuthToken != null)
                Call(OpName.Auth, new object[] { _opts.AuthToken }, OpOptions.None);
        }

        private void Negotiate()
        {
            byte[] wire = Codec.FrameBytes(Codec.Op.Hello, new byte[0],
                                           Codec.HelloBody(_opts));
            WriteAll(wire, ExecutionState.NotExecuted);
            int helloTimeout = _opts.HelloTimeoutMs > 0
                ? _opts.HelloTimeoutMs : _opts.TimeoutMs;
            var fr = ReadFrame(helloTimeout, ExecutionState.NotExecuted, true);
            if (fr.Type == 0x07) throw Codec.DecodeError(fr);
            if (fr.Type != 0x00)
                throw new ProtocolException("HELLO reply type " + fr.Type);
            Hello = Codec.ParseHelloReply(fr.Body);
            if (Hello.Proto != 2)
                throw new ProtocolException("proto_selected " + Hello.Proto + " != 2");
        }

        private void FallbackToV1()
        {
            var v1Opts = new BeatOptions
            {
                Host = _opts.Host,
                Port = _opts.Port,
                Timeout = TimeSpan.FromMilliseconds(_opts.TimeoutMs),
                Tls = _opts.Tls,
            };
            try
            {
                _v1 = BeatClient.ConnectAsync(v1Opts).AsTask()
                    .GetAwaiter().GetResult();
            }
            catch (Exception e)
            {
                throw new IoException("v1 fallback dial: " + e.Message,
                                      ExecutionState.NotExecuted);
            }
            ProtocolVersion = 1;
            _closed = false;
        }

        /// <summary>Redial + HELLO + resubscribe. Never replays writes.</summary>
        public void Reconnect()
        {
            var saved = new Dictionary<string, bool>(_subs);
            CloseQuietly();
            if (_v1 != null) { _v1.Dispose(); _v1 = null; }
            ProtocolVersion = 2;
            Hello = null;
            Dial();
            if (!IsV1)
            {
                foreach (var kv in saved)
                {
                    if (kv.Value) PSubscribe(kv.Key);
                    else Subscribe(kv.Key);
                }
            }
        }

        public void Dispose()
        {
            if (_closed && _v1 == null) return;
            if (!IsV1 && !_closed)
            {
                try
                {
                    _tcp.ReceiveTimeout = Math.Min(_opts.TimeoutMs, 250);
                    Call(OpName.Quit, new object[0], OpOptions.None);
                }
                catch (Exception) { /* QUIT ack must not stall close */ }
            }
            if (_v1 != null) { _v1.Dispose(); _v1 = null; }
            CloseQuietly();
        }

        private void CloseQuietly()
        {
            try { _stream?.Dispose(); } catch (Exception) { }
            try { _tcp?.Close(); } catch (Exception) { }
            _stream = null;
            _sock = null;
            _tcp = null;
            _closed = true;
        }

        // ---- transport ----

        private void WriteAll(byte[] wire, ExecutionState stateOnError)
        {
            if (_closed || _stream == null)
                throw new ClosedException("client closed");
            try
            {
                if (_sock != null)
                {
                    int sent = 0;
                    while (sent < wire.Length)
                        sent += _sock.Send(wire, sent, wire.Length - sent,
                                           SocketFlags.None);
                }
                else _stream.Write(wire, 0, wire.Length);
            }
            catch (Exception e)
            {
                CloseQuietly();
                throw new IoException("write: " + e.Message, stateOnError);
            }
        }

        private Codec.Frame ReadFrame(int timeoutMs, ExecutionState state,
                                      bool helloPhase)
        {
            int maxBody = Hello != null ? Hello.MaxFrameBody : Codec.MaxFrameBody;
            long deadline = NowMs() + timeoutMs;
            while (true)
            {
                Codec.Frame fr;
                try
                {
                    fr = Codec.ParseFrame(_rbuf, _roff, _rlen - _roff,
                                          maxBody, out int consumed);
                    if (fr != null)
                    {
                        _roff += consumed;
                        if (_roff == _rlen) { _roff = 0; _rlen = 0; }
                        return fr;
                    }
                }
                catch (ProtocolException)
                {
                    CloseQuietly();
                    throw;
                }
                if (helloPhase && _rlen > _roff && _rbuf[_roff] == (byte)'-')
                    throw new ProtocolException(
                        "server replied v1 error to HELLO (no v2)");
                long remaining = deadline - Client.NowMs();
                if (remaining <= 0)
                {
                    CloseQuietly();
                    throw new TimeoutException("read timeout", state);
                }
                try
                {
                    SetReceiveTimeoutCached((int)Math.Max(1, remaining));
                    int n = ReadSome();
                    if (n <= 0)
                    {
                        CloseQuietly();
                        throw new IoException("connection closed by server", state);
                    }
                    _rlen += n;
                }
                catch (Exception e) when (IsTimeout(e))
                {
                    CloseQuietly();
                    throw new TimeoutException("read timeout", state);
                }
                catch (BeatV2Exception) { throw; }
                catch (Exception e)
                {
                    CloseQuietly();
                    throw new IoException("read: " + e.Message, state);
                }
            }
        }

        private static bool IsTimeout(Exception e) =>
            (e is SocketException se
                && se.SocketErrorCode == SocketError.TimedOut)
            || (e is IOException io
                && io.InnerException is SocketException se2
                && se2.SocketErrorCode == SocketError.TimedOut);

        private int ReadSome()
        {
            CompactReadBuf();
            return _sock != null
                ? _sock.Receive(_rbuf, _rlen, _rbuf.Length - _rlen,
                                SocketFlags.None)
                : _stream.Read(_rbuf, _rlen, _rbuf.Length - _rlen);
        }

        private void SetReceiveTimeoutCached(int ms)
        {
            if (ms != _lastReceiveTimeout)
            {
                _tcp.ReceiveTimeout = ms;
                _lastReceiveTimeout = ms;
            }
        }

        private void CompactReadBuf()
        {
            if (_roff > 0)
            {
                Array.Copy(_rbuf, _roff, _rbuf, 0, _rlen - _roff);
                _rlen -= _roff;
                _roff = 0;
            }
            if (_rlen == _rbuf.Length)
                Array.Resize(ref _rbuf, _rbuf.Length * 2);
        }

        internal static int U32Le(byte[] b, int off) =>
            (b[off] & 0xFF) | ((b[off + 1] & 0xFF) << 8)
            | ((b[off + 2] & 0xFF) << 16) | (b[off + 3] << 24);

        internal static long I64Le(byte[] b, int off) =>
            (U32Le(b, off) & 0xFFFFFFFFL) | ((long)U32Le(b, off + 4) << 32);

        // Fast reply decode in place (OK/VALUE/INT/BOOL/NULL, no
        // ext); anything else falls through to the generic path.
        private object ReadReplyFast()
        {
            while (true)
            {
                int avail = _rlen - _roff;
                if (avail >= 8)
                {
                    int type = _rbuf[_roff] & 0xFF;
                    int flags = _rbuf[_roff + 1] & 0xFF;
                    int bodyLen = U32Le(_rbuf, _roff + 4);
                    int maxBody = Hello != null ? Hello.MaxFrameBody
                                                : Codec.MaxFrameBody;
                    if ((flags & 0xE8) != 0 || bodyLen < 0 || bodyLen > maxBody)
                    {
                        CloseQuietly();
                        throw new ProtocolException("bad reply header");
                    }
                    if (flags == 0 && type <= 0x04)
                    {
                        if (avail >= 8 + bodyLen)
                        {
                            int bodyOff = _roff + 8;
                            _roff += 8 + bodyLen;
                            if (_roff == _rlen) { _roff = 0; _rlen = 0; }
                            switch (type)
                            {
                                case 0x00: return true;
                                case 0x01:
                                {
                                    var v = new byte[bodyLen];
                                    Array.Copy(_rbuf, bodyOff, v, 0, bodyLen);
                                    return v;
                                }
                                case 0x02:
                                    if (bodyLen != 8)
                                    {
                                        CloseQuietly();
                                        throw new ProtocolException("INT body != 8");
                                    }
                                    return I64Le(_rbuf, bodyOff);
                                case 0x03:
                                    if (bodyLen != 1 || _rbuf[bodyOff] > 1)
                                    {
                                        CloseQuietly();
                                        throw new ProtocolException("BOOL body invalid");
                                    }
                                    return _rbuf[bodyOff] == 1;
                                default: return null;
                            }
                        }
                    }
                    else if (avail >= 8 + ((flags & 0x02) != 0 ? 4 : 0) + bodyLen)
                    {
                        return ReadReply(false);
                    }
                }
                try
                {
                    SetReceiveTimeoutCached(_opts.TimeoutMs);
                    int n = ReadSome();
                    if (n <= 0)
                    {
                        CloseQuietly();
                        throw new IoException("connection closed by server",
                                              ExecutionState.MaybeCommitted);
                    }
                    _rlen += n;
                }
                catch (Exception e) when (IsTimeout(e))
                {
                    CloseQuietly();
                    throw new TimeoutException("read timeout",
                                               ExecutionState.MaybeCommitted);
                }
                catch (BeatV2Exception) { throw; }
                catch (Exception e)
                {
                    CloseQuietly();
                    throw new IoException("read: " + e.Message,
                                          ExecutionState.MaybeCommitted);
                }
            }
        }

        private object ReadReply(bool cursor)
        {
            while (true)
            {
                var fr = ReadFrame(_opts.TimeoutMs,
                                   ExecutionState.MaybeCommitted, false);
                if (fr.Type == 0x08)
                {
                    var push = Codec.DecodePush(fr.Body);
                    if (_opts.OnPush != null) _opts.OnPush(push);
                    else _pushes.Enqueue(push);
                    continue;
                }
                return Codec.DecodeReply(fr, cursor, true);
            }
        }

        /// <summary>Next queued PUSH (blocks up to timeoutMs).</summary>
        public Push NextPush(int timeoutMs)
        {
            if (_pushes.Count > 0) return _pushes.Dequeue();
            // Fast path: PUSH decoded in place (spec 21 layout).
            while (true)
            {
                int avail = _rlen - _roff;
                if (avail >= 8 && _rbuf[_roff] == 0x08 && _rbuf[_roff + 1] == 0)
                {
                    int bodyLen = U32Le(_rbuf, _roff + 4);
                    int maxBody = Hello != null ? Hello.MaxFrameBody
                                                : Codec.MaxFrameBody;
                    if (bodyLen < 0 || bodyLen > maxBody)
                    {
                        CloseQuietly();
                        throw new ProtocolException("bad PUSH header");
                    }
                    if (avail >= 8 + bodyLen)
                    {
                        int p = _roff + 8;
                        int end = p + bodyLen;
                        int clen = (_rbuf[p] & 0xFF) | ((_rbuf[p + 1] & 0xFF) << 8);
                        p += 2;
                        if (p + clen + 2 > end)
                        {
                            CloseQuietly();
                            throw new ProtocolException("PUSH channel overrun");
                        }
                        var channel = new byte[clen];
                        Array.Copy(_rbuf, p, channel, 0, clen);
                        p += clen;
                        int plen = (_rbuf[p] & 0xFF) | ((_rbuf[p + 1] & 0xFF) << 8);
                        p += 2;
                        if (p + plen + 16 > end)
                        {
                            CloseQuietly();
                            throw new ProtocolException("PUSH pattern overrun");
                        }
                        byte[] pattern = null;
                        if (plen > 0)
                        {
                            pattern = new byte[plen];
                            Array.Copy(_rbuf, p, pattern, 0, plen);
                        }
                        p += plen;
                        long seq = I64Le(_rbuf, p), epoch = I64Le(_rbuf, p + 8);
                        p += 16;
                        var payload = new byte[end - p];
                        Array.Copy(_rbuf, p, payload, 0, end - p);
                        _roff = end;
                        if (_roff == _rlen) { _roff = 0; _rlen = 0; }
                        var pushFast = new Push
                        {
                            Channel = channel, Pattern = pattern,
                            Seq = (ulong)seq, Epoch = (ulong)epoch,
                            Payload = payload,
                        };
                        _opts.OnPush?.Invoke(pushFast);
                        return pushFast;
                    }
                }
                else if (avail >= 8)
                {
                    break; // generic path validates/handles
                }
                try
                {
                    SetReceiveTimeoutCached(timeoutMs);
                    int n = ReadSome();
                    if (n <= 0)
                    {
                        CloseQuietly();
                        throw new IoException("connection closed by server",
                                              ExecutionState.NotExecuted);
                    }
                    _rlen += n;
                }
                catch (Exception e) when (IsTimeout(e))
                {
                    throw new TimeoutException("push wait timeout",
                                               ExecutionState.NotExecuted);
                }
                catch (BeatV2Exception) { throw; }
                catch (Exception e)
                {
                    CloseQuietly();
                    throw new IoException("read: " + e.Message,
                                          ExecutionState.NotExecuted);
                }
            }
            if (_closed) throw new ClosedException("client closed");
            var fr = ReadFrame(timeoutMs, ExecutionState.NotExecuted, false);
            if (fr.Type != 0x08)
                throw new ProtocolException(
                    "unexpected reply while waiting for PUSH");
            var push = Codec.DecodePush(fr.Body);
            _opts.OnPush?.Invoke(push);
            return push;
        }

        // ---- op machinery ----

        internal enum OpName
        {
            Ping, Get, Set, Del, Incr, IncrBy, DecrBy, SetCtr, AddSet,
            DelSet, HasSet, Card, Members, Expire, Ttl, SetEx, AddSetEx,
            Publish, Subscribe, PSubscribe, Unsubscribe, Channels, Stats,
            Auth, Quit, Cancel, HSet, HGet, HDel, HGetAll, HLen, HIncrBy,
            Scan, MGet, MSet,
        }

        private static int Opcode(OpName op)
        {
            switch (op)
            {
                case OpName.Ping: return Codec.Op.Ping;
                case OpName.Get: return Codec.Op.Get;
                case OpName.Set: return Codec.Op.Set;
                case OpName.Del: return Codec.Op.Del;
                case OpName.Incr: return Codec.Op.Incr;
                case OpName.IncrBy: return Codec.Op.IncrBy;
                case OpName.DecrBy: return Codec.Op.DecrBy;
                case OpName.SetCtr: return Codec.Op.SetCtr;
                case OpName.AddSet: return Codec.Op.AddSet;
                case OpName.DelSet: return Codec.Op.DelSet;
                case OpName.HasSet: return Codec.Op.HasSet;
                case OpName.Card: return Codec.Op.Card;
                case OpName.Members: return Codec.Op.Members;
                case OpName.Expire: return Codec.Op.Expire;
                case OpName.Ttl: return Codec.Op.Ttl;
                case OpName.SetEx: return Codec.Op.SetEx;
                case OpName.AddSetEx: return Codec.Op.AddSetEx;
                case OpName.Publish: return Codec.Op.Publish;
                case OpName.Subscribe: return Codec.Op.Subscribe;
                case OpName.PSubscribe: return Codec.Op.PSubscribe;
                case OpName.Unsubscribe: return Codec.Op.Unsubscribe;
                case OpName.Channels: return Codec.Op.Channels;
                case OpName.Stats: return Codec.Op.Stats;
                case OpName.Auth: return Codec.Op.Auth;
                case OpName.Quit: return Codec.Op.Quit;
                case OpName.Cancel: return Codec.Op.Cancel;
                case OpName.HSet: return Codec.Op.HSet;
                case OpName.HGet: return Codec.Op.HGet;
                case OpName.HDel: return Codec.Op.HDel;
                case OpName.HGetAll: return Codec.Op.HGetAll;
                case OpName.HLen: return Codec.Op.HLen;
                case OpName.HIncrBy: return Codec.Op.HIncrBy;
                case OpName.Scan: return Codec.Op.Scan;
                case OpName.MGet: return Codec.Op.MGet;
                case OpName.MSet: return Codec.Op.MSet;
                default: throw new InvalidException("unknown op " + op);
            }
        }

        private static bool IsWrite(OpName op)
        {
            switch (op)
            {
                case OpName.Set: case OpName.Del: case OpName.Incr:
                case OpName.IncrBy: case OpName.DecrBy: case OpName.SetCtr:
                case OpName.AddSet: case OpName.DelSet: case OpName.Expire:
                case OpName.SetEx: case OpName.AddSetEx: case OpName.HSet:
                case OpName.HDel: case OpName.HIncrBy: case OpName.MSet:
                    return true;
                default: return false;
            }
        }

        internal sealed class Built
        {
            public byte[] Wire;
            public bool Quiet;
            public bool Cursor;
        }

        private object Call(OpName op, object[] args, OpOptions o)
        {
            if (IsV1) return V1Call(op, args);
            var built = BuildOp(op, args, o, false);
            var state = IsWrite(op) || op == OpName.Publish
                ? ExecutionState.MaybeCommitted
                : ExecutionState.NotExecuted;
            WriteAll(built.Wire, state);
            if (built.Quiet) return true;
            return ReadReply(built.Cursor);
        }

        internal Built BuildOp(OpName op, object[] args, OpOptions o,
                               bool inBatch)
        {
            if (_closed) throw new ClosedException("client closed");
            if (inBatch && (op == OpName.Quit || op == OpName.Subscribe
                    || op == OpName.PSubscribe || op == OpName.Unsubscribe))
                throw new InvalidException(op + " illegal inside BATCH (spec 9A)");
            ValidateOpts(op, o);
            var encoded = EncodeArgs(op, args);
            bool quiet = o != null && o.Quiet == true;
            return new Built
            {
                Wire = Codec.FrameBytes(Opcode(op), encoded.Key,
                                        encoded.Args, quiet,
                                        Codec.ExtBlock(o), null),
                Quiet = quiet,
                Cursor = encoded.Cursor,
            };
        }

        private void ValidateOpts(OpName op, OpOptions o)
        {
            if (o == null) return;
            if (o.Quiet == true)
            {
                if (!IsWrite(op) && op != OpName.Publish)
                    throw new InvalidException("QUIET illegal on " + op + " (spec 5)");
                FeatureCheck(Codec.Feature.Quiet, "QUIET");
            }
            if (o.Durability.HasValue)
            {
                if (o.Durability.Value < 0 || o.Durability.Value > 3)
                    throw new InvalidException("durability must be 0..3");
                FeatureCheck(Codec.Feature.DurabilityLevels, "DURABILITY_LEVELS");
                if (Hello != null && o.Durability.Value > Hello.MaxDurability)
                    throw new InvalidException("durability " + o.Durability.Value
                        + " > max_durability " + Hello.MaxDurability);
            }
            if (o.DeadlineMs.HasValue)
            {
                if (o.DeadlineMs.Value < 0 || o.DeadlineMs.Value > 600000)
                    throw new InvalidException("deadlineMs must be 0..600000");
                FeatureCheck(Codec.Feature.Deadline, "DEADLINE");
            }
            if (o.IdempotencyKey != null)
            {
                if (!IsWrite(op) || op == OpName.MSet)
                    throw new InvalidException("idempotency key illegal on " + op
                        + " (single-shard W only, spec 18)");
                if (o.IdempotencyKey.Length != 16)
                    throw new InvalidException("idempotencyKey must be 16 bytes");
                FeatureCheck(Codec.Feature.Idempotency, "IDEMPOTENCY");
            }
            if (o.TraceId != null && o.TraceId.Length != 16)
                throw new InvalidException("traceId must be 16 bytes");
            switch (op)
            {
                case OpName.HSet: case OpName.HGet: case OpName.HDel:
                case OpName.HGetAll: case OpName.HLen: case OpName.HIncrBy:
                    FeatureCheck(Codec.Feature.HashOps, "HASH_OPS");
                    break;
                case OpName.MGet: case OpName.MSet:
                    FeatureCheck(Codec.Feature.MGetMSet, "MGET_MSET");
                    break;
            }
        }

        private void FeatureCheck(int bit, string name)
        {
            if (Hello != null && !Hello.Feature(bit))
                throw new FeatureException(name + " not negotiated");
        }

        private static byte[] ToBytes(object o)
        {
            if (o == null) return new byte[0];
            if (o is byte[] b) return b;
            return Encoding.UTF8.GetBytes(o.ToString());
        }

        private byte[] CheckKey(object key)
        {
            byte[] k = ToBytes(key);
            int max = Hello != null ? Hello.MaxKey : Codec.MaxKey;
            if (k.Length == 0) throw new InvalidException("key empty");
            if (k.Length > max)
                throw new InvalidException("key " + k.Length + " > max_key " + max);
            return k;
        }

        private byte[] CheckValue(object value)
        {
            byte[] v = ToBytes(value);
            int max = Hello != null ? Hello.MaxValueToServer : Codec.MaxValue;
            if (v.Length > max)
                throw new InvalidException("value " + v.Length + " > max_value " + max);
            return v;
        }

        private static byte[] Member(object m)
        {
            byte[] b = ToBytes(m);
            if (b.Length > 65535) throw new InvalidException("member > 65535");
            var buf = new byte[2 + b.Length];
            Codec.PutU16(buf, 0, b.Length);
            Array.Copy(b, 0, buf, 2, b.Length);
            return buf;
        }

        private static byte[] TtlBytes(long ttlMs)
        {
            if (ttlMs < 1 || ttlMs > int.MaxValue)
                throw new InvalidException("ttl_ms must be 1..2^31-1 (spec 23)");
            var b = new byte[8];
            Codec.PutI64(b, 0, ttlMs);
            return b;
        }

        private static byte[] I64(long v)
        {
            var b = new byte[8];
            Codec.PutI64(b, 0, v);
            return b;
        }

        private static byte[] Concat(params byte[][] parts)
        {
            int len = 0;
            foreach (var p in parts) len += p.Length;
            var b = new byte[len];
            int off = 0;
            foreach (var p in parts)
            {
                Array.Copy(p, 0, b, off, p.Length);
                off += p.Length;
            }
            return b;
        }

        private sealed class Encoded
        {
            public byte[] Key;
            public byte[] Args;
            public bool Cursor;
        }

        private Encoded EncodeArgs(OpName op, object[] a)
        {
            switch (op)
            {
                case OpName.Ping:
                    return new Encoded { Key = new byte[0],
                        Args = a.Length > 0 && a[0] != null
                            ? ToBytes(a[0]) : new byte[0] };
                case OpName.Get: case OpName.Del: case OpName.Incr:
                case OpName.Card: case OpName.Ttl: case OpName.HGetAll:
                case OpName.HLen:
                    return new Encoded { Key = CheckKey(a[0]), Args = new byte[0] };
                case OpName.Set:
                    return new Encoded { Key = CheckKey(a[0]), Args = CheckValue(a[1]) };
                case OpName.IncrBy: case OpName.DecrBy: case OpName.SetCtr:
                    return new Encoded { Key = CheckKey(a[0]),
                        Args = I64(Convert.ToInt64(a[1])) };
                case OpName.AddSet: case OpName.DelSet: case OpName.HasSet:
                case OpName.HGet: case OpName.HDel:
                    return new Encoded { Key = CheckKey(a[0]), Args = Member(a[1]) };
                case OpName.Members: case OpName.Scan:
                {
                    ulong cursor = Convert.ToUInt64(a[1]);
                    int count = Convert.ToInt32(a[2]);
                    if (count < 1 || count > 10000)
                        throw new InvalidException("count must be 1..10000 (spec 16)");
                    var args = new byte[12];
                    Codec.PutU64(args, 0, cursor);
                    Codec.PutU32(args, 8, (uint)count);
                    return new Encoded { Key = CheckKey(a[0]), Args = args,
                                         Cursor = true };
                }
                case OpName.Expire:
                    return new Encoded { Key = CheckKey(a[0]),
                        Args = TtlBytes(Convert.ToInt64(a[1])) };
                case OpName.SetEx:
                    return new Encoded { Key = CheckKey(a[0]),
                        Args = Concat(TtlBytes(Convert.ToInt64(a[1])),
                                      CheckValue(a[2])) };
                case OpName.AddSetEx:
                    return new Encoded { Key = CheckKey(a[0]),
                        Args = Concat(TtlBytes(Convert.ToInt64(a[1])),
                                      Member(a[2])) };
                case OpName.Publish:
                {
                    byte[] msg = ToBytes(a[1]);
                    int cap = Hello != null ? Hello.MaxPushPayload : 262144;
                    if (msg.Length > cap)
                        throw new InvalidException(
                            "publish payload > max_push_payload " + cap);
                    return new Encoded { Key = CheckKey(a[0]), Args = msg };
                }
                case OpName.Subscribe: case OpName.PSubscribe:
                    return new Encoded { Key = CheckKey(a[0]), Args = new byte[0] };
                case OpName.Unsubscribe: case OpName.Channels:
                    return new Encoded
                    {
                        Key = a.Length > 0 && a[0] != null
                            ? CheckKey(a[0]) : new byte[0],
                        Args = new byte[0],
                    };
                case OpName.Stats: case OpName.Quit:
                    return new Encoded { Key = new byte[0], Args = new byte[0] };
                case OpName.Auth:
                {
                    byte[] tok = ToBytes(a[0]);
                    if (tok.Length > 4096)
                        throw new InvalidException("auth token > 4096");
                    return new Encoded { Key = new byte[0], Args = tok };
                }
                case OpName.Cancel:
                {
                    var args = new byte[4];
                    Codec.PutU32(args, 0, Convert.ToUInt32(a[0]));
                    return new Encoded { Key = new byte[0], Args = args };
                }
                case OpName.HSet:
                    return new Encoded { Key = CheckKey(a[0]),
                        Args = Concat(Member(a[1]), CheckValue(a[2])) };
                case OpName.HIncrBy:
                    return new Encoded { Key = CheckKey(a[0]),
                        Args = Concat(Member(a[1]),
                                      I64(Convert.ToInt64(a[2]))) };
                case OpName.MGet:
                {
                    var keys = (System.Collections.IList)a[0];
                    if (keys.Count < 1 || keys.Count > 10000)
                        throw new InvalidException("mget count 1..10000");
                    var parts = new List<byte[]>();
                    var count = new byte[4];
                    Codec.PutU32(count, 0, (uint)keys.Count);
                    parts.Add(count);
                    foreach (object k in keys)
                    {
                        byte[] kb = CheckKey(k);
                        var len = new byte[2];
                        Codec.PutU16(len, 0, kb.Length);
                        parts.Add(len);
                        parts.Add(kb);
                    }
                    return new Encoded { Key = new byte[0],
                        Args = Concat(parts.ToArray()) };
                }
                case OpName.MSet:
                {
                    var pairs = (System.Collections.IList)a[0];
                    if (pairs.Count < 1 || pairs.Count > 10000)
                        throw new InvalidException("mset count 1..10000");
                    var parts = new List<byte[]>();
                    var count = new byte[4];
                    Codec.PutU32(count, 0, (uint)pairs.Count);
                    parts.Add(count);
                    foreach (object p in pairs)
                    {
                        var pair = (object[])p;
                        byte[] kb = CheckKey(pair[0]);
                        byte[] vb = CheckValue(pair[1]);
                        var klen = new byte[2];
                        Codec.PutU16(klen, 0, kb.Length);
                        var vlen = new byte[4];
                        Codec.PutU32(vlen, 0, (uint)vb.Length);
                        parts.Add(klen);
                        parts.Add(kb);
                        parts.Add(vlen);
                        parts.Add(vb);
                    }
                    return new Encoded { Key = new byte[0],
                        Args = Concat(parts.ToArray()) };
                }
                default:
                    throw new InvalidException("unknown op " + op);
            }
        }

        // ---- public operations ----

        public bool Ping() =>
            (bool)Call(OpName.Ping, new object[0], OpOptions.None);
        public byte[] Ping(byte[] payload) =>
            (byte[])Call(OpName.Ping, new object[] { payload }, OpOptions.None);
        public byte[] Get(string key) => Get(key, OpOptions.None);
        public byte[] Get(string key, OpOptions o)
        {
            if (o != OpOptions.None || IsV1)
                return (byte[])Call(OpName.Get, new object[] { key }, o);
            if (_closed) throw new ClosedException("client closed");
            byte[] wire = _prepGetWire;
            if (wire == null || key != _prepGetKey)
            {
                wire = Codec.FrameBytes(Codec.Op.Get, CheckKey(key),
                                        new byte[0]);
                _prepGetKey = key; _prepGetWire = wire;
            }
            WriteAll(wire, ExecutionState.NotExecuted);
            return (byte[])ReadReplyFast();
        }
        public string GetString(string key)
        {
            byte[] v = Get(key);
            return v == null ? null : Encoding.UTF8.GetString(v);
        }
        public void Set(string key, byte[] value) => Set(key, value, OpOptions.None);
        public void Set(string key, string value) =>
            Set(key, Encoding.UTF8.GetBytes(value), OpOptions.None);
        public void Set(string key, byte[] value, OpOptions o)
        {
            if (o != OpOptions.None || IsV1)
            {
                Call(OpName.Set, new object[] { key, value }, o);
                return;
            }
            if (_closed) throw new ClosedException("client closed");
            byte[] wire = _prepSetWire;
            if (wire == null || key != _prepSetKey
                    || !BytesEqual(value, _prepSetVal))
            {
                wire = Codec.FrameBytes(Codec.Op.Set, CheckKey(key),
                                        CheckValue(value));
                _prepSetKey = key;
                _prepSetVal = (byte[])value.Clone();
                _prepSetWire = wire;
            }
            WriteAll(wire, ExecutionState.MaybeCommitted);
            ReadReplyFast();
        }

        private static bool BytesEqual(byte[] a, byte[] b)
        {
            if (a == null || b == null) return a == b;
            if (a.Length != b.Length) return false;
            for (int i = 0; i < a.Length; i++)
                if (a[i] != b[i]) return false;
            return true;
        }
        public long Del(string key)
        {
            if (IsV1)
                return (long)Call(OpName.Del, new object[] { key },
                                  OpOptions.None);
            if (_closed) throw new ClosedException("client closed");
            byte[] wire = _prepDelWire;
            if (wire == null || key != _prepDelKey)
            {
                wire = Codec.FrameBytes(Codec.Op.Del, CheckKey(key),
                                        new byte[0]);
                _prepDelKey = key; _prepDelWire = wire;
            }
            WriteAll(wire, ExecutionState.MaybeCommitted);
            return (long)ReadReplyFast();
        }
        public long Incr(string key) => Incr(key, OpOptions.None);
        public long Incr(string key, OpOptions o)
        {
            if (o != OpOptions.None || IsV1)
                return (long)Call(OpName.Incr, new object[] { key }, o);
            if (_closed) throw new ClosedException("client closed");
            byte[] wire = _prepIncrWire;
            if (wire == null || key != _prepIncrKey)
            {
                wire = Codec.FrameBytes(Codec.Op.Incr, CheckKey(key),
                                        new byte[0]);
                _prepIncrKey = key; _prepIncrWire = wire;
            }
            WriteAll(wire, ExecutionState.MaybeCommitted);
            return (long)ReadReplyFast();
        }
        public long IncrBy(string key, long delta) =>
            (long)Call(OpName.IncrBy, new object[] { key, delta }, OpOptions.None);
        public long DecrBy(string key, long delta) =>
            (long)Call(OpName.DecrBy, new object[] { key, delta }, OpOptions.None);
        public void SetCtr(string key, long value) =>
            Call(OpName.SetCtr, new object[] { key, value }, OpOptions.None);
        public long AddSet(string key, string member) =>
            (long)Call(OpName.AddSet, new object[] { key, member }, OpOptions.None);
        public long DelSet(string key, string member) =>
            (long)Call(OpName.DelSet, new object[] { key, member }, OpOptions.None);
        public bool HasSet(string key, string member) =>
            (bool)Call(OpName.HasSet, new object[] { key, member }, OpOptions.None);
        public long Card(string key) =>
            (long)Call(OpName.Card, new object[] { key }, OpOptions.None);
        public CursorPage Members(string key, ulong cursor, int count) =>
            (CursorPage)Call(OpName.Members,
                new object[] { key, cursor, count }, OpOptions.None);
        public bool Expire(string key, long ttlMs) =>
            (bool)Call(OpName.Expire, new object[] { key, ttlMs }, OpOptions.None);
        public long Ttl(string key) =>
            (long)Call(OpName.Ttl, new object[] { key }, OpOptions.None);
        public void SetEx(string key, long ttlMs, byte[] value) =>
            Call(OpName.SetEx, new object[] { key, ttlMs, value }, OpOptions.None);
        public void AddSetEx(string key, long ttlMs, string member) =>
            Call(OpName.AddSetEx, new object[] { key, ttlMs, member }, OpOptions.None);
        public long Publish(string channel, byte[] message) =>
            Publish(channel, message, OpOptions.None);
        public long Publish(string channel, byte[] message, OpOptions o)
        {
            if (o != OpOptions.None || IsV1)
            {
                object r = Call(OpName.Publish,
                                new object[] { channel, message }, o);
                return r is long l ? l : -1;
            }
            if (_closed) throw new ClosedException("client closed");
            byte[] wire = _prepPubWire;
            if (wire == null || channel != _prepPubChan
                    || !BytesEqual(message, _prepPubVal))
            {
                int cap = Hello != null ? Hello.MaxPushPayload : 262144;
                if (message.Length > cap)
                    throw new InvalidException(
                        "publish payload > max_push_payload " + cap);
                wire = Codec.FrameBytes(Codec.Op.Publish,
                                        CheckKey(channel), message);
                _prepPubChan = channel;
                _prepPubVal = (byte[])message.Clone();
                _prepPubWire = wire;
            }
            WriteAll(wire, ExecutionState.MaybeCommitted);
            object res = ReadReplyFast();
            return res is long n ? n : -1;
        }
        public void Subscribe(string channel)
        {
            Call(OpName.Subscribe, new object[] { channel }, OpOptions.None);
            _subs[channel] = false;
        }
        public void PSubscribe(string pattern)
        {
            Call(OpName.PSubscribe, new object[] { pattern }, OpOptions.None);
            _subs[pattern] = true;
        }
        public void Unsubscribe(string channel)
        {
            Call(OpName.Unsubscribe, new object[] { channel }, OpOptions.None);
            if (channel == null) _subs.Clear();
            else _subs.Remove(channel);
        }
        public List<object> Channels(string pattern) =>
            (List<object>)Call(OpName.Channels,
                new object[] { pattern }, OpOptions.None);
        public Dictionary<string, object> Stats() =>
            (Dictionary<string, object>)Call(OpName.Stats,
                new object[0], OpOptions.None);
        public long Cancel(uint targetId) =>
            (long)Call(OpName.Cancel, new object[] { targetId }, OpOptions.None);
        public void HSet(string key, string field, byte[] value) =>
            Call(OpName.HSet, new object[] { key, field, value }, OpOptions.None);
        public byte[] HGet(string key, string field) =>
            (byte[])Call(OpName.HGet, new object[] { key, field }, OpOptions.None);
        public long HDel(string key, string field) =>
            (long)Call(OpName.HDel, new object[] { key, field }, OpOptions.None);
        public Dictionary<string, object> HGetAll(string key) =>
            (Dictionary<string, object>)Call(OpName.HGetAll,
                new object[] { key }, OpOptions.None);
        public long HLen(string key) =>
            (long)Call(OpName.HLen, new object[] { key }, OpOptions.None);
        public long HIncrBy(string key, string field, long delta) =>
            (long)Call(OpName.HIncrBy,
                new object[] { key, field, delta }, OpOptions.None);
        public CursorPage Scan(string prefix, ulong cursor, int count) =>
            (CursorPage)Call(OpName.Scan,
                new object[] { prefix, cursor, count }, OpOptions.None);
        public List<object> MGet(IList<string> keys) =>
            (List<object>)Call(OpName.MGet, new object[] { keys }, OpOptions.None);
        public long MSet(IList<object[]> pairs) => MSet(pairs, OpOptions.None);
        public long MSet(IList<object[]> pairs, OpOptions o) =>
            (long)Call(OpName.MSet, new object[] { pairs }, o);

        // ---- pipeline / batch ----

        /// <summary>One command for Pipeline/Batch.</summary>
        public sealed class Cmd
        {
            public string Name { get; }
            public object[] Args { get; }
            public OpOptions Opts { get; }

            public Cmd(string name, params object[] args)
                : this(name, args, OpOptions.None) { }

            public Cmd(string name, object[] args, OpOptions opts)
            {
                Name = name;
                Args = args;
                Opts = opts;
            }
        }

        private Built BuildCmd(Cmd cmd, bool inBatch)
        {
            if (!Enum.TryParse(cmd.Name, true, out OpName op))
                throw new InvalidException("unknown command " + cmd.Name);
            return BuildOp(op, cmd.Args, cmd.Opts, inBatch);
        }

        /// <summary>N frames, one write, FIFO replies. Quiet yields true.</summary>
        public List<object> Pipeline(IList<Cmd> cmds)
        {
            if (IsV1)
            {
                var outList = new List<object>();
                foreach (var c in cmds)
                {
                    Enum.TryParse(c.Name, true, out OpName op);
                    outList.Add(V1Call(op, c.Args));
                }
                return outList;
            }
            byte[] prepared = PreparedWire(cmds, false);
            if (prepared != null)
            {
                WriteAll(prepared, ExecutionState.MaybeCommitted);
                return ReadRepliesFast(cmds.Count);
            }
            var built = new List<Built>(cmds.Count);
            int total = 0;
            foreach (var c in cmds)
            {
                var b = BuildCmd(c, false);
                built.Add(b);
                total += b.Wire.Length;
            }
            var wire = new byte[total];
            int off = 0;
            foreach (var b in built)
            {
                Array.Copy(b.Wire, 0, wire, off, b.Wire.Length);
                off += b.Wire.Length;
            }
            WriteAll(wire, ExecutionState.MaybeCommitted);
            var results = new List<object>(cmds.Count);
            foreach (var b in built)
                results.Add(b.Quiet ? (object)true : ReadReply(b.Cursor));
            return results;
        }

        /// <summary>BATCH envelope (spec 9A): per-op results/errors in
        /// place. Not a transaction.</summary>
        public List<object> Batch(IList<Cmd> cmds) => Batch(cmds, OpOptions.None);

        public List<object> Batch(IList<Cmd> cmds, OpOptions outer)
        {
            if (IsV1)
                throw new InvalidException("BATCH unavailable on v1 fallback");
            FeatureCheck(Codec.Feature.Batch, "BATCH");
            if (Hello != null && cmds.Count > Hello.MaxBatchOps)
                throw new InvalidException("batch " + cmds.Count
                    + " > max_batch_ops " + Hello.MaxBatchOps);
            byte[] prepared = outer == OpOptions.None
                ? PreparedWire(cmds, true) : null;
            List<Built> built = null;
            if (prepared != null)
            {
                WriteAll(prepared, ExecutionState.MaybeCommitted);
                return ReadBatchFast(cmds.Count);
            }
            else
            {
                built = new List<Built>(cmds.Count);
                int total = 0;
                foreach (var c in cmds)
                {
                    var b = BuildCmd(c, true);
                    built.Add(b);
                    total += b.Wire.Length;
                }
                var subs = new byte[total];
                int off = 0;
                foreach (var b in built)
                {
                    Array.Copy(b.Wire, 0, subs, off, b.Wire.Length);
                    off += b.Wire.Length;
                }
                byte[] wire = Codec.FrameBytes(Codec.Op.Batch, new byte[0],
                    subs, false, Codec.ExtBlock(outer), null);
                WriteAll(wire, ExecutionState.MaybeCommitted);
            }
            var slots = new List<Codec.Frame>();
            while (true)
            {
                var fr = ReadFrame(_opts.TimeoutMs,
                                   ExecutionState.MaybeCommitted, false);
                if (fr.Type == 0x08)
                {
                    var push = Codec.DecodePush(fr.Body);
                    if (_opts.OnPush != null) _opts.OnPush(push);
                    else _pushes.Enqueue(push);
                    continue;
                }
                if (fr.Type != 0x09)
                    throw new ProtocolException(
                        "expected BATCH_REPLY, got " + fr.Type);
                slots.AddRange(Codec.DecodeBatchReply(fr.Body));
                if ((fr.Flags & 0x04) == 0) break; // MORE (spec 16)
            }
            int expectedCount = built == null ? cmds.Count
                : built.FindAll(b => !b.Quiet).Count;
            if (slots.Count != expectedCount)
                throw new ProtocolException("BATCH_REPLY slots " + slots.Count
                    + " != non-quiet ops " + expectedCount);
            var results = new List<object>(slots.Count);
            if (built == null)
            {
                foreach (var slot in slots)
                    results.Add(Codec.DecodeReply(slot, false, false));
            }
            else
            {
                var expected = built.FindAll(b => !b.Quiet);
                for (int i = 0; i < slots.Count; i++)
                    results.Add(Codec.DecodeReply(slots[i],
                                                  expected[i].Cursor, false));
            }
            return results;
        }

        // Pipeline replies decoded in one buffer scan (refill only
        // when the buffer runs dry); generic frames fall back to
        // ReadReplyFast for that slot.
        private List<object> ReadRepliesFast(int count)
        {
            var results = new List<object>(count);
            int maxBody = Hello != null ? Hello.MaxFrameBody
                                        : Codec.MaxFrameBody;
            while (results.Count < count)
            {
                int avail = _rlen - _roff;
                if (avail >= 8)
                {
                    int type = _rbuf[_roff] & 0xFF;
                    int flags = _rbuf[_roff + 1] & 0xFF;
                    int bodyLen = U32Le(_rbuf, _roff + 4);
                    if ((flags & 0xE8) != 0 || bodyLen < 0
                            || bodyLen > maxBody)
                    {
                        CloseQuietly();
                        throw new ProtocolException("bad reply header");
                    }
                    int total = 8 + ((flags & 0x02) != 0 ? 4 : 0) + bodyLen;
                    if (avail >= total)
                    {
                        if (flags != 0 || type > 0x04)
                        {
                            results.Add(ReadReplyFast());
                            continue;
                        }
                        int bodyOff = _roff + 8;
                        _roff += total;
                        if (_roff == _rlen) { _roff = 0; _rlen = 0; }
                        switch (type)
                        {
                            case 0x00: results.Add(true); break;
                            case 0x01:
                            {
                                var v = new byte[bodyLen];
                                Array.Copy(_rbuf, bodyOff, v, 0, bodyLen);
                                results.Add(v);
                                break;
                            }
                            case 0x02:
                                if (bodyLen != 8)
                                {
                                    CloseQuietly();
                                    throw new ProtocolException("INT body != 8");
                                }
                                results.Add(I64Le(_rbuf, bodyOff));
                                break;
                            case 0x03:
                                if (bodyLen != 1 || _rbuf[bodyOff] > 1)
                                {
                                    CloseQuietly();
                                    throw new ProtocolException("BOOL body invalid");
                                }
                                results.Add(_rbuf[bodyOff] == 1);
                                break;
                            default: results.Add(null); break;
                        }
                        continue;
                    }
                }
                try
                {
                    SetReceiveTimeoutCached(_opts.TimeoutMs);
                    int n = ReadSome();
                    if (n <= 0)
                    {
                        CloseQuietly();
                        throw new IoException("connection closed by server",
                                              ExecutionState.MaybeCommitted);
                    }
                    _rlen += n;
                }
                catch (Exception e) when (IsTimeout(e))
                {
                    CloseQuietly();
                    throw new TimeoutException("read timeout",
                                               ExecutionState.MaybeCommitted);
                }
                catch (BeatV2Exception) { throw; }
                catch (Exception e)
                {
                    CloseQuietly();
                    throw new IoException("read: " + e.Message,
                                          ExecutionState.MaybeCommitted);
                }
            }
            return results;
        }

        // BATCH_REPLY decode in place; ERROR/ext slots generic.
        private List<object> ReadBatchFast(int expectedCount)
        {
            var results = new List<object>(expectedCount);
            while (true)
            {
                int avail = _rlen - _roff;
                if (avail >= 8)
                {
                    int type = _rbuf[_roff] & 0xFF;
                    int flags = _rbuf[_roff + 1] & 0xFF;
                    int bodyLen = U32Le(_rbuf, _roff + 4);
                    int maxBody = Hello != null ? Hello.MaxFrameBody
                                                : Codec.MaxFrameBody;
                    if ((flags & 0xE8) != 0 || bodyLen < 0 || bodyLen > maxBody)
                    {
                        CloseQuietly();
                        throw new ProtocolException("bad BATCH_REPLY header");
                    }
                    int idLen = (flags & 0x02) != 0 ? 4 : 0;
                    if (avail >= 8 + idLen + bodyLen)
                    {
                        if (type == 0x08)
                        {
                            var fr = ReadFrame(_opts.TimeoutMs,
                                ExecutionState.MaybeCommitted, false);
                            var push = Codec.DecodePush(fr.Body);
                            if (_opts.OnPush != null) _opts.OnPush(push);
                            else _pushes.Enqueue(push);
                            continue;
                        }
                        if (type != 0x09)
                            throw new ProtocolException(
                                "expected BATCH_REPLY, got " + type);
                        int p = _roff + 8 + idLen;
                        int end = p + bodyLen;
                        if ((flags & 0x10) != 0)
                        {
                            int extLen = (_rbuf[p] & 0xFF)
                                | ((_rbuf[p + 1] & 0xFF) << 8);
                            if (extLen < 2 || extLen > bodyLen)
                            {
                                CloseQuietly();
                                throw new ProtocolException("ext_len invalid");
                            }
                            p += extLen;
                        }
                        while (p < end)
                        {
                            if (p + 8 > end)
                            {
                                CloseQuietly();
                                throw new ProtocolException("slot truncated");
                            }
                            int stype = _rbuf[p] & 0xFF;
                            int sflags = _rbuf[p + 1] & 0xFF;
                            int sbody = U32Le(_rbuf, p + 4);
                            int sidLen = (sflags & 0x02) != 0 ? 4 : 0;
                            int slotTotal = 8 + sidLen + sbody;
                            if (sbody < 0 || p + slotTotal > end)
                            {
                                CloseQuietly();
                                throw new ProtocolException("slot overrun");
                            }
                            if (sflags == 0 && stype <= 0x04)
                            {
                                int bp = p + 8;
                                switch (stype)
                                {
                                    case 0x00: results.Add(true); break;
                                    case 0x01:
                                    {
                                        var v = new byte[sbody];
                                        Array.Copy(_rbuf, bp, v, 0, sbody);
                                        results.Add(v);
                                        break;
                                    }
                                    case 0x02:
                                        if (sbody != 8)
                                        {
                                            CloseQuietly();
                                            throw new ProtocolException("INT body != 8");
                                        }
                                        results.Add(I64Le(_rbuf, bp));
                                        break;
                                    case 0x03:
                                        if (sbody != 1 || _rbuf[bp] > 1)
                                        {
                                            CloseQuietly();
                                            throw new ProtocolException("BOOL body invalid");
                                        }
                                        results.Add(_rbuf[bp] == 1);
                                        break;
                                    default: results.Add(null); break;
                                }
                            }
                            else
                            {
                                var slot = Codec.ParseFrame(_rbuf, p,
                                    slotTotal, Codec.MaxFrameBody,
                                    out int consumed);
                                if (slot.Type == 0x09)
                                    throw new ProtocolException(
                                        "nested BATCH_REPLY");
                                results.Add(Codec.DecodeReply(slot, false, false));
                            }
                            p += slotTotal;
                        }
                        _roff = end;
                        if (_roff == _rlen) { _roff = 0; _rlen = 0; }
                        if ((flags & 0x04) == 0) break; // MORE (spec 16)
                        continue;
                    }
                }
                try
                {
                    SetReceiveTimeoutCached(_opts.TimeoutMs);
                    int n = ReadSome();
                    if (n <= 0)
                    {
                        CloseQuietly();
                        throw new IoException("connection closed by server",
                                              ExecutionState.MaybeCommitted);
                    }
                    _rlen += n;
                }
                catch (Exception e) when (IsTimeout(e))
                {
                    CloseQuietly();
                    throw new TimeoutException("read timeout",
                                               ExecutionState.MaybeCommitted);
                }
                catch (BeatV2Exception) { throw; }
                catch (Exception e)
                {
                    CloseQuietly();
                    throw new IoException("read: " + e.Message,
                                          ExecutionState.MaybeCommitted);
                }
            }
            if (results.Count != expectedCount)
                throw new ProtocolException("BATCH_REPLY slots "
                    + results.Count + " != non-quiet ops " + expectedCount);
            return results;
        }

        // Prepared wire for a reused Cmd list of hot ops (get/set/
        // incr/del, no per-op options); null when generic path.
        private byte[] PreparedWire(IList<Cmd> cmds, bool batch)
        {
            if (ReferenceEquals(_prepCmds, cmds) && _prepCmdSnapshot != null
                    && _prepCmdSnapshot.Length == cmds.Count)
            {
                bool same = true;
                for (int i = 0; i < cmds.Count; i++)
                    if (!ReferenceEquals(_prepCmdSnapshot[i], cmds[i]))
                    { same = false; break; }
                if (same)
                {
                    byte[] w = batch ? _prepBatchWire : _prepPipeWire;
                    if (w != null) return w;
                }
            }
            int total = 0;
            var frames = new byte[cmds.Count][];
            for (int i = 0; i < cmds.Count; i++)
            {
                var c = cmds[i];
                if (c.Opts != OpOptions.None) return null;
                byte[] f;
                switch (c.Name)
                {
                    case "get":
                        f = Codec.FrameBytes(Codec.Op.Get,
                            CheckKey(c.Args[0]), new byte[0]); break;
                    case "del":
                        f = Codec.FrameBytes(Codec.Op.Del,
                            CheckKey(c.Args[0]), new byte[0]); break;
                    case "incr":
                        f = Codec.FrameBytes(Codec.Op.Incr,
                            CheckKey(c.Args[0]), new byte[0]); break;
                    case "set":
                        f = Codec.FrameBytes(Codec.Op.Set,
                            CheckKey(c.Args[0]), CheckValue(c.Args[1])); break;
                    default: return null;
                }
                frames[i] = f;
                total += f.Length;
            }
            var pipe = new byte[total];
            int off = 0;
            foreach (var f in frames)
            {
                Array.Copy(f, 0, pipe, off, f.Length);
                off += f.Length;
            }
            byte[] batchWire = Codec.FrameBytes(Codec.Op.Batch,
                                                new byte[0], pipe);
            _prepCmds = cmds;
            _prepCmdSnapshot = new Cmd[cmds.Count];
            for (int i = 0; i < cmds.Count; i++)
                _prepCmdSnapshot[i] = cmds[i];
            _prepPipeWire = pipe;
            _prepBatchWire = batchWire;
            return batch ? batchWire : pipe;
        }

        // ---- async twins ----

        public ValueTask<byte[]> GetAsync(string key) =>
            new ValueTask<byte[]>(Task.Run(() => Get(key)));

        public ValueTask SetAsync(string key, byte[] value) =>
            new ValueTask(Task.Run(() => Set(key, value)));

        public ValueTask<long> IncrAsync(string key) =>
            new ValueTask<long>(Task.Run(() => Incr(key)));

        public ValueTask<List<object>> PipelineAsync(IList<Cmd> cmds) =>
            new ValueTask<List<object>>(Task.Run(() => Pipeline(cmds)));

        public ValueTask<List<object>> BatchAsync(IList<Cmd> cmds) =>
            new ValueTask<List<object>>(Task.Run(() => Batch(cmds)));

        // ---- v1 fallback adapter (common ops only) ----

        private object V1Call(OpName op, object[] a)
        {
            try
            {
                switch (op)
                {
                    case OpName.Ping:
                        _v1.PingAsync().AsTask().GetAwaiter().GetResult();
                        return true;
                    case OpName.Get:
                    {
                        string v = _v1.GetAsync((string)a[0]).AsTask()
                            .GetAwaiter().GetResult();
                        return v == null ? null : Encoding.UTF8.GetBytes(v);
                    }
                    case OpName.Set:
                        _v1.SetAsync((string)a[0],
                            Encoding.UTF8.GetString(ToBytes(a[1])))
                            .AsTask().GetAwaiter().GetResult();
                        return true;
                    case OpName.Del:
                        return _v1.DelAsync((string)a[0]).AsTask()
                            .GetAwaiter().GetResult() ? 1L : 0L;
                    case OpName.Incr:
                        return _v1.IncrAsync((string)a[0]).AsTask()
                            .GetAwaiter().GetResult();
                    case OpName.IncrBy:
                        return _v1.IncrByAsync((string)a[0],
                            Convert.ToInt64(a[1])).AsTask()
                            .GetAwaiter().GetResult();
                    case OpName.AddSet:
                        _v1.AddSetAsync((string)a[0], (string)a[1]).AsTask()
                            .GetAwaiter().GetResult();
                        return 1L;
                    case OpName.HasSet:
                        return _v1.HasSetAsync((string)a[0], (string)a[1])
                            .AsTask().GetAwaiter().GetResult();
                    case OpName.Card:
                        return _v1.CardAsync((string)a[0]).AsTask()
                            .GetAwaiter().GetResult();
                    case OpName.Members:
                    {
                        string[] ms = _v1.MembersAsync((string)a[0]).AsTask()
                            .GetAwaiter().GetResult();
                        var items = new List<object>();
                        foreach (string m in ms) items.Add(Encoding.UTF8.GetBytes(m));
                        return new CursorPage { NextCursor = 0, Items = items };
                    }
                    case OpName.Publish:
                        return _v1.PublishAsync((string)a[0],
                            Encoding.UTF8.GetString(ToBytes(a[1]))).AsTask()
                            .GetAwaiter().GetResult();
                    default:
                        throw new InvalidException(
                            op + " unavailable on v1 fallback connection");
                }
            }
            catch (BeatV2Exception) { throw; }
            catch (Exception e)
            {
                throw new IoException(e.Message, ExecutionState.MaybeCommitted);
            }
        }
    }

    /// <summary>Bounded pool, exclusive checkout. Never retries ops.
    /// Hot path is a lock-free queue + semaphore (no Monitor
    /// wait/pulse convoy under many waiters); direct ops borrow
    /// without a delegate allocation.</summary>
    public sealed class Pool : IDisposable
    {
        private readonly Options _opts;
        private readonly int _size;
        private readonly int _acquireTimeoutMs;
        private readonly ConcurrentQueue<Client> _idle =
            new ConcurrentQueue<Client>();
        private readonly SemaphoreSlim _slots;
        private int _created;
        private volatile bool _closed;

        public Pool(Options opts, int size, int acquireTimeoutMs = 5000)
        {
            _opts = opts;
            _size = size;
            _acquireTimeoutMs = acquireTimeoutMs;
            _slots = new SemaphoreSlim(size, size);
        }

        public Client Checkout()
        {
            if (_closed) throw new ClosedException("pool closed");
            if (!_slots.Wait(_acquireTimeoutMs))
                throw new TimeoutException("pool acquire timeout",
                                           ExecutionState.NotExecuted);
            if (_closed)
            {
                _slots.Release();
                throw new ClosedException("pool closed");
            }
            if (_idle.TryDequeue(out var c))
            {
                if (!c.IsClosed) return c;
                c.Dispose();
                Interlocked.Decrement(ref _created);
            }
            try
            {
                var fresh = Client.Connect(_opts);
                Interlocked.Increment(ref _created);
                return fresh;
            }
            catch (Exception)
            {
                _slots.Release();
                throw;
            }
        }

        public void Checkin(Client c)
        {
            if (_closed || c.IsClosed)
            {
                Interlocked.Decrement(ref _created);
                c.Dispose();
            }
            else _idle.Enqueue(c);
            _slots.Release();
        }

        public T WithClient<T>(Func<Client, T> fn)
        {
            var c = Checkout();
            try { return fn(c); }
            finally { Checkin(c); }
        }

        // Direct ops: checkout + op + checkin, no closure.
        public byte[] Get(string key)
        {
            var c = Checkout();
            try { return c.Get(key); } finally { Checkin(c); }
        }
        public void Set(string key, byte[] value)
        {
            var c = Checkout();
            try { c.Set(key, value); } finally { Checkin(c); }
        }
        public long Incr(string key)
        {
            var c = Checkout();
            try { return c.Incr(key); } finally { Checkin(c); }
        }
        public long Publish(string channel, byte[] message)
        {
            var c = Checkout();
            try { return c.Publish(channel, message); }
            finally { Checkin(c); }
        }

        public void Dispose()
        {
            _closed = true;
            while (_idle.TryDequeue(out var c))
            {
                Interlocked.Decrement(ref _created);
                c.Dispose();
            }
        }
    }
}
