using System;
using System.Collections.Generic;

namespace Beat
{
    internal enum CmdKind
    {
        Ping, Set, Get, Del, Incr, IncrBy, Decr,
        AddSet, HasSet, DelSet, Card, Members,
        Expire, Ttl, Publish, Generic,
    }

    /// <summary>One pipelined command's outcome, in request order.</summary>
    public struct BeatResult
    {
        public bool Ok { get; internal set; }
        /// <summary>Integer replies (counters, DEL/HASSET 1/0, TTL, PUBLISH count, CARD).</summary>
        public long Int { get; internal set; }
        /// <summary>Bulk/status replies (GET value, "OK", "PONG"); null for GET miss.</summary>
        public string? Value { get; internal set; }
        /// <summary>MEMBERS items.</summary>
        public string[]? Members { get; internal set; }
        /// <summary>Per-command failure (server -ERR, or IO for the tail of a broken pipeline).</summary>
        public BeatException? Error { get; internal set; }

        internal static BeatResult Fail(BeatException ex) =>
            new BeatResult { Ok = false, Error = ex };
    }

    /// <summary>A single command for <see cref="BeatClient.PipelineAsync(IReadOnlyList{BeatCommand}, System.Threading.CancellationToken)"/>.</summary>
    public readonly struct BeatCommand
    {
        internal CmdKind Kind { get; }
        internal string? A { get; }
        internal string? B { get; }
        internal long Num { get; }
        internal string[]? Args { get; }

        private BeatCommand(CmdKind kind, string? a, string? b, long num, string[]? args)
        {
            Kind = kind; A = a; B = b; Num = num; Args = args;
        }

        public static BeatCommand Ping() => new BeatCommand(CmdKind.Ping, null, null, 0, null);
        public static BeatCommand Set(string key, string value) => new BeatCommand(CmdKind.Set, key, value, 0, null);
        public static BeatCommand Get(string key) => new BeatCommand(CmdKind.Get, key, null, 0, null);
        public static BeatCommand Del(string key) => new BeatCommand(CmdKind.Del, key, null, 0, null);
        public static BeatCommand Incr(string key) => new BeatCommand(CmdKind.Incr, key, null, 0, null);
        public static BeatCommand IncrBy(string key, long delta) => new BeatCommand(CmdKind.IncrBy, key, null, delta, null);
        public static BeatCommand Decr(string key) => new BeatCommand(CmdKind.Decr, key, null, 0, null);
        public static BeatCommand AddSet(string key, string member) => new BeatCommand(CmdKind.AddSet, key, member, 0, null);
        public static BeatCommand HasSet(string key, string member) => new BeatCommand(CmdKind.HasSet, key, member, 0, null);
        public static BeatCommand DelSet(string key, string member) => new BeatCommand(CmdKind.DelSet, key, member, 0, null);
        public static BeatCommand Card(string key) => new BeatCommand(CmdKind.Card, key, null, 0, null);
        public static BeatCommand Members(string key) => new BeatCommand(CmdKind.Members, key, null, 0, null);
        public static BeatCommand Expire(string key, long seconds) => new BeatCommand(CmdKind.Expire, key, null, seconds, null);
        public static BeatCommand Ttl(string key) => new BeatCommand(CmdKind.Ttl, key, null, 0, null);
        public static BeatCommand Publish(string channel, string message) => new BeatCommand(CmdKind.Publish, channel, message, 0, null);
        /// <summary>Any protocol verb, parsed generically.</summary>
        public static BeatCommand Generic(string name, params string[] args) =>
            new BeatCommand(CmdKind.Generic, name, null, 0, args ?? Array.Empty<string>());
    }

    internal static class Wire
    {
        public const int MaxToken = 256;
        public const int MaxValue = 4096;

        // Validate + ASCII-copy a token into dst at pos. Throws
        // InvalidToken before anything is sent.
        public static int WriteToken(byte[] dst, int pos, string? token, int max, string what)
        {
            if (token == null || token.Length == 0 || token.Length > max)
                throw BeatException.InvalidToken(what + " length");
            for (int i = 0; i < token.Length; i++)
            {
                char c = token[i];
                if (c < 0x21 || c > 0x7e)
                    throw BeatException.InvalidToken(what);
                dst[pos++] = (byte)c;
            }
            return pos;
        }

        public static void ValidateToken(string? token, int max, string what)
        {
            if (token == null || token.Length == 0 || token.Length > max)
                throw BeatException.InvalidToken(what + " length");
            for (int i = 0; i < token.Length; i++)
            {
                char c = token[i];
                if (c < 0x21 || c > 0x7e)
                    throw BeatException.InvalidToken(what);
            }
        }

        public static int WriteAscii(byte[] dst, int pos, string s)
        {
            for (int i = 0; i < s.Length; i++) dst[pos++] = (byte)s[i];
            return pos;
        }

        public static int WriteInt64(byte[] dst, int pos, long v)
        {
            if (v == 0) { dst[pos++] = (byte)'0'; return pos; }
            if (v < 0) { dst[pos++] = (byte)'-'; v = -v; }
            Span<byte> tmp = stackalloc byte[19];
            int n = 0;
            while (v > 0) { tmp[n++] = (byte)('0' + (int)(v % 10)); v /= 10; }
            while (n > 0) dst[pos++] = tmp[--n];
            return pos;
        }

        // Upper bound on a built line for buffer sizing.
        public static int LineCapacity(CmdKind kind, string? a, string? b, string[]? args)
        {
            int cap = 32 + (a?.Length ?? 0) + (b?.Length ?? 0);
            if (args != null)
                foreach (var s in args) cap += 1 + (s?.Length ?? 0);
            return cap;
        }

        // Build one command line (with \n) into dst; returns length.
        // dst must have LineCapacity room. Validates every token.
        public static int BuildLineAt(byte[] dst, int offset, CmdKind kind, string? a, string? b, long num, string[]? args)
        {
            int p = offset;
            switch (kind)
            {
                case CmdKind.Ping:
                    p = WriteAscii(dst, p, "PING\n");
                    break;
                case CmdKind.Set:
                    p = WriteAscii(dst, p, "SET ");
                    p = WriteToken(dst, p, a, MaxToken, "key");
                    dst[p++] = (byte)' ';
                    p = WriteToken(dst, p, b, MaxValue, "value");
                    dst[p++] = (byte)'\n';
                    break;
                case CmdKind.Get: p = One(dst, p, "GET ", a); break;
                case CmdKind.Del: p = One(dst, p, "DEL ", a); break;
                case CmdKind.Incr: p = One(dst, p, "INCR ", a); break;
                case CmdKind.Decr: p = One(dst, p, "DECR ", a); break;
                case CmdKind.Card: p = One(dst, p, "CARD ", a); break;
                case CmdKind.Members: p = One(dst, p, "MEMBERS ", a); break;
                case CmdKind.Ttl: p = One(dst, p, "TTL ", a); break;
                case CmdKind.IncrBy:
                    p = WriteAscii(dst, p, "INCRBY ");
                    p = WriteToken(dst, p, a, MaxToken, "key");
                    dst[p++] = (byte)' ';
                    p = WriteInt64(dst, p, num);
                    dst[p++] = (byte)'\n';
                    break;
                case CmdKind.Expire:
                    if (num < 0 || num > int.MaxValue)
                        throw BeatException.InvalidToken("expire seconds range");
                    p = WriteAscii(dst, p, "EXPIRE ");
                    p = WriteToken(dst, p, a, MaxToken, "key");
                    dst[p++] = (byte)' ';
                    p = WriteInt64(dst, p, num);
                    dst[p++] = (byte)'\n';
                    break;
                case CmdKind.AddSet: p = Two(dst, p, "ADDSET ", a, b, MaxToken); break;
                case CmdKind.HasSet: p = Two(dst, p, "HASSET ", a, b, MaxToken); break;
                case CmdKind.DelSet: p = Two(dst, p, "DELSET ", a, b, MaxToken); break;
                case CmdKind.Publish: p = Two(dst, p, "PUBLISH ", a, b, MaxValue); break;
                case CmdKind.Generic:
                {
                    ValidateToken(a, MaxToken, "command name");
                    p = WriteAscii(dst, p, a!);
                    if (args != null)
                    {
                        for (int i = 0; i < args.Length; i++)
                        {
                            dst[p++] = (byte)' ';
                            int max = (a == "SET" || a == "PUBLISH") && i == args.Length - 1
                                ? MaxValue : MaxToken;
                            p = WriteToken(dst, p, args[i], max, "argument");
                        }
                    }
                    dst[p++] = (byte)'\n';
                    break;
                }
                default:
                    throw new ArgumentOutOfRangeException(nameof(kind));
            }
            return p - offset;
        }

        private static int One(byte[] dst, int p, string verb, string? key)
        {
            p = WriteAscii(dst, p, verb);
            p = WriteToken(dst, p, key, MaxToken, "key");
            dst[p++] = (byte)'\n';
            return p;
        }

        private static int Two(byte[] dst, int p, string verb, string? a, string? b, int bMax)
        {
            p = WriteAscii(dst, p, verb);
            p = WriteToken(dst, p, a, MaxToken, "key/channel");
            dst[p++] = (byte)' ';
            p = WriteToken(dst, p, b, bMax, "member/message");
            dst[p++] = (byte)'\n';
            return p;
        }

        // Expected reply prefix per command kind ('\0' = any).
        public static char ExpectedPrefix(CmdKind kind)
        {
            switch (kind)
            {
                case CmdKind.Ping:
                case CmdKind.Set:
                case CmdKind.AddSet:
                    return '+';
                case CmdKind.Get:
                    return '$';
                case CmdKind.Members:
                    return '*';
                case CmdKind.Generic:
                    return '\0';
                default:
                    return ':';
            }
        }

        public static bool WantString(CmdKind kind) =>
            kind == CmdKind.Get || kind == CmdKind.Generic;
    }

    /// <summary>
    /// Reusable pipeline builder: commands are validated and encoded
    /// once, so repeating the same pipeline costs one write + N reply
    /// parses and zero building. Not thread-safe; reuse freely on one
    /// client (or build one per worker).
    /// </summary>
    public sealed class BeatBatch
    {
        private byte[] _buf = new byte[512];
        private int _len;
        private CmdKind[] _kinds = new CmdKind[16];

        public int Count { get; private set; }

        internal ReadOnlyMemory<byte> Bytes => new ReadOnlyMemory<byte>(_buf, 0, _len);
        internal CmdKind KindAt(int i) => _kinds[i];

        public BeatBatch Clear()
        {
            Count = 0;
            _len = 0;
            return this;
        }

        private BeatBatch Add(CmdKind kind, string? a, string? b, long num, string[]? args)
        {
            int need = Wire.LineCapacity(kind, a, b, args);
            if (_len + need > _buf.Length)
            {
                var bigger = new byte[Math.Max(_buf.Length * 2, _len + need)];
                Buffer.BlockCopy(_buf, 0, bigger, 0, _len);
                _buf = bigger;
            }
            // Build into a scratch tail; on InvalidToken nothing is
            // appended (the batch stays as it was, nothing sent).
            int written = Wire.BuildLineAt(_buf, _len, kind, a, b, num, args);
            _len += written;
            if (Count == _kinds.Length)
                Array.Resize(ref _kinds, _kinds.Length * 2);
            _kinds[Count++] = kind;
            return this;
        }

        public BeatBatch Ping() => Add(CmdKind.Ping, null, null, 0, null);
        public BeatBatch Set(string key, string value) => Add(CmdKind.Set, key, value, 0, null);
        public BeatBatch Get(string key) => Add(CmdKind.Get, key, null, 0, null);
        public BeatBatch Del(string key) => Add(CmdKind.Del, key, null, 0, null);
        public BeatBatch Incr(string key) => Add(CmdKind.Incr, key, null, 0, null);
        public BeatBatch IncrBy(string key, long delta) => Add(CmdKind.IncrBy, key, null, delta, null);
        public BeatBatch Decr(string key) => Add(CmdKind.Decr, key, null, 0, null);
        public BeatBatch AddSet(string key, string member) => Add(CmdKind.AddSet, key, member, 0, null);
        public BeatBatch HasSet(string key, string member) => Add(CmdKind.HasSet, key, member, 0, null);
        public BeatBatch DelSet(string key, string member) => Add(CmdKind.DelSet, key, member, 0, null);
        public BeatBatch Card(string key) => Add(CmdKind.Card, key, null, 0, null);
        public BeatBatch Members(string key) => Add(CmdKind.Members, key, null, 0, null);
        public BeatBatch Expire(string key, long seconds) => Add(CmdKind.Expire, key, null, seconds, null);
        public BeatBatch Ttl(string key) => Add(CmdKind.Ttl, key, null, 0, null);
        public BeatBatch Publish(string channel, string message) => Add(CmdKind.Publish, channel, message, 0, null);
        public BeatBatch Generic(string name, params string[] args) =>
            Add(CmdKind.Generic, name, null, 0, args ?? Array.Empty<string>());
        public BeatBatch Add(BeatCommand cmd) => Add(cmd.Kind, cmd.A, cmd.B, cmd.Num, cmd.Args);
    }
}
