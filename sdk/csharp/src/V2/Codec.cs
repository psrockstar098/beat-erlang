using System;
using System.Collections.Generic;
using System.Text;

namespace Beat.V2
{
    /// <summary>Per-operation options (spec 5, 14, 18, 19, 20).</summary>
    public sealed class OpOptions
    {
        public bool? Quiet { get; set; }
        /// <summary>0 APPLIED_MEMORY, 1 WAL_BUFFERED, 2 WAL_WRITTEN, 3 WAL_FSYNCED.</summary>
        public int? Durability { get; set; }
        public int? DeadlineMs { get; set; }
        /// <summary>16 bytes, single-key/single-shard W ops only (spec 18).</summary>
        public byte[] IdempotencyKey { get; set; }
        public byte[] TraceId { get; set; }

        public static readonly OpOptions None = new OpOptions();
        public static OpOptions QuietOp() => new OpOptions { Quiet = true };
        public static OpOptions WithDurability(int level) =>
            new OpOptions { Durability = level };
    }

    /// <summary>Connection options. AUTH refused on plaintext unless
    /// AllowInsecureAuth (spec 23); v1 fallback only when FallbackV1
    /// (spec 6, never silent, never with an auth token).</summary>
    public sealed class Options
    {
        public string Host { get; set; } = "127.0.0.1";
        public int Port { get; set; } = 5555;
        public int TimeoutMs { get; set; } = 5000;
        public int HelloTimeoutMs { get; set; } = 0; // 0 = TimeoutMs
        public BeatTlsOptions Tls { get; set; }
        public bool FallbackV1 { get; set; }
        public string AuthToken { get; set; }
        public bool AllowInsecureAuth { get; set; }
        public byte[] ClientId { get; set; }
        public string ClientName { get; set; }
        public int FeaturesRequired { get; set; }
        public Action<Push> OnPush { get; set; }

        public static Options Addr(string addr)
        {
            int i = addr.LastIndexOf(':');
            if (i <= 0 || i == addr.Length - 1)
                throw new ArgumentException("addr must be host:port, got: " + addr);
            string host = addr.Substring(0, i);
            if (host.StartsWith("[") && host.EndsWith("]"))
                host = host.Substring(1, host.Length - 2);
            return new Options { Host = host, Port = int.Parse(addr.Substring(i + 1)) };
        }
    }

    public sealed class Push
    {
        public byte[] Channel { get; set; }
        public byte[] Pattern { get; set; }
        public ulong Seq { get; set; }
        public ulong Epoch { get; set; }
        public byte[] Payload { get; set; }
    }

    public sealed class Hello
    {
        public int Proto { get; set; }
        public int Features { get; set; }
        public int MaxKey { get; set; }
        public int MaxValue { get; set; }
        public int MaxFrameBody { get; set; }
        public int MaxBatchOps { get; set; }
        public int MaxInflightFrames { get; set; }
        public int MaxInflightBytes { get; set; }
        public int MaxPushPayload { get; set; }
        public int DefaultDurability { get; set; }
        public int MaxDurability { get; set; }
        public bool AuthRequired { get; set; }
        public ulong ServerEpoch { get; set; }
        public int IdempotencyWindowMs { get; set; }
        public string NodeId { get; set; }
        public string ServerVersion { get; set; }
        public int MaxFrameBodyToServer { get; set; }
        public int MaxValueToServer { get; set; }

        public bool Feature(int bit) => (Features & bit) != 0;
    }

    public sealed class CursorPage
    {
        public ulong NextCursor { get; set; }
        public List<object> Items { get; set; }
    }

    /// <summary>
    /// BEAT v2.2.1 wire codec (spec 3, 14, 15, 16, 21, 22): 8-byte
    /// little-endian header, HAS_ID bit1, HAS_EXT bit4, QUIET/BATCH/
    /// PUSH. No compression, no QUIC in v2. Manual LE helpers keep
    /// netstandard2.1 zero-dependency (no System.Memory package).
    /// </summary>
    public static class Codec
    {
        public const int MaxValue = 1048576;
        public const int MaxFrameBody = 16777216;
        public const int MaxKey = 1024;

        public static class Op
        {
            public const int Hello = 0x00, Ping = 0x01, Get = 0x02,
                Set = 0x03, Del = 0x04, Incr = 0x05, IncrBy = 0x06,
                DecrBy = 0x07, SetCtr = 0x08, AddSet = 0x09, DelSet = 0x0A,
                HasSet = 0x0B, Card = 0x0C, Members = 0x0D, Expire = 0x0E,
                Ttl = 0x0F, SetEx = 0x10, AddSetEx = 0x11, Publish = 0x12,
                Subscribe = 0x13, PSubscribe = 0x14, Unsubscribe = 0x15,
                Channels = 0x16, Batch = 0x17, Stats = 0x18, Auth = 0x19,
                Quit = 0x1A, Cancel = 0x1B, HSet = 0x20, HGet = 0x21,
                HDel = 0x22, HGetAll = 0x23, HLen = 0x24, HIncrBy = 0x25,
                Scan = 0x26, MGet = 0x27, MSet = 0x28;
        }

        public static class Feature
        {
            public const int Batch = 1, PushSameConn = 1 << 1,
                Quiet = 1 << 2, HasId = 1 << 3, Deadline = 1 << 4,
                Idempotency = 1 << 5, DurabilityLevels = 1 << 6,
                Auth = 1 << 7, HashOps = 1 << 8, MGetMSet = 1 << 9;
            public const int All = 0x3FF;
        }

        public sealed class Frame
        {
            public int Type { get; set; }
            public int Flags { get; set; }
            public int Hint { get; set; }
            public uint? Id { get; set; }
            public Dictionary<string, object> Ext { get; set; }
            public byte[] Body { get; set; }
        }

        // ---- little-endian helpers ----
        public static void PutU16(byte[] b, int off, int v)
        {
            b[off] = (byte)v;
            b[off + 1] = (byte)(v >> 8);
        }

        public static void PutU32(byte[] b, int off, uint v)
        {
            b[off] = (byte)v;
            b[off + 1] = (byte)(v >> 8);
            b[off + 2] = (byte)(v >> 16);
            b[off + 3] = (byte)(v >> 24);
        }

        public static void PutI64(byte[] b, int off, long v)
        {
            for (int i = 0; i < 8; i++) b[off + i] = (byte)(v >> (8 * i));
        }

        public static void PutU64(byte[] b, int off, ulong v)
        {
            for (int i = 0; i < 8; i++) b[off + i] = (byte)(v >> (8 * i));
        }

        public static int GetU16(byte[] b, int off) => b[off] | (b[off + 1] << 8);

        public static uint GetU32(byte[] b, int off) =>
            (uint)(b[off] | (b[off + 1] << 8) | (b[off + 2] << 16) | (b[off + 3] << 24));

        public static long GetI64(byte[] b, int off)
        {
            long v = 0;
            for (int i = 7; i >= 0; i--) v = (v << 8) | b[off + i];
            return v;
        }

        public static ulong GetU64(byte[] b, int off)
        {
            ulong v = 0;
            for (int i = 7; i >= 0; i--) v = (v << 8) | b[off + i];
            return v;
        }

        public static byte[] Tlv(int type, byte[] val)
        {
            var b = new byte[3 + val.Length];
            b[0] = (byte)type;
            PutU16(b, 1, val.Length);
            Array.Copy(val, 0, b, 3, val.Length);
            return b;
        }

        public static byte[] ExtBlock(OpOptions o)
        {
            if (o == null) return null;
            var tlvs = new List<byte[]>();
            if (o.Durability.HasValue)
                tlvs.Add(Tlv(0x01, new[] { (byte)o.Durability.Value }));
            if (o.DeadlineMs.HasValue)
            {
                var v = new byte[4];
                PutU32(v, 0, (uint)o.DeadlineMs.Value);
                tlvs.Add(Tlv(0x02, v));
            }
            if (o.IdempotencyKey != null) tlvs.Add(Tlv(0x03, o.IdempotencyKey));
            if (o.TraceId != null) tlvs.Add(Tlv(0x04, o.TraceId));
            if (tlvs.Count == 0) return null;
            int len = 2;
            foreach (var t in tlvs) len += t.Length;
            var b = new byte[len];
            PutU16(b, 0, len);
            int off = 2;
            foreach (var t in tlvs)
            {
                Array.Copy(t, 0, b, off, t.Length);
                off += t.Length;
            }
            return b;
        }

        public static byte[] FrameBytes(int op, byte[] key, byte[] args) =>
            FrameBytes(op, key, args, false, null, null);

        public static byte[] FrameBytes(int op, byte[] key, byte[] args,
                                        bool quiet, byte[] ext, uint? id)
        {
            int extLen = ext == null ? 0 : ext.Length;
            int bodyLen = extLen + key.Length + args.Length;
            int flags = (quiet ? 0x01 : 0) | (id.HasValue ? 0x02 : 0)
                | (op == Op.Batch ? 0x04 : 0) | (ext != null ? 0x10 : 0);
            var b = new byte[8 + (id.HasValue ? 4 : 0) + bodyLen];
            b[0] = (byte)op;
            b[1] = (byte)flags;
            PutU16(b, 2, key.Length);
            PutU32(b, 4, (uint)bodyLen);
            int off = 8;
            if (id.HasValue) { PutU32(b, off, id.Value); off += 4; }
            if (ext != null) { Array.Copy(ext, 0, b, off, ext.Length); off += ext.Length; }
            Array.Copy(key, 0, b, off, key.Length); off += key.Length;
            Array.Copy(args, 0, b, off, args.Length);
            return b;
        }

        public static byte[] HelloBody(Options o)
        {
            var tlvs = new List<byte[]>();
            if (o.ClientName != null)
                tlvs.Add(Tlv(0x01, Encoding.UTF8.GetBytes(o.ClientName)));
            tlvs.Add(Tlv(0x02, Encoding.UTF8.GetBytes("beat-csharp")));
            tlvs.Add(Tlv(0x03, Encoding.UTF8.GetBytes("2.2.1")));
            int len = 40;
            foreach (var t in tlvs) len += t.Length;
            var b = new byte[len];
            PutU16(b, 0, 2);
            PutU16(b, 2, 2);
            PutU32(b, 4, (uint)Feature.All);
            PutU32(b, 8, (uint)o.FeaturesRequired);
            PutU32(b, 12, (uint)MaxFrameBody);
            PutU32(b, 16, (uint)MaxValue);
            PutU32(b, 20, 262144);
            if (o.ClientId != null)
                Array.Copy(o.ClientId, 0, b, 24, Math.Min(16, o.ClientId.Length));
            int off = 40;
            foreach (var t in tlvs)
            {
                Array.Copy(t, 0, b, off, t.Length);
                off += t.Length;
            }
            return b;
        }

        /// <summary>Parse one frame; null when incomplete. Header is
        /// validated before body_len is trusted (spec 3.1).</summary>
        public static Frame ParseFrame(byte[] buf, int off, int len,
                                       int maxBody, out int consumed)
        {
            consumed = 0;
            if (len < 8) return null;
            int type = buf[off];
            int flags = buf[off + 1];
            int hint = GetU16(buf, off + 2);
            uint bodyLenU = GetU32(buf, off + 4);
            if ((flags & 0xE8) != 0)
                throw new ProtocolException("reserved flag bits set: " + flags);
            if (bodyLenU > (uint)maxBody)
                throw new ProtocolException("body_len " + bodyLenU + " > cap " + maxBody);
            int bodyLen = (int)bodyLenU;
            int idLen = (flags & 0x02) != 0 ? 4 : 0;
            int total = 8 + idLen + bodyLen;
            if (len < total) return null;
            consumed = total;
            uint? id = idLen == 4 ? GetU32(buf, off + 8) : (uint?)null;
            int bodyOff = off + 8 + idLen;
            Dictionary<string, object> ext = null;
            if ((flags & 0x10) != 0)
            {
                if (bodyLen < 2) throw new ProtocolException("ext truncated");
                int extLen = GetU16(buf, bodyOff);
                if (extLen < 2 || extLen > bodyLen)
                    throw new ProtocolException("ext_len invalid: " + extLen);
                ext = ParseExt(buf, bodyOff + 2, extLen - 2);
                bodyOff += extLen;
                bodyLen -= extLen;
            }
            var body = new byte[bodyLen];
            Array.Copy(buf, bodyOff, body, 0, bodyLen);
            return new Frame
            {
                Type = type, Flags = flags, Hint = hint, Id = id,
                Ext = ext, Body = body,
            };
        }

        static Dictionary<string, object> ParseExt(byte[] buf, int off, int len)
        {
            var outMap = new Dictionary<string, object>();
            int end = off + len;
            while (off < end)
            {
                if (off + 3 > end) throw new ProtocolException("ext TLV truncated");
                int type = buf[off];
                int vlen = GetU16(buf, off + 1);
                off += 3;
                if (off + vlen > end) throw new ProtocolException("ext TLV overrun");
                switch (type)
                {
                    case 0x41: outMap["durability_achieved"] = (int)buf[off]; break;
                    case 0x42: outMap["applied_count"] = (int)GetU32(buf, off); break;
                    case 0x43: outMap["deduped"] = buf[off] == 1; break;
                    case 0x44: outMap["server_epoch"] = GetU64(buf, off); break;
                    case 0x45:
                        var bm = new byte[vlen];
                        Array.Copy(buf, off, bm, 0, vlen);
                        outMap["outcome_bitmap"] = bm;
                        break;
                    default:
                        if (type >= 0x80)
                            throw new ProtocolException("critical unknown ext " + type);
                        break; // optional unknown: skip (spec 14)
                }
                off += vlen;
            }
            return outMap;
        }

        public static Hello ParseHelloReply(byte[] body)
        {
            if (body.Length < 50) throw new ProtocolException("HELLO reply < 50 bytes");
            var h = new Hello
            {
                Proto = GetU16(body, 0),
                Features = (int)GetU32(body, 2),
                MaxKey = (int)GetU32(body, 6),
                MaxValue = (int)GetU32(body, 10),
                MaxFrameBody = (int)GetU32(body, 14),
                MaxBatchOps = (int)GetU32(body, 18),
                MaxInflightFrames = (int)GetU32(body, 22),
                MaxInflightBytes = (int)GetU32(body, 26),
                MaxPushPayload = (int)GetU32(body, 30),
                DefaultDurability = body[34],
                MaxDurability = body[35],
                AuthRequired = body[36] == 1,
                ServerEpoch = GetU64(body, 38),
                IdempotencyWindowMs = (int)GetU32(body, 46),
                MaxFrameBodyToServer = MaxFrameBody,
                MaxValueToServer = MaxValue,
            };
            int off = 50;
            while (off < body.Length)
            {
                if (off + 3 > body.Length)
                    throw new ProtocolException("HELLO TLV truncated");
                int type = body[off];
                int vlen = GetU16(body, off + 1);
                off += 3;
                if (off + vlen > body.Length)
                    throw new ProtocolException("HELLO TLV overrun");
                switch (type)
                {
                    case 0x41:
                        h.NodeId = Encoding.UTF8.GetString(body, off, vlen);
                        break;
                    case 0x42:
                        h.ServerVersion = Encoding.UTF8.GetString(body, off, vlen);
                        break;
                    case 0x43: h.MaxFrameBodyToServer = (int)GetU32(body, off); break;
                    case 0x44: h.MaxValueToServer = (int)GetU32(body, off); break;
                    default: break; // unknown: skip (spec 15)
                }
                off += vlen;
            }
            return h;
        }

        /// <summary>Decode reply; ERROR throws ServerException unless
        /// raiseError is false (batch slots).</summary>
        public static object DecodeReply(Frame fr, bool cursor, bool raiseError)
        {
            byte[] body = fr.Body;
            switch (fr.Type)
            {
                case 0x00: return true;
                case 0x01: return body;
                case 0x02:
                    if (body.Length != 8) throw new ProtocolException("INT body != 8");
                    return GetI64(body, 0);
                case 0x03:
                    if (body.Length != 1 || body[0] > 1)
                        throw new ProtocolException("BOOL body invalid");
                    return body[0] == 1;
                case 0x04: return null;
                case 0x05:
                    if (cursor)
                    {
                        if (body.Length < 12)
                            throw new ProtocolException("cursor reply truncated");
                        var arr = new byte[body.Length - 8];
                        Array.Copy(body, 8, arr, 0, arr.Length);
                        return new CursorPage
                        {
                            NextCursor = GetU64(body, 0),
                            Items = DecodeArray(arr),
                        };
                    }
                    return DecodeArray(body);
                case 0x06: return DecodeMap(body);
                case 0x07:
                    var err = DecodeError(fr);
                    if (raiseError) throw err;
                    return err;
                case 0x08: return DecodePush(body);
                default:
                    throw new ProtocolException("unknown reply type " + fr.Type);
            }
        }

        static object DecodeElement(byte[] buf, ref int off)
        {
            if (off + 5 > buf.Length) throw new ProtocolException("element truncated");
            int tag = buf[off];
            uint lenU = GetU32(buf, off + 1);
            off += 5;
            if (lenU > int.MaxValue || off + (int)lenU > buf.Length)
                throw new ProtocolException("element overrun");
            int len = (int)lenU;
            object val;
            switch (tag)
            {
                case 0:
                    if (len != 0) throw new ProtocolException("NULL element len != 0");
                    val = null;
                    break;
                case 1:
                    var v = new byte[len];
                    Array.Copy(buf, off, v, 0, len);
                    val = v;
                    break;
                case 2:
                    if (len != 8) throw new ProtocolException("INT element len != 8");
                    val = GetI64(buf, off);
                    break;
                case 3:
                    if (len != 1 || buf[off] > 1)
                        throw new ProtocolException("BOOL element invalid");
                    val = buf[off] == 1;
                    break;
                default:
                    throw new ProtocolException("bad element tag " + tag);
            }
            off += len;
            return val;
        }

        public static List<object> DecodeArray(byte[] buf)
        {
            if (buf.Length < 4) throw new ProtocolException("ARRAY truncated");
            uint count = GetU32(buf, 0);
            if (count > 40000) throw new ProtocolException("ARRAY count " + count);
            var outList = new List<object>((int)count);
            int off = 4;
            for (uint i = 0; i < count; i++)
                outList.Add(DecodeElement(buf, ref off));
            if (off != buf.Length)
                throw new ProtocolException("ARRAY tiling mismatch");
            return outList;
        }

        public static Dictionary<string, object> DecodeMap(byte[] buf)
        {
            if (buf.Length < 4) throw new ProtocolException("MAP truncated");
            uint count = GetU32(buf, 0);
            if (count > 40000) throw new ProtocolException("MAP count " + count);
            var outMap = new Dictionary<string, object>();
            int off = 4;
            for (uint i = 0; i < count; i++)
            {
                if (off + 2 > buf.Length)
                    throw new ProtocolException("MAP key truncated");
                int klen = GetU16(buf, off);
                off += 2;
                if (off + klen > buf.Length)
                    throw new ProtocolException("MAP key overrun");
                string key = Encoding.UTF8.GetString(buf, off, klen);
                off += klen;
                if (outMap.ContainsKey(key))
                    throw new ProtocolException("duplicate MAP key");
                outMap[key] = DecodeElement(buf, ref off);
            }
            if (off != buf.Length)
                throw new ProtocolException("MAP tiling mismatch");
            return outMap;
        }

        public static ServerException DecodeError(Frame fr)
        {
            byte[] body = fr.Body;
            if (body.Length < 6) throw new ProtocolException("ERROR body truncated");
            int code = GetU16(body, 0);
            int state = body[2];
            bool retryable = body[3] == 1;
            int dlen = GetU16(body, 4);
            if (6 + dlen > body.Length)
                throw new ProtocolException("ERROR detail overrun");
            var details = new Dictionary<string, object>();
            int off = 6, end = 6 + dlen;
            while (off < end)
            {
                if (off + 3 > end)
                    throw new ProtocolException("ERROR detail truncated");
                int type = body[off];
                int vlen = GetU16(body, off + 1);
                off += 3;
                if (off + vlen > end)
                    throw new ProtocolException("ERROR detail overrun");
                switch (type)
                {
                    case 0x01: details["applied_count"] = (int)GetU32(body, off); break;
                    case 0x02: details["missing_features"] = (int)GetU32(body, off); break;
                    case 0x03:
                        details["limit_name"] = Encoding.UTF8.GetString(body, off, vlen);
                        break;
                    case 0x04: details["limit_value"] = GetU64(body, off); break;
                    case 0x05: details["target_id"] = (int)GetU32(body, off); break;
                    case 0x06:
                        var bm = new byte[vlen];
                        Array.Copy(body, off, bm, 0, vlen);
                        details["outcome_bitmap"] = bm;
                        break;
                    case 0x07:
                        var tid = new byte[vlen];
                        Array.Copy(body, off, tid, 0, vlen);
                        details["trace_id"] = tid;
                        break;
                    default: break; // unknown detail: skip (spec 22)
                }
                off += vlen;
            }
            if (fr.Ext != null)
            {
                foreach (var kv in fr.Ext)
                    if (!details.ContainsKey(kv.Key)) details[kv.Key] = kv.Value;
            }
            string msg = Encoding.UTF8.GetString(body, end, body.Length - end);
            ExecutionState st;
            switch (state)
            {
                case 0: st = ExecutionState.NotExecuted; break;
                case 2: st = ExecutionState.ExecutedPartial; break;
                case 3: st = ExecutionState.ExecutedFailed; break;
                default: st = ExecutionState.MaybeCommitted; break;
            }
            return new ServerException(code, st, retryable, msg, details);
        }

        public static Push DecodePush(byte[] body)
        {
            if (body.Length < 2) throw new ProtocolException("PUSH truncated");
            int clen = GetU16(body, 0);
            int off = 2;
            if (off + clen + 2 > body.Length)
                throw new ProtocolException("PUSH channel overrun");
            var channel = new byte[clen];
            Array.Copy(body, off, channel, 0, clen);
            off += clen;
            int plen = GetU16(body, off);
            off += 2;
            if (off + plen + 16 > body.Length)
                throw new ProtocolException("PUSH pattern/seq overrun");
            byte[] pattern = null;
            if (plen > 0)
            {
                pattern = new byte[plen];
                Array.Copy(body, off, pattern, 0, plen);
            }
            off += plen;
            ulong seq = GetU64(body, off);
            ulong epoch = GetU64(body, off + 8);
            off += 16;
            var payload = new byte[body.Length - off];
            Array.Copy(body, off, payload, 0, payload.Length);
            return new Push
            {
                Channel = channel, Pattern = pattern, Seq = seq,
                Epoch = epoch, Payload = payload,
            };
        }

        public static List<Frame> DecodeBatchReply(byte[] body)
        {
            var frames = new List<Frame>();
            int off = 0;
            while (off < body.Length)
            {
                var fr = ParseFrame(body, off, body.Length - off,
                                    MaxFrameBody, out int consumed);
                if (fr == null)
                    throw new ProtocolException("BATCH_REPLY slot truncated");
                if (fr.Type == 0x09)
                    throw new ProtocolException("nested BATCH_REPLY");
                frames.Add(fr);
                off += consumed;
            }
            return frames;
        }
    }
}
