using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Beat.V2;

// BEAT v2.2.1 C# SDK tests: golden vectors (shared across lane-4
// SDKs), spec-faithful mock v2 server, v1 fallback mock, optional
// real server via BEAT_V2_ADDR (skipped + stated when unset; no v2
// server on origin/main yet).
//   dotnet run --project test-v2
class Program
{
    static int _pass, _fail, _skip;

    static void Check(string name, Action body)
    {
        try
        {
            body();
            _pass++;
            Console.WriteLine("ok - " + name);
        }
        catch (Exception e)
        {
            _fail++;
            Console.WriteLine("FAIL - " + name + ": " + e);
        }
    }

    static void Assert(bool cond, string msg)
    {
        if (!cond) throw new Exception("assertion failed: " + msg);
    }

    static void AssertEq(object exp, object act)
    {
        if (!object.Equals(exp, act))
            throw new Exception("expected " + exp + ", got " + act);
    }

    static void AssertBytes(byte[] exp, byte[] act)
    {
        if (exp == null || act == null || !exp.SequenceEqual(act))
            throw new Exception("byte mismatch: expected "
                + BitConverter.ToString(exp ?? new byte[0]) + ", got "
                + BitConverter.ToString(act ?? new byte[0]));
    }

    static byte[] Hex(string s)
    {
        var outBytes = new byte[s.Length / 2];
        for (int i = 0; i < outBytes.Length; i++)
            outBytes[i] = Convert.ToByte(s.Substring(i * 2, 2), 16);
        return outBytes;
    }

    static byte[] B(string s) => Encoding.UTF8.GetBytes(s);
    static string S(byte[] v) => v == null ? null : Encoding.UTF8.GetString(v);

    static int Main()
    {
        GoldenEncode();
        GoldenDecode();
        var mock = new MockV2(0x3FF, 16777216, false);
        string addr = "127.0.0.1:" + mock.Port;
        string pfx = "csv2" + Environment.ProcessId;

        Check("mock v2: HELLO + full op suite", () =>
        {
            using var c = Client.Connect(Opts(addr));
            AssertEq(2, c.ProtocolVersion);
            Assert(c.Hello.Feature(Codec.Feature.Batch), "batch feature");
            AssertEq(1024, c.Hello.MaxKey);
            OpSuite(c, pfx);
            try
            {
                c.Set("overloaded", B("x"));
                throw new Exception("expected ServerException");
            }
            catch (ServerException e)
            {
                AssertEq(11, e.Code);
                AssertEq(ExecutionState.NotExecuted, e.ExecutionState);
                Assert(e.Retryable, "OVERLOADED retryable");
            }
            try
            {
                c.MSet(new List<object[]>
                {
                    new object[] { pfx + ":x1", B("1") },
                    new object[] { "boom", B("2") },
                    new object[] { pfx + ":x2", B("3") },
                });
                throw new Exception("expected partial error");
            }
            catch (ServerException e)
            {
                AssertEq(ExecutionState.ExecutedPartial, e.ExecutionState);
                AssertEq(1, e.AppliedCount);
                AssertBytes(new byte[] { 1 }, e.OutcomeBitmap);
            }
            AssertEq("1", S(c.Get(pfx + ":x1")));
            AssertEq(null, c.Get(pfx + ":x2"));
            var res = c.Batch(new List<Client.Cmd>
            {
                new Client.Cmd("set", pfx + ":bp", B("1")),
                new Client.Cmd("set", "overloaded", B("x")),
                new Client.Cmd("get", pfx + ":bp"),
            });
            AssertEq(true, res[0]);
            Assert(res[1] is ServerException se && se.Code == 11,
                   "batch slot error in place");
            AssertEq("1", S((byte[])res[2]));
        });

        Check("mock v2: pub/sub + reconnect resubscribe", () =>
        {
            using var sub = Client.Connect(Opts(addr));
            using var pub = Client.Connect(Opts(addr));
            sub.Subscribe(pfx + ":news");
            AssertEq(1L, pub.Publish(pfx + ":news", B("hello")));
            AssertEq(1L, pub.Publish(pfx + ":news", B("world")));
            var p1 = sub.NextPush(2000);
            var p2 = sub.NextPush(2000);
            AssertEq("hello", S(p1.Payload)); AssertEq(1UL, p1.Seq);
            AssertEq("world", S(p2.Payload)); AssertEq(2UL, p2.Seq);
            Assert(pub.Channels(null).Any(ch => S((byte[])ch) == pfx + ":news"),
                   "channels");
            sub.Unsubscribe(pfx + ":news");
            AssertEq(0L, pub.Publish(pfx + ":news", B("gone")));
            sub.Subscribe(pfx + ":rc");
            sub.Reconnect();
            AssertEq(1L, pub.Publish(pfx + ":rc", B("back")));
            AssertEq("back", S(sub.NextPush(2000).Payload));
        });

        Check("mock v2: pool + async", () =>
        {
            using var pool = new Pool(Opts(addr), 4);
            var tasks = Enumerable.Range(0, 8).Select(w => Task.Run(() =>
                pool.WithClient(c =>
                {
                    c.Set(pfx + ":pool" + w, B(w.ToString()));
                    return S(c.Get(pfx + ":pool" + w));
                }))).ToArray();
            Task.WaitAll(tasks);
            for (int i = 0; i < 8; i++) AssertEq(i.ToString(), tasks[i].Result);
            using var c = Client.Connect(Opts(addr));
            c.SetAsync(pfx + ":async", B("v")).AsTask().GetAwaiter().GetResult();
            AssertEq("v", S(c.GetAsync(pfx + ":async").AsTask()
                .GetAwaiter().GetResult()));
        });

        Check("validation + feature gating", () =>
        {
            using var c = Client.Connect(Opts(addr));
            ExpectInvalid(() => c.Get("k", OpOptions.QuietOp()));
            ExpectInvalid(() => c.MSet(
                new List<object[]> { new object[] { "a", B("1") } },
                new OpOptions { IdempotencyKey = new byte[16] }));
            ExpectInvalid(() => c.Set("k", B("v"), OpOptions.WithDurability(9)));
            ExpectInvalid(() => c.Set(new string('k', 2000), B("v")));
            ExpectInvalid(() => c.Expire("k", 0));
            ExpectInvalid(() => c.Batch(new List<Client.Cmd>
                { new Client.Cmd("subscribe", "x") }));
            var noQuiet = new MockV2(0x3FF & ~Codec.Feature.Quiet, 16777216, false);
            using var c2 = Client.Connect(Opts("127.0.0.1:" + noQuiet.Port));
            try
            {
                c2.Set("k", B("v"), OpOptions.QuietOp());
                throw new Exception("expected FeatureException");
            }
            catch (FeatureException) { /* ok */ }
            noQuiet.Stop();
            try
            {
                var o = Opts(addr);
                o.FeaturesRequired = 1 << 20;
                Client.Connect(o);
                throw new Exception("expected FEATURE server error");
            }
            catch (ServerException e)
            {
                AssertEq(5, e.Code);
            }
        });

        Check("mock v2: BATCH_REPLY MORE splitting", () =>
        {
            var small = new MockV2(0x3FF, 64, false);
            using var c = Client.Connect(Opts("127.0.0.1:" + small.Port));
            AssertEq(64, c.Hello.MaxFrameBody);
            c.Set("a", B(new string('x', 32)));
            var cmds = Enumerable.Range(0, 6)
                .Select(_ => new Client.Cmd("get", "a")).ToList();
            var res = c.Batch(cmds);
            AssertEq(6, res.Count);
            foreach (var r in res) AssertEq(new string('x', 32), S((byte[])r));
            small.Stop();
        });

        Check("auth: plaintext refused; token flow", () =>
        {
            try
            {
                var o = Opts(addr);
                o.AuthToken = "secret";
                Client.Connect(o);
                throw new Exception("expected InvalidException");
            }
            catch (InvalidException) { /* ok */ }
            var authMock = new MockV2(0x3FF, 16777216, true);
            string aaddr = "127.0.0.1:" + authMock.Port;
            var o2 = Opts(aaddr);
            o2.AuthToken = "secret";
            o2.AllowInsecureAuth = true;
            using var c = Client.Connect(o2);
            Assert(c.Hello.AuthRequired, "auth_required");
            c.Set("k", B("v"));
            try
            {
                var o3 = Opts(aaddr);
                o3.AuthToken = "wrong";
                o3.AllowInsecureAuth = true;
                Client.Connect(o3);
                throw new Exception("expected UNAUTHENTICATED");
            }
            catch (ServerException e)
            {
                AssertEq(8, e.Code);
            }
            authMock.Stop();
        });

        Check("v1 fallback: only when allowed", () =>
        {
            var v1 = new MockV1();
            string vaddr = "127.0.0.1:" + v1.Port;
            try
            {
                var o = Opts(vaddr);
                o.HelloTimeoutMs = 10000;
                Client.Connect(o);
                throw new Exception("expected HELLO failure");
            }
            catch (BeatV2Exception) { /* ok */ }
            var o2 = Opts(vaddr);
            o2.FallbackV1 = true;
            o2.HelloTimeoutMs = 10000;
            using var c = Client.Connect(o2);
            AssertEq(1, c.ProtocolVersion);
            c.Set("k", B("v"));
            AssertEq("v", S(c.Get("k")));
            AssertEq(1L, c.Incr("n"));
            ExpectInvalid(() => c.HSet("h", "f", B("v")));
            v1.Stop();
        });

        string real = Environment.GetEnvironmentVariable("BEAT_V2_ADDR");
        if (!string.IsNullOrEmpty(real))
        {
            Check("real v2 server op suite (" + real + ")", () =>
            {
                using var c = Client.Connect(Opts(real));
                OpSuite(c, pfx + "real");
            });
        }
        else
        {
            _skip++;
            Console.WriteLine("skip - real v2 server (BEAT_V2_ADDR unset; "
                + "no v2 server on origin/main yet)");
        }

        mock.Stop();
        Console.WriteLine($"{_pass} passed, {_fail} failed, {_skip} skipped");
        return _fail == 0 ? 0 : 1;
    }

    static Options Opts(string addr)
    {
        var o = Options.Addr(addr);
        o.TimeoutMs = 30000;
        return o;
    }

    static void ExpectInvalid(Action body)
    {
        try { body(); }
        catch (InvalidException) { return; }
        throw new Exception("expected InvalidException");
    }

    static void OpSuite(Client c, string pfx)
    {
        AssertEq(true, c.Ping());
        AssertEq("echo", S(c.Ping(B("echo"))));
        c.Set(pfx + ":k", new byte[] { (byte)'v', 0, 0xFF });
        AssertBytes(new byte[] { (byte)'v', 0, 0xFF }, c.Get(pfx + ":k"));
        AssertEq(null, c.Get(pfx + ":missing"));
        c.Set(pfx + ":empty", new byte[0]);
        AssertBytes(new byte[0], c.Get(pfx + ":empty"));
        AssertEq(1L, c.Incr(pfx + ":n"));
        AssertEq(6L, c.IncrBy(pfx + ":n", 5));
        AssertEq(4L, c.DecrBy(pfx + ":n", 2));
        c.SetCtr(pfx + ":n", 100);
        AssertEq(101L, c.Incr(pfx + ":n"));
        AssertEq(1L, c.AddSet(pfx + ":s", "a"));
        AssertEq(0L, c.AddSet(pfx + ":s", "a"));
        Assert(c.HasSet(pfx + ":s", "a"), "hasset");
        AssertEq(1L, c.Card(pfx + ":s"));
        c.AddSet(pfx + ":s", "b");
        var page = c.Members(pfx + ":s", 0, 1);
        AssertEq(1, page.Items.Count);
        Assert(page.NextCursor != 0, "members cursor");
        AssertEq(1, c.Members(pfx + ":s", page.NextCursor, 10).Items.Count);
        AssertEq(1L, c.DelSet(pfx + ":s", "a"));
        Assert(c.Expire(pfx + ":k", 60000), "expire");
        AssertEq(-2L, c.Ttl(pfx + ":nope"));
        c.SetEx(pfx + ":ex", 60000, B("x"));
        AssertEq("x", S(c.Get(pfx + ":ex")));
        c.AddSetEx(pfx + ":sx", 60000, "m");
        AssertEq(1L, c.Del(pfx + ":ex"));
        AssertEq(0L, c.Del(pfx + ":ex"));
        c.HSet(pfx + ":h", "f1", B("v1"));
        AssertEq("v1", S(c.HGet(pfx + ":h", "f1")));
        AssertEq(null, c.HGet(pfx + ":h", "nope"));
        AssertEq("v1", S((byte[])c.HGetAll(pfx + ":h")["f1"]));
        AssertEq(1L, c.HLen(pfx + ":h"));
        AssertEq(3L, c.HIncrBy(pfx + ":h", "n", 3));
        AssertEq(1L, c.HDel(pfx + ":h", "f1"));
        AssertEq(2L, c.MSet(new List<object[]>
        {
            new object[] { pfx + ":m1", B("1") },
            new object[] { pfx + ":m2", B("2") },
        }));
        var mg = c.MGet(new List<string> { pfx + ":m1", pfx + ":zz", pfx + ":m2" });
        AssertEq("1", S((byte[])mg[0]));
        AssertEq(null, mg[1]);
        AssertEq("2", S((byte[])mg[2]));
        Assert(c.Scan(pfx + ":m", 0, 10).Items
            .Any(k => S((byte[])k) == pfx + ":m1"), "scan");
        Assert(c.Stats().ContainsKey("keys") || c.Stats().ContainsKey("ops_total"), "stats");
        var pipe = c.Pipeline(new List<Client.Cmd>
        {
            new Client.Cmd("set", pfx + ":p", B("1")),
            new Client.Cmd("get", pfx + ":p"),
            new Client.Cmd("incr", pfx + ":pn"),
        });
        AssertEq(true, pipe[0]);
        AssertEq("1", S((byte[])pipe[1]));
        AssertEq(1L, pipe[2]);
        var batch = c.Batch(new List<Client.Cmd>
        {
            new Client.Cmd("set", pfx + ":b", B("1")),
            new Client.Cmd("get", pfx + ":b"),
            new Client.Cmd("incr", pfx + ":bn"),
        });
        AssertEq(true, batch[0]);
        AssertEq("1", S((byte[])batch[1]));
        AssertEq(1L, batch[2]);
        c.Set(pfx + ":q", B("qv"), OpOptions.QuietOp());
        AssertEq("qv", S(c.Get(pfx + ":q")));
        var idem = new byte[16];
        for (int i = 0; i < 16; i++) idem[i] = 7;
        c.Set(pfx + ":d", B("1"), new OpOptions
        {
            Durability = 2, DeadlineMs = 5000,
            IdempotencyKey = idem, TraceId = idem,
        });
    }

    static void GoldenEncode()
    {
        Check("golden: request encodings", () =>
        {
            AssertBytes(Hex("02000300030000006b6579"),
                Codec.FrameBytes(Codec.Op.Get, B("key"), new byte[0]));
            AssertBytes(Hex("0302010002000000443322116b76"),
                Codec.FrameBytes(Codec.Op.Set, B("k"), B("v"),
                                 false, null, 0x11223344));
            AssertBytes(Hex("03110100080000000600010100026b76"),
                Codec.FrameBytes(Codec.Op.Set, B("k"), B("v"), true,
                    Codec.ExtBlock(OpOptions.WithDurability(2)), null));
            var idem = new byte[16];
            var trace = new byte[16];
            for (int i = 0; i < 16; i++)
            {
                idem[i] = (byte)i;
                trace[i] = (byte)(16 + i);
            }
            AssertBytes(Hex("05100100300000002f0002040088130000031000000102030405060708090a0b0c0d0e0f041000101112131415161718191a1b1c1d1e1f6e"),
                Codec.FrameBytes(Codec.Op.Incr, B("n"), new byte[0], false,
                    Codec.ExtBlock(new OpOptions
                    {
                        DeadlineMs = 5000,
                        IdempotencyKey = idem,
                        TraceId = trace,
                    }), null));
            byte[] sub = Codec.FrameBytes(Codec.Op.Set, B("a"), B("1"))
                .Concat(Codec.FrameBytes(Codec.Op.Get, B("a"), new byte[0]))
                .ToArray();
            AssertBytes(Hex("170400001300000003000100020000006131020001000100000061"),
                Codec.FrameBytes(Codec.Op.Batch, new byte[0], sub));
            var cancel = new byte[4];
            Codec.PutU32(cancel, 0, 77);
            AssertBytes(Hex("1b000000040000004d000000"),
                Codec.FrameBytes(Codec.Op.Cancel, new byte[0], cancel));
        });
    }

    static void GoldenDecode()
    {
        Check("golden: reply decodings", () =>
        {
            byte[] helloWire = Hex("00000000400000000200ff03000000040000000010000000000110270000000400000000000100000400010300000807060504030201005c26054304000000000144040000001000");
            var hf = Codec.ParseFrame(helloWire, 0, helloWire.Length,
                                      Codec.MaxFrameBody, out _);
            var h = Codec.ParseHelloReply(hf.Body);
            AssertEq(2, h.Proto); AssertEq(0x3FF, h.Features);
            AssertEq(1024, h.MaxKey); AssertEq(1048576, h.MaxValue);
            AssertEq(16777216, h.MaxFrameBody); AssertEq(10000, h.MaxBatchOps);
            AssertEq(262144, h.MaxPushPayload); AssertEq(1, h.DefaultDurability);
            AssertEq(3, h.MaxDurability); AssertEq(false, h.AuthRequired);
            AssertEq(0x0102030405060708UL, h.ServerEpoch);
            AssertEq(86400000, h.IdempotencyWindowMs);
            AssertEq(16777216, h.MaxFrameBodyToServer);
            AssertEq(1048576, h.MaxValueToServer);

            byte[] intWire = Hex("020200000800000044332211feffffffffffffff");
            var intF = Codec.ParseFrame(intWire, 0, intWire.Length,
                                        Codec.MaxFrameBody, out _);
            AssertEq(0x11223344u, intF.Id);
            AssertEq(-2L, Codec.DecodeReply(intF, false, true));
            AssertBytes(new byte[0], (byte[])Decode(Hex("0100000000000000")));
            AssertEq(null, Decode(Hex("0400000000000000")));
            AssertEq(true, Decode(Hex("030000000100000001")));
            var arr = (List<object>)Decode(Hex("050000002200000004000000010100000061000000000002080000000700000000000000030100000001"));
            AssertEq("a", S((byte[])arr[0]));
            AssertEq(null, arr[1]);
            AssertEq(7L, arr[2]);
            AssertEq(true, arr[3]);
            byte[] memWire = Hex("0500000018000000630000000000000002000000010100000061010100000062");
            var memF = Codec.ParseFrame(memWire, 0, memWire.Length,
                                        Codec.MaxFrameBody, out _);
            var page = (CursorPage)Codec.DecodeReply(memF, true, true);
            AssertEq(99UL, page.NextCursor);
            AssertEq(2, page.Items.Count);
            var map = (Dictionary<string, object>)Decode(
                Hex("06000000140000000100000001006b02080000000300000000000000"));
            AssertEq(3L, map["k"]);
            object err = Decode(
                Hex("0700000018000000140002010b0001040002000000060100057061727469616c"),
                false);
            Assert(err is ServerException, "error type");
            var se = (ServerException)err;
            AssertEq(20, se.Code);
            AssertEq(ExecutionState.ExecutedPartial, se.ExecutionState);
            AssertEq(2, se.AppliedCount);
            AssertBytes(new byte[] { 5 }, se.OutcomeBitmap);
            var push = (Push)Decode(
                Hex("080000001a00000004006e65777300002a0000000000000007000000000000006869"));
            AssertEq("news", S(push.Channel));
            AssertEq(null, push.Pattern);
            AssertEq(42UL, push.Seq);
            AssertEq(7UL, push.Epoch);
            AssertEq("hi", S(push.Payload));
            byte[] durWire = Hex("021000000e0000000600410100030500000000000000");
            var durF = Codec.ParseFrame(durWire, 0, durWire.Length,
                                        Codec.MaxFrameBody, out _);
            AssertEq(3, durF.Ext["durability_achieved"]);
            AssertEq(5L, Codec.DecodeReply(durF, false, true));
            AssertEq(null, Codec.ParseFrame(new byte[] { 2, 0, 3 }, 0, 3,
                                            Codec.MaxFrameBody, out _));
            try
            {
                byte[] bad = Hex("02080300030000006b6579");
                Codec.ParseFrame(bad, 0, bad.Length, Codec.MaxFrameBody, out _);
                throw new Exception("expected ProtocolException");
            }
            catch (ProtocolException) { /* ok */ }
        });
    }

    static object Decode(byte[] wire) => Decode(wire, true);

    static object Decode(byte[] wire, bool raise)
    {
        var fr = Codec.ParseFrame(wire, 0, wire.Length,
                                  Codec.MaxFrameBody, out _);
        return Codec.DecodeReply(fr, false, raise);
    }

    // ---- mock v2 server (spec subset) ----
    internal sealed class MockV2
    {
        public int Port { get; }
        private readonly TcpListener _listener;
        private readonly int _features;
        private readonly int _sendCap;
        private readonly bool _authRequired;
        private readonly Dictionary<string, object> _store =
            new Dictionary<string, object>();
        private readonly Dictionary<string, HashSet<TcpClient>> _subs =
            new Dictionary<string, HashSet<TcpClient>>();
        private readonly Dictionary<string, long> _seq =
            new Dictionary<string, long>();
        private readonly object _lock = new object();

        public MockV2(int features, int sendCap, bool authRequired)
        {
            _features = features;
            _sendCap = sendCap;
            _authRequired = authRequired;
            _listener = new TcpListener(IPAddress.Loopback, 0);
            _listener.Start();
            Port = ((IPEndPoint)_listener.LocalEndpoint).Port;
            var t = new Thread(AcceptLoop) { IsBackground = true };
            t.Start();
        }

        public void Stop() => _listener.Stop();

        private void AcceptLoop()
        {
            try
            {
                while (true)
                {
                    var client = _listener.AcceptTcpClient();
                    client.NoDelay = true;
                    var t = new Thread(() => Serve(client))
                        { IsBackground = true };
                    t.Start();
                }
            }
            catch (Exception) { /* listener stopped */ }
        }

        private void Serve(TcpClient client)
        {
            try
            {
                var stream = client.GetStream();
                byte[] buf = new byte[65536];
                int len = 0;
                bool negotiated = false;
                bool authed = !_authRequired;
                while (true)
                {
                    Codec.Frame fr;
                    try
                    {
                        fr = Codec.ParseFrame(buf, 0, len,
                                              Codec.MaxFrameBody,
                                              out int consumed);
                        if (fr != null)
                        {
                            len -= consumed;
                            Array.Copy(buf, consumed, buf, 0, len);
                        }
                    }
                    catch (ProtocolException) { return; }
                    if (fr == null)
                    {
                        if (len == buf.Length) Array.Resize(ref buf, buf.Length * 2);
                        int n = stream.Read(buf, len, buf.Length - len);
                        if (n <= 0) return;
                        len += n;
                        continue;
                    }
                    int klen = fr.Hint;
                    byte[] key = fr.Body.Take(klen).ToArray();
                    byte[] args = fr.Body.Skip(klen).ToArray();
                    bool quiet = (fr.Flags & 0x01) != 0;
                    if (fr.Type == Codec.Op.Hello)
                    {
                        if (negotiated)
                        {
                            Write(stream, ErrReply(7, 0, 0,
                                "already negotiated", fr.Id, null));
                        }
                        else
                        {
                            byte[] reply = HelloReply(fr);
                            negotiated = reply[0] == 0x00;
                            Write(stream, reply);
                        }
                        continue;
                    }
                    if (!negotiated)
                    {
                        Write(stream, ErrReply(6, 0, 0,
                            "not negotiated", fr.Id, null));
                        return;
                    }
                    if (!authed && fr.Type != Codec.Op.Auth
                            && fr.Type != Codec.Op.Ping
                            && fr.Type != Codec.Op.Quit)
                    {
                        if (!quiet)
                            Write(stream, ErrReply(8, 0, 0,
                                "unauthenticated", fr.Id, null));
                        continue;
                    }
                    if (fr.Type == Codec.Op.Batch)
                    {
                        Write(stream, RunBatch(client, fr));
                        continue;
                    }
                    byte[] replyBytes = Exec(client, fr.Type, key, args, fr.Id);
                    if (fr.Type == Codec.Op.Auth && replyBytes[0] == 0x00)
                        authed = true;
                    if (!quiet) Write(stream, replyBytes);
                    if (fr.Type == Codec.Op.Quit) return;
                }
            }
            catch (Exception) { /* client gone */ }
            finally
            {
                lock (_lock)
                {
                    foreach (var set in _subs.Values) set.Remove(client);
                }
                client.Close();
            }
        }

        private static void Write(Stream stream, byte[] bytes)
        {
            stream.Write(bytes, 0, bytes.Length);
            stream.Flush();
        }

        private byte[] HelloReply(Codec.Frame fr)
        {
            int supported = (int)Codec.GetU32(fr.Body, 4);
            int required = (int)Codec.GetU32(fr.Body, 8);
            int maxFbRecv = (int)Codec.GetU32(fr.Body, 12);
            int maxValRecv = (int)Codec.GetU32(fr.Body, 16);
            int maxPushRecv = (int)Codec.GetU32(fr.Body, 20);
            int missing = required & ~_features;
            if (missing != 0)
            {
                var detailVal = new byte[4];
                Codec.PutU32(detailVal, 0, (uint)missing);
                return ErrReply(5, 0, 0, "missing features", fr.Id,
                                Codec.Tlv(0x02, detailVal));
            }
            var fixedPart = new byte[50];
            Codec.PutU16(fixedPart, 0, 2);
            Codec.PutU32(fixedPart, 2, (uint)(supported & _features));
            Codec.PutU32(fixedPart, 6, 1024);
            Codec.PutU32(fixedPart, 10, (uint)Math.Min(maxValRecv, 1048576));
            Codec.PutU32(fixedPart, 14, (uint)Math.Min(maxFbRecv, _sendCap));
            Codec.PutU32(fixedPart, 18, 10000);
            Codec.PutU32(fixedPart, 22, 1024);
            Codec.PutU32(fixedPart, 26, 16777216);
            Codec.PutU32(fixedPart, 30, (uint)Math.Min(maxPushRecv, 262144));
            fixedPart[34] = 1;
            fixedPart[35] = 3;
            fixedPart[36] = (byte)(_authRequired ? 1 : 0);
            Codec.PutU64(fixedPart, 38, 7);
            Codec.PutU32(fixedPart, 46, 86400000);
            var v43 = new byte[4];
            Codec.PutU32(v43, 0, 16777216);
            var v44 = new byte[4];
            Codec.PutU32(v44, 0, 1048576);
            byte[] body = fixedPart
                .Concat(Codec.Tlv(0x41, B("mock")))
                .Concat(Codec.Tlv(0x43, v43))
                .Concat(Codec.Tlv(0x44, v44)).ToArray();
            return Reply(0x00, body, 0, fr.Id);
        }

        private byte[] RunBatch(TcpClient client, Codec.Frame fr)
        {
            var slots = new List<byte[]>();
            int off = 0;
            byte[] body = fr.Body;
            while (off < body.Length)
            {
                var sub = Codec.ParseFrame(body, off, body.Length - off,
                                           Codec.MaxFrameBody,
                                           out int consumed);
                if (sub == null)
                    return ErrReply(1, 0, 0, "batch tiling", fr.Id, null);
                off += consumed;
                bool quiet = (sub.Flags & 0x01) != 0;
                byte[] outBytes;
                if (sub.Type == Codec.Op.Hello || sub.Type == Codec.Op.Quit
                        || sub.Type == Codec.Op.Subscribe
                        || sub.Type == Codec.Op.PSubscribe
                        || sub.Type == Codec.Op.Batch)
                {
                    outBytes = ErrReply(1, 0, 0, "illegal in batch",
                                        sub.Id, null);
                }
                else
                {
                    byte[] key = sub.Body.Take(sub.Hint).ToArray();
                    byte[] args = sub.Body.Skip(sub.Hint).ToArray();
                    outBytes = Exec(client, sub.Type, key, args, sub.Id);
                }
                if (!quiet) slots.Add(outBytes);
            }
            var chunks = new List<byte[]>();
            var cur = new List<byte>();
            foreach (var slot in slots)
            {
                if (cur.Count > 0 && cur.Count + slot.Length > _sendCap)
                {
                    chunks.Add(cur.ToArray());
                    cur = new List<byte>();
                }
                cur.AddRange(slot);
            }
            chunks.Add(cur.ToArray());
            var all = new List<byte>();
            for (int i = 0; i < chunks.Count; i++)
                all.AddRange(Reply(0x09, chunks[i],
                                   i < chunks.Count - 1 ? 0x04 : 0, fr.Id));
            return all.ToArray();
        }

        private byte[] Reply(int type, byte[] body, int flags, uint? id)
        {
            byte[] wire = Codec.FrameBytes(type, new byte[0], body,
                                           false, null, id);
            if (flags != 0) wire[1] |= (byte)flags;
            return wire;
        }

        private byte[] ErrReply(int code, int state, int retry, string msg,
                                uint? id, byte[] details)
        {
            byte[] det = details ?? new byte[0];
            byte[] msgBytes = B(msg);
            var body = new byte[6 + det.Length + msgBytes.Length];
            Codec.PutU16(body, 0, code);
            body[2] = (byte)state;
            body[3] = (byte)retry;
            Codec.PutU16(body, 4, det.Length);
            Array.Copy(det, 0, body, 6, det.Length);
            Array.Copy(msgBytes, 0, body, 6 + det.Length, msgBytes.Length);
            return Reply(0x07, body, 0, id);
        }

        private byte[] IntReply(long v, uint? id)
        {
            var body = new byte[8];
            Codec.PutI64(body, 0, v);
            return Reply(0x02, body, 0, id);
        }

        private string Member(byte[] args)
        {
            int len = Codec.GetU16(args, 0);
            return S(args.Skip(2).Take(len).ToArray());
        }

        private byte[] ArrayBody(List<object> vals)
        {
            var acc = new List<byte>();
            var count = new byte[4];
            Codec.PutU32(count, 0, (uint)vals.Count);
            acc.AddRange(count);
            foreach (var v in vals)
            {
                if (v == null)
                {
                    acc.Add(0);
                    acc.AddRange(new byte[4]);
                }
                else
                {
                    byte[] bv = (byte[])v;
                    acc.Add(1);
                    var len = new byte[4];
                    Codec.PutU32(len, 0, (uint)bv.Length);
                    acc.AddRange(len);
                    acc.AddRange(bv);
                }
            }
            return acc.ToArray();
        }

        private byte[] Exec(TcpClient client, int op, byte[] keyB,
                            byte[] args, uint? id)
        {
            string key = S(keyB);
            lock (_lock)
            {
                switch (op)
                {
                    case Codec.Op.Ping:
                        return args.Length == 0
                            ? Reply(0x00, new byte[0], 0, id)
                            : Reply(0x01, args, 0, id);
                    case Codec.Op.Get:
                        return _store.TryGetValue(key, out var gv)
                            && gv is byte[] gb
                            ? Reply(0x01, gb, 0, id)
                            : Reply(0x04, new byte[0], 0, id);
                    case Codec.Op.Set:
                        if (key == "overloaded")
                            return ErrReply(11, 0, 1, "overloaded", id, null);
                        _store[key] = args;
                        return Reply(0x00, new byte[0], 0, id);
                    case Codec.Op.Del:
                        return IntReply(_store.Remove(key) ? 1 : 0, id);
                    case Codec.Op.Incr: return Incr(key, 1, id);
                    case Codec.Op.IncrBy:
                        return Incr(key, Codec.GetI64(args, 0), id);
                    case Codec.Op.DecrBy:
                        return Incr(key, -Codec.GetI64(args, 0), id);
                    case Codec.Op.SetCtr:
                        _store[key] = B(Codec.GetI64(args, 0).ToString());
                        return Reply(0x00, new byte[0], 0, id);
                    case Codec.Op.AddSet:
                    {
                        var set = GetSet(key);
                        return IntReply(set.Add(Member(args)) ? 1 : 0, id);
                    }
                    case Codec.Op.DelSet:
                    {
                        var set = GetSet(key, false);
                        return IntReply(set != null && set.Remove(Member(args))
                            ? 1 : 0, id);
                    }
                    case Codec.Op.HasSet:
                    {
                        var set = GetSet(key, false);
                        return Reply(0x03, new byte[]
                            { (byte)(set != null && set.Contains(Member(args)) ? 1 : 0) },
                            0, id);
                    }
                    case Codec.Op.Card:
                    {
                        var set = GetSet(key, false);
                        return IntReply(set?.Count ?? 0, id);
                    }
                    case Codec.Op.Members:
                    {
                        ulong cursor = Codec.GetU64(args, 0);
                        int count = (int)Codec.GetU32(args, 8);
                        var set = GetSet(key, false);
                        var all = set == null
                            ? new List<string>()
                            : set.OrderBy(x => x).ToList();
                        var page = all.Skip((int)Math.Min(cursor, (ulong)all.Count))
                            .Take(count).ToList();
                        ulong next = cursor + (ulong)page.Count < (ulong)all.Count
                            ? cursor + (ulong)page.Count : 0;
                        var vals = page.Select(m => (object)B(m)).ToList();
                        var prefix = new byte[8];
                        Codec.PutU64(prefix, 0, next);
                        return Reply(0x05,
                            prefix.Concat(ArrayBody(vals)).ToArray(), 0, id);
                    }
                    case Codec.Op.Expire:
                        return Reply(0x03, new byte[]
                            { (byte)(_store.ContainsKey(key) ? 1 : 0) }, 0, id);
                    case Codec.Op.Ttl:
                        return IntReply(_store.ContainsKey(key) ? -1 : -2, id);
                    case Codec.Op.SetEx:
                        _store[key] = args.Skip(8).ToArray();
                        return Reply(0x00, new byte[0], 0, id);
                    case Codec.Op.AddSetEx:
                    {
                        var set = GetSet(key);
                        int added = set.Add(Member(args.Skip(8).ToArray())) ? 1 : 0;
                        return IntReply(added, id);
                    }
                    case Codec.Op.Publish:
                    {
                        long seqNo = _seq.TryGetValue(key, out var cur)
                            ? cur + 1 : 1;
                        _seq[key] = seqNo;
                        var targets = _subs.TryGetValue(key, out var set)
                            ? set.ToList() : new List<TcpClient>();
                        var pushBody = new List<byte>();
                        var clen = new byte[2];
                        Codec.PutU16(clen, 0, keyB.Length);
                        pushBody.AddRange(clen);
                        pushBody.AddRange(keyB);
                        pushBody.AddRange(new byte[2]);
                        var seqBytes = new byte[8];
                        Codec.PutU64(seqBytes, 0, (ulong)seqNo);
                        pushBody.AddRange(seqBytes);
                        var epochBytes = new byte[8];
                        Codec.PutU64(epochBytes, 0, 7);
                        pushBody.AddRange(epochBytes);
                        pushBody.AddRange(args);
                        byte[] wire = Reply(0x08, pushBody.ToArray(), 0, null);
                        int delivered = 0;
                        foreach (var t in targets)
                        {
                            try
                            {
                                lock (t) Write(t.GetStream(), wire);
                                delivered++;
                            }
                            catch (Exception) { /* gone */ }
                        }
                        return IntReply(delivered, id);
                    }
                    case Codec.Op.Subscribe:
                    case Codec.Op.PSubscribe:
                        if (!_subs.TryGetValue(key, out var subSet))
                        {
                            subSet = new HashSet<TcpClient>();
                            _subs[key] = subSet;
                        }
                        subSet.Add(client);
                        return Reply(0x00, new byte[0], 0, id);
                    case Codec.Op.Unsubscribe:
                        if (key.Length == 0)
                        {
                            foreach (var set in _subs.Values) set.Remove(client);
                        }
                        else if (_subs.TryGetValue(key, out var s2))
                        {
                            s2.Remove(client);
                        }
                        return Reply(0x00, new byte[0], 0, id);
                    case Codec.Op.Channels:
                    {
                        var vals = _subs.Keys.OrderBy(x => x)
                            .Select(ch => (object)B(ch)).ToList();
                        return Reply(0x05, ArrayBody(vals), 0, id);
                    }
                    case Codec.Op.Stats:
                    {
                        var acc = new List<byte>();
                        var count = new byte[4];
                        Codec.PutU32(count, 0, 1);
                        acc.AddRange(count);
                        var klen = new byte[2];
                        Codec.PutU16(klen, 0, 4);
                        acc.AddRange(klen);
                        acc.AddRange(B("keys"));
                        acc.Add(2);
                        var vlen = new byte[4];
                        Codec.PutU32(vlen, 0, 8);
                        acc.AddRange(vlen);
                        var val = new byte[8];
                        Codec.PutI64(val, 0, _store.Count);
                        acc.AddRange(val);
                        return Reply(0x06, acc.ToArray(), 0, id);
                    }
                    case Codec.Op.Auth:
                        return S(args) == "secret"
                            ? Reply(0x00, new byte[0], 0, id)
                            : ErrReply(8, 0, 0, "unauthenticated", id, null);
                    case Codec.Op.Quit:
                        return Reply(0x00, new byte[0], 0, id);
                    case Codec.Op.Cancel:
                        return IntReply(0, id);
                    case Codec.Op.HSet:
                    {
                        string f = Member(args);
                        int flen = Codec.GetU16(args, 0);
                        var h = GetHash(key);
                        h[f] = args.Skip(2 + flen).ToArray();
                        return Reply(0x00, new byte[0], 0, id);
                    }
                    case Codec.Op.HGet:
                    {
                        var h = GetHash(key, false);
                        return h != null && h.TryGetValue(Member(args), out var v)
                            ? Reply(0x01, v, 0, id)
                            : Reply(0x04, new byte[0], 0, id);
                    }
                    case Codec.Op.HDel:
                    {
                        var h = GetHash(key, false);
                        return IntReply(h != null && h.Remove(Member(args))
                            ? 1 : 0, id);
                    }
                    case Codec.Op.HGetAll:
                    {
                        var h = GetHash(key, false)
                            ?? new Dictionary<string, byte[]>();
                        var acc = new List<byte>();
                        var count = new byte[4];
                        Codec.PutU32(count, 0, (uint)h.Count);
                        acc.AddRange(count);
                        foreach (var kv in h)
                        {
                            var klen = new byte[2];
                            Codec.PutU16(klen, 0, B(kv.Key).Length);
                            acc.AddRange(klen);
                            acc.AddRange(B(kv.Key));
                            acc.Add(1);
                            var vlen = new byte[4];
                            Codec.PutU32(vlen, 0, (uint)kv.Value.Length);
                            acc.AddRange(vlen);
                            acc.AddRange(kv.Value);
                        }
                        return Reply(0x06, acc.ToArray(), 0, id);
                    }
                    case Codec.Op.HLen:
                    {
                        var h = GetHash(key, false);
                        return IntReply(h?.Count ?? 0, id);
                    }
                    case Codec.Op.HIncrBy:
                    {
                        string f = Member(args);
                        int flen = Codec.GetU16(args, 0);
                        long delta = Codec.GetI64(args, 2 + flen);
                        var h = GetHash(key);
                        long curVal = h.TryGetValue(f, out var existing)
                            ? long.Parse(S(existing)) : 0;
                        long total = curVal + delta;
                        h[f] = B(total.ToString());
                        return IntReply(total, id);
                    }
                    case Codec.Op.Scan:
                    {
                        ulong cursor = Codec.GetU64(args, 0);
                        int count = (int)Codec.GetU32(args, 8);
                        var all = _store.Keys
                            .Where(k => k.StartsWith(key)
                                        && _store[k] is byte[])
                            .OrderBy(k => k).ToList();
                        var page = all.Skip((int)Math.Min(cursor, (ulong)all.Count))
                            .Take(count).ToList();
                        ulong next = cursor + (ulong)page.Count < (ulong)all.Count
                            ? cursor + (ulong)page.Count : 0;
                        var vals = page.Select(k => (object)B(k)).ToList();
                        var prefix = new byte[8];
                        Codec.PutU64(prefix, 0, next);
                        return Reply(0x05,
                            prefix.Concat(ArrayBody(vals)).ToArray(), 0, id);
                    }
                    case Codec.Op.MGet:
                    {
                        int count = (int)Codec.GetU32(args, 0);
                        int off = 4;
                        var vals = new List<object>();
                        for (int i = 0; i < count; i++)
                        {
                            int klen = Codec.GetU16(args, off);
                            string k = S(args.Skip(off + 2).Take(klen).ToArray());
                            off += 2 + klen;
                            vals.Add(_store.TryGetValue(k, out var v)
                                && v is byte[] bv ? bv : null);
                        }
                        return Reply(0x05, ArrayBody(vals), 0, id);
                    }
                    case Codec.Op.MSet:
                    {
                        int count = (int)Codec.GetU32(args, 0);
                        int off = 4;
                        var pairs = new List<object[]>();
                        for (int i = 0; i < count; i++)
                        {
                            int klen = Codec.GetU16(args, off);
                            string k = S(args.Skip(off + 2).Take(klen).ToArray());
                            off += 2 + klen;
                            int vlen = (int)Codec.GetU32(args, off);
                            byte[] v = args.Skip(off + 4).Take(vlen).ToArray();
                            off += 4 + vlen;
                            pairs.Add(new object[] { k, v });
                        }
                        if (pairs.Any(p => (string)p[0] == "boom"))
                        {
                            int applied = 0, bitmap = 0;
                            for (int i = 0; i < pairs.Count; i++)
                            {
                                if ((string)pairs[i][0] == "boom") break;
                                _store[(string)pairs[i][0]] = pairs[i][1];
                                applied++;
                                bitmap |= (1 << i);
                            }
                            var appliedVal = new byte[4];
                            Codec.PutU32(appliedVal, 0, (uint)applied);
                            byte[] details = Codec.Tlv(0x01, appliedVal)
                                .Concat(Codec.Tlv(0x06,
                                    new[] { (byte)bitmap })).ToArray();
                            return ErrReply(20, 2, 1, "partial", id, details);
                        }
                        foreach (var p in pairs) _store[(string)p[0]] = p[1];
                        return IntReply(count, id);
                    }
                    default:
                        return ErrReply(2, 0, 0, "unknown op", id, null);
                }
            }
        }

        private HashSet<string> GetSet(string key, bool create = true)
        {
            if (_store.TryGetValue(key, out var v) && v is HashSet<string> set)
                return set;
            if (!create) return null;
            set = new HashSet<string>();
            _store[key] = set;
            return set;
        }

        private Dictionary<string, byte[]> GetHash(string key, bool create = true)
        {
            if (_store.TryGetValue(key, out var v)
                    && v is Dictionary<string, byte[]> h)
                return h;
            if (!create) return null;
            h = new Dictionary<string, byte[]>();
            _store[key] = h;
            return h;
        }

        private byte[] Incr(string key, long delta, uint? id)
        {
            long cur = _store.TryGetValue(key, out var v) && v is byte[] bv
                ? long.Parse(S(bv)) : 0;
            long total = cur + delta;
            _store[key] = B(total.ToString());
            return IntReply(total, id);
        }
    }

    // ---- mock v1 line server ----
    internal sealed class MockV1
    {
        public int Port { get; }
        private readonly TcpListener _listener;
        private readonly Dictionary<string, string> _store =
            new Dictionary<string, string>();
        private readonly object _lock = new object();

        public MockV1()
        {
            _listener = new TcpListener(IPAddress.Loopback, 0);
            _listener.Start();
            Port = ((IPEndPoint)_listener.LocalEndpoint).Port;
            var t = new Thread(AcceptLoop) { IsBackground = true };
            t.Start();
        }

        public void Stop() => _listener.Stop();

        private void AcceptLoop()
        {
            try
            {
                while (true)
                {
                    var client = _listener.AcceptTcpClient();
                    client.NoDelay = true;
                    var t = new Thread(() => Serve(client))
                        { IsBackground = true };
                    t.Start();
                }
            }
            catch (Exception) { /* stopped */ }
        }

        private void Serve(TcpClient client)
        {
            try
            {
                var stream = client.GetStream();
                var reader = new StreamReader(stream, Encoding.GetEncoding("ISO-8859-1"));
                bool first = true;
                string line;
                while ((line = reader.ReadLine()) != null)
                {
                    if (first && line.Length > 0 && line[0] == '\0')
                    {
                        WriteLine(stream, "-ERR unknown command");
                        first = false;
                        continue;
                    }
                    first = false;
                    string[] p = line.Trim().Split(' ');
                    lock (_lock)
                    {
                        switch (p[0])
                        {
                            case "PING": WriteLine(stream, "+PONG"); break;
                            case "SET":
                                _store[p[1]] = p[2];
                                WriteLine(stream, "+OK");
                                break;
                            case "GET":
                                WriteLine(stream, _store.TryGetValue(p[1], out var v)
                                    ? "$" + v : "$-1");
                                break;
                            case "INCR":
                            {
                                long n = (_store.TryGetValue(p[1], out var cur)
                                    ? long.Parse(cur) : 0) + 1;
                                _store[p[1]] = n.ToString();
                                WriteLine(stream, ":" + n);
                                break;
                            }
                            case "QUIT":
                                WriteLine(stream, "+OK");
                                return;
                            default:
                                WriteLine(stream, "-ERR unknown command");
                                break;
                        }
                    }
                }
            }
            catch (Exception) { /* gone */ }
            finally { client.Close(); }
        }

        private static void WriteLine(Stream stream, string line)
        {
            byte[] bytes = Encoding.ASCII.GetBytes(line + "\n");
            stream.Write(bytes, 0, bytes.Length);
            stream.Flush();
        }
    }
}
