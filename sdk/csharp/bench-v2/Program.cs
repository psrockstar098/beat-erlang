using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Beat.V2;

// BEAT v2 C# bench: SDK vs raw hand-written v2 frame client, same
// run, 10 workloads (seqGET seqSET seqINCR mixed pipe10 pipe100
// batch100 concurrent pool pubsub). Raw collects values like a real
// client. In-process mock server (loopback).
// No v2 server on origin/main yet: measures client codec + loopback
// against a spec-faithful mock, NOT the real Zig server.
// Real server: BEAT_V2_ADDR=host:port (SDK + raw v2 only).
// 3 reps alternating order, median ops/s reported.
class Program
{
    static int Ops = 20000;
    static readonly byte[] Val = Encoding.UTF8.GetBytes(new string('x', 16));
    static string Host;
    static int Port;
    static int V1Port;

    record Result(double OpsS, double P50, double P99, double CpuS,
                  double RssMb, int Errors);

    static int Main(string[] args)
    {
        if (args.Length > 0) Ops = int.Parse(args[0]);
        var mock = new BenchMockV2();
        var mock1 = new BenchMockV1();
        V1Port = mock1.Port;
        string real = Environment.GetEnvironmentVariable("BEAT_V2_ADDR");
        if (!string.IsNullOrEmpty(real))
        {
            int i = real.LastIndexOf(':');
            Host = real.Substring(0, i);
            Port = int.Parse(real.Substring(i + 1));
        }
        else
        {
            Host = "127.0.0.1";
            Port = mock.Port;
        }
        Console.WriteLine($"BEAT v2 C# bench, {Ops} ops/workload, value 16B, "
            + $"server={(string.IsNullOrEmpty(real) ? "in-process mock (loopback)" : real)}, "
            + "3 reps alternating, median");
        using (var seed = Client.Connect(Opts()))
            seed.Set("bench:k", Val);

        int wins = 0;
        wins += Pair("seqGET", () => SdkSeq(0), () => RawSeq(0));
        wins += Pair("seqSET", () => SdkSeq(1), () => RawSeq(1));
        wins += Pair("seqINCR", () => SdkSeq(2), () => RawSeq(2));
        wins += Pair("mixed", () => SdkSeq(3), () => RawSeq(3));
        wins += Pair("pipe10", () => SdkPipeline(10), () => RawPipeline(10));
        wins += Pair("pipe100", () => SdkPipeline(100), () => RawPipeline(100));
        wins += Pair("batch100", () => SdkBatch(100), () => RawBatch(100));
        wins += Pair("concurrent", SdkConcurrent, RawConcurrent);
        wins += Pair("pool", SdkPool, RawPool);
        wins += Pair("pubsub", SdkPubSub, RawPubSub);
        Console.WriteLine($"WINS {wins}/10");
        mock.Stop();
        mock1.Stop();
        return 0;
    }

    static Options Opts()
    {
        var o = Options.Addr(Host + ":" + Port);
        o.TimeoutMs = 30000;
        return o;
    }

    static int Pair(string name, Func<List<long>> sdk, Func<List<long>> raw)
    {
        var sdkRes = new List<Result>();
        var rawRes = new List<Result>();
        for (int rep = 0; rep < 3; rep++)
        {
            if (rep % 2 == 0)
            {
                sdkRes.Add(Measure(sdk));
                rawRes.Add(Measure(raw));
            }
            else
            {
                rawRes.Add(Measure(raw));
                sdkRes.Add(Measure(sdk));
            }
        }
        var s = Median(sdkRes);
        var r = Median(rawRes);
        Report("sdk " + name, s);
        Report("raw v2 " + name, r);
        bool win = s.OpsS > r.OpsS && s.Errors == 0;
        Console.WriteLine($"  -> {(win ? "WIN" : "LOSS")} {s.OpsS / r.OpsS:F2}x raw");
        return win ? 1 : 0;
    }

    static Result Median(List<Result> res) =>
        res.OrderBy(r => r.OpsS).ElementAt(1);

    static Result Measure(Func<List<long>> fn)
    {
        var proc = Process.GetCurrentProcess();
        var cpu0 = proc.TotalProcessorTime;
        var sw = Stopwatch.StartNew();
        List<long> lat;
        int errors = 0;
        try { lat = fn(); }
        catch (Exception e)
        {
            Console.WriteLine("  ERROR " + e.Message);
            lat = new List<long>();
            errors = 1;
        }
        sw.Stop();
        double cpuS = (proc.TotalProcessorTime - cpu0).TotalSeconds;
        var sorted = lat.OrderBy(x => x).ToArray();
        double p50 = sorted.Length == 0 ? 0 : sorted[sorted.Length / 2];
        double p99 = sorted.Length == 0 ? 0
            : sorted[(int)(sorted.Length * 0.99)];
        double rssMb = proc.WorkingSet64 / 1048576.0;
        return new Result(Ops / sw.Elapsed.TotalSeconds, p50, p99,
                          cpuS, rssMb, errors);
    }

    static void Report(string name, Result r) =>
        Console.WriteLine($"{name,-28} {r.OpsS,9:F0} ops/s  "
            + $"p50 {r.P50,7:F1}us p99 {r.P99,8:F1}us  "
            + $"cpu {r.CpuS:F2}s rss {r.RssMb:F0}MB errors {r.Errors}");

    // ---- SDK workloads ----
    // kind: 0 GET, 1 SET, 2 INCR, 3 mixed cycle
    static List<long> SdkSeq(int kind)
    {
        using var c = Client.Connect(Opts());
        var lat = new List<long>();
        for (int i = 0; i < Ops; i++)
        {
            long t = Stopwatch.GetTimestamp();
            switch (kind == 3 ? i % 3 : kind)
            {
                case 0: c.Get("bench:k"); break;
                case 1: c.Set("bench:k", Val); break;
                default: c.Incr("bench:ctr"); break;
            }
            if (i % 10 == 0) lat.Add(ElapsedUs(t));
        }
        return lat;
    }

    static List<Client.Cmd> Cmds(int depth)
    {
        var cmds = new List<Client.Cmd>();
        for (int i = 0; i < depth; i++)
            cmds.Add(i % 2 == 0
                ? new Client.Cmd("get", "bench:k")
                : new Client.Cmd("set", "bench:k", Val));
        return cmds;
    }

    static List<long> SdkPipeline(int depth)
    {
        using var c = Client.Connect(Opts());
        var cmds = Cmds(depth);
        var lat = new List<long>();
        for (int i = 0; i < Ops / depth; i++)
        {
            long t = Stopwatch.GetTimestamp();
            c.Pipeline(cmds);
            lat.Add(ElapsedUs(t) / depth);
        }
        return lat;
    }

    static List<long> SdkBatch(int depth)
    {
        using var c = Client.Connect(Opts());
        var cmds = Cmds(depth);
        var lat = new List<long>();
        for (int i = 0; i < Ops / depth; i++)
        {
            long t = Stopwatch.GetTimestamp();
            c.Batch(cmds);
            lat.Add(ElapsedUs(t) / depth);
        }
        return lat;
    }

    static List<long> SdkConcurrent()
    {
        int per = Ops / 8;
        var tasks = Enumerable.Range(0, 8).Select(_ => Task.Run(() =>
        {
            using var c = Client.Connect(Opts());
            for (int i = 0; i < per; i++)
            {
                if (i % 2 == 0) c.Get("bench:k");
                else c.Set("bench:k", Val);
            }
            return 0;
        })).ToArray();
        Task.WaitAll(tasks);
        return new List<long> { 0 };
    }

    static List<long> SdkPool()
    {
        using var pool = new Pool(Opts(), 8, 60_000);
        int per = Ops / 32;
        var tasks = Enumerable.Range(0, 32).Select(_ => Task.Run(() =>
        {
            for (int i = 0; i < per; i++)
            {
                int j = i;
                pool.WithClient(c =>
                {
                    if (j % 2 == 0) c.Get("bench:k");
                    else c.Set("bench:k", Val);
                    return 0;
                });
            }
            return 0;
        })).ToArray();
        Task.WaitAll(tasks);
        return new List<long> { 0 };
    }

    static List<long> SdkPubSub()
    {
        using var sub = Client.Connect(Opts());
        sub.Subscribe("bench:chan");
        using var pub = Client.Connect(Opts());
        var reader = Task.Run(() =>
        {
            for (int i = 0; i < Ops; i++) sub.NextPush(30000);
        });
        var lat = new List<long>();
        for (int i = 0; i < Ops; i++)
        {
            long t = Stopwatch.GetTimestamp();
            pub.Publish("bench:chan", Val);
            if (i % 10 == 0) lat.Add(ElapsedUs(t));
        }
        reader.Wait(30000);
        return lat;
    }

    static long ElapsedUs(long start) =>
        (Stopwatch.GetTimestamp() - start) * 1000000L / Stopwatch.Frequency;


    // Family-matched socket (dual-stack to IPv4 literal blackholes
    // on IPv6-intercepted hosts; same fix as SDK dial).
    static TcpClient RawTcp(string host, int port)
    {
        var addr = Dns.GetHostAddresses(host)[0];
        var tcp = new TcpClient(addr.AddressFamily) { NoDelay = true };
        tcp.Connect(addr, port);
        return tcp;
    }

    // ---- raw v2 workloads ----
    sealed class Raw : IDisposable
    {
        static int U32Le(byte[] b, int o) =>
            b[o] | (b[o + 1] << 8) | (b[o + 2] << 16) | (b[o + 3] << 24);
        static long I64Le(byte[] b, int o) =>
            (uint)U32Le(b, o) | ((long)U32Le(b, o + 4) << 32);

        public TcpClient Tcp;
        public NetworkStream Stream;
        public byte[] Buf = new byte[65536];
        public int Off;
        public int Len;

        public Raw()
        {
            Tcp = RawTcp(Host, Port);
            Tcp.ReceiveTimeout = 30000;
            Stream = Tcp.GetStream();
            byte[] hello = Codec.FrameBytes(Codec.Op.Hello, new byte[0],
                                            Codec.HelloBody(Opts()));
            Stream.Write(hello, 0, hello.Length);
            Stream.Flush();
            ReadReply();
        }

        // Collect the reply value like a real client.
        public object ReadReply()
        {
            while (true)
            {
                int avail = Len - Off;
                if (avail >= 8)
                {
                    int type = Buf[Off] & 0xFF;
                    int flags = Buf[Off + 1] & 0xFF;
                    int bodyLen = U32Le(Buf, Off + 4);
                    int idLen = (flags & 0x02) != 0 ? 4 : 0;
                    int total = 8 + idLen + bodyLen;
                    if (avail >= total)
                    {
                        int bodyOff = Off + 8 + idLen;
                        int blen = bodyLen;
                        if ((flags & 0x10) != 0)
                        {
                            int extLen = (Buf[bodyOff] & 0xFF)
                                | ((Buf[bodyOff + 1] & 0xFF) << 8);
                            bodyOff += extLen;
                            blen -= extLen;
                        }
                        object v;
                        switch (type)
                        {
                            case 0x00: v = true; break;
                            case 0x01:
                            case 0x08:
                                v = Buf.Skip(bodyOff).Take(blen).ToArray();
                                break;
                            case 0x02: v = I64Le(Buf, bodyOff); break;
                            case 0x03: v = Buf[bodyOff] == 1; break;
                            case 0x09: v = DecodeSlots(bodyOff, blen); break;
                            default: v = null; break;
                        }
                        Off += total;
                        if (Off == Len) { Off = 0; Len = 0; }
                        return v;
                    }
                }
                if (Off > 0)
                {
                    Array.Copy(Buf, Off, Buf, 0, Len - Off);
                    Len -= Off;
                    Off = 0;
                }
                if (Len == Buf.Length) Array.Resize(ref Buf, Buf.Length * 2);
                int n = Stream.Read(Buf, Len, Buf.Length - Len);
                if (n <= 0) throw new IOException("closed");
                Len += n;
            }
        }

        List<object> DecodeSlots(int bodyOff, int blen)
        {
            var slots = new List<object>();
            int p = bodyOff, end = bodyOff + blen;
            while (p < end)
            {
                int type = Buf[p] & 0xFF;
                int flags = Buf[p + 1] & 0xFF;
                int slotBody = U32Le(Buf, p + 4);
                int idLen = (flags & 0x02) != 0 ? 4 : 0;
                int bOff = p + 8 + idLen;
                int bLen = slotBody;
                if ((flags & 0x10) != 0)
                {
                    int extLen = (Buf[bOff] & 0xFF)
                        | ((Buf[bOff + 1] & 0xFF) << 8);
                    bOff += extLen;
                    bLen -= extLen;
                }
                object v;
                switch (type)
                {
                    case 0x00: v = true; break;
                    case 0x01: v = Buf.Skip(bOff).Take(bLen).ToArray(); break;
                    case 0x02: v = I64Le(Buf, bOff); break;
                    case 0x03: v = Buf[bOff] == 1; break;
                    default: v = null; break;
                }
                slots.Add(v);
                p += 8 + idLen + slotBody;
            }
            return slots;
        }

        public void Dispose() => Tcp.Close();
    }

    static readonly byte[] GetF = Codec.FrameBytes(Codec.Op.Get,
        Encoding.UTF8.GetBytes("bench:k"), new byte[0]);
    static readonly byte[] SetF = Codec.FrameBytes(Codec.Op.Set,
        Encoding.UTF8.GetBytes("bench:k"), Val);
    static readonly byte[] IncrF = Codec.FrameBytes(Codec.Op.Incr,
        Encoding.UTF8.GetBytes("bench:ctr"), new byte[0]);
    static readonly byte[] PubF = Codec.FrameBytes(Codec.Op.Publish,
        Encoding.UTF8.GetBytes("bench:chan"), Val);
    static readonly byte[] SubF = Codec.FrameBytes(Codec.Op.Subscribe,
        Encoding.UTF8.GetBytes("bench:chan"), new byte[0]);

    static List<long> RawSeq(int kind)
    {
        using var r = new Raw();
        var lat = new List<long>();
        for (int i = 0; i < Ops; i++)
        {
            long t = Stopwatch.GetTimestamp();
            byte[] f;
            switch (kind == 3 ? i % 3 : kind)
            {
                case 0: f = GetF; break;
                case 1: f = SetF; break;
                default: f = IncrF; break;
            }
            r.Stream.Write(f, 0, f.Length);
            r.Stream.Flush();
            r.ReadReply();
            if (i % 10 == 0) lat.Add(ElapsedUs(t));
        }
        return lat;
    }

    static byte[] PipeWire(int depth)
    {
        var wire = new List<byte>();
        for (int i = 0; i < depth; i++)
            wire.AddRange(i % 2 == 0 ? GetF : SetF);
        return wire.ToArray();
    }

    static List<long> RawBatch(int depth)
    {
        using var r = new Raw();
        byte[] wire = Codec.FrameBytes(Codec.Op.Batch, new byte[0],
                                       PipeWire(depth));
        var lat = new List<long>();
        for (int i = 0; i < Ops / depth; i++)
        {
            long t = Stopwatch.GetTimestamp();
            r.Stream.Write(wire, 0, wire.Length);
            r.Stream.Flush();
            r.ReadReply();
            lat.Add(ElapsedUs(t) / depth);
        }
        return lat;
    }

    static List<long> RawPool()
    {
        var queue = new System.Collections.Concurrent.BlockingCollection<Raw>(8);
        for (int i = 0; i < 8; i++) queue.Add(new Raw());
        int per = Ops / 32;
        var tasks = Enumerable.Range(0, 32).Select(_ => Task.Run(() =>
        {
            for (int i = 0; i < per; i++)
            {
                var r = queue.Take();
                try
                {
                    byte[] f = i % 2 == 0 ? GetF : SetF;
                    r.Stream.Write(f, 0, f.Length);
                    r.Stream.Flush();
                    r.ReadReply();
                }
                finally { queue.Add(r); }
            }
            return 0;
        })).ToArray();
        Task.WaitAll(tasks);
        Raw raw;
        while (queue.TryTake(out raw)) raw.Dispose();
        return new List<long> { 0 };
    }

    static List<long> RawPubSub()
    {
        using var sub = new Raw();
        sub.Stream.Write(SubF, 0, SubF.Length);
        sub.Stream.Flush();
        sub.ReadReply();
        using var pub = new Raw();
        var reader = Task.Run(() =>
        {
            for (int i = 0; i < Ops; i++) sub.ReadReply();
        });
        var lat = new List<long>();
        for (int i = 0; i < Ops; i++)
        {
            long t = Stopwatch.GetTimestamp();
            pub.Stream.Write(PubF, 0, PubF.Length);
            pub.Stream.Flush();
            pub.ReadReply();
            if (i % 10 == 0) lat.Add(ElapsedUs(t));
        }
        reader.Wait(30000);
        return lat;
    }

    static List<long> RawPipeline(int depth)
    {
        using var r = new Raw();
        var wire = new List<byte>();
        for (int i = 0; i < depth; i++)
            wire.AddRange(i % 2 == 0 ? GetF : SetF);
        byte[] wireBytes = wire.ToArray();
        var lat = new List<long>();
        for (int i = 0; i < Ops / depth; i++)
        {
            long t = Stopwatch.GetTimestamp();
            r.Stream.Write(wireBytes, 0, wireBytes.Length);
            r.Stream.Flush();
            for (int j = 0; j < depth; j++) r.ReadReply();
            lat.Add(ElapsedUs(t) / depth);
        }
        return lat;
    }

    static List<long> RawConcurrent()
    {
        int per = Ops / 8;
        var tasks = Enumerable.Range(0, 8).Select(_ => Task.Run(() =>
        {
            using var r = new Raw();
            for (int i = 0; i < per; i++)
            {
                byte[] f = i % 2 == 0 ? GetF : SetF;
                r.Stream.Write(f, 0, f.Length);
                r.Stream.Flush();
                r.ReadReply();
            }
            return 0;
        })).ToArray();
        Task.WaitAll(tasks);
        return new List<long> { 0 };
    }

    // ---- raw v1 workloads ----
    static List<long> RawV1Seq()
    {
        using var tcp = RawTcp("127.0.0.1", V1Port);
        tcp.ReceiveTimeout = 30000;
        var stream = tcp.GetStream();
        var reader = new StreamReader(stream, Encoding.GetEncoding("ISO-8859-1"));
        byte[] get = Encoding.UTF8.GetBytes("GET bench:k\n");
        byte[] set = Encoding.UTF8.GetBytes(
            "SET bench:k " + Encoding.UTF8.GetString(Val) + "\n");
        stream.Write(set, 0, set.Length);
        stream.Flush();
        reader.ReadLine();
        var lat = new List<long>();
        for (int i = 0; i < Ops; i++)
        {
            long t = Stopwatch.GetTimestamp();
            byte[] line = i % 2 == 0 ? get : set;
            stream.Write(line, 0, line.Length);
            stream.Flush();
            reader.ReadLine();
            if (i % 10 == 0) lat.Add(ElapsedUs(t));
        }
        return lat;
    }

    static List<long> RawV1Pipeline()
    {
        using var tcp = RawTcp("127.0.0.1", V1Port);
        tcp.ReceiveTimeout = 30000;
        var stream = tcp.GetStream();
        var reader = new StreamReader(stream, Encoding.GetEncoding("ISO-8859-1"));
        var sb = new StringBuilder();
        for (int i = 0; i < 100; i++)
            sb.Append(i % 2 == 0 ? "GET bench:k\n"
                : "SET bench:k " + Encoding.UTF8.GetString(Val) + "\n");
        byte[] wire = Encoding.UTF8.GetBytes(sb.ToString());
        var lat = new List<long>();
        for (int i = 0; i < Ops / 100; i++)
        {
            long t = Stopwatch.GetTimestamp();
            stream.Write(wire, 0, wire.Length);
            stream.Flush();
            for (int j = 0; j < 100; j++) reader.ReadLine();
            lat.Add(ElapsedUs(t) / 100);
        }
        return lat;
    }

    // ---- minimal mocks ----
    sealed class BenchMockV2
    {
        public int Port { get; }
        private readonly TcpListener _listener;
        private readonly Dictionary<string, byte[]> _store =
            new Dictionary<string, byte[]>();
        private readonly Dictionary<string, long> _counters =
            new Dictionary<string, long>();
        private readonly Dictionary<string, List<TcpClient>> _subs =
            new Dictionary<string, List<TcpClient>>();
        private readonly object _lock = new object();

        public BenchMockV2()
        {
            _listener = new TcpListener(IPAddress.Loopback, 0);
            _listener.Start();
            Port = ((IPEndPoint)_listener.LocalEndpoint).Port;
            new Thread(AcceptLoop) { IsBackground = true }.Start();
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
                    new Thread(() => Serve(client)) { IsBackground = true }
                        .Start();
                }
            }
            catch (Exception) { /* stopped */ }
        }

        private void Serve(TcpClient client)
        {
            try
            {
                var stream = client.GetStream();
                byte[] buf = new byte[65536];
                int len = 0;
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
                        if (len == buf.Length)
                            Array.Resize(ref buf, buf.Length * 2);
                        int n = stream.Read(buf, len, buf.Length - len);
                        if (n <= 0) return;
                        len += n;
                        continue;
                    }
                    byte[] outBytes = Handle(fr, client);
                    if ((fr.Flags & 0x01) == 0)
                    {
                        stream.Write(outBytes, 0, outBytes.Length);
                        stream.Flush();
                    }
                    if (fr.Type == Codec.Op.Quit) return;
                }
            }
            catch (Exception) { /* gone */ }
            finally { client.Close(); }
        }

        private byte[] Reply(int type, byte[] body) =>
            Codec.FrameBytes(type, new byte[0], body);

        private byte[] Handle(Codec.Frame fr, TcpClient client = null)
        {
            switch (fr.Type)
            {
                case Codec.Op.Hello:
                {
                    var fixedPart = new byte[50];
                    Codec.PutU16(fixedPart, 0, 2);
                    Codec.PutU32(fixedPart, 2, 0x3FF);
                    Codec.PutU32(fixedPart, 6, 1024);
                    Codec.PutU32(fixedPart, 10, 1048576);
                    Codec.PutU32(fixedPart, 14, 16777216);
                    Codec.PutU32(fixedPart, 18, 10000);
                    Codec.PutU32(fixedPart, 22, 1024);
                    Codec.PutU32(fixedPart, 26, 16777216);
                    Codec.PutU32(fixedPart, 30, 262144);
                    fixedPart[34] = 1;
                    fixedPart[35] = 3;
                    Codec.PutU64(fixedPart, 38, 7);
                    Codec.PutU32(fixedPart, 46, 86400000);
                    return Reply(0x00, fixedPart);
                }
                case Codec.Op.Batch:
                {
                    var slots = new List<byte>();
                    int off = 0;
                    while (off < fr.Body.Length)
                    {
                        var sub = Codec.ParseFrame(fr.Body, off,
                            fr.Body.Length - off, Codec.MaxFrameBody,
                            out int consumed);
                        off += consumed;
                        byte[] slot = Handle(sub, client);
                        if ((sub.Flags & 0x01) == 0) slots.AddRange(slot);
                    }
                    return Reply(0x09, slots.ToArray());
                }
                case Codec.Op.Get:
                {
                    string key = Encoding.UTF8.GetString(
                        fr.Body.Take(fr.Hint).ToArray());
                    lock (_lock)
                    {
                        return _store.TryGetValue(key, out var v)
                            ? Reply(0x01, v)
                            : Reply(0x04, new byte[0]);
                    }
                }
                case Codec.Op.Set:
                {
                    string key = Encoding.UTF8.GetString(
                        fr.Body.Take(fr.Hint).ToArray());
                    lock (_lock)
                        _store[key] = fr.Body.Skip(fr.Hint).ToArray();
                    return Reply(0x00, new byte[0]);
                }
                case Codec.Op.Incr:
                {
                    string key = Encoding.UTF8.GetString(
                        fr.Body.Take(fr.Hint).ToArray());
                    lock (_lock)
                    {
                        long n = (_counters.TryGetValue(key, out var cur)
                            ? cur : 0) + 1;
                        _counters[key] = n;
                        var body = new byte[8];
                        Codec.PutI64(body, 0, n);
                        return Reply(0x02, body);
                    }
                }
                case Codec.Op.Subscribe:
                {
                    string chan = Encoding.UTF8.GetString(
                        fr.Body.Take(fr.Hint).ToArray());
                    lock (_lock)
                    {
                        if (!_subs.TryGetValue(chan, out var list))
                            _subs[chan] = list = new List<TcpClient>();
                        if (client != null) list.Add(client);
                    }
                    return Reply(0x00, new byte[0]);
                }
                case Codec.Op.Publish:
                {
                    string chan = Encoding.UTF8.GetString(
                        fr.Body.Take(fr.Hint).ToArray());
                    byte[] msg = fr.Body.Skip(fr.Hint).ToArray();
                    var pushBody = new List<byte>();
                    var chanBytes = Encoding.UTF8.GetBytes(chan);
                    var hdr = new byte[2 + chanBytes.Length + 2 + 16];
                    Codec.PutU16(hdr, 0, chanBytes.Length);
                    Array.Copy(chanBytes, 0, hdr, 2, chanBytes.Length);
                    Codec.PutU64(hdr, 2 + chanBytes.Length + 2, 1);
                    Codec.PutU64(hdr, 2 + chanBytes.Length + 10, 7);
                    pushBody.AddRange(hdr);
                    pushBody.AddRange(msg);
                    byte[] push = Reply(0x08, pushBody.ToArray());
                    int delivered = 0;
                    List<TcpClient> targets;
                    lock (_lock)
                        targets = _subs.TryGetValue(chan, out var l)
                            ? new List<TcpClient>(l) : new List<TcpClient>();
                    foreach (var t in targets)
                    {
                        try
                        {
                            lock (t)
                            {
                                var ts = t.GetStream();
                                ts.Write(push, 0, push.Length);
                                ts.Flush();
                            }
                            delivered++;
                        }
                        catch (Exception) { }
                    }
                    var body = new byte[8];
                    Codec.PutI64(body, 0, delivered);
                    return Reply(0x02, body);
                }
                case Codec.Op.Quit:
                    return Reply(0x00, new byte[0]);
                default:
                    return Reply(0x00, new byte[0]);
            }
        }
    }

    sealed class BenchMockV1
    {
        public int Port { get; }
        private readonly TcpListener _listener;
        private readonly Dictionary<string, string> _store =
            new Dictionary<string, string>();
        private readonly object _lock = new object();

        public BenchMockV1()
        {
            _listener = new TcpListener(IPAddress.Loopback, 0);
            _listener.Start();
            Port = ((IPEndPoint)_listener.LocalEndpoint).Port;
            new Thread(AcceptLoop) { IsBackground = true }.Start();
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
                    new Thread(() => Serve(client)) { IsBackground = true }
                        .Start();
                }
            }
            catch (Exception) { /* stopped */ }
        }

        private void Serve(TcpClient client)
        {
            try
            {
                var stream = client.GetStream();
                var reader = new StreamReader(stream,
                    Encoding.GetEncoding("ISO-8859-1"));
                string line;
                while ((line = reader.ReadLine()) != null)
                {
                    string[] p = line.Trim().Split(' ');
                    string reply;
                    lock (_lock)
                    {
                        switch (p[0])
                        {
                            case "SET":
                                _store[p[1]] = p[2];
                                reply = "+OK";
                                break;
                            case "GET":
                                reply = _store.TryGetValue(p[1], out var v)
                                    ? "$" + v : "$-1";
                                break;
                            default:
                                reply = "-ERR unknown command";
                                break;
                        }
                    }
                    byte[] bytes = Encoding.ASCII.GetBytes(reply + "\n");
                    stream.Write(bytes, 0, bytes.Length);
                    stream.Flush();
                }
            }
            catch (Exception) { /* gone */ }
            finally { client.Close(); }
        }
    }
}
