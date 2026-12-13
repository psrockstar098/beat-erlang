using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Beat;

// Raw C# Socket vs Beat SDK, same server, paired interleaved bursts
// (alternating order so load drift hits both sides equally).
//   BEAT_ADDR=127.0.0.1:5555 dotnet run --project bench -c Release
//   ... -- --ramp 100,500,1000,2000     concurrent ramp levels
//   ... -- --quick                      fewer ops (smoke)
// Raw client is competent hand-written code: prebuilt lines, reused
// receive buffer, in-place scan, NoDelay. It checks reply prefixes
// only; the SDK additionally parses typed results.
class Program
{
    static string Addr = Environment.GetEnvironmentVariable("BEAT_ADDR") ?? "127.0.0.1:5555";
    static string Host = Addr.Substring(0, Addr.LastIndexOf(':'));
    static int Port = int.Parse(Addr.Substring(Addr.LastIndexOf(':') + 1));
    static bool Quick;

    static async Task Main(string[] args)
    {
        ThreadPool.SetMinThreads(4096, 4096);
        Quick = Array.IndexOf(args, "--quick") >= 0;
        string? rampArg = null;
        for (int i = 0; i + 1 < args.Length; i++)
            if (args[i] == "--ramp") rampArg = args[i + 1];

        Console.WriteLine("server " + Addr + " loadavg " + LoadAvg());
        await Setup();
        if (Array.IndexOf(args, "--alloc") >= 0) { await AllocProbe(); return; }
        if (Array.IndexOf(args, "--skip-paired") < 0) await Paired();
        if (rampArg != null)
            foreach (var level in rampArg.Split(','))
                await Ramp(int.Parse(level));
        Console.WriteLine("loadavg " + LoadAvg());
    }

    static string LoadAvg()
    {
        try { return System.IO.File.ReadAllText("/proc/loadavg").Split(' ')[0]; }
        catch { return "?"; }
    }

    static async Task AllocProbe()
    {
        await using var sdk = await BeatClient.ConnectAsync(Addr);
        for (int i = 0; i < 200; i++) await sdk.PingAsync();
        long before = GC.GetAllocatedBytesForCurrentThread();
        var sw = Stopwatch.StartNew();
        for (int i = 0; i < 5000; i++) await sdk.PingAsync();
        sw.Stop();
        long alloc = GC.GetAllocatedBytesForCurrentThread() - before;
        Console.WriteLine($"sdk ping alloc {alloc / 5000} B/op, {5000 / sw.Elapsed.TotalSeconds:N0} ops/s, thread {Environment.CurrentManagedThreadId}");
        before = GC.GetAllocatedBytesForCurrentThread();
        sw.Restart();
        for (int i = 0; i < 5000; i++) sdk.PingAsync().GetAwaiter().GetResult();
        sw.Stop();
        alloc = GC.GetAllocatedBytesForCurrentThread() - before;
        Console.WriteLine($"sdk ping sync-wait alloc {alloc / 5000} B/op, {5000 / sw.Elapsed.TotalSeconds:N0} ops/s, thread {Environment.CurrentManagedThreadId}");
        using var raw = new Raw();
        var line = Line("PING");
        for (int i = 0; i < 200; i++) raw.Op(line);
        before = GC.GetAllocatedBytesForCurrentThread();
        sw.Restart();
        for (int i = 0; i < 5000; i++) raw.Op(line);
        sw.Stop();
        alloc = GC.GetAllocatedBytesForCurrentThread() - before;
        Console.WriteLine($"raw ping alloc {alloc / 5000} B/op, {5000 / sw.Elapsed.TotalSeconds:N0} ops/s");

    }

    static async Task Setup()
    {
        await using var c = await BeatClient.ConnectAsync(Addr);
        await c.SetAsync("bench:get", "value");
        await c.SetAsync("bench:set", "value");
        await c.DelAsync("bench:incr");
        await c.AddSetAsync("bench:setkey", "member");
    }

    // ---------- raw client ----------
    sealed class Raw : IDisposable
    {
        private readonly Socket _s;
        private readonly byte[] _rbuf = new byte[8192];
        private int _rpos, _rlen;
        public Raw()
        {
            _s = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp)
                { NoDelay = true };
            _s.Connect(Host, Port);
        }
        public void Send(byte[] line)
        {
            int sent = 0;
            while (sent < line.Length)
                sent += _s.Send(line, sent, line.Length - sent, SocketFlags.None);
        }
        // Read one reply line, return its prefix byte.
        public byte ReadReply()
        {
            while (true)
            {
                int avail = _rlen - _rpos;
                if (avail > 0)
                {
                    int nl = Array.IndexOf(_rbuf, (byte)'\n', _rpos, avail);
                    if (nl >= 0)
                    {
                        byte prefix = _rbuf[_rpos];
                        if (prefix == (byte)'*')
                        {
                            // consume member lines too
                            int count = int.Parse(Encoding.ASCII.GetString(
                                _rbuf, _rpos + 1, nl - _rpos - 1));
                            _rpos = nl + 1;
                            for (int i = 0; i < count; i++) ReadReply();
                            return prefix;
                        }
                        _rpos = nl + 1;
                        if (_rpos == _rlen) { _rpos = 0; _rlen = 0; }
                        return prefix;
                    }
                }
                if (_rpos > 0)
                {
                    Buffer.BlockCopy(_rbuf, _rpos, _rbuf, 0, avail);
                    _rpos = 0; _rlen = avail;
                }
                int n = _s.Receive(_rbuf, _rlen, _rbuf.Length - _rlen, SocketFlags.None);
                if (n <= 0) throw new Exception("raw: eof");
                _rlen += n;
            }
        }
        public void Op(byte[] line)
        {
            Send(line);
            if (ReadReply() == (byte)'-') throw new Exception("raw: server error");
        }
        public void Dispose() => _s.Dispose();
    }

    static byte[] Line(string s) => Encoding.ASCII.GetBytes(s + "\n");

    // ---------- paired sequential ----------
    sealed class Workload
    {
        public string Name = "";
        public Func<Raw, int, Task> RawRun = null!;
        public Func<BeatClient, int, Task> SdkRun = null!;
    }

    static async Task Paired()
    {
        int burst = Quick ? 500 : 2000;
        int rounds = Quick ? 5 : 15;
        var ping = Line("PING");
        var get = Line("GET bench:get");
        var getMiss = Line("GET bench:missing");
        var set = Line("SET bench:set value");
        var incr = Line("INCR bench:incr");
        var hasset = Line("HASSET bench:setkey member");
        byte[][] mixed = { set, get, incr, hasset };

        BeatBatch PipeBatch(int depth)
        {
            var b = new BeatBatch();
            for (int i = 0; i < depth; i++)
            {
                if (i % 2 == 0) b.Set("bench:set", "value");
                else b.Get("bench:get");
            }
            return b;
        }
        byte[] PipeBytes(int depth)
        {
            var sb = new StringBuilder();
            for (int i = 0; i < depth; i++)
                sb.Append(i % 2 == 0 ? "SET bench:set value\n" : "GET bench:get\n");
            return Encoding.ASCII.GetBytes(sb.ToString());
        }
        var pipe10 = PipeBatch(10); var pipe10Raw = PipeBytes(10);
        var pipe100 = PipeBatch(100); var pipe100Raw = PipeBytes(100);
        var results100 = new BeatResult[100];

        // SDK loops are written out per workload so the harness itself
        // allocates nothing per op (no AsTask()/async-lambda per call):
        // this models a user awaiting in a loop, which is the API's
        // intended shape.
        Workload Single(string name, byte[] line, Func<BeatClient, int, Task> sdkRun) =>
            new Workload
            {
                Name = name,
                RawRun = (raw, n) => { for (int i = 0; i < n; i++) raw.Op(line); return Task.CompletedTask; },
                SdkRun = sdkRun,
            };

        var workloads = new List<Workload>
        {
            Single("PING", ping, async (sdk, n) => { for (int i = 0; i < n; i++) await sdk.PingAsync(); }),
            Single("GET hit", get, async (sdk, n) => { for (int i = 0; i < n; i++) await sdk.GetAsync("bench:get"); }),
            Single("GET miss", getMiss, async (sdk, n) => { for (int i = 0; i < n; i++) await sdk.GetAsync("bench:missing"); }),
            Single("SET", set, async (sdk, n) => { for (int i = 0; i < n; i++) await sdk.SetAsync("bench:set", "value"); }),
            Single("INCR", incr, async (sdk, n) => { for (int i = 0; i < n; i++) await sdk.IncrAsync("bench:incr"); }),
            Single("HASSET", hasset, async (sdk, n) => { for (int i = 0; i < n; i++) await sdk.HasSetAsync("bench:setkey", "member"); }),
            new Workload
            {
                Name = "mixed",
                RawRun = (raw, n) => { for (int i = 0; i < n; i++) raw.Op(mixed[i & 3]); return Task.CompletedTask; },
                SdkRun = async (sdk, n) =>
                {
                    for (int i = 0; i < n; i++)
                    {
                        switch (i & 3)
                        {
                            case 0: await sdk.SetAsync("bench:set", "value"); break;
                            case 1: await sdk.GetAsync("bench:get"); break;
                            case 2: await sdk.IncrAsync("bench:incr"); break;
                            default: await sdk.HasSetAsync("bench:setkey", "member"); break;
                        }
                    }
                },
            },
            new Workload
            {
                Name = "pipeline10",
                RawRun = (raw, n) =>
                {
                    for (int i = 0; i < n / 10; i++)
                    {
                        raw.Send(pipe10Raw);
                        for (int j = 0; j < 10; j++)
                            if (raw.ReadReply() == (byte)'-') throw new Exception("raw pipe error");
                    }
                    return Task.CompletedTask;
                },
                SdkRun = async (sdk, n) =>
                {
                    for (int i = 0; i < n / 10; i++)
                    {
                        int ok = await sdk.PipelineIntoAsync(pipe10, results100);
                        if (ok != 10) throw new Exception("sdk pipe10 ok=" + ok);
                    }
                },
            },
            new Workload
            {
                Name = "pipeline100",
                RawRun = (raw, n) =>
                {
                    for (int i = 0; i < n / 100; i++)
                    {
                        raw.Send(pipe100Raw);
                        for (int j = 0; j < 100; j++)
                            if (raw.ReadReply() == (byte)'-') throw new Exception("raw pipe error");
                    }
                    return Task.CompletedTask;
                },
                SdkRun = async (sdk, n) =>
                {
                    for (int i = 0; i < n / 100; i++)
                    {
                        int ok = await sdk.PipelineIntoAsync(pipe100, results100);
                        if (ok != 100) throw new Exception("sdk pipe100 ok=" + ok);
                    }
                },
            },
        };

        using var raw = new Raw();
        await using var sdk = await BeatClient.ConnectAsync(Addr);
        Console.WriteLine($"paired bursts: {rounds} rounds x {burst} ops/side, alternating order, median");
        Console.WriteLine($"{"workload",-14} {"raw ops/s",12} {"sdk ops/s",12} {"sdk vs raw",11} {"sdk alloc B/op",15}");
        int wins = 0;
        foreach (var w in workloads)
        {
            // warmup both
            await w.RawRun(raw, 200);
            await w.SdkRun(sdk, 200);
            var rawRates = new List<double>();
            var sdkRates = new List<double>();
            long allocBefore = GC.GetAllocatedBytesForCurrentThread();
            long sdkOps = 0;
            for (int r = 0; r < rounds; r++)
            {
                async Task<double> TimeRaw()
                {
                    var sw = Stopwatch.StartNew();
                    await w.RawRun(raw, burst);
                    sw.Stop();
                    return burst / sw.Elapsed.TotalSeconds;
                }
                async Task<double> TimeSdk()
                {
                    var sw = Stopwatch.StartNew();
                    await w.SdkRun(sdk, burst);
                    sw.Stop();
                    sdkOps += burst;
                    return burst / sw.Elapsed.TotalSeconds;
                }
                if (r % 2 == 0) { rawRates.Add(await TimeRaw()); sdkRates.Add(await TimeSdk()); }
                else { sdkRates.Add(await TimeSdk()); rawRates.Add(await TimeRaw()); }
            }
            long allocPerOp = sdkOps > 0
                ? (GC.GetAllocatedBytesForCurrentThread() - allocBefore) / sdkOps : 0;
            double rawMed = Median(rawRates), sdkMed = Median(sdkRates);
            double vs = (sdkMed / rawMed - 1) * 100;
            if (vs > 0) wins++;
            Console.WriteLine($"{w.Name,-14} {rawMed,12:N0} {sdkMed,12:N0} {vs,10:+0.0;-0.0}% {allocPerOp,15}");
        }
        Console.WriteLine($"sdk faster on {wins}/{workloads.Count} workloads");
    }

    static double Median(List<double> xs)
    {
        xs.Sort();
        return xs[xs.Count / 2];
    }

    // ---------- concurrent ramp ----------
    static async Task Ramp(int conns)
    {
        int totalOps = Quick ? 10000 : 60000;
        int perWorker = Math.Max(10, totalOps / conns);
        Console.WriteLine($"ramp {conns} conns x {perWorker} mixed ops");
        await RampSide("raw", conns, perWorker, async (id, ops, lat) =>
        {
            using var raw = new Raw();
            byte[][] mixed =
            {
                Line("SET bench:set value"), Line("GET bench:get"),
                Line("INCR bench:incr"), Line("HASSET bench:setkey member"),
            };
            await Task.Run(() =>
            {
                for (int i = 0; i < ops; i++)
                {
                    long t0 = Stopwatch.GetTimestamp();
                    raw.Op(mixed[i & 3]);
                    lat[i] = Stopwatch.GetTimestamp() - t0;
                }
            });
        });
        await RampSdk("sdk", conns, perWorker, asyncIo: false);
        await RampSdk("sdk-async", conns, perWorker, asyncIo: true);
    }

    static async Task RampSdk(string name, int conns, int perWorker, bool asyncIo)
    {
        var opts = new BeatOptions { Addr = Addr, AsyncIo = asyncIo };
        await using var pool = await BeatPool.CreateAsync(
            new BeatPoolOptions { ClientOptions = opts, Size = conns });
        await RampSide(name, conns, perWorker, async (id, ops, lat) =>
        {
            var client = await pool.AcquireAsync();
            try
            {
                for (int i = 0; i < ops; i++)
                {
                    long t0 = Stopwatch.GetTimestamp();
                    switch (i & 3)
                    {
                        case 0: await client.SetAsync("bench:set", "value"); break;
                        case 1: await client.GetAsync("bench:get"); break;
                        case 2: await client.IncrAsync("bench:incr"); break;
                        default: await client.HasSetAsync("bench:setkey", "member"); break;
                    }
                    lat[i] = Stopwatch.GetTimestamp() - t0;
                }
            }
            finally { pool.Release(client); }
        });
    }

    static async Task RampSide(string name, int conns, int perWorker,
        Func<int, int, long[], Task> worker)
    {
        var lats = new long[conns][];
        var tasks = new Task[conns];
        int errors = 0;
        long allocBefore = GC.GetTotalAllocatedBytes();
        var sw = Stopwatch.StartNew();
        for (int i = 0; i < conns; i++)
        {
            int id = i;
            lats[id] = new long[perWorker];
            tasks[id] = Task.Run(async () =>
            {
                try { await worker(id, perWorker, lats[id]); }
                catch { Interlocked.Increment(ref errors); }
            });
        }
        await Task.WhenAll(tasks);
        sw.Stop();
        long ops = (long)conns * perWorker;
        var all = new List<long>((int)ops);
        foreach (var l in lats) all.AddRange(l);
        all.Sort();
        double Ms(long ticks) => ticks * 1000.0 / Stopwatch.Frequency;
        long allocPerOp = (GC.GetTotalAllocatedBytes() - allocBefore) / Math.Max(1, ops);
        long rssMb = Process.GetCurrentProcess().WorkingSet64 / (1024 * 1024);
        Console.WriteLine(
            $"  {name,-10} held={conns - errors}/{conns} errors={errors} " +
            $"ops/s={ops / sw.Elapsed.TotalSeconds:N0} " +
            $"p50={Ms(all[all.Count / 2]):F2}ms p99={Ms(all[(int)(all.Count * 0.99)]):F2}ms " +
            $"alloc={allocPerOp}B/op rss={rssMb}MB");
    }
}
