using System;
using System.Collections.Generic;
using System.IO;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Beat;

// Zero-dependency conformance tests (no xUnit/NuGet).
//   dotnet run --project test                      mock protocol server
//   BEAT_ADDR=127.0.0.1:5555 dotnet run --project test   real server
//   BEAT_TLS_ADDR=.. BEAT_TLS_CA=.. BEAT_TLS_CERT=.. BEAT_TLS_KEY=..  + mTLS
// Exit code 0 = all pass.
class Program
{
    static int _pass, _fail;
    static string _prefix = "cs" + Guid.NewGuid().ToString("N").Substring(0, 8) + ":";
    static string K(string k) => _prefix + k;

    static void Check(bool cond, string name)
    {
        if (cond) { _pass++; Console.WriteLine("  ok   " + name); }
        else { _fail++; Console.WriteLine("  FAIL " + name); }
    }

    static async Task ThrowsKind(BeatErrorKind kind, Func<Task> body, string name)
    {
        try { await body(); Check(false, name + " (no throw)"); }
        catch (Exception ex) { Check(BeatErrors.KindOf(ex) == kind,
            name + " (kind=" + BeatErrors.KindOf(ex).ToToken() + ")"); }
    }

    static async Task<int> Main()
    {
        ThreadPool.SetMinThreads(64, 64); // mock server shares this process
        string? realAddr = Environment.GetEnvironmentVariable("BEAT_ADDR");
        MockServer? mock = null;
        string addr;
        if (realAddr != null) { addr = realAddr; Console.WriteLine("real server " + addr); }
        else
        {
            mock = new MockServer();
            mock.Start();
            addr = "127.0.0.1:" + mock.Port;
            Console.WriteLine("mock server " + addr);
        }
        var opts = new BeatOptions { Addr = addr, Timeout = TimeSpan.FromSeconds(30) };

        await Suite(opts, mock);
        if (mock != null) await MockOnly(opts, mock);
        await TlsSuite();

        mock?.Dispose();
        Console.WriteLine($"pass={_pass} fail={_fail}");
        return _fail == 0 ? 0 : 1;
    }

    static async Task Suite(BeatOptions opts, MockServer? mock)
    {
        await using var c = await BeatClient.ConnectAsync(opts);
        await c.PingAsync(); Check(true, "ping");
        await c.SetAsync(K("greeting"), "hello");
        Check(await c.GetAsync(K("greeting")) == "hello", "set/get");
        Check(await c.GetAsync(K("missing")) == null, "get miss null");
        Check(await c.DelAsync(K("greeting")), "del existed");
        Check(!await c.DelAsync(K("greeting")), "del missing false");

        Check(await c.IncrAsync(K("n")) == 1, "incr 1");
        Check(await c.IncrByAsync(K("n"), 41) == 42, "incrby 42");
        Check(await c.IncrByAsync(K("n"), -2) == 40, "incrby negative");
        Check(await c.DecrAsync(K("n")) == 39, "decr");
        await c.SetAsync(K("big"), "x");
        Check(await c.IncrByAsync(K("big-n"), long.MaxValue) == long.MaxValue, "incrby max");
        await ThrowsKind(BeatErrorKind.Server,
            async () => await c.IncrAsync(K("big-n")), "overflow is server error");
        await c.PingAsync(); Check(true, "usable after server error");

        await c.AddSetAsync(K("s"), "b");
        await c.AddSetAsync(K("s"), "a");
        await c.AddSetAsync(K("s"), "a");
        Check(await c.HasSetAsync(K("s"), "a"), "hasset true");
        Check(!await c.HasSetAsync(K("s"), "zz"), "hasset false");
        Check(await c.CardAsync(K("s")) == 2, "card 2");
        var members = await c.MembersAsync(K("s"));
        Check(members.Length == 2 && members[0] == "a" && members[1] == "b",
            "members sorted");
        Check(await c.DelSetAsync(K("s"), "a"), "delset existed");
        Check(!await c.DelSetAsync(K("s"), "a"), "delset missing false");
        Check(await c.CardAsync(K("no-set")) == 0, "card missing 0");
        Check((await c.MembersAsync(K("no-set"))).Length == 0, "members missing empty");

        Check(await c.TtlAsync(K("missing")) == -2, "ttl missing -2");
        await c.SetAsync(K("ttl"), "v");
        Check(await c.TtlAsync(K("ttl")) == -1, "ttl no expiry -1");
        Check(await c.ExpireAsync(K("ttl"), 100), "expire existed");
        long ttl = await c.TtlAsync(K("ttl"));
        Check(ttl > 0 && ttl <= 100, "ttl in range (" + ttl + ")");
        Check(!await c.ExpireAsync(K("missing"), 100), "expire missing false");
        Check(await c.ExpireAsync(K("ttl"), 0), "expire 0 existed");
        Check(await c.GetAsync(K("ttl")) == null, "expire 0 deleted");

        string bigValue = new string('v', 4096);
        await c.SetAsync(K("bigval"), bigValue);
        Check(await c.GetAsync(K("bigval")) == bigValue, "4096-byte value");

        // Client-side validation: nothing sent.
        long linesBefore = mock?.LinesReceived ?? 0;
        await ThrowsKind(BeatErrorKind.InvalidToken,
            async () => await c.SetAsync("has space", "v"), "invalid key token");
        await ThrowsKind(BeatErrorKind.InvalidToken,
            async () => await c.SetAsync(K("k"), new string('v', 4097)), "value too long");
        await ThrowsKind(BeatErrorKind.InvalidToken,
            async () => await c.GetAsync(""), "empty key");
        await ThrowsKind(BeatErrorKind.InvalidToken,
            async () => await c.ExpireAsync(K("k"), -1), "expire negative");
        if (mock != null)
            Check(mock.LinesReceived == linesBefore, "invalid tokens sent nothing");

        // Generic command + unknown verb surfaces server -ERR.
        var generic = await c.CommandAsync("PING", Array.Empty<string>());
        Check(generic.Ok && generic.Value == "PONG", "generic PING");
        await ThrowsKind(BeatErrorKind.Server,
            async () => await c.CommandAsync("NOSUCHVERB", new[] { "x" }),
            "unknown verb server error");

        // Pipeline: order, per-command server error, reusable batch.
        var batch = new BeatBatch()
            .Set(K("p"), "1").Get(K("p")).Incr(K("pn"))
            .Generic("NOSUCHVERB", "x").Get(K("p"));
        var results = new BeatResult[batch.Count];
        int ok = await c.PipelineIntoAsync(batch, results);
        Check(ok == 4 && results[1].Value == "1" && results[2].Int == 1 &&
              !results[3].Ok && results[3].Error is BeatServerException &&
              results[4].Value == "1", "pipeline order + per-command error");
        ok = await c.PipelineIntoAsync(batch, results); // reuse, stale slots cleared
        Check(ok == 4 && results[2].Int == 2, "pipeline batch reuse");
        var listed = await c.PipelineAsync(new[]
        {
            BeatCommand.Set(K("q"), "2"), BeatCommand.Get(K("q")),
            BeatCommand.Members(K("s")),
        });
        Check(listed[1].Value == "2" && listed[2].Members!.Length == 1,
            "pipeline command list");

        // Pub/sub on a dedicated connection.
        string chan = K("chan");
        await using var sub = await BeatSubscription.SubscribeAsync(opts, chan);
        Check(await c.PublishAsync(chan, "hello") >= 1, "publish receivers >= 1");
        using (var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5)))
        {
            var msg = await sub.ReadAsync(cts.Token);
            Check(msg.Channel == chan && msg.Message == "hello", "subscribe delivery");
        }

        // Pre-canceled sends nothing, client stays usable.
        using (var cts = new CancellationTokenSource())
        {
            cts.Cancel();
            await ThrowsKind(BeatErrorKind.Canceled,
                async () => await c.SetAsync(K("never"), "v", cts.Token),
                "pre-canceled");
        }
        Check(await c.GetAsync(K("never")) == null, "pre-canceled sent nothing");

        // AsyncIo transport.
        var asyncOpts = new BeatOptions { Addr = opts.Addr, AsyncIo = true };
        await using (var ac = await BeatClient.ConnectAsync(asyncOpts))
        {
            await ac.SetAsync(K("async"), "io");
            Check(await ac.GetAsync(K("async")) == "io", "async-io transport");
        }

        // Pool: bounded, exclusive, DoAsync.
        await using (var pool = await BeatPool.CreateAsync(
            new BeatPoolOptions { ClientOptions = opts, Size = 2, Prewarm = true }))
        {
            var one = await pool.AcquireAsync();
            var two = await pool.AcquireAsync();
            await ThrowsKind(BeatErrorKind.PoolExhausted,
                async () => await pool.TryAcquireAsync(), "pool exhausted");
            pool.Release(one);
            pool.Release(one); // double release ignored
            var three = await pool.TryAcquireAsync();
            Check(three != null, "pool reacquire after release");
            pool.Release(three!);
            pool.Release(two);
            string? v = await pool.DoAsync(async cl =>
            {
                await cl.SetAsync(K("pooled"), "yes");
                return await cl.GetAsync(K("pooled"));
            });
            Check(v == "yes", "pool DoAsync");
        }

        // Concurrent pool use.
        await using (var pool = await BeatPool.CreateAsync(
            new BeatPoolOptions { ClientOptions = opts, Size = 8 }))
        {
            var tasks = new List<Task>();
            for (int w = 0; w < 32; w++)
            {
                int id = w;
                tasks.Add(Task.Run(async () =>
                {
                    for (int i = 0; i < 50; i++)
                        await pool.DoAsync(async cl =>
                        {
                            await cl.SetAsync(K("w" + id), "v" + i);
                            var got = await cl.GetAsync(K("w" + id));
                            if (got != "v" + i) throw new Exception("mismatch");
                        });
                }));
            }
            await Task.WhenAll(tasks);
            Check(true, "pool concurrent 32x50");
        }

        // Backoff dial to a dead port fails typed, bounded.
        var dead = new BeatOptions { Addr = "127.0.0.1:1", Timeout = TimeSpan.FromSeconds(1) };
        await ThrowsKind(BeatErrorKind.Io, async () =>
            await BeatClient.ConnectWithBackoffAsync(dead,
                new BeatBackoff { Attempts = 2, Initial = TimeSpan.FromMilliseconds(10) }),
            "connect backoff dead port");
        Check(BeatErrors.DialRetryable(new BeatException(BeatErrorKind.Io, "x")) &&
              !BeatErrors.DialRetryable(new BeatServerException("x")),
            "dial-retryable taxonomy");
    }

    static async Task MockOnly(BeatOptions opts, MockServer mock)
    {
        // Timeout kills the connection (stream desync), typed.
        var slowOpts = new BeatOptions { Addr = opts.Addr, Timeout = TimeSpan.FromMilliseconds(200) };
        await using (var c = await BeatClient.ConnectAsync(slowOpts))
        {
            await ThrowsKind(BeatErrorKind.Timeout,
                async () => await c.CommandAsync("DELAY", Array.Empty<string>()),
                "operation timeout");
            Check(c.IsBroken, "timeout marks broken");
            await c.ReconnectAsync(new BeatBackoff { Attempts = 3 });
            await c.PingAsync();
            Check(true, "reconnect after timeout");
        }

        // Mid-op cancellation kills the connection, typed canceled.
        await using (var c = await BeatClient.ConnectAsync(opts))
        {
            using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(150));
            await ThrowsKind(BeatErrorKind.Canceled,
                async () => await c.CommandAsync("DELAY", Array.Empty<string>(), cts.Token),
                "mid-op cancel");
            Check(c.IsBroken, "cancel marks broken");
        }

        // Pipeline IO tail: KILL closes without replying.
        await using (var c = await BeatClient.ConnectAsync(opts))
        {
            var batch = new BeatBatch().Set(K("t"), "1")
                .Generic("KILL").Get(K("t"));
            var results = await c.PipelineAsync(batch);
            Check(results[0].Ok && !results[1].Ok && !results[2].Ok &&
                  results[1].Error!.Kind == BeatErrorKind.Io,
                "pipeline io tail per-command errors");
            Check(c.IsBroken, "pipeline io marks broken");
        }

        // Reconnect never replays: counter moves only when re-issued.
        await using (var c = await BeatClient.ConnectAsync(opts))
        {
            Check(await c.IncrAsync(K("replay")) == 1, "replay setup incr");
            mock.DropAllConnections();
            await ThrowsKind(BeatErrorKind.Io,
                async () => await c.IncrAsync(K("replay")), "dropped incr io error");
            await c.ReconnectAsync(new BeatBackoff { Attempts = 3 });
            // The dropped INCR was never sent on the new connection;
            // value is 1 or 2 depending on whether it landed before
            // the drop, but reconnect itself added nothing: a GET
            // proves no replay happened during ReconnectAsync.
            long v = await c.IncrByAsync(K("replay"), 0);
            Check(v == 1 || v == 2, "reconnect did not replay");
        }

        // Pool discards broken clients, replaces lazily.
        await using (var pool = await BeatPool.CreateAsync(
            new BeatPoolOptions { ClientOptions = opts, Size = 1, PingOnAcquire = true }))
        {
            await pool.DoAsync(async cl => await cl.PingAsync());
            mock.DropAllConnections();
            // PingOnAcquire must replace the dead idle client.
            await pool.DoAsync(async cl => await cl.PingAsync());
            Check(true, "pool ping-on-acquire replaces dead idle");
        }
    }

    static async Task TlsSuite()
    {
        string? addr = Environment.GetEnvironmentVariable("BEAT_TLS_ADDR");
        if (addr == null) { Console.WriteLine("  skip mTLS (BEAT_TLS_ADDR unset)"); return; }
        var tls = new BeatTlsOptions
        {
            CaFile = Environment.GetEnvironmentVariable("BEAT_TLS_CA"),
            CertFile = Environment.GetEnvironmentVariable("BEAT_TLS_CERT"),
            KeyFile = Environment.GetEnvironmentVariable("BEAT_TLS_KEY"),
            ServerName = Environment.GetEnvironmentVariable("BEAT_TLS_SERVERNAME") ?? "localhost",
        };
        var opts = new BeatOptions { Addr = addr, Tls = tls, Timeout = TimeSpan.FromSeconds(5) };
        await using (var c = await BeatClient.ConnectAsync(opts))
        {
            await c.SetAsync(K("tls"), "secret");
            Check(await c.GetAsync(K("tls")) == "secret", "mTLS set/get");
        }
        // No client certificate: must not be able to run commands
        // (TLS 1.3 may surface this at first op, not at connect).
        var noCert = new BeatOptions
        {
            Addr = addr,
            Timeout = TimeSpan.FromSeconds(5),
            Tls = new BeatTlsOptions { CaFile = tls.CaFile, ServerName = tls.ServerName },
        };
        bool blocked = false;
        try
        {
            await using var c = await BeatClient.ConnectAsync(noCert);
            await c.PingAsync();
        }
        catch (Exception) { blocked = true; }
        Check(blocked, "mTLS no-cert client blocked");
    }
}

// In-memory protocol server for offline tests. Implements the exact
// reply shapes of docs/protocol.md plus test verbs DELAY/KILL.
sealed class MockServer : IDisposable
{
    private TcpListener? _listener;
    private readonly object _lock = new object();
    private readonly Dictionary<string, Entry> _data = new Dictionary<string, Entry>();
    private readonly List<(string Chan, StreamWriter W)> _subs =
        new List<(string, StreamWriter)>();
    private readonly List<TcpClient> _conns = new List<TcpClient>();
    public int Port { get; private set; }
    public long LinesReceived;

    sealed class Entry
    {
        public string? Value;
        public long Counter;
        public bool HasCounter;
        public HashSet<string> Set = new HashSet<string>();
        public DateTime? Expiry;
        public bool Exists => Value != null || HasCounter || Set.Count > 0;
    }

    public void Start()
    {
        _listener = new TcpListener(IPAddress.Loopback, 0);
        _listener.Start();
        Port = ((IPEndPoint)_listener.LocalEndpoint).Port;
        new Thread(AcceptLoop) { IsBackground = true }.Start();
    }

    private void AcceptLoop()
    {
        while (_listener != null)
        {
            TcpClient tcp;
            try { tcp = _listener.AcceptTcpClient(); }
            catch { return; }
            lock (_lock) _conns.Add(tcp);
            new Thread(() => Handle(tcp)) { IsBackground = true }.Start();
        }
    }

    public void DropAllConnections()
    {
        lock (_lock)
        {
            foreach (var c in _conns) try { c.Dispose(); } catch { }
            _conns.Clear();
            _subs.Clear();
        }
    }

    private Entry GetEntry(string key, bool create)
    {
        if (!_data.TryGetValue(key, out var e))
        {
            e = new Entry();
            if (create) _data[key] = e;
            return e;
        }
        if (e.Expiry != null && e.Expiry <= DateTime.UtcNow)
        {
            _data.Remove(key);
            e = new Entry();
            if (create) _data[key] = e;
        }
        return e;
    }

    private void Handle(TcpClient tcp)
    {
        var stream = tcp.GetStream();
        var reader = new StreamReader(stream, Encoding.ASCII);
        var writer = new StreamWriter(stream, Encoding.ASCII) { AutoFlush = true };
        var mySubs = new List<string>();
        try
        {
            string? line;
            while ((line = reader.ReadLine()) != null)
            {
                Interlocked.Increment(ref LinesReceived);
                var parts = line.Split(' ');
                string cmd = parts[0];
                string reply;
                lock (_lock)
                {
                    switch (cmd)
                    {
                        case "PING": reply = "+PONG"; break;
                        case "SET":
                        {
                            var e = GetEntry(parts[1], true);
                            e.Value = parts[2]; e.Expiry = null;
                            reply = "+OK"; break;
                        }
                        case "GET":
                        {
                            var e = GetEntry(parts[1], false);
                            reply = e.Value == null ? "$-1" : "$" + e.Value;
                            // Counter-only keys read back as decimal via GET
                            // in the real server only for counters created
                            // by INCR on a string-less key: mirror by
                            // falling back to the counter.
                            if (e.Value == null && e.HasCounter)
                                reply = "$" + e.Counter;
                            break;
                        }
                        case "DEL":
                        {
                            var e = GetEntry(parts[1], false);
                            bool existed = e.Exists;
                            _data.Remove(parts[1]);
                            reply = existed ? ":1" : ":0"; break;
                        }
                        case "INCR": case "DECR": case "INCRBY":
                        {
                            long delta = cmd == "INCR" ? 1 : cmd == "DECR" ? -1
                                : long.Parse(parts[2]);
                            var e = GetEntry(parts[1], true);
                            try
                            {
                                e.Counter = checked(e.Counter + delta);
                                e.HasCounter = true;
                                reply = ":" + e.Counter;
                            }
                            catch (OverflowException)
                            {
                                reply = "-ERR increment or decrement would overflow";
                            }
                            break;
                        }
                        case "ADDSET":
                            GetEntry(parts[1], true).Set.Add(parts[2]);
                            reply = "+OK"; break;
                        case "HASSET":
                            reply = GetEntry(parts[1], false).Set.Contains(parts[2]) ? ":1" : ":0";
                            break;
                        case "DELSET":
                            reply = GetEntry(parts[1], false).Set.Remove(parts[2]) ? ":1" : ":0";
                            break;
                        case "CARD":
                            reply = ":" + GetEntry(parts[1], false).Set.Count; break;
                        case "MEMBERS":
                        {
                            var members = new List<string>(GetEntry(parts[1], false).Set);
                            members.Sort(StringComparer.Ordinal);
                            var sb = new StringBuilder("*" + members.Count);
                            foreach (var m in members) sb.Append("\n$").Append(m);
                            reply = sb.ToString(); break;
                        }
                        case "EXPIRE":
                        {
                            var e = GetEntry(parts[1], false);
                            if (!e.Exists) { reply = ":0"; break; }
                            long secs = long.Parse(parts[2]);
                            if (secs == 0) _data.Remove(parts[1]);
                            else e.Expiry = DateTime.UtcNow.AddSeconds(secs);
                            reply = ":1"; break;
                        }
                        case "TTL":
                        {
                            var e = GetEntry(parts[1], false);
                            if (!e.Exists) reply = ":-2";
                            else if (e.Expiry == null) reply = ":-1";
                            else reply = ":" + Math.Max(1,
                                (long)Math.Ceiling((e.Expiry.Value - DateTime.UtcNow).TotalSeconds));
                            break;
                        }
                        case "PUBLISH":
                        {
                            int n = 0;
                            foreach (var (chan, w) in _subs)
                                if (chan == parts[1])
                                {
                                    try { lock (w) w.WriteLine("! " + chan + " " + parts[2]); n++; }
                                    catch { }
                                }
                            reply = ":" + n; break;
                        }
                        case "SUBSCRIBE":
                            mySubs.Add(parts[1]);
                            _subs.Add((parts[1], writer));
                            reply = "+OK " + mySubs.Count; break;
                        case "QUIT":
                            return;
                        case "DELAY":
                            reply = "__DELAY__"; break;
                        case "KILL":
                            return; // close without replying
                        default:
                            reply = "-ERR unknown command"; break;
                    }
                }
                if (reply == "__DELAY__")
                {
                    Thread.Sleep(2000);
                    reply = "+OK";
                }
                lock (writer) writer.WriteLine(reply);
            }
        }
        catch { /* client went away */ }
        finally
        {
            lock (_lock) _subs.RemoveAll(s => s.W == writer);
            try { tcp.Dispose(); } catch { }
        }
    }

    public void Dispose()
    {
        DropAllConnections();
        _listener?.Stop();
        _listener = null;
    }
}
