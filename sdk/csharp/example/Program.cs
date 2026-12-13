using System;
using System.Threading.Tasks;
using Beat;

// Usage: dotnet run --project example -- [host:port]
class Program
{
    static async Task Main(string[] args)
    {
        string addr = args.Length > 0 ? args[0] : "127.0.0.1:5555";
        var options = new BeatOptions { Addr = addr, Timeout = TimeSpan.FromSeconds(5) };

        await using var client = await BeatClient.ConnectWithBackoffAsync(options);
        await client.PingAsync();
        await client.SetAsync("greeting", "hello");
        Console.WriteLine("greeting = " + await client.GetAsync("greeting"));
        Console.WriteLine("visits   = " + await client.IncrAsync("visits"));

        var batch = new BeatBatch().Set("a", "1").Get("a").Incr("visits");
        foreach (var r in await client.PipelineAsync(batch))
            Console.WriteLine($"pipeline ok={r.Ok} value={r.Value} int={r.Int}");

        await client.AddSetAsync("tags", "zig");
        await client.AddSetAsync("tags", "dotnet");
        Console.WriteLine("tags = " + string.Join(",", await client.MembersAsync("tags")));

        await using var pool = await BeatPool.CreateAsync(
            new BeatPoolOptions { ClientOptions = options, Size = 16 });
        await pool.DoAsync(async c => await c.SetAsync("pooled", "yes"));
        Console.WriteLine("pooled = " + await pool.DoAsync(c => c.GetAsync("pooled")));
    }
}
