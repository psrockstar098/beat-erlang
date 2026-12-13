using System;
using System.Collections.Generic;
using System.Text;
using Beat.V2;

// BEAT v2 example: HELLO, ops, batch, pub/sub, pool.
class Program
{
    static int Main(string[] args)
    {
        string addr = args.Length > 0 ? args[0] : "127.0.0.1:5555";
        var opts = Options.Addr(addr);
        opts.FallbackV1 = true;
        using (var c = Client.Connect(opts))
        {
            Console.WriteLine("protocol v" + c.ProtocolVersion);
            c.Set("greeting", Encoding.UTF8.GetBytes("hello"));
            Console.WriteLine(c.GetString("greeting"));
            Console.WriteLine(c.Incr("visits"));
            var results = c.Batch(new List<Client.Cmd>
            {
                new Client.Cmd("set", "a", Encoding.UTF8.GetBytes("1")),
                new Client.Cmd("get", "a"),
                new Client.Cmd("incr", "visits"),
            });
            Console.WriteLine(results.Count + " batch results");
            c.Subscribe("news");
            using (var pub = Client.Connect(Options.Addr(addr)))
                pub.Publish("news",
                    Encoding.UTF8.GetBytes("hello subscribers"));
            var push = c.NextPush(5000);
            Console.WriteLine("push seq=" + push.Seq + " payload="
                + Encoding.UTF8.GetString(push.Payload));
        }
        using (var pool = new Pool(Options.Addr(addr), 8))
        {
            string v = pool.WithClient(c => c.GetString("greeting"));
            Console.WriteLine("pool get: " + v);
        }
        return 0;
    }
}
