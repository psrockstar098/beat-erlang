package beat.v2;

import java.nio.charset.StandardCharsets;
import java.util.List;

/** BEAT v2 example: HELLO, ops, batch, pub/sub, pool. */
public final class ExampleV2 {
    public static void main(String[] args) {
        String addr = args.length > 0 ? args[0] : "127.0.0.1:5555";
        try (Client c = Client.connect(Options.builderAddr(addr)
                .fallbackV1(true).build())) {
            System.out.println("protocol v" + c.protocolVersion());
            c.set("greeting", "hello".getBytes(StandardCharsets.UTF_8));
            System.out.println(c.getString("greeting"));
            System.out.println(c.incr("visits"));
            List<Object> results = c.batch(List.of(
                new Client.Cmd("set", "a", "1".getBytes(StandardCharsets.UTF_8)),
                new Client.Cmd("get", "a"),
                new Client.Cmd("incr", "visits")));
            System.out.println(results.size() + " batch results");
            c.subscribe("news");
            try (Client pub = Client.connect(Options.addr(addr))) {
                pub.publish("news", "hello subscribers"
                    .getBytes(StandardCharsets.UTF_8));
            }
            Codec.Push push = c.nextPush(5000);
            System.out.println("push seq=" + push.seq() + " payload="
                + new String(push.payload(), StandardCharsets.UTF_8));
        }
        try (Pool pool = new Pool(Options.addr(addr), 8)) {
            String v = pool.withClient(c -> c.getString("greeting"));
            System.out.println("pool get: " + v);
        }
    }
}
