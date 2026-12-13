package beat;

import java.util.List;

/** Runnable example: BEAT_ADDR=127.0.0.1:5555 java -cp out beat.Example */
public final class Example {
    public static void main(String[] args) throws Exception {
        String addr = System.getenv().getOrDefault("BEAT_ADDR", "127.0.0.1:5555");
        Options opts = Options.addr(addr);

        try (Client c = Client.connect(opts)) {
            c.set("greeting", "hello");
            System.out.println("greeting = " + c.get("greeting"));
            System.out.println("visits   = " + c.incr("visits"));

            List<Result> r = c.pipelineBatch(new Batch()
                .set("a", "1").get("a").incr("visits")
                .addSet("tags", "java").members("tags"));
            System.out.println("pipeline = " + r);
        }

        try (Pool pool = new Pool(opts, 16);
             Subscription sub = Subscription.subscribe(opts, "news")) {
            pool.doWith(c -> { c.publish("news", "hello-from-java"); return null; });
            System.out.println("delivery = " + sub.next(3_000));
        }
    }
}
