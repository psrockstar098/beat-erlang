// Real-server v2.2.1 check. BEAT_ADDR=127.0.0.1:5555 node test/real-protocol.mjs
// Exits 0 on PASS, 2 when the server does not speak spec v2.2.1 HELLO
// (e.g. it speaks the HELLO 2 argc framing instead), 1 on other failure.
import { ClientV2, BatchV2 } from "../src/protocol.js";

const addr = process.env.BEAT_ADDR ?? "127.0.0.1:5555";
try {
  const c = await ClientV2.connect({ addr, helloTimeoutMs: 2000, decode: "utf8" });
  console.log("HELLO ok:", JSON.stringify({ ...c.hello,
    serverEpoch: String(c.hello.serverEpoch) }));
  await c.set("real-v2-k", "v");
  console.log("get:", await c.get("real-v2-k"));
  const added = await c.addSetEx("real-v2-sx", 60000, "m");
  if (added !== 1 && added !== 0) throw new Error(`addSetEx: ${added}`);
  const stats = await c.stats();
  if (!stats.has("ops_total")) throw new Error("stats missing ops_total");
  console.log("addSetEx:", added, "stats ops_total:", String(stats.get("ops_total")));
  console.log("incr:", await c.incr("real-v2-ctr"));
  const r = await c.batch(new BatchV2().get("real-v2-k").incr("real-v2-ctr"));
  console.log("batch:", JSON.stringify(r));
  const sub = await c.subscribe("real-v2-news");
  console.log("publish:", await c.publish("real-v2-news", "hi"));
  for await (const msg of sub) { console.log("push:", msg); break; }
  await sub.close();
  await c.close();
  console.log("PASS real-server v2.2.1");
} catch (e) {
  console.error(`FAIL real-server v2.2.1 @ ${addr}: [${e.codeName ?? e.kind}] ${e.message}`);
  process.exit(e.code === 4 || e.kind === "version" || e.kind === "timeout" ? 2 : 1);
}
