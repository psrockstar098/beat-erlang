// BEAT_ADDR=127.0.0.1:5555 node example/example.mjs
import { connectV2, PoolV2, BatchV2 } from "../src/protocol.js";

const addr = process.env.BEAT_ADDR ?? "127.0.0.1:5555";
const c = await connectV2({ addr, timeoutMs: 5000, decode: "utf8" });
await c.set("greeting", "hello");
console.log("greeting =", await c.get("greeting"));
console.log("visits =", await c.incr("visits"));
const results = await c.batch(new BatchV2().set("a", "1").get("a").incr("visits"));
console.log("batch =", results);
await c.close();

const pool = await PoolV2.create({ addr, size: 8, timeoutMs: 5000, decode: "utf8" });
await pool.do(async (client) => console.log("pool greeting =", await client.get("greeting")));
await pool.close();
