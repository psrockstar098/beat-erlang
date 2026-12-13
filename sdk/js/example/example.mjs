// BEAT_ADDR=127.0.0.1:5555 node example/example.mjs
import { connect, Pool, Batch } from "../src/index.js";

const addr = process.env.BEAT_ADDR ?? "127.0.0.1:5555";
const c = await connect({ addr, timeoutMs: 5000 });
await c.set("greeting", "hello");
console.log("greeting =", await c.get("greeting"));
console.log("visits =", await c.incr("visits"));
const results = await c.pipelineBatch(new Batch().set("a", "1").get("a").incr("visits"));
console.log("pipeline =", results.map((r) => (r.ok ? r.value : String(r.error))));
await c.close();

const pool = await Pool.create({ addr, size: 8, timeoutMs: 5000 });
await pool.do(async (client) => console.log("pool greeting =", await client.get("greeting")));
await pool.close();
