// Runnable example. Start BEAT first (from the lab repo root):
//   ./zig/zig-out/bin/beat-zig --port 5555 --data-dir /tmp/beat-data
// Then: npm run example
// Two storage instances share one BEAT namespace; a write through
// one is watched by the other, like two Nitro instances would.

import { createStorage } from "unstorage";
import beatDriver from "../src/index.js";

const port = Number(process.env.BEAT_PORT ?? 5555);
const a = createStorage({ driver: beatDriver({ port, base: "example" }) });
const b = createStorage({ driver: beatDriver({ port, base: "example" }) });

const unwatch = await b.watch((event, key) =>
  console.log(`[b] watch: ${event} ${key}`),
);

await a.setItem("user:1", { name: "Dominic", role: "admin" });
await a.setItem("session:abc", "token", { ttl: 60 });
console.log("[b] user:1 =", await b.getItem("user:1"));
console.log("[b] session meta =", await b.getMeta("session:abc"));
console.log("[b] keys =", await b.getKeys());

await a.removeItem("session:abc");
await new Promise((resolve) => setTimeout(resolve, 200));

await unwatch();
await a.dispose();
await b.dispose();
