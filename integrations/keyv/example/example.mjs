// Minimal beat-keyv example. Start BEAT first:
//   ./zig/zig-out/bin/beat-zig --port 5555 --data-dir /tmp/beat-data
// then: npm run example   (BEAT_PORT overrides the port)

import { Keyv } from "keyv";
import KeyvBeat, { createKeyv } from "../src/index.js";

const port = Number(process.env.BEAT_PORT ?? 5555);

// createKeyv: namespace applied once, keys stored as cache::<key>
const keyv = createKeyv({ port }, { namespace: "cache" });
keyv.on("error", (err) => console.error("keyv error:", err.message));

await keyv.set("user:1", { name: "ada" }, 60_000); // 60s TTL, native in BEAT
console.log("user:1 =", await keyv.get("user:1"));
console.log("has user:1 =", await keyv.has("user:1"));

await keyv.setMany([
  { key: "a", value: 1 },
  { key: "b", value: 2, ttl: 60_000 },
]);
console.log("getMany =", await keyv.getMany(["a", "b", "missing"]));

for await (const [key, value] of keyv.iterator()) {
  console.log("iterate", key, value);
}

// Or wire the adapter into Keyv yourself:
const manual = new Keyv({
  store: new KeyvBeat({ port }),
  namespace: "sessions",
});
await manual.set("s1", "token");
console.log("sessions s1 =", await manual.get("s1"));

await keyv.clear(); // only the cache:: namespace
console.log("after clear, user:1 =", await keyv.get("user:1"));
console.log("sessions untouched =", await manual.get("s1"));

await keyv.disconnect();
await manual.disconnect();
