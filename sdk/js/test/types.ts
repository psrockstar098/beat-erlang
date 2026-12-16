// Compile-time API surface checks (not run). Verify with:
//   npx -p typescript tsc --noEmit --strict --target es2022 \
//     --module nodenext --moduleResolution nodenext test/types.ts
import { ClientV2, PoolV2, BatchV2, connectV2, connectAuto } from "../src/protocol.js";

async function checks(): Promise<void> {
  const v2: ClientV2 = await connectV2({ addr: "127.0.0.1:5555", decode: "utf8",
    maxPending: 1024, maxQueue: 64, onPushError: (e) => void e });
  const auto: ClientV2 = await connectAuto({ addr: "127.0.0.1:5555" });
  void auto;
  const sub2 = await v2.subscribe("chan", undefined, { maxQueue: 8 });
  await sub2.close();
  const b2 = new BatchV2().hSet("h", "f", "v").hGetAll("h").scan("pre")
    .members("s", { cursor: 0n, count: 10, quiet: true }).channels().stats();
  await v2.batch(b2);
  const pool2 = await PoolV2.create({ addr: "127.0.0.1:5555", size: 2 });
  const delN: number = await pool2.del("k");
  void delN;
  const pubN: number = await pool2.publish("chan", "msg");
  void pubN;
  await pool2.close();
  await v2.close();
}
void checks;
