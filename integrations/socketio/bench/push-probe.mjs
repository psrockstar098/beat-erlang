// Probe: BEAT v2 push delivery completeness vs publish burst size.
import { spawn } from "node:child_process";
import { connectV2 } from "beat-js/v2";
const BEAT_BIN = process.env.BEAT_BIN ??
  `${process.env.HOME}/workspace/beat-ultra-server/zig/zig-out/bin/beat-zig`;
const beat = spawn(BEAT_BIN,
  ["--port", "16559", "--data-dir", "/home/hatch/workspace/beat-integrations/socketio/.beat-data", "--no-wal"],
  { stdio: ["ignore","pipe","pipe"] });
beat.stderr.on("data",(d)=>process.stderr.write("[beat] "+d));
await new Promise((r) => setTimeout(r, 800));
try {
  for (const N of [1000, 5000, 20000, 50000]) {
    let got = 0, gaps = 0; const subs = [];
    for (let i = 0; i < 3; i++) {
      const c = await connectV2({ addr: "127.0.0.1:16559", maxPending: 0,
        onPushError: (e) => console.log("pushError", e.message), onGap: () => gaps++ });
      await c.subscribe("ch" + N, () => got++, { maxQueue: 0 });
      subs.push(c);
    }
    const pub = await connectV2({ addr: "127.0.0.1:16559", maxPending: 0 });
    const t0 = Date.now(); const jobs = [];
    for (let i = 0; i < N; i++) jobs.push(pub.publish("ch" + N, Buffer.alloc(100, 0x78)));
    await Promise.all(jobs); const pubMs = Date.now() - t0;
    let last = -1, stable = 0;
    while (Date.now() - t0 < 20000) {
      await new Promise((r) => setTimeout(r, 250));
      if (got === last) { if (++stable >= 4) break; } else stable = 0;
      last = got;
    }
    console.log(JSON.stringify({ N, delivered: got, expected: N * 3, pubMs,
      totalMs: Date.now() - t0, subClosed: subs.map((c) => c.closed), gaps }));
    await pub.close(); for (const c of subs) await c.close();
  }
} finally { beat.kill("SIGKILL"); }
