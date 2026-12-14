// BEAT v2 JS scale bench: connection ladder for CI big-scale proof.
//   BEAT_ADDR=127.0.0.1:5555 node bench/scale-v2.mjs \
//     --levels 100,500,1000,2000,5000,10000,20000,50000 \
//     --ops-per-conn 10 --out /tmp/scale-v2.json
// Without BEAT_ADDR a local mock is spawned (smoke only: mock
// numbers are client overhead, not a server ceiling).
//
// Each level holds every connection open at once, runs sequential
// SET/GET/INCR per connection, and reports ops/s, p50/p99 op
// latency, client CPU%, client RSS, and errors. A level counts as
// held only with every connection up and zero errors; the run
// stops at the first unheld level unless --force-all, and exits
// nonzero if any attempted level was not held, so CI fails loudly
// instead of publishing a partial ramp. CI must raise limits
// first (ulimit -n, ip_local_port_range, somaxconn); see README.
import { spawn } from "node:child_process";
import { writeFileSync } from "node:fs";
import { ClientV2 } from "../src/v2.js";

const arg = (name, dflt) => {
  const i = process.argv.indexOf(name);
  return i >= 0 ? process.argv[i + 1] : dflt;
};
const levels = arg("--levels", "100,500,1000,2000,5000,10000")
  .split(",").map(Number).filter((n) => n > 0);
const opsPerConn = Math.max(1, Number(arg("--ops-per-conn", "10")));
const forceAll = process.argv.includes("--force-all");
const outPath = arg("--out", null);

let host = "127.0.0.1", port = 5555, mock = null;
if (process.env.BEAT_ADDR) {
  const i = process.env.BEAT_ADDR.lastIndexOf(":");
  host = process.env.BEAT_ADDR.slice(0, i);
  port = Number(process.env.BEAT_ADDR.slice(i + 1));
} else {
  mock = spawn("node", ["test/mock-v2-server.mjs", "--mode", "v2"],
    { cwd: new URL("..", import.meta.url).pathname, stdio: ["ignore", "pipe", "inherit"] });
  port = await new Promise((res, rej) => {
    let s = "";
    mock.stdout.on("data", (d) => { s += d; const m = s.match(/PORT (\d+)/); if (m) res(Number(m[1])); });
    mock.once("exit", () => rej(new Error("mock exited")));
  });
}
const runtime = process.versions?.bun ? `bun ${process.versions.bun}` : `node ${process.version}`;
console.log(`runtime: ${runtime} target: ${mock ? "MOCK (smoke only)" : `${host}:${port}`} ` +
  `levels=${levels.join(",")} ops/conn=${opsPerConn}`);

const results = [];
let allHeld = true;
for (const level of levels) {
  const clients = [];
  let connectErrors = 0;
  const tConnect = performance.now();
  // Dial in waves so the accept queue, not the client, is the
  // thing being measured at the top of the ladder.
  for (let i = 0; i < level; i += 500) {
    const wave = await Promise.allSettled(Array.from(
      { length: Math.min(500, level - i) },
      () => ClientV2.connect({ host, port, decode: "utf8", timeoutMs: 30000 })));
    for (const r of wave) {
      if (r.status === "fulfilled") clients.push(r.value);
      else connectErrors++;
    }
  }
  const connectMs = performance.now() - tConnect;
  const lat = [];
  let errors = 0;
  const cpu0 = process.cpuUsage(), t0 = performance.now();
  await Promise.all(clients.map(async (c, idx) => {
    const key = `scale-${idx}`;
    for (let i = 0; i < opsPerConn; i++) {
      const t = performance.now();
      try {
        if (i % 3 === 0) await c.set(key, "v");
        else if (i % 3 === 1) await c.get(key);
        else await c.incr(key + "-ctr");
      } catch { errors++; }
      lat.push(performance.now() - t);
    }
  }));
  const ms = performance.now() - t0;
  const cpu = process.cpuUsage(cpu0);
  const ops = clients.length * opsPerConn;
  lat.sort((a, b) => a - b);
  const row = {
    level, connected: clients.length, connectErrors,
    connectMs: Math.round(connectMs),
    ops, errors,
    opsPerSec: Math.round(ops / (ms / 1000)),
    p50us: lat.length ? Math.round(lat[lat.length >> 1] * 1000) : 0,
    p99us: lat.length ? Math.round(lat[Math.floor(lat.length * 0.99)] * 1000) : 0,
    cpuPct: +(((cpu.user + cpu.system) / 1000) / ms * 100).toFixed(1),
    rssMB: +(process.memoryUsage().rss / 1048576).toFixed(1),
    held: clients.length === level && errors === 0,
  };
  results.push(row);
  console.log(`level ${level}: connected ${row.connected}/${level} ` +
    `(${row.connectMs}ms, ${connectErrors} connect errors) ${row.opsPerSec} ops/s ` +
    `p50 ${row.p50us}us p99 ${row.p99us}us cpu ${row.cpuPct}% rss ${row.rssMB}MB ` +
    `errors ${errors} ${row.held ? "HELD" : "NOT HELD"}`);
  await Promise.all(clients.map((c) => c.close().catch(() => {})));
  if (!row.held) {
    allHeld = false;
    if (!forceAll) break;
  }
}
if (outPath) writeFileSync(outPath, JSON.stringify({ runtime, mock: !!mock, results }, null, 2));
mock?.kill();
console.log(allHeld ? "all levels held" : "NOT all levels held");
process.exit(allHeld ? 0 : 1);
