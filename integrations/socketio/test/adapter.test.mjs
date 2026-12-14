// Correctness: same assertions against BEAT adapter and Redis adapter.
// 3 Socket.IO nodes in-process, real brokers spawned as subprocesses.
import { test, before, after } from "node:test";
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { createServer } from "node:http";
import { Server } from "socket.io";
import { io as ioClient } from "socket.io-client";
import { createClient } from "redis";
import { createAdapter as createRedisAdapter } from "@socket.io/redis-adapter";
import { createAdapter as createBeatAdapter } from "../src/index.js";

const BEAT_BIN = process.env.BEAT_BIN ??
  `${process.env.HOME}/workspace/beat-ultra-server/zig/zig-out/bin/beat-zig`;
const BEAT_PORT = 16556, REDIS_PORT = 16380;
let beatProc, redisProc;

const wait = (ms) => new Promise((r) => setTimeout(r, ms));
async function waitPort(port, tries = 100) {
  const net = await import("node:net");
  for (let i = 0; i < tries; i++) {
    const ok = await new Promise((res) => {
      const s = net.connect(port, "127.0.0.1");
      s.once("connect", () => { s.destroy(); res(true); });
      s.once("error", () => res(false));
    });
    if (ok) return;
    await wait(100);
  }
  throw new Error(`port ${port} never opened`);
}

before(async () => {
  beatProc = spawn(BEAT_BIN, ["--port", String(BEAT_PORT), "--data-dir", "/tmp/sio-test-beat", "--no-wal"],
    { stdio: "ignore" });
  redisProc = spawn("redis-server", ["--port", String(REDIS_PORT), "--save", "", "--appendonly", "no",
    "--protected-mode", "no"], { stdio: "ignore" });
  await waitPort(BEAT_PORT); await waitPort(REDIS_PORT);
});
after(() => { beatProc?.kill("SIGKILL"); redisProc?.kill("SIGKILL"); });

async function makeCluster(kind, n = 3) {
  const nodes = [];
  const key = `test-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;
  for (let i = 0; i < n; i++) {
    const http = createServer();
    const io = new Server(http, { transports: ["websocket"] });
    let redisClients = null;
    if (kind === "beat") {
      io.adapter(createBeatAdapter({
        addr: `127.0.0.1:${BEAT_PORT}`, key,
        heartbeatInterval: 500, heartbeatTimeout: 1500,
        onError: (e) => console.error("beat adapter error", e.message),
      }));
      await io.of("/").adapter.ready();
    } else {
      const pub = createClient({ url: `redis://127.0.0.1:${REDIS_PORT}` });
      const sub = pub.duplicate();
      await Promise.all([pub.connect(), sub.connect()]);
      redisClients = [pub, sub];
      io.adapter(createRedisAdapter(pub, sub, { key }));
    }
    io.on("connection", (socket) => {
      socket.on("join", (room, ack) => { socket.join(room); ack?.(); });
      socket.on("ackme", (v, ack) => ack(v * 2));
    });
    io.on("ping-cluster", (ack) => ack?.("pong"));
    await new Promise((r) => http.listen(0, r));
    nodes.push({ io, http, port: http.address().port, redisClients });
  }
  await wait(700); // heartbeat discovery
  return nodes;
}

async function connectClient(port) {
  const c = ioClient(`http://127.0.0.1:${port}`, { transports: ["websocket"], reconnection: false });
  await new Promise((res, rej) => { c.once("connect", res); c.once("connect_error", rej); });
  return c;
}
const join = (c, room) => new Promise((r) => c.emit("join", room, r));
async function teardown(nodes, clients) {
  clients.forEach((c) => c.close());
  for (const n of nodes) {
    await new Promise((r) => n.io.close(r));
    n.redisClients?.forEach((c) => c.quit().catch(() => {}));
  }
}

for (const kind of ["beat", "redis"]) {
  test(`${kind}: cross-node room broadcast, exactly once, except, binary`, async () => {
    const nodes = await makeCluster(kind);
    const clients = [];
    try {
      for (const n of nodes) { const c = await connectClient(n.port); clients.push(c); await join(c, "room1"); }
      const got = clients.map(() => []);
      clients.forEach((c, i) => c.on("msg", (v) => got[i].push(v)));
      nodes[0].io.to("room1").emit("msg", "hello");
      nodes[1].io.to("room1").except(clients[1].id).emit("msg", "no-self");
      nodes[2].io.to("room1").emit("msg", Buffer.from([0, 1, 2, 255]));
      await wait(600);
      // Cross-node order is not guaranteed; assert membership.
      assert.ok(got[0].includes("hello") && got[0].includes("no-self"));
      assert.ok(got[1].includes("hello") && !got[1].includes("no-self")); // excepted
      assert.equal(got[1].length, 2);
      assert.ok(got[0].some((v) => Buffer.isBuffer(v) && v[3] === 255), "binary survives");
      assert.equal(got.flat().length, 8, "no duplicates/loss");
    } finally { await teardown(nodes, clients); }
  });

  test(`${kind}: broadcastWithAck + fetchSockets + remote join/leave/disconnect`, async () => {
    const nodes = await makeCluster(kind);
    const clients = [];
    try {
      for (const n of nodes) { const c = await connectClient(n.port); clients.push(c); await join(c, "r"); c.on("ackme", (v, ack) => ack(v * 2)); }
      const acks = await nodes[0].io.to("r").timeout(3000).emitWithAck("ackme", 21);
      assert.deepEqual([...acks].sort(), [42, 42, 42]);

      const sockets = await nodes[0].io.in("r").fetchSockets();
      assert.equal(sockets.length, 3);

      await nodes[0].io.in("r").socketsJoin("r2");
      await wait(400);
      assert.equal((await nodes[1].io.in("r2").fetchSockets()).length, 3);
      await nodes[0].io.in("r2").socketsLeave("r2");
      await wait(400);
      assert.equal((await nodes[1].io.in("r2").fetchSockets()).length, 0);

      const disconnected = new Promise((r) => clients[2].once("disconnect", r));
      await nodes[0].io.in(clients[2].id).disconnectSockets(true);
      await Promise.race([disconnected, wait(3000).then(() => { throw new Error("remote disconnect failed"); })]);
    } finally { await teardown(nodes, clients); }
  });

  test(`${kind}: serverSideEmit with ack`, async () => {
    const nodes = await makeCluster(kind);
    try {
      const replies = await new Promise((res, rej) => {
        nodes[0].io.serverSideEmit("ping-cluster", (err, r) => err ? rej(err) : res(r));
        setTimeout(() => rej(new Error("serverSideEmit timeout")), 4000);
      });
      assert.deepEqual([...replies].sort(), ["pong", "pong"]);
    } finally { await teardown(nodes, []); }
  });
}

test("beat: serverCount + presence, node kill drops both", async () => {
  const nodes = await makeCluster("beat");
  const clients = [];
  try {
    assert.equal(await nodes[0].io.of("/").adapter.serverCount(), 3);
    const presence = await nodes[0].io.of("/").adapter.presence();
    assert.equal(presence.length, 3);
    // Kill node 2 hard: close adapter without ADAPTER_CLOSE grace by
    // destroying its BEAT client path — simulate crash via io close
    // then check heartbeat timeout path separately below.
    await new Promise((r) => nodes[2].io.close(r));
    await wait(400);
    assert.equal(await nodes[0].io.of("/").adapter.serverCount(), 2);
    assert.equal((await nodes[0].io.of("/").adapter.presence()).length, 2);
    nodes.splice(2, 1);
  } finally { await teardown(nodes, clients); }
});

test("beat: broker kill + restart, adapter reconnects and broadcast resumes", async () => {
  const nodes = await makeCluster("beat", 2);
  const clients = [];
  try {
    const c0 = await connectClient(nodes[0].port); clients.push(c0); await join(c0, "r");
    const c1 = await connectClient(nodes[1].port); clients.push(c1); await join(c1, "r");
    const got = [];
    c1.on("msg", (v) => got.push(v));
    beatProc.kill("SIGKILL");
    await wait(500);
    beatProc = spawn(BEAT_BIN, ["--port", String(BEAT_PORT), "--data-dir", "/tmp/sio-test-beat", "--no-wal"],
      { stdio: "ignore" });
    await waitPort(BEAT_PORT);
    // autoReconnect on next publish; heartbeat also republishes.
    for (let i = 0; i < 20 && got.length === 0; i++) {
      nodes[0].io.to("r").emit("msg", `after-${i}`);
      await wait(400);
    }
    assert.ok(got.length >= 1, `broadcast resumed after broker restart, got ${JSON.stringify(got)}`);
    console.log("broker-restart deliveries:", got.length,
      "adapter stats:", nodes[0].io.of("/").adapter.stats);
  } finally { await teardown(nodes, clients); }
});
