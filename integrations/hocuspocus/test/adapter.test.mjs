// Integration tests against a real beat-zig server (spawned per
// run, --no-wal, loopback) and two real Hocuspocus instances
// sharing it through the Beat extension. No mocks: the relay,
// lock, and persistence paths under test are the production ones.

import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import crypto from "node:crypto";
import fs from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { after, before, test } from "node:test";
import { fileURLToPath } from "node:url";
import { Hocuspocus, Server } from "@hocuspocus/server";
import { HocuspocusProvider } from "@hocuspocus/provider";
import { SkipFurtherHooksError } from "@hocuspocus/common";
import * as Y from "yjs";
import { Beat } from "../src/index.js";

const here = path.dirname(fileURLToPath(import.meta.url));
const beatBin = path.resolve(here, "../../../zig/zig-out/bin/beat-zig");

let server;
let dataDir;
let port;
const cleanups = [];

async function freePort() {
  return new Promise((resolve, reject) => {
    const probe = net.createServer();
    probe.once("error", reject);
    probe.listen(0, "127.0.0.1", () => {
      const { port: chosen } = probe.address();
      probe.close(() => resolve(chosen));
    });
  });
}

before(async () => {
  assert.ok(fs.existsSync(beatBin), `beat-zig binary missing: ${beatBin}`);
  port = await freePort();
  dataDir = fs.mkdtempSync(path.join(os.tmpdir(), "beat-hocuspocus-test-"));
  server = spawn(
    beatBin,
    ["--port", String(port), "--no-wal", "--data-dir", dataDir],
    { stdio: ["ignore", "pipe", "pipe"] },
  );
  let log = "";
  server.stdout.on("data", (chunk) => (log += chunk));
  server.stderr.on("data", (chunk) => (log += chunk));
  const deadline = Date.now() + 10_000;
  for (;;) {
    if (server.exitCode !== null) throw new Error(`beat-zig exited:\n${log}`);
    const reachable = await new Promise((resolve) => {
      const socket = net.connect(port, "127.0.0.1");
      socket.once("connect", () => (socket.destroy(), resolve(true)));
      socket.once("error", () => resolve(false));
    });
    if (reachable) break;
    if (Date.now() > deadline) throw new Error(`beat-zig never listened:\n${log}`);
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
});

after(async () => {
  for (const cleanup of cleanups.reverse()) await cleanup().catch(() => {});
  server?.kill("SIGTERM");
  if (dataDir) fs.rmSync(dataDir, { recursive: true, force: true });
});

function makeExtension(overrides = {}) {
  const extension = new Beat({
    port,
    prefix: `test-${crypto.randomUUID().slice(0, 8)}`,
    disconnectDelay: 50,
    awaitInitialSyncTimeout: 2000,
    resyncCheckMs: 0,
    onError: (err, context) => {
      throw new Error(`extension error (${context}): ${err.message}`);
    },
    ...overrides,
  });
  cleanups.push(() => extension.destroy());
  return extension;
}

function makeInstance(extension) {
  const instance = new Hocuspocus({
    quiet: true,
    debounce: 50,
    maxDebounce: 200,
    extensions: [extension],
  });
  cleanups.push(() => instance.destroy());
  return instance;
}

// Two instances sharing one prefix = two Hocuspocus servers
// behind a load balancer, one BEAT.
function makePair(overrides = {}) {
  const prefix = `test-${crypto.randomUUID().slice(0, 8)}`;
  const extA = makeExtension({ prefix, ...overrides });
  const extB = makeExtension({ prefix, ...overrides });
  return {
    extA,
    extB,
    a: makeInstance(extA),
    b: makeInstance(extB),
  };
}

async function waitFor(label, check, timeoutMs = 5000) {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    if (await check()) return;
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${label}`);
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
}

const textOf = (connection) => connection.document.getText("content").toString();

test("document update on A reaches B, and B reaches A", async () => {
  const { a, b } = makePair();
  const connA = await a.openDirectConnection("doc-relay");
  const connB = await b.openDirectConnection("doc-relay");
  cleanups.push(() => connA.disconnect(), () => connB.disconnect());

  await connA.transact((doc) => doc.getText("content").insert(0, "hello from A"));
  await waitFor("B to receive A's update", () => textOf(connB) === "hello from A");

  await connB.transact((doc) => doc.getText("content").insert(12, " + B"));
  await waitFor("A to receive B's update", () => textOf(connA) === "hello from A + B");
});

test("relayed updates do not loop", async () => {
  const { a, b, extB } = makePair();
  const connA = await a.openDirectConnection("doc-loop");
  const connB = await b.openDirectConnection("doc-loop");
  cleanups.push(() => connA.disconnect(), () => connB.disconnect());

  await connA.transact((doc) => doc.getText("content").insert(0, "once"));
  await waitFor("B to receive update", () => textOf(connB) === "once");
  const settled = extB.publishCount;
  await new Promise((resolve) => setTimeout(resolve, 400));
  assert.equal(extB.publishCount, settled, "B republished a relayed update");
});

test("awareness on A reaches B, including removal", async () => {
  const { a, b } = makePair();
  const connA = await a.openDirectConnection("doc-awareness");
  const connB = await b.openDirectConnection("doc-awareness");
  cleanups.push(() => connA.disconnect(), () => connB.disconnect());

  const statesOnB = () =>
    Array.from(connB.document.awareness.getStates().values());
  connA.document.awareness.setLocalState({ user: "alice", cursor: 3 });
  await waitFor("B to see alice", () =>
    statesOnB().some((state) => state?.user === "alice" && state?.cursor === 3),
  );

  connA.document.awareness.setLocalState(null);
  await waitFor("B to drop alice", () =>
    statesOnB().every((state) => state?.user !== "alice"),
  );
});

test("initial sync: B loading later gets A's in-memory state without persistence", async () => {
  const { a, b } = makePair({ persistence: false });
  const connA = await a.openDirectConnection("doc-initial-sync");
  cleanups.push(() => connA.disconnect());
  await connA.transact((doc) => doc.getText("content").insert(0, "only in A memory"));

  const connB = await b.openDirectConnection("doc-initial-sync");
  cleanups.push(() => connB.disconnect());
  assert.equal(textOf(connB), "only in A memory");
});

test("update larger than the 256 KiB push cap is chunked and reassembled", async () => {
  const { a, b } = makePair();
  const connA = await a.openDirectConnection("doc-large");
  const connB = await b.openDirectConnection("doc-large");
  cleanups.push(() => connA.disconnect(), () => connB.disconnect());

  const big = "x".repeat(300_000);
  await connA.transact((doc) => doc.getText("content").insert(0, big));
  await waitFor(
    "B to receive the chunked update",
    () => textOf(connB).length === big.length,
    10_000,
  );
  assert.equal(textOf(connB), big);
});

test("lock contention: exactly one of many contenders wins", async () => {
  const { extA, extB } = makePair();
  const attempts = await Promise.all(
    Array.from({ length: 10 }, (_, i) =>
      (i % 2 === 0 ? extA : extB).tryAcquireLock("doc-lock", 5000),
    ),
  );
  const winners = attempts.filter(Boolean);
  assert.equal(winners.length, 1, `expected 1 winner, got ${winners.length}`);

  const winner = attempts.indexOf(winners[0]) % 2 === 0 ? extA : extB;
  const loser = winner === extA ? extB : extA;
  assert.equal(await loser.tryAcquireLock("doc-lock", 5000), null);
  assert.equal(await loser.releaseLock("doc-lock", "not-the-token"), false);
  assert.equal(await winner.releaseLock("doc-lock", winners[0]), true);
  const token = await loser.tryAcquireLock("doc-lock", 5000);
  assert.ok(token, "lock free after release");
  await loser.releaseLock("doc-lock", token);
});

test("lock expires by TTL and contention does not extend it", async () => {
  const { extA, extB } = makePair();
  const token = await extA.tryAcquireLock("doc-lock-ttl", 1500);
  assert.ok(token);
  await new Promise((resolve) => setTimeout(resolve, 700));
  // A duplicate ADDSETEX would reset the TTL to 1500 from here;
  // the HASSET gate must prevent that, so the lock still dies
  // ~1500ms after acquisition, not ~2200ms.
  assert.equal(await extB.tryAcquireLock("doc-lock-ttl", 1500), null);
  await new Promise((resolve) => setTimeout(resolve, 950));
  const next = await extB.tryAcquireLock("doc-lock-ttl", 5000);
  assert.ok(next, "lock should have expired despite contention");
  // The expired holder can no longer release or renew.
  assert.equal(await extA.releaseLock("doc-lock-ttl", token), false);
  assert.equal(await extA.renewLock("doc-lock-ttl", token, 5000), false);
  await extB.releaseLock("doc-lock-ttl", next);
});

test("onStoreDocument skips the store while another instance holds the lock", async () => {
  const { a, extA, extB } = makePair();
  const connA = await a.openDirectConnection("doc-store-lock");
  cleanups.push(() => connA.disconnect());
  await connA.transact((doc) => doc.getText("content").insert(0, "guarded"));

  const token = await extB.tryAcquireLock("doc-store-lock", 5000);
  assert.ok(token);
  await assert.rejects(
    extA.onStoreDocument({
      documentName: "doc-store-lock",
      document: connA.document,
    }),
    SkipFurtherHooksError,
  );
  assert.equal(await extA.fetchState("doc-store-lock"), null);

  await extB.releaseLock("doc-store-lock", token);
  await extA.onStoreDocument({
    documentName: "doc-store-lock",
    document: connA.document,
  });
  await extA.afterStoreDocument({ documentName: "doc-store-lock" });
  assert.ok(await extA.fetchState("doc-store-lock"), "state stored after lock freed");
});

test("persistence roundtrip: chunked state, overwrite, empty", async () => {
  const extension = makeExtension({ chunkBytes: 1024 });
  assert.equal(await extension.fetchState("doc-persist"), null);

  const state = crypto.randomBytes(100_000); // 98 chunks at 1 KiB
  await extension.storeState("doc-persist", state);
  assert.deepEqual(await extension.fetchState("doc-persist"), state);

  const replacement = crypto.randomBytes(500);
  await extension.storeState("doc-persist", replacement);
  assert.deepEqual(await extension.fetchState("doc-persist"), replacement);
});

test("persistence roundtrip through Hocuspocus load/store", async () => {
  const { a, extA, extB } = makePair();
  const connA = await a.openDirectConnection("doc-persisted");
  await connA.transact((doc) => doc.getText("content").insert(0, "stored in BEAT"));
  await connA.disconnect(); // persists + unloads

  // A fresh instance with no document in memory must load from KV.
  const c = makeInstance(extB);
  const connC = await c.openDirectConnection("doc-persisted");
  cleanups.push(() => connC.disconnect());
  assert.equal(textOf(connC), "stored in BEAT");

  // Stored bytes are a valid Yjs state for the same content.
  const raw = await extA.fetchState("doc-persisted");
  const check = new Y.Doc();
  Y.applyUpdate(check, raw);
  assert.equal(check.getText("content").toString(), "stored in BEAT");
});

test("end to end: websocket clients on different servers sync through BEAT", async () => {
  const prefix = `test-${crypto.randomUUID().slice(0, 8)}`;
  const servers = [];
  for (let i = 0; i < 2; i++) {
    const extension = makeExtension({ prefix });
    const serverInstance = new Server({
      quiet: true,
      debounce: 50,
      maxDebounce: 200,
      extensions: [extension],
    });
    await serverInstance.listen(await freePort());
    servers.push(serverInstance);
    cleanups.push(() => serverInstance.destroy());
  }
  const providers = servers.map(
    (serverInstance) =>
      new HocuspocusProvider({
        url: `ws://127.0.0.1:${serverInstance.address.port}`,
        name: "doc-e2e",
        document: new Y.Doc(),
      }),
  );
  cleanups.push(async () => providers.forEach((provider) => provider.destroy()));
  await waitFor("both providers synced", () =>
    providers.every((provider) => provider.isSynced),
  );

  providers[0].document.getText("content").insert(0, "across instances");
  providers[0].awareness.setLocalStateField("user", "alice");
  await waitFor(
    "client B to receive client A's edit",
    () =>
      providers[1].document.getText("content").toString() ===
      "across instances",
  );
  await waitFor("client B to see client A's awareness", () =>
    Array.from(providers[1].awareness.getStates().values()).some(
      (state) => state?.user === "alice",
    ),
  );
});
