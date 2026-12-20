// Integration tests against a real beat-zig server (spawned per
// run, --no-wal, loopback) through the real unstorage core
// (1.17.6, plus a 2.0.0-beta.0 compat block). No mocks: every
// driver method under test talks to the production server binary.
// unstorage does not publish its driver test utils, so this suite
// covers the same contract surface itself: get/set/has/remove/
// keys/clear, TTL, meta, raw, batch items, watch, mount, dispose.

import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import crypto from "node:crypto";
import fs from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { after, before, test } from "node:test";
import { fileURLToPath } from "node:url";
import {
  createStorage,
  prefixStorage,
  restoreSnapshot,
  snapshot,
} from "unstorage";
import { createStorage as createStorageNext } from "unstorage-next";
import { connectV2 } from "beat-js";
import beatDriver from "../src/index.js";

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
  dataDir = fs.mkdtempSync(path.join(os.tmpdir(), "beat-unstorage-test-"));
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

const uniqueBase = () => `test-${crypto.randomUUID().slice(0, 8)}`;

function makeDriver(overrides = {}) {
  const driver = beatDriver({ port, base: uniqueBase(), ...overrides });
  cleanups.push(() => driver.dispose());
  return driver;
}

function makeStorage(overrides = {}) {
  const driver = makeDriver(overrides);
  return { driver, storage: createStorage({ driver }) };
}

async function waitFor(label, check, timeoutMs = 5000) {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    if (await check()) return;
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${label}`);
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
}

test("driver shape: name, ttl flag, options, getInstance", async () => {
  const driver = makeDriver();
  assert.equal(driver.name, "beat");
  assert.deepEqual(driver.flags, { ttl: true });
  assert.equal(driver.options.port, port);
  const client = await driver.getInstance();
  assert.equal(typeof client.get, "function");
  assert.equal(client.hello.serverVersion, "beat-zig-2.2.1");
});

test("basic CRUD with unstorage value types", async () => {
  const { storage } = makeStorage();
  assert.equal(await storage.getItem("missing"), null);
  assert.equal(await storage.hasItem("missing"), false);

  await storage.setItem("str", "hello");
  await storage.setItem("num", 42);
  await storage.setItem("bool", true);
  await storage.setItem("obj", { a: [1, 2], b: "x" });
  await storage.setItem("arr", [1, "two"]);
  await storage.setItem("empty", "");
  await storage.setItem("nil", null);

  assert.equal(await storage.getItem("str"), "hello");
  assert.equal(await storage.getItem("num"), 42);
  assert.equal(await storage.getItem("bool"), true);
  assert.deepEqual(await storage.getItem("obj"), { a: [1, 2], b: "x" });
  assert.deepEqual(await storage.getItem("arr"), [1, "two"]);
  assert.equal(await storage.getItem("empty"), "");
  assert.equal(await storage.hasItem("empty"), true);
  assert.equal(await storage.getItem("nil"), null);
  assert.equal(await storage.hasItem("nil"), true);

  await storage.setItem("str", "overwritten");
  assert.equal(await storage.getItem("str"), "overwritten");

  await storage.removeItem("str");
  assert.equal(await storage.getItem("str"), null);
  assert.equal(await storage.hasItem("str"), false);
  await storage.removeItem("str"); // removing twice is a no-op
  await storage.setItem("gone", undefined); // core: undefined removes
  assert.equal(await storage.hasItem("gone"), false);
});

test("keys are namespaced under base in BEAT", async () => {
  const base = uniqueBase();
  const { storage } = makeStorage({ base });
  await storage.setItem("user:1", "a");
  const raw = await connectV2({ host: "127.0.0.1", port, decode: "utf8" });
  cleanups.push(() => raw.close());
  assert.equal(await raw.get(`${base}:user:1`), "a");
  assert.equal(await raw.get("user:1"), null);
});

test("default base is 'unstorage'; base:'' opts out", async () => {
  const driver = beatDriver({ port });
  cleanups.push(() => driver.dispose());
  const storage = createStorage({ driver });
  await storage.setItem("default-base-probe", "1");
  const raw = await connectV2({ host: "127.0.0.1", port, decode: "utf8" });
  cleanups.push(() => raw.close());
  assert.equal(await raw.get("unstorage:default-base-probe"), "1");
  await storage.removeItem("default-base-probe");

  const bare = makeStorage({ base: "" });
  await bare.storage.setItem("bare-probe", "2");
  assert.equal(await raw.get("bare-probe"), "2");
  await bare.storage.removeItem("bare-probe");
});

test("getKeys: base filter, maxDepth, normalization, pagination", async () => {
  const { storage } = makeStorage({ scanCount: 3 });
  await storage.setItem("a:1", "1");
  await storage.setItem("a:2", "2");
  await storage.setItem("a:b:c", "3");
  await storage.setItem("ab", "4");
  await storage.setItem("x/y", "5"); // core normalizes / to :
  for (let i = 0; i < 7; i++) await storage.setItem(`page:${i}`, String(i));

  assert.deepEqual((await storage.getKeys()).sort(), [
    "a:1", "a:2", "a:b:c", "ab",
    "page:0", "page:1", "page:2", "page:3", "page:4", "page:5", "page:6",
    "x:y",
  ]);
  assert.deepEqual((await storage.getKeys("a")).sort(), ["a:1", "a:2", "a:b:c"]);
  assert.deepEqual((await storage.getKeys("page")).length, 7);
  // maxDepth is filtered by core (driver does not claim the flag).
  assert.deepEqual(
    (await storage.getKeys("a", { maxDepth: 1 })).sort(),
    ["a:1", "a:2"],
  );
  assert.deepEqual(await storage.getKeys("nope"), []);
});

test("getItems/setItems batch, missing keys, per-item ttl", async () => {
  const { storage } = makeStorage();
  await storage.setItems([
    { key: "b:1", value: "one" },
    { key: "b:2", value: { two: 2 } },
    { key: "b:3", value: "gone-soon", options: { ttl: 1 } },
  ]);
  assert.deepEqual(await storage.getItems(["b:1", "b:missing", "b:2"]), [
    { key: "b:1", value: "one" },
    { key: "b:missing", value: null },
    { key: "b:2", value: { two: 2 } },
  ]);
  assert.equal(await storage.getItem("b:3"), "gone-soon");
  const meta = await storage.getMeta("b:3");
  assert.ok(meta.ttl > 0 && meta.ttl <= 1, `ttl meta ${meta.ttl}`);
  await waitFor("b:3 expiry", async () => !(await storage.hasItem("b:3")), 3000);
  assert.equal(await storage.getItem("b:1"), "one");

  await storage.setItems(
    [{ key: "b:4", value: "four" }],
    { ttl: 60 },
  );
  const meta4 = await storage.getMeta("b:4");
  assert.ok(meta4.ttl > 50 && meta4.ttl <= 60, `ttl meta ${meta4.ttl}`);
  await storage.setItems([]); // empty batch is a no-op
  assert.deepEqual(await storage.getItems([]), []);
});

test("TTL: expiry, default ttl, overwrite clears, bounds", async () => {
  const { storage } = makeStorage();
  await storage.setItem("short", "v", { ttl: 1 });
  assert.equal(await storage.getItem("short"), "v");
  await waitFor("short expiry", async () => !(await storage.hasItem("short")), 3000);
  assert.equal(await storage.getItem("short"), null);

  // Fractional seconds ride BEAT's millisecond TTL.
  await storage.setItem("frac", "v", { ttl: 0.2 });
  await waitFor("frac expiry", async () => !(await storage.hasItem("frac")), 3000);

  // Plain overwrite clears a previous expiry (Redis SET semantics).
  await storage.setItem("keep", "v1", { ttl: 60 });
  await storage.setItem("keep", "v2");
  assert.deepEqual({ ...(await storage.getMeta("keep")) }, {});

  // ttl: 0 means no expiry, matching the redis/upstash drivers.
  await storage.setItem("zero", "v", { ttl: 0 });
  assert.deepEqual({ ...(await storage.getMeta("zero")) }, {});

  await assert.rejects(
    () => storage.setItem("huge", "v", { ttl: 60 * 60 * 24 * 365 }),
    /exceeds the BEAT maximum/,
  );
  await assert.rejects(
    () => storage.setItem("neg", "v", { ttl: -5 }),
    /must not be negative/,
  );
  assert.equal(await storage.hasItem("huge"), false);

  const withDefault = makeStorage({ ttl: 60 });
  await withDefault.storage.setItem("d", "v");
  const meta = await withDefault.storage.getMeta("d");
  assert.ok(meta.ttl > 50 && meta.ttl <= 60, `default ttl meta ${meta.ttl}`);
  // Per-call ttl wins over the default; ttl:0 falls back to default
  // (same falsy chain as the redis driver).
  await withDefault.storage.setItem("d2", "v", { ttl: 5 });
  const meta2 = await withDefault.storage.getMeta("d2");
  assert.ok(meta2.ttl > 0 && meta2.ttl <= 5, `per-call ttl meta ${meta2.ttl}`);
});

test("meta: setMeta/getMeta merge, removeMeta, keys exclude meta", async () => {
  const { storage } = makeStorage();
  assert.deepEqual({ ...(await storage.getMeta("missing")) }, {});

  await storage.setItem("doc", "body", { ttl: 60 });
  await storage.setMeta("doc", { author: "d", version: 3 });
  const meta = await storage.getMeta("doc");
  assert.equal(meta.author, "d");
  assert.equal(meta.version, 3);
  assert.ok(meta.ttl > 50 && meta.ttl <= 60, `native ttl merged: ${meta.ttl}`);

  assert.deepEqual(await storage.getKeys(), ["doc"]); // no "doc$"

  await storage.removeMeta("doc");
  const after = await storage.getMeta("doc");
  assert.equal(after.author, undefined);
  assert.ok(after.ttl > 0);

  await storage.setMeta("doc", { author: "d" });
  await storage.removeItem("doc", { removeMeta: true });
  assert.equal(await storage.hasItem("doc"), false);
  assert.deepEqual({ ...(await storage.getMeta("doc")) }, {});
  assert.deepEqual(await storage.getKeys(), []);
});

test("clear: scoped by base, removes meta, spares other namespaces", async () => {
  const a = makeStorage();
  const b = makeStorage();
  await a.storage.setItem("keep:1", "1");
  await a.storage.setItem("drop:1", "1");
  await a.storage.setItem("drop:2", "2");
  await a.storage.setMeta("drop:1", { m: 1 });
  await b.storage.setItem("drop:1", "other");

  // unstorage core clear(base) only dispatches to mounts at/under
  // base, so on a root-mounted driver it is a no-op (1.17.6 and
  // 2.0.0-beta.0 alike); scoped clear is a driver-level call, and
  // storage.clear() with no base clears the namespace. Mounted
  // clear is covered in the mount test.
  await a.driver.clear("drop");
  assert.deepEqual(await a.storage.getKeys(), ["keep:1"]);
  assert.deepEqual({ ...(await a.storage.getMeta("drop:1")) }, {});
  assert.equal(await b.storage.getItem("drop:1"), "other");

  await a.storage.clear();
  assert.deepEqual(await a.storage.getKeys(), []);
  assert.equal(await b.storage.getItem("drop:1"), "other");
  await a.storage.clear(); // clearing empty is a no-op
});

test("raw values: binary roundtrip, missing, after setItem", async () => {
  const { storage } = makeStorage();
  assert.equal(await storage.getItemRaw("missing"), null);

  const binary = Buffer.from([0x00, 0xff, 0xfe, 0x61, 0x80, 0x00]);
  await storage.setItemRaw("bin", binary);
  assert.deepEqual(await storage.getItemRaw("bin"), binary);
  assert.equal(await storage.hasItem("bin"), true);

  await storage.setItemRaw("u8", new Uint8Array([1, 2, 3]));
  assert.deepEqual(await storage.getItemRaw("u8"), Buffer.from([1, 2, 3]));

  await storage.setItem("text", "hello");
  assert.deepEqual(await storage.getItemRaw("text"), Buffer.from("hello"));
});

test("watch: cross-instance update/remove, own writes, unwatch", async () => {
  const base = uniqueBase();
  const a = makeStorage({ base });
  const b = makeStorage({ base });
  const eventsA = [];
  const eventsB = [];
  const unwatchA = await a.storage.watch((e, k) => eventsA.push([e, k]));
  const unwatchB = await b.storage.watch((e, k) => eventsB.push([e, k]));
  cleanups.push(unwatchA, unwatchB);

  await a.storage.setItem("watched", "1");
  await waitFor("B sees A's update", () =>
    eventsB.some(([e, k]) => e === "update" && k === "watched"));
  // Own writes arrive through the subscription too (driver watch
  // suppresses core's local synthesis).
  await waitFor("A sees own update", () =>
    eventsA.some(([e, k]) => e === "update" && k === "watched"));

  await b.storage.removeItem("watched");
  await waitFor("A sees B's remove", () =>
    eventsA.some(([e, k]) => e === "remove" && k === "watched"));

  // Meta writes are not item events.
  const beforeMeta = eventsB.length;
  await a.storage.setMeta("watched", { m: 1 });
  await new Promise((resolve) => setTimeout(resolve, 300));
  assert.equal(eventsB.length, beforeMeta);

  // clear() emits a remove per key.
  await a.storage.setItem("c:1", "1");
  await a.storage.setItem("c:2", "2");
  await waitFor("B sees c:1/c:2", () =>
    eventsB.filter(([, k]) => k.startsWith("c:")).length >= 2);
  await a.driver.clear("c");
  await waitFor("B sees clear removes", () =>
    eventsB.filter(([e, k]) => e === "remove" && k.startsWith("c:")).length >= 2);

  await unwatchB();
  const settled = eventsB.length;
  await a.storage.setItem("after-unwatch", "1");
  await new Promise((resolve) => setTimeout(resolve, 300));
  assert.equal(eventsB.length, settled);
});

test("watch:false omits watch; core synthesizes local events only", async () => {
  const base = uniqueBase();
  const a = makeStorage({ base, watch: false });
  const b = makeStorage({ base }); // watching instance
  assert.equal(a.driver.watch, undefined);

  const local = [];
  const remote = [];
  const unwatchLocal = await a.storage.watch((e, k) => local.push([e, k]));
  const unwatchRemote = await b.storage.watch((e, k) => remote.push([e, k]));
  cleanups.push(unwatchLocal, unwatchRemote);

  await a.storage.setItem("quiet", "1");
  assert.deepEqual(local, [["update", "quiet"]]); // synthesized by core
  await new Promise((resolve) => setTimeout(resolve, 300));
  assert.deepEqual(remote, []); // nothing published
  assert.equal(await b.storage.getItem("quiet"), 1); // destr parses "1" // value still shared
});

test("mount and prefixStorage", async () => {
  const { storage } = makeStorage();
  const mounted = makeDriver();
  storage.mount("cache", mounted);
  await storage.setItem("cache:item", "v");
  assert.equal(await storage.getItem("cache:item"), "v");
  assert.deepEqual(await storage.getKeys("cache"), ["cache:item"]);
  assert.equal(await createStorage({ driver: mounted }).getItem("item"), "v");
  await storage.clear("cache"); // mounted clear dispatches to the driver
  assert.equal(await storage.getItem("cache:item"), null);

  const prefixed = prefixStorage(storage, "app");
  await prefixed.setItem("setting", "on");
  assert.equal(await storage.getItem("app:setting"), "on");
  assert.deepEqual(await prefixed.getKeys(), ["setting"]);
});

test("snapshot / restoreSnapshot roundtrip", async () => {
  const a = makeStorage();
  await a.storage.setItem("s:1", "one");
  await a.storage.setItem("s:2", { two: 2 });
  const snap = await snapshot(a.storage, "s");
  assert.deepEqual(snap, { "1": "one", "2": { two: 2 } });

  const b = makeStorage();
  await restoreSnapshot(b.storage, snap, "s:");
  assert.equal(await b.storage.getItem("s:1"), "one");
  assert.deepEqual(await b.storage.getItem("s:2"), { two: 2 });
});

test("concurrent burst: 256 sets then 256 gets, all correct", async () => {
  const { storage } = makeStorage();
  await Promise.all(
    Array.from({ length: 256 }, (_, i) =>
      storage.setItem(`burst:${i}`, `v${i}`)),
  );
  const values = await Promise.all(
    Array.from({ length: 256 }, (_, i) => storage.getItem(`burst:${i}`)),
  );
  assert.deepEqual(values, Array.from({ length: 256 }, (_, i) => `v${i}`));
  assert.equal((await storage.getKeys("burst")).length, 256);
});

test("oversize value and key reject, nothing truncated", async () => {
  const { storage } = makeStorage();
  await assert.rejects(
    () => storage.setItem("big", "a".repeat(1024 * 1024 + 1)),
    /TOO_LARGE|max_value|exceeds/i,
  );
  assert.equal(await storage.hasItem("big"), false);
  await storage.setItem("big", "a".repeat(1024 * 1024)); // exactly 1 MiB fits
  assert.equal((await storage.getItem("big")).length, 1024 * 1024);

  await assert.rejects(
    () => storage.setItem("k".repeat(2000), "v"),
    /TOO_LARGE|max_key|exceeds/i,
  );
});

test("getItems splits chunks whose reply exceeds the frame cap", async () => {
  const { storage } = makeStorage();
  const value = "a".repeat(1024 * 1024);
  const keys = Array.from({ length: 18 }, (_, i) => `huge:${i}`);
  for (const key of keys) await storage.setItem(key, value);
  const items = await storage.getItems(keys);
  assert.equal(items.length, 18);
  for (const item of items) assert.equal(item.value.length, 1024 * 1024);
});

test("dispose closes owned client; driver redials on next use", async () => {
  const { driver, storage } = makeStorage();
  await storage.setItem("x", "one");
  await driver.dispose();
  assert.equal(await storage.getItem("x"), "one"); // redialed
  await driver.dispose();
});

test("externally supplied client is not closed by dispose", async () => {
  const client = await connectV2({ host: "127.0.0.1", port });
  cleanups.push(() => client.close());
  const driver = beatDriver({ client, base: uniqueBase() });
  const storage = createStorage({ driver });
  await storage.setItem("x", "one");
  await driver.dispose();
  assert.equal(client.closed, false);
  assert.equal(await storage.getItem("x"), "one");
});

test("unstorage 2.0.0-beta.0 core: CRUD + watch with same driver", async () => {
  const base = uniqueBase();
  const driverA = makeDriver({ base });
  const driverB = makeDriver({ base });
  const a = createStorageNext({ driver: driverA });
  const b = createStorageNext({ driver: driverB });

  await a.setItem("next", { v: 2 });
  assert.deepEqual(await b.getItem("next"), { v: 2 });
  assert.equal(await b.hasItem("next"), true);
  assert.deepEqual(await b.getKeys(), ["next"]);

  const events = [];
  const unwatch = await b.watch((e, k) => events.push([e, k]));
  cleanups.push(unwatch);
  await a.setItem("next2", "x", { ttl: 60 });
  await waitFor("beta watch event", () =>
    events.some(([e, k]) => e === "update" && k === "next2"));
  const meta = await b.getMeta("next2");
  assert.ok(meta.ttl > 50 && meta.ttl <= 60, `beta ttl meta ${meta.ttl}`);
  await a.removeItem("next");
  assert.equal(await b.getItem("next"), null);
});
