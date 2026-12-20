// Compliance + adapter tests against a real beat-zig server
// (spawned per run, --no-wal, loopback). No mocks: the
// @keyv/test-suite suites run through real Keyv 6.2 and directly
// against the adapter, then adapter-specific behaviour (native
// TTL, namespace scope, paging, caps, error modes) is checked
// against the same server, including raw BEAT reads of the
// stored keys.
//
// BEAT_BIN overrides the server binary (default: the lab repo's
// zig/zig-out/bin/beat-zig, as in integrations/hocuspocus).

import { spawn } from "node:child_process";
import crypto from "node:crypto";
import fs from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { afterAll, afterEach, beforeAll, describe, expect, test } from "vitest";
import { Keyv, detectKeyvStorage } from "keyv";
import {
  keyvIteratorTests,
  keyvTestSuite,
  storageTestSuite,
} from "@keyv/test-suite";
import { connectV2 } from "beat-js";
import KeyvBeat, { MAX_TTL_MS, createKeyv } from "../src/index.js";

const here = path.dirname(fileURLToPath(import.meta.url));
const beatBin =
  process.env.BEAT_BIN ??
  path.resolve(here, "../../../zig/zig-out/bin/beat-zig");

let server;
let dataDir;
let port;
const adapters = [];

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

beforeAll(async () => {
  expect(fs.existsSync(beatBin), `beat-zig binary missing: ${beatBin}`).toBe(true);
  port = await freePort();
  dataDir = fs.mkdtempSync(path.join(os.tmpdir(), "beat-keyv-test-"));
  server = spawn(
    beatBin,
    ["--port", String(port), "--workers", "1", "--no-wal", "--data-dir", dataDir],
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

afterEach(async () => {
  // The compliance suites create a store per test and never
  // disconnect it; close them so sockets do not pile up.
  await Promise.all(adapters.splice(0).map((a) => a.disconnect().catch(() => {})));
});

afterAll(async () => {
  server?.kill("SIGTERM");
  if (dataDir) fs.rmSync(dataDir, { recursive: true, force: true });
});

function store(options = {}) {
  const adapter = new KeyvBeat({ port, ...options });
  adapters.push(adapter);
  return adapter;
}

const uniq = (label) => `${label}-${crypto.randomUUID().slice(0, 8)}`;

// ---- @keyv/test-suite compliance (real Keyv + direct storage) ----
keyvTestSuite(test, Keyv, () => store());
keyvIteratorTests(test, Keyv, () => store());
storageTestSuite(test, () => store());

// ---- adapter-specific behaviour ----
describe("beat-keyv adapter", () => {
  test("capabilities declare the v6 expires contract", () => {
    const adapter = store();
    expect(adapter.capabilities.expires).toBe(true);
    const detected = detectKeyvStorage(adapter);
    expect(detected.compatible).toBe(true);
    expect(detected.store).toBe("keyvStorage");
  });

  test("createKeyv prefixes once, visible in raw BEAT keys", async () => {
    const namespace = uniq("ns");
    const keyv = createKeyv({ port }, { namespace });
    adapters.push(keyv.store);
    await keyv.set("user:1", { name: "ada" });
    expect(await keyv.get("user:1")).toEqual({ name: "ada" });

    const raw = await connectV2({ port, decode: "utf8" });
    try {
      const stored = await raw.get(`${namespace}::user:1`);
      expect(stored).toContain("ada");
      expect(await raw.get(`user:1`)).toBeNull();
      expect(await raw.get(`${namespace}::${namespace}::user:1`)).toBeNull();
    } finally {
      await raw.close();
    }
  });

  test("expiry is native BEAT TTL, not read-time filtering", async () => {
    const adapter = store({ namespace: uniq("ttl") });
    await adapter.set("k", "v", Date.now() + 60_000);
    const raw = await connectV2({ port, decode: "utf8" });
    try {
      const ttl = await raw.ttl(`${adapter.namespace}::k`);
      expect(ttl).toBeGreaterThan(0);
      expect(ttl).toBeLessThanOrEqual(60_000);
    } finally {
      await raw.close();
    }
  });

  test("deadline past BEAT's ttl cap stores without native expiry", async () => {
    const adapter = store({ namespace: uniq("far") });
    await adapter.set("k", "v", Date.now() + MAX_TTL_MS + 86_400_000);
    expect(await adapter.get("k")).toBe("v");
    const raw = await connectV2({ port, decode: "utf8" });
    try {
      // -1: key exists, no expiry. The value is NOT deleted
      // 24.8 days early; Keyv core's envelope check hides it
      // after the real deadline.
      expect(await raw.ttl(`${adapter.namespace}::k`)).toBe(-1);
    } finally {
      await raw.close();
    }
  });

  test("already-elapsed set deletes an existing key", async () => {
    const adapter = store({ namespace: uniq("elapsed") });
    await adapter.set("k", "v");
    expect(await adapter.set("k", "v2", Date.now() - 1000)).toBe(true);
    expect(await adapter.get("k")).toBeUndefined();
    expect(await adapter.has("k")).toBe(false);
  });

  test("setMany mixes live, expiring, and elapsed entries", async () => {
    const adapter = store({ namespace: uniq("many") });
    await adapter.set("gone", "old");
    const results = await adapter.setMany([
      { key: "a", value: "1" },
      { key: "b", value: "2", expires: Date.now() + 60_000 },
      { key: "gone", value: "new", expires: Date.now() - 1000 },
    ]);
    expect(results).toEqual([true, true, true]);
    expect(await adapter.getMany(["a", "b", "gone"])).toEqual([
      "1",
      "2",
      undefined,
    ]);
  });

  test("empty-string value exists and round-trips", async () => {
    const adapter = store({ namespace: uniq("empty") });
    await adapter.set("k", "");
    expect(await adapter.get("k")).toBe("");
    expect(await adapter.has("k")).toBe(true);
    expect(await adapter.hasMany(["k", "missing"])).toEqual([true, false]);
  });

  test("clear/iterator page past clearBatchSize", async () => {
    const adapter = store({ namespace: uniq("page"), clearBatchSize: 2 });
    for (let i = 0; i < 5; i++) await adapter.set(`k${i}`, `v${i}`);
    const seen = new Map();
    for await (const [key, value] of adapter.iterator()) seen.set(key, value);
    expect(seen.size).toBe(5);
    expect(seen.get("k3")).toBe("v3");
    await adapter.clear();
    expect(await adapter.getMany(["k0", "k1", "k2", "k3", "k4"])).toEqual([
      undefined,
      undefined,
      undefined,
      undefined,
      undefined,
    ]);
  });

  test("namespace-less clear spares namespaced keys", async () => {
    const namespaced = store({ namespace: uniq("keep") });
    const plain = store();
    const plainKey = uniq("plain");
    await namespaced.set("k", "kept");
    await plain.set(plainKey, "wiped");
    await plain.clear();
    expect(await plain.get(plainKey)).toBeUndefined();
    expect(await namespaced.get("k")).toBe("kept");
  });

  test("getMany/setMany chunk past batchSize", async () => {
    const adapter = store({ namespace: uniq("chunk"), batchSize: 2 });
    const entries = Array.from({ length: 5 }, (_, i) => ({
      key: `k${i}`,
      value: `v${i}`,
    }));
    expect(await adapter.setMany(entries)).toEqual([true, true, true, true, true]);
    expect(await adapter.getMany(entries.map((e) => e.key))).toEqual([
      "v0",
      "v1",
      "v2",
      "v3",
      "v4",
    ]);
    expect(await adapter.deleteMany(entries.map((e) => e.key))).toEqual([
      true,
      true,
      true,
      true,
      true,
    ]);
  });

  test("512 KiB value round-trips through Keyv; >1 MiB is rejected", async () => {
    const keyv = new Keyv({ store: store(), namespace: uniq("big") });
    const big = "x".repeat(512 * 1024);
    expect(await keyv.set("big", big)).toBe(true);
    expect(await keyv.get("big")).toBe(big);

    const errors = [];
    keyv.on("error", (err) => errors.push(err));
    const tooBig = "x".repeat(1024 * 1024 + 1);
    expect(await keyv.set("too-big", tooBig)).toBe(false);
    expect(errors.length).toBeGreaterThan(0);
    expect(await keyv.get("too-big")).toBeUndefined();
  });

  test("key past BEAT's 1024-byte cap rejects on direct use", async () => {
    const adapter = store({ namespace: uniq("long") });
    await expect(adapter.set("k".repeat(1100), "v")).rejects.toThrow();
  });

  test("disconnect closes and the next operation reconnects", async () => {
    const adapter = store({ namespace: uniq("reconnect") });
    await adapter.set("k", "v");
    await adapter.disconnect();
    expect(await adapter.get("k")).toBe("v");
  });

  test("user-supplied client survives disconnect/reconnect", async () => {
    const client = await connectV2({ port, decode: "utf8" });
    const adapter = new KeyvBeat(client, { namespace: uniq("supplied") });
    adapters.push(adapter);
    await adapter.set("k", "v");
    await adapter.disconnect();
    expect(client.closed).toBe(true);
    expect(await adapter.get("k")).toBe("v");
  });

  test("throwOnErrors: false emits and returns fallbacks", async () => {
    const deadPort = await freePort();
    const adapter = new KeyvBeat(
      { port: deadPort },
      { throwOnErrors: false },
    );
    adapters.push(adapter);
    const errors = [];
    adapter.on("error", (err) => errors.push(err));
    expect(await adapter.get("k")).toBeUndefined();
    expect(await adapter.set("k", "v")).toBe(false);
    expect(await adapter.has("k")).toBe(false);
    expect(errors.length).toBe(3);
  });

  test("throwOnErrors: true (default) rejects on a dead server", async () => {
    const deadPort = await freePort();
    const adapter = new KeyvBeat({ port: deadPort });
    adapters.push(adapter);
    await expect(adapter.get("k")).rejects.toThrow();
  });

  // Last: wipes the whole server keyspace by design.
  test("noNamespaceAffectsAll clear wipes namespaced keys too", async () => {
    const namespaced = store({ namespace: uniq("wipe") });
    await namespaced.set("k", "v");
    const all = store({ noNamespaceAffectsAll: true });
    await all.clear();
    expect(await namespaced.get("k")).toBeUndefined();
  });
});
