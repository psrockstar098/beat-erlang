// KeyvBeat — a Keyv v6 storage adapter on BEAT instead of Redis.
//
// How the Keyv storage contract maps onto BEAT protocol v2.2.1:
//
//   get / set          GET / SET (value is the string Keyv core
//                      serialized; BEAT stores it as bytes)
//   set + expires      SETEX with ttl = expires - now, so expiry
//                      is enforced by the server, not by reads.
//                      BEAT caps ttl_ms at 2^31-1 (~24.8 days);
//                      a deadline further out is stored with no
//                      native expiry and Keyv core's envelope
//                      check (checkExpired, on by default) still
//                      filters it on read. See README limits.
//   getMany            MGET (one gather op per chunk)
//   setMany            MSET when no entry expires; otherwise one
//                      BATCH envelope of SET/SETEX sub-ops.
//                      BATCH is an envelope, not a transaction.
//   has / hasMany      TTL (!== -2), so existence checks never
//                      transfer the value. hasMany is one BATCH
//                      of TTL sub-ops.
//   deleteMany         one BATCH of DEL sub-ops, per-key counts
//   clear / iterator   SCAN by literal namespace prefix, paged
//                      by offset cursor. clear collects every
//                      matching key before deleting, because
//                      deleting while paging an offset cursor
//                      would shift the snapshot and skip keys.
//
// Namespace handling mirrors @keyv/redis: the adapter prefixes
// keys itself (`namespace::key`), Keyv core propagates its
// namespace onto the adapter, and with no namespace clear() /
// iterator() only touch keys without the separator unless
// noNamespaceAffectsAll is set — a shared BEAT server's other
// tenants are never wiped by a namespace-less clear.
//
// Errors throw by default (throwOnErrors: true). Through a Keyv
// instance that is still non-fatal: Keyv core catches store
// errors, emits "error", and returns undefined/false. Set
// throwOnErrors: false for the @keyv/redis-style behaviour
// (emit "error", return the no-op fallback) when using the
// adapter directly.

import { Hookified } from "hookified";
import { Keyv, keyvStorageCapability } from "keyv";
import { connectV2 } from "beat-js";

// BEAT spec section 23: ttl_ms is 1..2^31-1.
export const MAX_TTL_MS = 2147483647;
// Keep one BATCH/MSET frame comfortably under BEAT's 16 MiB
// frame cap; entries are chunked by count and by bytes.
const MAX_FRAME_BYTES = 8 * 1024 * 1024;

function isClientLike(value) {
  return (
    value !== null &&
    typeof value === "object" &&
    typeof value.get === "function" &&
    typeof value.set === "function" &&
    typeof value.del === "function" &&
    typeof value.mGet === "function"
  );
}

function parseConnect(connect) {
  if (connect === undefined || connect === null) return {};
  if (typeof connect === "string") {
    // Accept "beat://host:port", "host:port", or a bare host.
    const addr = connect.replace(/^beat:\/\//, "").replace(/\/$/, "");
    return addr.includes(":") ? { addr } : { host: addr };
  }
  if (typeof connect === "object") return connect;
  throw new TypeError(
    "beat-keyv: connect must be a string, an options object, or a beat-js client",
  );
}

export class KeyvBeat extends Hookified {
  #client = null;
  #clientPromise = null;
  #connectOpts;
  #createClient;
  #namespace;
  #namespaceSeparator = "::";
  #clearBatchSize = 1000;
  #batchSize = 1000;
  #noNamespaceAffectsAll = false;
  #throwOnErrors = true;
  #durability;

  /**
   * @param {string|object} [connect] "beat://host:port" /
   *   "host:port", beat-js connectV2 options ({host, port, addr,
   *   tls, authToken, timeoutMs, ...}), or an already-connected
   *   beat-js ClientV2. Default 127.0.0.1:5555.
   * @param {object} [options]
   * @param {string} [options.namespace] Key prefix namespace.
   *   Keyv core overwrites this with its own namespace when set.
   * @param {string} [options.namespaceSeparator] Default "::".
   * @param {number} [options.clearBatchSize] SCAN page size for
   *   clear()/iterator(). Default 1000 (max 10000).
   * @param {number} [options.batchSize] Max keys per MGET/MSET/
   *   BATCH chunk in the *Many methods. Default 1000. Lower it
   *   when values are large: a getMany reply must fit one BEAT
   *   frame (16 MiB).
   * @param {boolean} [options.noNamespaceAffectsAll] With no
   *   namespace, clear()/iterator() touch every key on the
   *   server instead of only un-prefixed keys. Default false.
   * @param {boolean} [options.throwOnErrors] Default true. When
   *   false, failures emit "error" and return undefined/false.
   * @param {number} [options.durability] BEAT durability level
   *   0-3 for writes. Default: server default.
   * @param {() => Promise<object>} [options.createClient]
   *   Client factory override; must return a connected beat-js
   *   ClientV2-shaped client.
   */
  constructor(connect, options = {}) {
    super();
    if (isClientLike(connect)) {
      this.#client = connect;
      this.#connectOpts = {};
    } else {
      // Adapter options may also ride in the connect object,
      // the way @keyv/redis accepts one options bag.
      const merged = { ...parseConnect(connect), ...options };
      const {
        namespace,
        namespaceSeparator,
        clearBatchSize,
        batchSize,
        noNamespaceAffectsAll,
        throwOnErrors,
        durability,
        createClient,
        ...beatOpts
      } = merged;
      options = {
        namespace,
        namespaceSeparator,
        clearBatchSize,
        batchSize,
        noNamespaceAffectsAll,
        throwOnErrors,
        durability,
        createClient,
      };
      this.#connectOpts = beatOpts;
    }
    if (options.namespace !== undefined) this.#namespace = options.namespace;
    if (options.namespaceSeparator !== undefined)
      this.#namespaceSeparator = options.namespaceSeparator;
    if (options.clearBatchSize !== undefined)
      this.clearBatchSize = options.clearBatchSize;
    if (options.batchSize !== undefined) this.batchSize = options.batchSize;
    if (options.noNamespaceAffectsAll !== undefined)
      this.#noNamespaceAffectsAll = !!options.noNamespaceAffectsAll;
    if (options.throwOnErrors !== undefined)
      this.#throwOnErrors = !!options.throwOnErrors;
    if (options.durability !== undefined) {
      if (!Number.isInteger(options.durability) || options.durability < 0 || options.durability > 3)
        throw new TypeError("beat-keyv: durability must be 0..3");
      this.#durability = options.durability;
    }
    this.#createClient = options.createClient ?? null;
  }

  /** v6 contract: set/setMany take an absolute `expires`. */
  get capabilities() {
    return keyvStorageCapability(this);
  }

  get namespace() {
    return this.#namespace;
  }
  set namespace(value) {
    this.#namespace = value;
  }
  get namespaceSeparator() {
    return this.#namespaceSeparator;
  }
  set namespaceSeparator(value) {
    this.#namespaceSeparator = value;
  }
  get clearBatchSize() {
    return this.#clearBatchSize;
  }
  set clearBatchSize(value) {
    if (!Number.isInteger(value) || value < 1 || value > 10000)
      throw new TypeError("beat-keyv: clearBatchSize must be 1..10000");
    this.#clearBatchSize = value;
  }
  get batchSize() {
    return this.#batchSize;
  }
  set batchSize(value) {
    if (!Number.isInteger(value) || value < 1 || value > 10000)
      throw new TypeError("beat-keyv: batchSize must be 1..10000");
    this.#batchSize = value;
  }
  get noNamespaceAffectsAll() {
    return this.#noNamespaceAffectsAll;
  }
  set noNamespaceAffectsAll(value) {
    this.#noNamespaceAffectsAll = !!value;
  }
  get throwOnErrors() {
    return this.#throwOnErrors;
  }
  set throwOnErrors(value) {
    this.#throwOnErrors = !!value;
  }

  /** The connected beat-js client, connecting on first use. */
  async getClient() {
    if (this.#client && !this.#client.closed) return this.#client;
    if (!this.#clientPromise) {
      this.#clientPromise = this.#connect().catch((err) => {
        this.#clientPromise = null;
        throw err;
      });
    }
    return this.#clientPromise;
  }

  async #connect() {
    let client;
    if (this.#client?.closed && typeof this.#client.reconnect === "function") {
      client = await this.#client.reconnect();
    } else if (this.#createClient) {
      client = await this.#createClient();
    } else {
      client = await connectV2({
        host: "127.0.0.1",
        port: 5555,
        autoReconnect: true,
        // Cache ops are independent: pipelined frames beat the
        // SDK's auto-BATCH envelope under concurrency (measured
        // in BENCH.md). Explicit *Many ops still gather/batch.
        autoBatch: false,
        clientName: "keyv-beat",
        ...this.#connectOpts,
        // Values at the storage boundary are strings (Keyv core
        // serializes); utf8 decode is the contract.
        decode: "utf8",
      });
    }
    this.#client = client;
    this.#clientPromise = null;
    this.emit("connect", client);
    return client;
  }

  #throwOrEmit(error) {
    if (this.#throwOnErrors) throw error;
    this.emit("error", error);
  }

  #writeOpts() {
    return this.#durability === undefined
      ? undefined
      : { durability: this.#durability };
  }

  createKeyPrefix(key, namespace = this.#namespace) {
    if (namespace) return `${namespace}${this.#namespaceSeparator}${key}`;
    return key;
  }

  getKeyWithoutPrefix(key, namespace = this.#namespace) {
    if (namespace) {
      const prefix = `${namespace}${this.#namespaceSeparator}`;
      if (key.startsWith(prefix)) return key.slice(prefix.length);
    }
    return key;
  }

  // Whether a scanned key belongs to this adapter's scope.
  #inScope(key) {
    if (this.#namespace)
      return key.startsWith(`${this.#namespace}${this.#namespaceSeparator}`);
    if (this.#noNamespaceAffectsAll) return true;
    return !key.includes(this.#namespaceSeparator);
  }

  #scanPrefix() {
    return this.#namespace
      ? `${this.#namespace}${this.#namespaceSeparator}`
      : "";
  }

  // Split items into chunks bounded by count and, when sizeOf
  // is given, by total key+value bytes.
  #chunks(items, sizeOf) {
    const out = [];
    let chunk = [];
    let bytes = 0;
    for (const item of items) {
      const size = sizeOf ? sizeOf(item) : 0;
      if (
        chunk.length > 0 &&
        (chunk.length >= this.#batchSize || bytes + size > MAX_FRAME_BYTES)
      ) {
        out.push(chunk);
        chunk = [];
        bytes = 0;
      }
      chunk.push(item);
      bytes += size;
    }
    if (chunk.length > 0) out.push(chunk);
    return out;
  }

  async get(key) {
    try {
      const client = await this.getClient();
      const value = await client.get(this.createKeyPrefix(key));
      return value === null ? undefined : value;
    } catch (error) {
      this.#throwOrEmit(error);
      return undefined;
    }
  }

  async getMany(keys) {
    if (keys.length === 0) return [];
    try {
      const client = await this.getClient();
      const prefixed = keys.map((key) => this.createKeyPrefix(key));
      const results = [];
      for (const chunk of this.#chunks(prefixed)) {
        const values = await client.mGet(chunk);
        for (const value of values)
          results.push(value === null ? undefined : value);
      }
      return results;
    } catch (error) {
      this.#throwOrEmit(error);
      return keys.map(() => undefined);
    }
  }

  // One entry -> the write it needs. Returns null when the
  // deadline already elapsed (the key must not persist).
  #writeFor(key, value, expires) {
    const prefixed = this.createKeyPrefix(key);
    if (typeof expires !== "number")
      return { name: "set", key: prefixed, value };
    const ttlMs = expires - Date.now();
    if (ttlMs <= 0) return null;
    if (ttlMs > MAX_TTL_MS) {
      // Past BEAT's ttl cap: store without native expiry rather
      // than expiring ~24.8 days early. Keyv core's envelope
      // check still hides the value after the deadline.
      return { name: "set", key: prefixed, value };
    }
    return {
      name: "setex",
      key: prefixed,
      ttlMs: Math.max(1, Math.ceil(ttlMs)),
      value,
    };
  }

  async set(key, value, expires) {
    try {
      const client = await this.getClient();
      const write = this.#writeFor(key, value, expires);
      if (write === null) {
        await client.del(this.createKeyPrefix(key));
        return true;
      }
      if (write.name === "setex")
        await client.setEx(write.key, write.ttlMs, write.value, this.#writeOpts());
      else await client.set(write.key, write.value, this.#writeOpts());
      return true;
    } catch (error) {
      this.#throwOrEmit(error);
      return false;
    }
  }

  async setMany(entries) {
    if (entries.length === 0) return [];
    try {
      const client = await this.getClient();
      const writes = entries.map((entry) =>
        this.#writeFor(entry.key, entry.value, entry.expires),
      );
      const results = new Array(entries.length).fill(false);
      const live = [];
      const elapsed = [];
      writes.forEach((write, i) => {
        if (write === null) elapsed.push(i);
        else live.push({ write, i });
      });
      if (elapsed.length > 0) {
        const ops = elapsed.map((i) => ({
          name: "del",
          key: this.createKeyPrefix(entries[i].key),
        }));
        for (const chunk of this.#chunks(ops)) await client.batch(chunk);
        for (const i of elapsed) results[i] = true;
      }
      if (live.length > 0 && live.every(({ write }) => write.name === "set")) {
        // No expiry anywhere: one MSET gather per chunk.
        const sizeOf = ({ write }) =>
          Buffer.byteLength(write.key) +
          (typeof write.value === "string"
            ? Buffer.byteLength(write.value)
            : (write.value?.length ?? 0));
        for (const chunk of this.#chunks(live, sizeOf)) {
          await client.mSet(
            chunk.map(({ write }) => [write.key, write.value]),
            this.#writeOpts(),
          );
          for (const { i } of chunk) results[i] = true;
        }
      } else if (live.length > 0) {
        const opts = this.#writeOpts();
        const sizeOf = ({ write }) =>
          Buffer.byteLength(write.key) +
          (typeof write.value === "string"
            ? Buffer.byteLength(write.value)
            : (write.value?.length ?? 0));
        for (const chunk of this.#chunks(live, sizeOf)) {
          const ops = chunk.map(({ write }) =>
            opts ? { ...write, opts } : write,
          );
          const batchResults = await client.batch(ops);
          batchResults.forEach((result, j) => {
            if (!result.ok) throw result.error;
            results[chunk[j].i] = true;
          });
        }
      }
      return results;
    } catch (error) {
      this.#throwOrEmit(error);
      return entries.map(() => false);
    }
  }

  async has(key) {
    try {
      const client = await this.getClient();
      return (await client.ttl(this.createKeyPrefix(key))) !== -2;
    } catch (error) {
      this.#throwOrEmit(error);
      return false;
    }
  }

  async hasMany(keys) {
    if (keys.length === 0) return [];
    try {
      const client = await this.getClient();
      const ops = keys.map((key) => ({
        name: "ttl",
        key: this.createKeyPrefix(key),
      }));
      const results = [];
      for (const chunk of this.#chunks(ops)) {
        const batchResults = await client.batch(chunk);
        for (const result of batchResults) {
          if (!result.ok) throw result.error;
          results.push(result.value !== -2);
        }
      }
      return results;
    } catch (error) {
      this.#throwOrEmit(error);
      return keys.map(() => false);
    }
  }

  async delete(key) {
    try {
      const client = await this.getClient();
      return (await client.del(this.createKeyPrefix(key))) > 0;
    } catch (error) {
      this.#throwOrEmit(error);
      return false;
    }
  }

  async deleteMany(keys) {
    if (keys.length === 0) return [];
    try {
      const client = await this.getClient();
      const ops = keys.map((key) => ({
        name: "del",
        key: this.createKeyPrefix(key),
      }));
      const results = [];
      for (const chunk of this.#chunks(ops)) {
        const batchResults = await client.batch(chunk);
        for (const result of batchResults) {
          if (!result.ok) throw result.error;
          results.push(result.value > 0);
        }
      }
      return results;
    } catch (error) {
      this.#throwOrEmit(error);
      return keys.map(() => false);
    }
  }

  // Every in-scope key, via SCAN pages. The offset cursor is a
  // snapshot position: callers that delete must collect first.
  async #scanKeys(client) {
    const prefix = this.#scanPrefix();
    const keys = [];
    let cursor = 0n;
    for (;;) {
      const page = await client.scanPage(prefix, cursor, this.#clearBatchSize);
      for (const key of page.items) if (this.#inScope(key)) keys.push(key);
      if (page.nextCursor === 0n) return keys;
      if (page.nextCursor === cursor)
        throw new Error("beat-keyv: SCAN cursor did not advance");
      cursor = page.nextCursor;
    }
  }

  async clear() {
    try {
      const client = await this.getClient();
      const keys = await this.#scanKeys(client);
      const ops = keys.map((key) => ({ name: "del", key }));
      for (const chunk of this.#chunks(ops)) {
        const batchResults = await client.batch(chunk);
        for (const result of batchResults) if (!result.ok) throw result.error;
      }
    } catch (error) {
      this.#throwOrEmit(error);
    }
  }

  async *iterator() {
    let client;
    try {
      client = await this.getClient();
    } catch (error) {
      this.#throwOrEmit(error);
      return;
    }
    const prefix = this.#scanPrefix();
    let cursor = 0n;
    for (;;) {
      const page = await client.scanPage(prefix, cursor, this.#clearBatchSize);
      const keys = page.items.filter((key) => this.#inScope(key));
      if (keys.length > 0) {
        const values = [];
        for (const chunk of this.#chunks(keys)) {
          values.push(...(await client.mGet(chunk)));
        }
        for (let i = 0; i < keys.length; i++) {
          yield [
            this.getKeyWithoutPrefix(keys[i]),
            values[i] === null ? undefined : values[i],
          ];
        }
      }
      if (page.nextCursor === 0n) return;
      if (page.nextCursor === cursor)
        throw new Error("beat-keyv: SCAN cursor did not advance");
      cursor = page.nextCursor;
    }
  }

  /** Close the BEAT client. The next operation reconnects
   *  (redialling the same client, so a user-supplied client
   *  keeps its address and options). */
  async disconnect() {
    const client = this.#client;
    this.#clientPromise = null;
    if (client && !client.closed) {
      await client.close().catch(() => {});
      this.emit("disconnect", client);
    }
  }
}

/**
 * Create a Keyv instance backed by KeyvBeat. Namespace is
 * applied on both Keyv and the adapter so keys are prefixed
 * once (`namespace::key` with the default separator).
 */
export function createKeyv(connect, options) {
  const adapter = new KeyvBeat(connect, options);
  return new Keyv({ store: adapter, namespace: adapter.namespace });
}

export default KeyvBeat;
