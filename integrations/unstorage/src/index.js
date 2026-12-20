// beat-unstorage — an unstorage driver on BEAT instead of Redis.
//
// How the driver contract maps onto BEAT protocol v2.2.1:
//
//   hasItem    TTL op: -2 = missing, -1 = no expiry, else ms left.
//              BEAT has no EXISTS; TTL answers existence without
//              transferring the value (up to 1 MiB) the way GET would.
//   getItem    GET, bytes decoded as UTF-8 (core stringifies on
//              write and destr-parses on read, same as redis driver).
//   getItems   MGET, chunked; a chunk whose reply would exceed the
//              negotiated frame cap is split and retried.
//   setItem    SET, or SETEX when a TTL applies. Plain SET clears
//              any previous expiry (verified against beat-zig),
//              matching Redis SET semantics.
//   setItems   MSET when no item carries a TTL, else one BATCH
//              envelope of SET/SETEX. BATCH is one WAL barrier,
//              not a transaction: a mid-batch failure can leave a
//              prefix applied, and the error says so.
//   removeItem DEL.
//   getKeys    SCAN by literal prefix, paged by cursor. Meta keys
//              (trailing "$", written by core setMeta) are filtered
//              here as well as in core, so driver-level callers do
//              not see them either.
//   clear      SCAN + DEL in BATCH envelopes, meta keys included.
//   getMeta    TTL remaining, in seconds. BEAT stores no mtime, so
//              native meta is ttl only; core merges the "$" item
//              (setMeta) on top, exactly as with the redis driver.
//   watch      BEAT pub/sub: every mutation through any driver
//              instance sharing the base publishes {e, k} on
//              "<base>:$watch"; watch() subscribes and fans out.
//              Because the driver exposes watch, unstorage core does
//              NOT synthesize local events — own writes arrive via
//              the subscription round trip, like every other
//              instance's. Delivery is at-most-once (see README).
//              Pass watch: false to omit watch entirely: core then
//              synthesizes local-only events and mutations publish
//              nothing.
//
// Keys: "<base>:<key>" with base defaulting to "unstorage" so
// clear() can never wipe a shared BEAT server. base: "" opts out
// (redis-driver behaviour). BEAT caps keys at 1024 bytes and values
// at 1 MiB; oversize writes reject with the server/SDK error,
// nothing is truncated or chunked silently.

import { BatchV2, connectV2 } from "beat-js";
import { joinKeys, normalizeKey } from "unstorage";

// No defineDriver wrapper: in unstorage 1.x defineDriver is the
// identity function, and 2.0.0-beta.0 removed the export entirely
// (its builtin drivers export a plain factory). A plain factory is
// the one shape that loads under both; the Driver object it
// returns is identical either way. Verified against 1.17.6 and
// 2.0.0-beta.0 in the test suite.

const DRIVER_NAME = "beat";
// BEAT ttl_ms cap (spec section 23): 1..2147483647, about 24.8 days.
const MAX_TTL_MS = 2_147_483_647;
// Sub-ops per BATCH envelope for clear/setItems. Well under the
// negotiated maxBatchOps (10000) and small enough that one envelope
// of watch publishes stays a modest frame.
const BATCH_CHUNK = 512;
// Keys per MGET. Values can be 1 MiB each, so even this can exceed
// the 16 MiB frame cap; getItems splits the chunk on TOO_LARGE /
// OVERLOADED instead of failing the whole call.
const MGET_CHUNK = 512;

function ttlMs(ttlSeconds, what) {
  if (ttlSeconds === undefined || ttlSeconds === null || ttlSeconds === 0) {
    return 0;
  }
  if (typeof ttlSeconds !== "number" || !Number.isFinite(ttlSeconds)) {
    throw new TypeError(`beat-unstorage: ${what} ttl must be a number of seconds`);
  }
  if (ttlSeconds < 0) {
    throw new RangeError(`beat-unstorage: ${what} ttl must not be negative`);
  }
  const ms = Math.max(1, Math.round(ttlSeconds * 1000));
  if (ms > MAX_TTL_MS) {
    throw new RangeError(
      `beat-unstorage: ${what} ttl ${ttlSeconds}s exceeds the BEAT maximum ` +
        `of ${MAX_TTL_MS}ms (~24.8 days); refresh the key or omit the ttl`,
    );
  }
  return ms;
}

function normalizeRawValue(value) {
  const type = typeof value;
  if (type === "string" || type === "number") return value;
  if (Buffer.isBuffer(value)) return value;
  if (ArrayBuffer.isView(value)) {
    return Buffer.from(value.buffer, value.byteOffset, value.byteLength);
  }
  if (value instanceof ArrayBuffer) return Buffer.from(value);
  return JSON.stringify(value);
}

export default (opts = {}) => {
  const base = normalizeKey(opts.base ?? "unstorage");
  const watchEnabled = opts.watch !== false;
  const scanCount = opts.scanCount ?? 1000;
  const defaultTtlMs = ttlMs(opts.ttl, "default");
  const durability = opts.durability;
  if (
    durability !== undefined &&
    (!Number.isInteger(durability) || durability < 0 || durability > 3)
  ) {
    throw new RangeError("beat-unstorage: durability must be an integer 0..3");
  }
  const opOpts = durability === undefined ? undefined : { durability };

  const p = (key) => (base ? `${base}:${key}` : key);
  const d = (key) => (base ? key.slice(base.length + 1) : key);
  const watchChannel = base ? `${base}:$watch` : "$watch";
  const isMetaKey = (key) => key.endsWith("$");

  // Lazy single-flight connection. A failed dial clears the cached
  // promise so the next operation retries instead of replaying the
  // same rejection forever.
  let clientPromise = null;
  let ownedClient = null;
  // Set once dialed (or immediately for opts.client) so hot paths
  // skip a promise hop per operation under concurrency.
  let resolvedClient = opts.client ?? null;
  const getClient = () => {
    if (!clientPromise) {
      clientPromise = (async () => {
        if (opts.client) return opts.client;
        const client = opts.createClient
          ? await opts.createClient()
          : await connectV2({
              host: opts.host ?? "127.0.0.1",
              port: opts.port ?? 5555,
              ...(opts.addr ? { addr: opts.addr } : {}),
              // Resubscribe after a drop so watch survives reconnects;
              // writes are never replayed by the SDK.
              autoReconnect: true,
              onGap: (msg) => opts.onWatchGap?.(msg),
              ...opts.beat,
            });
        ownedClient = client;
        resolvedClient = client;
        return client;
      })();
      clientPromise.catch(() => {
        clientPromise = null;
      });
    }
    return clientPromise;
  };

  if (opts.preConnect) {
    getClient().catch((error) => console.error(error));
  }

  // Publish one watch event. Issued in the same tick as the mutation
  // (see mutate) so the SDK coalesces both into one write / BATCH
  // envelope under concurrency; wire order on the connection keeps
  // the event after the write it describes.
  const publishEvent = (client, event, key) =>
    client.publish(watchChannel, JSON.stringify({ e: event, k: key }));

  // Run a mutation and, when watch is enabled, its event publish.
  // The mutation's own error wins; a publish failure after a
  // successful write rejects too — the value is stored but watchers
  // were not notified, and hiding that would be a silent lie.
  async function mutate(key, event, run) {
    const client = resolvedClient ?? (await getClient());
    if (!watchEnabled || isMetaKey(key)) return run(client);
    const [result] = await Promise.all([run(client), publishEvent(client, event, key)]);
    return result;
  }

  async function scanKeys(prefix) {
    const client = resolvedClient ?? (await getClient());
    const keys = [];
    let cursor = 0n;
    do {
      const page = await client.scanPage(prefix, cursor, scanCount);
      for (const item of page.items) {
        keys.push(Buffer.isBuffer(item) ? item.toString("utf8") : String(item));
      }
      cursor = page.nextCursor;
    } while (cursor !== 0n);
    return keys;
  }

  // Prefix for SCAN under a driver-relative base ("foo" -> keys
  // "foo:*"). An empty base scans the whole namespace; the exact
  // key equal to the base is not "under" it, matching core's
  // filterKeyByBase and the redis driver's "base:*" pattern.
  const scanPrefix = (relativeBase) => {
    const rel = normalizeKey(relativeBase ?? "");
    if (!base && !rel) return "";
    return `${joinKeys(base, rel)}:`;
  };

  async function mgetChunk(client, keys) {
    try {
      return await client.mGet(keys);
    } catch (error) {
      const splittable =
        keys.length > 1 &&
        (error?.codeName === "TOO_LARGE" || error?.codeName === "OVERLOADED");
      if (!splittable) throw error;
      const mid = keys.length >> 1;
      const [left, right] = await Promise.all([
        mgetChunk(client, keys.slice(0, mid)),
        mgetChunk(client, keys.slice(mid)),
      ]);
      return [...left, ...right];
    }
  }

  // Watch fan-out: one subscription per driver instance, however
  // many callbacks core registers.
  const watchCallbacks = new Set();
  let subscription = null;
  let subscriptionPromise = null;

  async function ensureSubscription() {
    if (subscription) return subscription;
    if (!subscriptionPromise) {
      subscriptionPromise = (async () => {
        const client = resolvedClient ?? (await getClient());
        const sub = await client.subscribe(watchChannel, (msg) => {
          let parsed;
          try {
            parsed = JSON.parse(
              Buffer.isBuffer(msg.message)
                ? msg.message.toString("utf8")
                : String(msg.message),
            );
          } catch {
            return; // Foreign publisher on the channel; not our event.
          }
          if (
            (parsed.e !== "update" && parsed.e !== "remove") ||
            typeof parsed.k !== "string" ||
            isMetaKey(parsed.k)
          ) {
            return;
          }
          for (const callback of [...watchCallbacks]) {
            try {
              callback(parsed.e, parsed.k);
            } catch (error) {
              opts.onError?.(error, "watch callback");
            }
          }
        });
        subscription = sub;
        return sub;
      })();
      subscriptionPromise.catch(() => {
        subscriptionPromise = null;
      });
    }
    return subscriptionPromise;
  }

  const driver = {
    name: DRIVER_NAME,
    flags: { ttl: true },
    options: opts,
    // Resolves to the connected beat-js ClientV2 (dialing if needed).
    getInstance: getClient,

    async hasItem(key) {
      const client = resolvedClient ?? (await getClient());
      return (await client.ttl(p(key))) !== -2;
    },

    async getItem(key) {
      const client = resolvedClient ?? (await getClient());
      const value = await client.get(p(key));
      if (value === null) return null;
      return Buffer.isBuffer(value) ? value.toString("utf8") : String(value);
    },

    async getItems(items) {
      const client = resolvedClient ?? (await getClient());
      const values = new Array(items.length);
      for (let i = 0; i < items.length; i += MGET_CHUNK) {
        const chunk = items.slice(i, i + MGET_CHUNK);
        const data = await mgetChunk(
          client,
          chunk.map((item) => p(item.key)),
        );
        for (let j = 0; j < chunk.length; j++) {
          const value = data[j] ?? null;
          values[i + j] =
            value === null
              ? null
              : Buffer.isBuffer(value)
                ? value.toString("utf8")
                : String(value);
        }
      }
      return items.map((item, i) => ({ key: item.key, value: values[i] }));
    },

    async getItemRaw(key) {
      const client = resolvedClient ?? (await getClient());
      const value = await client.get(p(key));
      if (value === null) return null;
      return Buffer.isBuffer(value) ? value : Buffer.from(String(value));
    },

    async setItem(key, value, tOptions) {
      const ms = ttlMs(tOptions?.ttl, "setItem") || defaultTtlMs;
      await mutate(key, "update", (client) =>
        ms
          ? client.setEx(p(key), ms, value, opOpts)
          : client.set(p(key), value, opOpts),
      );
    },

    async setItems(items, commonOptions) {
      if (items.length === 0) return;
      const client = resolvedClient ?? (await getClient());
      const commonMs = ttlMs(commonOptions?.ttl, "setItems") || defaultTtlMs;
      const prepared = items.map((item) => ({
        key: item.key,
        value: item.value,
        ms: ttlMs(item.options?.ttl, "setItems") || commonMs,
      }));
      const anyTtl = prepared.some((item) => item.ms > 0);

      for (let i = 0; i < prepared.length; i += BATCH_CHUNK) {
        const chunk = prepared.slice(i, i + BATCH_CHUNK);
        const chunkEvents = watchEnabled
          ? chunk.filter((item) => !isMetaKey(item.key))
          : [];
        if (!anyTtl && !watchEnabled) {
          await client.mSet(
            chunk.map((item) => [p(item.key), item.value]),
            opOpts,
          );
          continue;
        }
        // One envelope: writes first, then their watch events, so a
        // watcher that reacts by reading sees the new values.
        const batch = new BatchV2();
        if (!anyTtl) {
          batch.mSet(
            chunk.map((item) => [p(item.key), item.value]),
            opOpts,
          );
        } else {
          for (const item of chunk) {
            if (item.ms) batch.setEx(p(item.key), item.ms, item.value, opOpts);
            else batch.set(p(item.key), item.value, opOpts);
          }
        }
        for (const item of chunkEvents) {
          batch.publish(watchChannel, JSON.stringify({ e: "update", k: item.key }));
        }
        const results = await client.batch(batch);
        const failed = results.find((result) => !result.ok);
        if (failed) throw failed.error;
      }
    },

    async setItemRaw(key, value, tOptions) {
      const ms = ttlMs(tOptions?.ttl, "setItemRaw") || defaultTtlMs;
      const raw = normalizeRawValue(value);
      await mutate(key, "update", (client) =>
        ms
          ? client.setEx(p(key), ms, raw, opOpts)
          : client.set(p(key), raw, opOpts),
      );
    },

    async removeItem(key) {
      await mutate(key, "remove", (client) => client.del(p(key), opOpts));
    },

    async getMeta(key) {
      const client = resolvedClient ?? (await getClient());
      const ms = await client.ttl(p(key));
      if (ms === -2) return null;
      if (ms === -1) return {};
      return { ttl: ms / 1000 };
    },

    async getKeys(relativeBase) {
      const keys = await scanKeys(scanPrefix(relativeBase));
      return keys.map(d).filter((key) => !isMetaKey(key));
    },

    async clear(relativeBase) {
      const client = resolvedClient ?? (await getClient());
      // Raw scan, meta keys included: clear removes metadata too.
      const keys = await scanKeys(scanPrefix(relativeBase));
      for (let i = 0; i < keys.length; i += BATCH_CHUNK) {
        const chunk = keys.slice(i, i + BATCH_CHUNK);
        const batch = new BatchV2();
        for (const key of chunk) batch.del(key, opOpts);
        if (watchEnabled) {
          for (const key of chunk) {
            const rel = d(key);
            if (!isMetaKey(rel)) {
              batch.publish(
                watchChannel,
                JSON.stringify({ e: "remove", k: rel }),
              );
            }
          }
        }
        const results = await client.batch(batch);
        const failed = results.find((result) => !result.ok);
        if (failed) throw failed.error;
      }
    },

    async dispose() {
      watchCallbacks.clear();
      if (subscription) {
        const sub = subscription;
        subscription = null;
        subscriptionPromise = null;
        await sub.close().catch(() => {});
      }
      // An externally supplied client (opts.client) stays the
      // caller's to close. The driver itself is reusable after
      // dispose: the next operation redials.
      if (ownedClient) {
        const client = ownedClient;
        ownedClient = null;
        resolvedClient = null;
        clientPromise = null;
        await client.close().catch(() => {});
      } else if (!opts.client) {
        clientPromise = null;
      }
    },
  };

  if (watchEnabled) {
    driver.watch = async (callback) => {
      watchCallbacks.add(callback);
      try {
        await ensureSubscription();
      } catch (error) {
        watchCallbacks.delete(callback);
        throw error;
      }
      let active = true;
      return async () => {
        if (!active) return;
        active = false;
        watchCallbacks.delete(callback);
        if (watchCallbacks.size === 0 && subscription) {
          const sub = subscription;
          subscription = null;
          subscriptionPromise = null;
          await sub.close().catch(() => {});
        }
      };
    };
  }

  return driver;
};
