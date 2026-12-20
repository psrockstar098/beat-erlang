// Beat — a Hocuspocus extension that replaces the Redis extension
// (cross-instance relay + store lock) and the Database extension
// (persistence) with one BEAT server.
//
// How the three jobs map onto BEAT protocol v2.2.1:
//
//   Relay       BEAT pub/sub, one channel per document plus one
//               reply channel per instance. Local changes publish
//               the Yjs update itself (coalesced per event loop
//               turn); peers apply it with the { source: "redis" }
//               transaction origin Hocuspocus reserves for
//               other-instance changes. Awareness and stateless
//               broadcasts ride the same channel. Loading a
//               document publishes SyncStep1 + QueryAwareness and
//               peers answer on the requester's reply channel, so
//               a SyncStep2 delete set is never applied by an
//               instance it was not computed for.
//   Store lock  BEAT has no SET NX / CAS. It does have ADDSETEX:
//               adding a fixed member to a set returns 1 to the
//               first caller and 0 to everyone else, atomically,
//               with a TTL on the key. That is the lock. An owner
//               token in a sibling key guards release/renew.
//               See tryAcquireLock for the races that remain.
//   Persistence Document state (Y.encodeStateAsUpdate) in BEAT KV,
//               chunked under a manifest key because BEAT values
//               cap at 1 MiB. Chunks are generation-suffixed and
//               the manifest is written last, so a reader never
//               sees a half-written state.
//
// BEAT push payloads cap at 256 KiB (negotiated maxPushPayload),
// so relay messages larger than that are split into envelope
// chunks and reassembled by the receiver. Nothing here silently
// truncates: oversize persistence chunks and corrupt manifests
// throw instead of loading an empty document over stored state.

import crypto from "node:crypto";
import { connectV2 } from "beat-js";
import {
  IncomingMessage,
  MessageReceiver,
  MessageType,
  OutgoingMessage,
} from "@hocuspocus/server";
import { SkipFurtherHooksError } from "@hocuspocus/common";
import * as Y from "yjs";

/**
 * Transaction origin for changes applied from another instance.
 * Hocuspocus only recognises "connection" | "redis" | "local":
 * "redis" is its name for "came from a peer instance", and it is
 * what makes the server skip store hooks for relayed changes
 * (the originating instance stores) and accept relayed awareness
 * states. Using any other source string would break both.
 */
export const beatTransactionOrigin = Object.freeze({ source: "redis" });

const LOCK_MEMBER = "1";
const ENVELOPE_WHOLE = 0x01;
const ENVELOPE_CHUNK = 0x02;
// Reassembly bounds: a peer that never finishes a chunked message
// must not pin memory forever.
const MAX_REASSEMBLY_BYTES = 64 * 1024 * 1024;
const REASSEMBLY_TIMEOUT_MS = 30_000;
// BEAT key/channel cap is 1024 bytes (HELLO maxKey). Leave room
// for the suffixes appended to a derived key (":owner", chunk
// generation + index).
const MAX_DERIVED_KEY_BYTES = 960;

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

function sha256Hex(data) {
  return crypto.createHash("sha256").update(data).digest("hex");
}

export class Beat {
  /**
   * Run before persistence extensions so onLoadDocument can
   * subscribe before any storage read, and onStoreDocument can
   * take the lock (or skip the store) before anyone writes.
   * Same priority as the official Redis extension.
   */
  priority = 1000;
  extensionName = "Beat";

  /**
   * @param {object} [configuration]
   * @param {string} [configuration.host] BEAT host. Default "127.0.0.1".
   * @param {number} [configuration.port] BEAT port. Default 5555.
   * @param {object} [configuration.beat] Extra connectV2 options
   *   (tls, authToken, timeouts). autoReconnect is forced on.
   * @param {() => Promise<object>} [configuration.createClient]
   *   Client factory override; called twice (pub + sub). Must
   *   return a connected beat-js ClientV2-shaped client.
   * @param {string} [configuration.prefix] Key/channel namespace.
   *   Default "hocuspocus".
   * @param {string} [configuration.identifier] Unique instance id
   *   used to drop our own relayed messages. Default generated.
   * @param {number} [configuration.lockTimeout] Store lock TTL in
   *   ms. 0 stores without a lock. Default 1000.
   * @param {number} [configuration.disconnectDelay] How long
   *   beforeUnloadDocument waits for peers to sync when another
   *   instance has the document open. Default 1000.
   * @param {number} [configuration.awaitInitialSyncTimeout] Max
   *   wait in afterLoadDocument for a peer's state when another
   *   instance has the document open. 0 disables the wait.
   *   Default 1000.
   * @param {boolean} [configuration.persistence] Fetch/store
   *   document state in BEAT KV. Set false to keep only relay +
   *   lock and pair with your own persistence extension.
   *   Default true.
   * @param {number} [configuration.chunkBytes] Persistence chunk
   *   size; must be <= BEAT maxValue (1 MiB). Default 512 KiB.
   * @param {number} [configuration.durability] BEAT durability
   *   level (0-3) for persistence writes. Default: server default.
   * @param {number} [configuration.resyncCheckMs] Health-check
   *   interval that detects a dropped BEAT connection and
   *   resyncs loaded documents after reconnect. 0 disables.
   *   Default 5000.
   * @param {(err: Error, context: string) => void} [configuration.onError]
   *   Sink for relay-path failures that cannot reject a hook
   *   (onChange/onAwarenessUpdate are not awaited by the server).
   *   Default console.error.
   */
  constructor(configuration = {}) {
    this.configuration = {
      host: "127.0.0.1",
      port: 5555,
      beat: {},
      createClient: null,
      prefix: "hocuspocus",
      identifier: `host-${crypto.randomUUID()}`,
      lockTimeout: 1000,
      disconnectDelay: 1000,
      awaitInitialSyncTimeout: 1000,
      persistence: true,
      chunkBytes: 512 * 1024,
      durability: undefined,
      resyncCheckMs: 5000,
      onError: (err, context) =>
        console.error(`[beat-hocuspocus] ${context}: ${err?.message ?? err}`),
      ...configuration,
    };
    const cfg = this.configuration;
    if (Buffer.byteLength(cfg.identifier) > 200) {
      throw new Error("beat-hocuspocus: identifier must be <= 200 bytes");
    }
    if (!(cfg.chunkBytes >= 1 && cfg.chunkBytes <= 1024 * 1024)) {
      throw new Error("beat-hocuspocus: chunkBytes must be within 1..1MiB");
    }
    this.identifierBuffer = Buffer.from(cfg.identifier, "utf8");

    this.instance = null;
    this.pub = null;
    this.sub = null;
    this.clientsPromise = null;
    this.destroyed = false;

    // Documents this instance has loaded, keyed by name. Populated
    // in onLoadDocument, before Hocuspocus registers the document
    // in instance.documents, so a peer's SyncStep2 reply can be
    // applied while afterLoadDocument is still waiting for it.
    this.documents = new Map();
    this.subscribedDocuments = new Set();
    this.locks = new Map(); // documentName -> { token, timer }
    this.pendingPublishes = new Map(); // documentName -> pending
    this.pendingInitialSync = new Map(); // documentName -> resolve
    this.reassembly = new Map(); // sender:msgId -> partial
    this.updatePrefixes = new Map(); // documentName -> sync message prefix
    this.messageSeq = 0;
    // Relay publish counter, exposed for tests/diagnostics.
    this.publishCount = 0;

    this.healthTimer = null;
    this.healthDown = false;
    this.healthEpoch = null;
    this.resyncTimer = null;
  }

  // ---------------------------------------------------------- keys

  /**
   * Derive a BEAT key/channel for a document. Readable for normal
   * names; hashed when the name would push the key past BEAT's
   * 1024-byte cap. The hashed form uses "#" where the readable
   * form uses ":", so the two namespaces cannot collide.
   */
  #derivedKey(kind, documentName) {
    const candidate = `${this.configuration.prefix}:${kind}:${documentName}`;
    if (Buffer.byteLength(candidate) <= MAX_DERIVED_KEY_BYTES) return candidate;
    return `${this.configuration.prefix}:${kind}#${sha256Hex(documentName)}`;
  }

  documentChannel(documentName) {
    return this.#derivedKey("chan", documentName);
  }

  replyChannel(identifier = this.configuration.identifier) {
    // "#" separator: can never collide with a document channel.
    return `${this.configuration.prefix}#reply:${identifier}`;
  }

  manifestKey(documentName) {
    return this.#derivedKey("doc", documentName);
  }

  lockKey(documentName) {
    return this.#derivedKey("lock", documentName);
  }

  // ------------------------------------------------------- clients

  /**
   * Connect the pub and sub clients on first use. A failed
   * attempt is not cached: the next hook retries, so a BEAT
   * server that starts after Hocuspocus still gets picked up.
   */
  async ensureClients() {
    if (this.pub && this.sub) return { pub: this.pub, sub: this.sub };
    if (this.destroyed) throw new Error("beat-hocuspocus: extension destroyed");
    if (!this.clientsPromise) {
      this.clientsPromise = this.#connectClients().catch((err) => {
        this.clientsPromise = null;
        throw err;
      });
    }
    return this.clientsPromise;
  }

  async #connectClients() {
    const cfg = this.configuration;
    const make =
      cfg.createClient ??
      (() =>
        connectV2({
          host: cfg.host,
          port: cfg.port,
          ...cfg.beat,
          autoReconnect: true,
          clientName: "hocuspocus-beat",
          onGap: () => this.#scheduleResync(),
          onPushError: (err) => cfg.onError(err, "push handler"),
        }));
    const [pub, sub] = await Promise.all([make(), make()]);
    this.pub = pub;
    this.sub = sub;
    this.healthEpoch = sub.hello?.serverEpoch ?? null;
    // The reply subscription must be live before any document
    // announces itself, or a peer's reply has nowhere to land.
    await sub.subscribe(this.replyChannel(), (msg) =>
      this.#handleIncoming(msg.channel, msg.message),
    );
    for (const documentName of this.subscribedDocuments) {
      await this.#subscribeDocument(documentName);
    }
    this.#startHealthCheck();
    return { pub, sub };
  }

  async #subscribeDocument(documentName) {
    const { sub } = await this.ensureClients();
    this.subscribedDocuments.add(documentName);
    await sub.subscribe(this.documentChannel(documentName), (msg) =>
      this.#handleIncoming(msg.channel, msg.message),
    );
  }

  async #unsubscribeDocument(documentName) {
    this.subscribedDocuments.delete(documentName);
    if (!this.sub) return;
    try {
      await this.sub.unsubscribe(this.documentChannel(documentName));
    } catch (err) {
      this.configuration.onError(err, `unsubscribe "${documentName}"`);
    }
  }

  // ------------------------------------------- reconnect / resync
  //
  // BEAT pub/sub keeps no backlog and the JS SDK exposes no
  // reconnect event (autoReconnect redials lazily on the next
  // op). A periodic ping therefore doubles as the reconnect
  // trigger and the detector: a failure-then-success transition,
  // a changed server epoch, or a GAP push all schedule a resync
  // (SyncStep1 + QueryAwareness for every loaded document).

  #startHealthCheck() {
    const interval = this.configuration.resyncCheckMs;
    if (!interval || interval <= 0 || this.healthTimer) return;
    this.healthTimer = setInterval(() => {
      this.#healthCheck().catch((err) =>
        this.configuration.onError(err, "health check"),
      );
    }, interval);
    this.healthTimer.unref?.();
  }

  async #healthCheck() {
    if (this.destroyed || !this.sub) return;
    try {
      await this.sub.ping();
    } catch {
      this.healthDown = true;
      return;
    }
    const epoch = this.sub.hello?.serverEpoch ?? null;
    const epochChanged =
      this.healthEpoch !== null && epoch !== null && epoch !== this.healthEpoch;
    this.healthEpoch = epoch;
    if (this.healthDown || epochChanged) {
      this.healthDown = false;
      await this.#resyncAll();
    }
  }

  #scheduleResync() {
    // GAP means the sub connection is being closed by the server;
    // give autoReconnect a moment before asking peers for state,
    // or their replies land on a dead subscription. The health
    // check resyncs again on the down->up transition regardless.
    if (this.resyncTimer || this.destroyed) return;
    this.resyncTimer = setTimeout(() => {
      this.resyncTimer = null;
      this.#resyncAll().catch((err) =>
        this.configuration.onError(err, "resync after gap"),
      );
    }, 1000);
    this.resyncTimer.unref?.();
  }

  async #resyncAll() {
    for (const [documentName, document] of this.documents) {
      if (document.isDestroyed) continue;
      await Promise.all([
        this.#publishFirstSyncStep(documentName, document),
        this.#requestAwareness(documentName),
      ]);
    }
  }

  // ------------------------------------------------------ envelope
  //
  // Wire format on BEAT channels:
  //   whole: [0x01][idLen u8][identifier][hocuspocus message]
  //   chunk: [0x02][idLen u8][identifier][msgId u32le]
  //          [index u16le][count u16le][slice]
  // The identifier lets an instance drop its own messages (BEAT
  // delivers a publish to every subscriber, publisher included).

  #maxPushPayload() {
    return this.pub?.hello?.maxPushPayload ?? 256 * 1024;
  }

  /**
   * Publish one Hocuspocus wire message to a BEAT channel,
   * chunking past the negotiated push cap. Resolves to the
   * receiver count of the first (or only) publish — BEAT counts
   * this instance's own subscription, so > 1 means a peer has
   * the document open.
   */
  async publishMessage(channel, message) {
    // Fast path without an await: in a burst wave, two microtask
    // hops per publish measurably delay enqueueing into the SDK
    // auto-batch collector.
    const pub = this.pub ?? (await this.ensureClients()).pub;
    const bytes = Buffer.isBuffer(message) ? message : Buffer.from(message);
    const headerBytes = 2 + this.identifierBuffer.length;
    const maxPush = this.#maxPushPayload();
    this.publishCount++;
    if (headerBytes + bytes.length <= maxPush) {
      const envelope = Buffer.concat([
        Buffer.from([ENVELOPE_WHOLE, this.identifierBuffer.length]),
        this.identifierBuffer,
        bytes,
      ]);
      return pub.publish(channel, envelope);
    }
    const chunkHeaderBytes = headerBytes + 8;
    const sliceBytes = maxPush - chunkHeaderBytes;
    const count = Math.ceil(bytes.length / sliceBytes);
    if (count > 0xffff) {
      throw new Error(
        `beat-hocuspocus: message of ${bytes.length} bytes needs ${count} chunks (max 65535)`,
      );
    }
    const msgId = (this.messageSeq = (this.messageSeq + 1) >>> 0);
    const publishes = [];
    for (let index = 0; index < count; index++) {
      const header = Buffer.alloc(chunkHeaderBytes);
      header[0] = ENVELOPE_CHUNK;
      header[1] = this.identifierBuffer.length;
      this.identifierBuffer.copy(header, 2);
      header.writeUInt32LE(msgId, headerBytes);
      header.writeUInt16LE(index, headerBytes + 4);
      header.writeUInt16LE(count, headerBytes + 6);
      publishes.push(
        pub.publish(
          channel,
          Buffer.concat([
            header,
            bytes.subarray(index * sliceBytes, (index + 1) * sliceBytes),
          ]),
        ),
      );
    }
    // Issued together so the SDK auto-batches the burst into one
    // BATCH envelope; reassembly is order-independent anyway.
    const receivers = await Promise.all(publishes);
    return receivers[0] ?? 0;
  }

  /**
   * Publish a Yjs document update to every instance with the
   * document open. Fast path builds the envelope in one
   * allocation from a cached message prefix (document name +
   * sync/update type bytes, derived from OutgoingMessage so the
   * framing cannot drift from Hocuspocus's own encoder) instead
   * of encoding a message and then copying it into an envelope.
   * Oversize updates fall back to the chunking publishMessage.
   */
  async publishUpdate(documentName, update) {
    const pub = this.pub ?? (await this.ensureClients()).pub;
    const bytes = Buffer.isBuffer(update) ? update : Buffer.from(update);
    let prefix = this.updatePrefixes.get(documentName);
    if (!prefix) {
      const empty = new OutgoingMessage(documentName)
        .createSyncMessage()
        .writeUpdate(new Uint8Array(0))
        .toUint8Array();
      // Last byte is the varuint length of the empty update.
      prefix = Buffer.from(empty.subarray(0, empty.length - 1));
      if (this.updatePrefixes.size >= 1024) this.updatePrefixes.clear();
      this.updatePrefixes.set(documentName, prefix);
    }
    // lib0 varuint length prefix for the update bytes.
    let lengthBytes = 1;
    for (let n = bytes.length; n >= 128; n >>>= 7) lengthBytes++;
    const headerBytes = 2 + this.identifierBuffer.length;
    const total = headerBytes + prefix.length + lengthBytes + bytes.length;
    if (total > this.#maxPushPayload()) {
      const message = new OutgoingMessage(documentName)
        .createSyncMessage()
        .writeUpdate(bytes)
        .toUint8Array();
      return this.publishMessage(this.documentChannel(documentName), message);
    }
    const envelope = Buffer.alloc(total);
    envelope[0] = ENVELOPE_WHOLE;
    envelope[1] = this.identifierBuffer.length;
    this.identifierBuffer.copy(envelope, 2);
    prefix.copy(envelope, headerBytes);
    let offset = headerBytes + prefix.length;
    for (let n = bytes.length; ; n >>>= 7) {
      if (n < 128) {
        envelope[offset++] = n;
        break;
      }
      envelope[offset++] = (n & 127) | 128;
    }
    bytes.copy(envelope, offset);
    this.publishCount++;
    return pub.publish(this.documentChannel(documentName), envelope);
  }

  async #publishFirstSyncStep(documentName, document) {
    const message = new OutgoingMessage(documentName)
      .createSyncMessage()
      .writeFirstSyncStepFor(document)
      .toUint8Array();
    return this.publishMessage(this.documentChannel(documentName), message);
  }

  async #requestAwareness(documentName) {
    const message = new OutgoingMessage(documentName)
      .writeQueryAwareness()
      .toUint8Array();
    return this.publishMessage(this.documentChannel(documentName), message);
  }

  /**
   * Decode one envelope. Returns the reassembled Hocuspocus
   * message, or null for our own messages, incomplete chunk
   * sets, and malformed input (logged, never thrown into the
   * subscription handler).
   */
  #decodeEnvelope(data) {
    const buf = Buffer.isBuffer(data) ? data : Buffer.from(data);
    if (buf.length < 2) return null;
    const kind = buf[0];
    const idLen = buf[1];
    if (buf.length < 2 + idLen) return null;
    const identifier = buf.toString("utf8", 2, 2 + idLen);
    if (identifier === this.configuration.identifier) return null;
    if (kind === ENVELOPE_WHOLE) return buf.subarray(2 + idLen);
    if (kind !== ENVELOPE_CHUNK) {
      this.configuration.onError(
        new Error(`unknown envelope kind ${kind}`),
        "decode envelope",
      );
      return null;
    }
    const headerBytes = 2 + idLen + 8;
    if (buf.length < headerBytes) return null;
    const msgId = buf.readUInt32LE(2 + idLen);
    const index = buf.readUInt16LE(2 + idLen + 4);
    const count = buf.readUInt16LE(2 + idLen + 6);
    if (count === 0 || index >= count) return null;
    const key = `${identifier}:${msgId}`;
    let partial = this.reassembly.get(key);
    if (!partial) {
      partial = {
        parts: new Array(count).fill(null),
        received: 0,
        bytes: 0,
        timer: setTimeout(() => this.reassembly.delete(key), REASSEMBLY_TIMEOUT_MS),
      };
      partial.timer.unref?.();
      this.reassembly.set(key, partial);
    }
    if (partial.parts.length !== count || partial.parts[index]) return null;
    const slice = buf.subarray(headerBytes);
    partial.bytes += slice.length;
    if (partial.bytes > MAX_REASSEMBLY_BYTES) {
      clearTimeout(partial.timer);
      this.reassembly.delete(key);
      this.configuration.onError(
        new Error(`chunked message from ${identifier} exceeds reassembly cap`),
        "decode envelope",
      );
      return null;
    }
    partial.parts[index] = Buffer.from(slice);
    partial.received++;
    if (partial.received < count) return null;
    clearTimeout(partial.timer);
    this.reassembly.delete(key);
    return Buffer.concat(partial.parts);
  }

  #messageCarriesPeerState(message) {
    const { pos } = message.decoder;
    try {
      const type = message.readVarUint();
      if (type !== MessageType.Sync && type !== MessageType.SyncReply) {
        return false;
      }
      const syncType = message.readVarUint();
      // y-protocols/sync: 1 = SyncStep2, 2 = Update. SyncStep1
      // only requests state and must not release an initial-sync
      // wait.
      return syncType === 1 || syncType === 2;
    } catch {
      return false;
    } finally {
      message.decoder.pos = pos;
    }
  }

  async #handleIncoming(channel, data) {
    try {
      const payload = this.#decodeEnvelope(data);
      if (!payload) return;
      // The sender identifier is needed to address replies; the
      // envelope was already validated by #decodeEnvelope.
      const sender = Buffer.from(data).toString("utf8", 2, 2 + data[1]);
      const message = new IncomingMessage(payload);
      const documentName = message.readVarString();
      message.writeVarString(documentName);
      const document =
        this.documents.get(documentName) ??
        this.instance?.documents.get(documentName);
      if (!document) return;
      const carriesPeerState = this.#messageCarriesPeerState(message);
      // A document still loading takes in state but does not
      // answer requests yet: until storage has been read its
      // reply would be incomplete.
      if (document.isLoading && !carriesPeerState) return;
      const addressedToUs = channel === this.replyChannel();
      const receiver = new MessageReceiver(message, beatTransactionOrigin);
      await receiver.apply(document, undefined, (reply) => {
        // Replies go to the requester alone. A SyncStep2 carries
        // the full delete set computed for that requester's state
        // vector; an instance behind the requester applying it
        // would delete content it never received the replacement
        // for.
        this.publishMessage(this.replyChannel(sender), reply).catch((err) =>
          this.configuration.onError(err, `reply to ${sender}`),
        );
      });
      if (carriesPeerState && addressedToUs) {
        this.pendingInitialSync.get(documentName)?.();
      }
    } catch (err) {
      this.configuration.onError(err, "handle incoming message");
    }
  }

  // ---------------------------------------------------------- lock
  //
  // BEAT protocol v2.2.1 has no SET NX and no CAS. The atomic
  // set-if-absent it does have is ADDSETEX: adding a member to a
  // set returns 1 iff the member was absent, and the op carries
  // a TTL for the key. With a fixed member that is exactly a
  // lock acquisition, and the server serialises contenders.
  //
  // Two traps, both verified against beat-zig:
  //  - A duplicate ADDSETEX returns 0 but still resets the key
  //    TTL to the full value. A contender polling with ADDSETEX
  //    would keep extending the holder's lock. The HASSET gate
  //    below means contenders only reach ADDSETEX in the small
  //    window where the lock looks free; the loser of that race
  //    extends the TTL by at most the race window.
  //  - There is no compare-and-delete. Release/renew check an
  //    owner token first, which narrows but does not close the
  //    expiry race: if the TTL lapses between the owner check
  //    and the delete, and a peer acquires in between, the late
  //    release deletes the peer's lock. Keep the locked section
  //    well inside the TTL (the store path auto-renews) — the
  //    same caveat as a single-node Redis lock without fencing.

  /**
   * Try to take the store lock for a document. Resolves to an
   * owner token, or null when another instance holds it.
   */
  async tryAcquireLock(documentName, ttlMs = this.configuration.lockTimeout) {
    const { pub } = await this.ensureClients();
    const key = this.lockKey(documentName);
    if (await pub.hasSet(key, LOCK_MEMBER)) return null;
    const added = await pub.addSetEx(key, ttlMs, LOCK_MEMBER);
    if (added !== 1) return null;
    const token = `${this.configuration.identifier}:${crypto.randomUUID()}`;
    try {
      await pub.setEx(`${key}:owner`, ttlMs, token);
    } catch (err) {
      // Do not leak a lock nobody can prove ownership of.
      await pub.delSet(key, LOCK_MEMBER).catch(() => {});
      throw err;
    }
    return token;
  }

  /** Release a lock taken with tryAcquireLock. False when not ours (anymore). */
  async releaseLock(documentName, token) {
    const { pub } = await this.ensureClients();
    const key = this.lockKey(documentName);
    const owner = await pub.getString(`${key}:owner`);
    if (owner !== token) return false;
    await pub.delSet(key, LOCK_MEMBER);
    await pub.del(`${key}:owner`);
    return true;
  }

  /** Extend a held lock. False when not ours (anymore). */
  async renewLock(documentName, token, ttlMs = this.configuration.lockTimeout) {
    const { pub } = await this.ensureClients();
    const key = this.lockKey(documentName);
    const owner = await pub.getString(`${key}:owner`);
    if (owner !== token) return false;
    await pub.expire(key, ttlMs);
    await pub.setEx(`${key}:owner`, ttlMs, token);
    return true;
  }

  // --------------------------------------------------- persistence
  //
  // Manifest value: JSON { v, gen, bytes, chunks, sha256 }.
  // Chunk keys: <manifestKey>:<gen>:<index>. A store writes a
  // fresh generation, then swaps the manifest, then deletes the
  // previous generation best-effort. A fetch therefore reads one
  // complete generation or throws — it never returns torn state,
  // and a corrupt/missing chunk fails the load instead of
  // silently starting from an empty document that the next store
  // would persist over the real one.

  #durabilityOpts() {
    return this.configuration.durability === undefined
      ? undefined
      : { durability: this.configuration.durability };
  }

  async #readManifest(documentName) {
    const { pub } = await this.ensureClients();
    const raw = await pub.getString(this.manifestKey(documentName));
    if (raw === null) return null;
    let manifest;
    try {
      manifest = JSON.parse(raw);
    } catch {
      throw new Error(
        `beat-hocuspocus: corrupt manifest for "${documentName}"`,
      );
    }
    if (
      manifest?.v !== 1 ||
      typeof manifest.gen !== "string" ||
      !Number.isInteger(manifest.bytes) ||
      !Number.isInteger(manifest.chunks) ||
      typeof manifest.sha256 !== "string"
    ) {
      throw new Error(
        `beat-hocuspocus: invalid manifest for "${documentName}"`,
      );
    }
    return manifest;
  }

  /** Fetch stored document state, or null when never stored. */
  async fetchState(documentName) {
    const manifest = await this.#readManifest(documentName);
    if (!manifest) return null;
    const { pub } = await this.ensureClients();
    const base = this.manifestKey(documentName);
    const keys = Array.from(
      { length: manifest.chunks },
      (_, i) => `${base}:${manifest.gen}:${i}`,
    );
    const parts = [];
    // mGet in groups so one frame stays well under the 16 MiB
    // frame cap even with 1 MiB chunks.
    const groupSize = Math.max(1, Math.floor((8 * 1024 * 1024) / this.configuration.chunkBytes));
    for (let i = 0; i < keys.length; i += groupSize) {
      const values = await pub.mGet(keys.slice(i, i + groupSize));
      for (const value of values) {
        if (value === null) {
          throw new Error(
            `beat-hocuspocus: missing chunk for "${documentName}" (gen ${manifest.gen})`,
          );
        }
        parts.push(Buffer.isBuffer(value) ? value : Buffer.from(value));
      }
    }
    const state = Buffer.concat(parts);
    if (state.length !== manifest.bytes || sha256Hex(state) !== manifest.sha256) {
      throw new Error(
        `beat-hocuspocus: stored state for "${documentName}" failed integrity check`,
      );
    }
    return state;
  }

  /** Store document state, replacing any previous generation. */
  async storeState(documentName, state) {
    const { pub } = await this.ensureClients();
    const bytes = Buffer.isBuffer(state) ? state : Buffer.from(state);
    const base = this.manifestKey(documentName);
    const previous = await this.#readManifest(documentName).catch(() => null);
    const gen = crypto.randomBytes(8).toString("hex");
    const chunkBytes = this.configuration.chunkBytes;
    const chunks = Math.max(1, Math.ceil(bytes.length / chunkBytes));
    const pairs = [];
    for (let i = 0; i < chunks; i++) {
      pairs.push([
        `${base}:${gen}:${i}`,
        bytes.subarray(i * chunkBytes, (i + 1) * chunkBytes),
      ]);
    }
    const opts = this.#durabilityOpts();
    const groupSize = Math.max(1, Math.floor((8 * 1024 * 1024) / chunkBytes));
    for (let i = 0; i < pairs.length; i += groupSize) {
      await pub.mSet(pairs.slice(i, i + groupSize), opts);
    }
    const manifest = {
      v: 1,
      gen,
      bytes: bytes.length,
      chunks,
      sha256: sha256Hex(bytes),
    };
    // Pointer swap last: until this lands, readers keep getting
    // the previous complete generation.
    await pub.set(base, JSON.stringify(manifest), opts);
    if (previous && previous.gen !== gen) {
      const stale = Array.from(
        { length: previous.chunks },
        (_, i) => `${base}:${previous.gen}:${i}`,
      );
      // Best-effort: a failed cleanup leaks orphan chunks under
      // the old generation, never wrong data.
      await Promise.all(stale.map((key) => pub.del(key))).catch((err) =>
        this.configuration.onError(err, `cleanup old generation "${documentName}"`),
      );
    }
  }

  // --------------------------------------------------------- hooks

  async onConfigure({ instance }) {
    this.instance = instance;
    // Connect eagerly so a dead BEAT server surfaces at startup
    // in logs, but do not fail configure: hooks retry.
    this.ensureClients().catch((err) =>
      this.configuration.onError(err, "initial connect"),
    );
  }

  /**
   * Subscribe before reading storage. An instance unloading a
   * document checks for other subscribers only after its store
   * finished, so either it sees us and waits, or we subscribed
   * after its store and the read below already contains its
   * changes. Subscribing after the read would leave a window
   * where neither happens.
   */
  async onLoadDocument({ documentName, document }) {
    this.documents.set(documentName, document);
    document.on("destroy", () => this.#releaseDocument(documentName, document));
    try {
      await this.ensureClients();
      await this.#subscribeDocument(documentName);
      if (this.configuration.persistence) {
        const state = await this.fetchState(documentName);
        if (state) Y.applyUpdate(document, state, beatTransactionOrigin);
      }
    } catch (err) {
      this.#releaseDocument(documentName, document);
      throw err;
    }
  }

  /**
   * Announce our state and, when a peer already has the document
   * open, wait for its reply so callers observe the latest
   * collaborative state instead of only what storage had. The
   * receiver count of our own SyncStep1 publish tells us whether
   * a peer is subscribed (the count includes us).
   */
  async afterLoadDocument({ documentName, document }) {
    const timeout = this.configuration.awaitInitialSyncTimeout;
    let resolveWait;
    const wait = new Promise((resolve) => {
      resolveWait = resolve;
    });
    // Register before publishing: a fast peer reply must not
    // arrive before the resolver exists.
    this.pendingInitialSync.set(documentName, resolveWait);
    try {
      const [receivers] = await Promise.all([
        this.#publishFirstSyncStep(documentName, document),
        this.#requestAwareness(documentName),
      ]);
      if (timeout > 0 && receivers > 1) {
        await Promise.race([wait, sleep(timeout)]);
      }
    } catch (err) {
      this.#releaseDocument(documentName, document);
      throw err;
    } finally {
      if (this.pendingInitialSync.get(documentName) === resolveWait) {
        this.pendingInitialSync.delete(documentName);
      }
    }
  }

  #releaseDocument(documentName, document) {
    if (this.documents.get(documentName) !== document) return;
    this.documents.delete(documentName);
    this.pendingInitialSync.get(documentName)?.();
    this.#cancelPendingPublish(documentName);
    this.#unsubscribeDocument(documentName);
  }

  // Changes within one event loop turn coalesce into one publish:
  // Yjs updates merge losslessly, awareness collapses to the
  // latest state per client. Without this, a burst of local
  // edits is one BEAT publish (and one peer apply) per edit.
  #schedulePublish(documentName, document) {
    let pending = this.pendingPublishes.get(documentName);
    if (pending && pending.document !== document) {
      // Reloaded under the same name; the buffered changes
      // describe the previous document instance.
      clearImmediate(pending.handle);
      this.pendingPublishes.delete(documentName);
      pending = null;
    }
    if (!pending) {
      pending = {
        document,
        updates: [],
        awarenessClients: new Set(),
        awareness: null,
        handle: setImmediate(() => {
          this.#flushPublish(documentName).catch((err) =>
            this.configuration.onError(err, `publish "${documentName}"`),
          );
        }),
      };
      this.pendingPublishes.set(documentName, pending);
    }
    return pending;
  }

  #cancelPendingPublish(documentName) {
    const pending = this.pendingPublishes.get(documentName);
    if (pending) {
      clearImmediate(pending.handle);
      this.pendingPublishes.delete(documentName);
    }
  }

  async #flushPublish(documentName) {
    const pending = this.pendingPublishes.get(documentName);
    if (!pending) return;
    this.pendingPublishes.delete(documentName);
    const publishes = [];
    if (pending.updates.length > 0) {
      const update =
        pending.updates.length === 1
          ? pending.updates[0]
          : Y.mergeUpdates(pending.updates);
      publishes.push(this.publishUpdate(documentName, update));
    }
    if (pending.awarenessClients.size > 0 && pending.awareness && !pending.document.isDestroyed) {
      const message = new OutgoingMessage(documentName)
        .createAwarenessUpdateMessage(
          pending.awareness,
          Array.from(pending.awarenessClients),
        )
        .toUint8Array();
      publishes.push(
        this.publishMessage(this.documentChannel(documentName), message),
      );
    }
    await Promise.all(publishes);
  }

  /**
   * Relay a local change. Not awaited by the server, so failures
   * go to onError; the next change (or a resync) re-converges
   * peers because Yjs updates are idempotent and SyncStep1
   * exchanges state vectors.
   */
  async onChange({ documentName, document, update, transactionOrigin }) {
    if (
      transactionOrigin &&
      typeof transactionOrigin === "object" &&
      transactionOrigin.source === "redis"
    ) {
      return; // already relayed by the originating instance
    }
    this.#schedulePublish(documentName, document).updates.push(update);
  }

  async onAwarenessUpdate({
    documentName,
    document,
    awareness,
    added,
    updated,
    removed,
    transactionOrigin,
  }) {
    if (!document || document.isDestroyed) return;
    if (
      transactionOrigin &&
      typeof transactionOrigin === "object" &&
      transactionOrigin.source === "redis"
    ) {
      return; // relayed awareness; local clients already got it
    }
    const pending = this.#schedulePublish(documentName, document);
    pending.awareness = awareness;
    for (const clientId of added.concat(updated, removed)) {
      pending.awarenessClients.add(clientId);
    }
  }

  async beforeBroadcastStateless({ documentName, payload }) {
    const message = new OutgoingMessage(documentName)
      .writeBroadcastStateless(payload)
      .toUint8Array();
    await this.publishMessage(this.documentChannel(documentName), message);
  }

  /**
   * Take the store lock, then persist (when enabled). The lock
   * stays held until afterStoreDocument so downstream
   * persistence extensions are covered too. Losing the lock
   * skips the whole store chain: the holder is storing the same
   * document, and the next debounced store retries.
   */
  async onStoreDocument({ documentName, document }) {
    const ttl = this.configuration.lockTimeout;
    let token = null;
    if (ttl > 0) {
      token = await this.tryAcquireLock(documentName, ttl);
      if (token === null) {
        throw new SkipFurtherHooksError(
          "Another instance is already storing this document",
        );
      }
      const previous = this.locks.get(documentName);
      if (previous?.timer) clearInterval(previous.timer);
      // Auto-renew while the store chain runs; a large chunked
      // store must not outlive its own lock.
      const timer = setInterval(() => {
        this.renewLock(documentName, token, ttl).catch((err) =>
          this.configuration.onError(err, `renew lock "${documentName}"`),
        );
      }, Math.max(50, Math.floor(ttl / 3)));
      timer.unref?.();
      this.locks.set(documentName, { token, timer });
    }
    if (this.configuration.persistence) {
      try {
        await this.storeState(
          documentName,
          Y.encodeStateAsUpdate(document),
        );
      } catch (err) {
        // afterStoreDocument does not run when a store hook
        // throws; release here instead of leaking until TTL.
        await this.#releaseHeldLock(documentName).catch(() => {});
        throw err;
      }
    }
  }

  async afterStoreDocument({ documentName }) {
    await this.#releaseHeldLock(documentName);
  }

  async #releaseHeldLock(documentName) {
    const held = this.locks.get(documentName);
    if (!held) return;
    this.locks.delete(documentName);
    if (held.timer) clearInterval(held.timer);
    try {
      await this.releaseLock(documentName, held.token);
    } catch (err) {
      // The lock expires on its own after lockTimeout.
      this.configuration.onError(err, `release lock "${documentName}"`);
    }
  }

  /**
   * Flush pending relay publishes, then give peers a grace
   * period to sync before this instance unsubscribes — skipped
   * when the SyncStep1 probe shows nobody else is subscribed.
   */
  async beforeUnloadDocument({ documentName, document }) {
    await this.#flushPublish(documentName).catch((err) =>
      this.configuration.onError(err, `flush before unload "${documentName}"`),
    );
    const delay = this.configuration.disconnectDelay;
    if (delay <= 0) return;
    let receivers = 0;
    try {
      receivers = await this.#publishFirstSyncStep(documentName, document);
    } catch (err) {
      this.configuration.onError(err, `sync before unload "${documentName}"`);
      return;
    }
    if (receivers > 1) await sleep(delay);
  }

  async afterUnloadDocument({ documentName }) {
    // A fast reconnect may already have reloaded the document;
    // its onLoadDocument re-subscribed, so leave it alone.
    if (this.documents.has(documentName)) return;
    this.pendingInitialSync.get(documentName)?.();
    this.#cancelPendingPublish(documentName);
    await this.#unsubscribeDocument(documentName);
  }

  async onDestroy() {
    await this.destroy();
  }

  /** Close BEAT clients and timers. Safe to call more than once. */
  async destroy() {
    if (this.destroyed) return;
    this.destroyed = true;
    if (this.healthTimer) clearInterval(this.healthTimer);
    if (this.resyncTimer) clearTimeout(this.resyncTimer);
    for (const documentName of Array.from(this.pendingPublishes.keys())) {
      this.#cancelPendingPublish(documentName);
    }
    for (const partial of this.reassembly.values()) {
      clearTimeout(partial.timer);
    }
    this.reassembly.clear();
    for (const held of this.locks.values()) {
      if (held.timer) clearInterval(held.timer);
    }
    this.locks.clear();
    const clients = [this.pub, this.sub].filter(Boolean);
    this.pub = null;
    this.sub = null;
    this.clientsPromise = null;
    await Promise.all(clients.map((client) => client.close().catch(() => {})));
  }
}

export default Beat;
