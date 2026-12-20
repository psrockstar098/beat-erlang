import type {
  Extension,
  RedisTransactionOrigin,
} from "@hocuspocus/server";

/**
 * Transaction origin for changes applied from another instance.
 * Hocuspocus only recognises "connection" | "redis" | "local";
 * "redis" is its name for "came from a peer instance".
 */
export declare const beatTransactionOrigin: Readonly<RedisTransactionOrigin>;

export interface BeatConfiguration {
  /** BEAT host. Default "127.0.0.1". */
  host: string;
  /** BEAT port. Default 5555. */
  port: number;
  /**
   * Extra beat-js connectV2 options (tls, authToken, timeouts).
   * autoReconnect is forced on; values must decode as Buffer
   * (the SDK default), not utf8.
   */
  beat: Record<string, unknown>;
  /**
   * Client factory override; called twice (pub + sub). Must
   * return a connected beat-js ClientV2-shaped client decoding
   * values as Buffer.
   */
  createClient: (() => Promise<unknown>) | null;
  /** Key/channel namespace. Default "hocuspocus". */
  prefix: string;
  /**
   * Unique instance id used to drop our own relayed messages.
   * Must differ per instance. Default generated.
   */
  identifier: string;
  /** Store lock TTL in ms. 0 stores without a lock. Default 1000. */
  lockTimeout: number;
  /**
   * Grace period before a document unloads while peers are
   * subscribed. Default 1000.
   */
  disconnectDelay: number;
  /**
   * Max wait for a peer's state when loading a document another
   * instance has open. 0 disables the wait. Default 1000.
   */
  awaitInitialSyncTimeout: number;
  /**
   * Fetch/store document state in BEAT KV. Set false to keep
   * only relay + lock and pair with your own persistence
   * extension. Default true.
   */
  persistence: boolean;
  /** Persistence chunk size, 1..1MiB. Default 512 KiB. */
  chunkBytes: number;
  /** BEAT durability level (0-3) for persistence writes. */
  durability: 0 | 1 | 2 | 3 | undefined;
  /**
   * Health-check interval (ms) that detects a dropped BEAT
   * connection and resyncs loaded documents after reconnect.
   * 0 disables. Default 5000.
   */
  resyncCheckMs: number;
  /**
   * Sink for relay-path failures that cannot reject a hook.
   * Default console.error.
   */
  onError: (err: Error, context: string) => void;
}

/**
 * Hocuspocus extension replacing the Redis extension
 * (cross-instance relay + store lock) and the Database extension
 * (persistence) with one BEAT server. See README.md for the
 * mapping, the lock races that remain without CAS, and limits.
 */
export declare class Beat implements Extension {
  priority: number;
  extensionName: string;
  configuration: BeatConfiguration;
  /** Relay publish counter, for tests/diagnostics. */
  publishCount: number;

  constructor(configuration?: Partial<BeatConfiguration>);

  /** BEAT channel carrying a document's relay messages. */
  documentChannel(documentName: string): string;
  /** BEAT channel an instance receives sync replies on. */
  replyChannel(identifier?: string): string;
  /** BEAT KV key holding a document's persistence manifest. */
  manifestKey(documentName: string): string;
  /** BEAT KV key holding a document's store lock. */
  lockKey(documentName: string): string;

  /** Connect pub/sub clients on first use; failures retry. */
  ensureClients(): Promise<{ pub: unknown; sub: unknown }>;

  /**
   * Publish one Hocuspocus wire message to a BEAT channel,
   * chunking past the negotiated push cap. Resolves to the
   * receiver count (includes this instance's own subscription).
   */
  publishMessage(
    channel: string,
    message: Uint8Array,
  ): Promise<number>;
  /** Publish a Yjs document update to peer instances. */
  publishUpdate(documentName: string, update: Uint8Array): Promise<number>;

  /**
   * Try to take the store lock. Resolves to an owner token, or
   * null when another instance holds it. Atomic via ADDSETEX;
   * see README for the release/expiry race that remains.
   */
  tryAcquireLock(documentName: string, ttlMs?: number): Promise<string | null>;
  /** Release a lock. False when not ours (anymore). */
  releaseLock(documentName: string, token: string): Promise<boolean>;
  /** Extend a held lock. False when not ours (anymore). */
  renewLock(
    documentName: string,
    token: string,
    ttlMs?: number,
  ): Promise<boolean>;

  /** Fetch stored document state, or null when never stored. Throws on corrupt/missing chunks. */
  fetchState(documentName: string): Promise<Buffer | null>;
  /** Store document state, replacing any previous generation. */
  storeState(documentName: string, state: Uint8Array): Promise<void>;

  /** Close BEAT clients and timers. Safe to call more than once. */
  destroy(): Promise<void>;

  // Extension hooks (see @hocuspocus/server Extension).
  onConfigure: NonNullable<Extension["onConfigure"]>;
  onLoadDocument: NonNullable<Extension["onLoadDocument"]>;
  afterLoadDocument: NonNullable<Extension["afterLoadDocument"]>;
  onChange: NonNullable<Extension["onChange"]>;
  onAwarenessUpdate: NonNullable<Extension["onAwarenessUpdate"]>;
  beforeBroadcastStateless: NonNullable<
    Extension["beforeBroadcastStateless"]
  >;
  onStoreDocument: NonNullable<Extension["onStoreDocument"]>;
  afterStoreDocument: NonNullable<Extension["afterStoreDocument"]>;
  beforeUnloadDocument: NonNullable<Extension["beforeUnloadDocument"]>;
  afterUnloadDocument: NonNullable<Extension["afterUnloadDocument"]>;
  onDestroy: NonNullable<Extension["onDestroy"]>;
}

export default Beat;
