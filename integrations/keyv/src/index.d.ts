import { Hookified } from "hookified";
import type {
  Keyv,
  KeyvStorageAdapter,
  KeyvStorageCapability,
  KeyvStorageEntry,
} from "keyv";
import type { ClientV2, ConnectV2Options } from "beat-js";

/** BEAT ttl_ms cap (spec section 23): 2^31 - 1, about 24.8 days. */
export declare const MAX_TTL_MS: number;

export interface KeyvBeatOptions {
  /** Key prefix namespace. Keyv core overwrites this with its
   *  own namespace when one is set on the Keyv instance. */
  namespace?: string;
  /** Separator between namespace and key. Default "::". */
  namespaceSeparator?: string;
  /** SCAN page size for clear()/iterator(). Default 1000, max 10000. */
  clearBatchSize?: number;
  /** Max keys per MGET/MSET/BATCH chunk in the *Many methods.
   *  Default 1000. Lower it for large values: a getMany reply
   *  must fit one BEAT frame (16 MiB). */
  batchSize?: number;
  /** With no namespace, clear()/iterator() touch every key on
   *  the server instead of only un-prefixed keys. Default false. */
  noNamespaceAffectsAll?: boolean;
  /** Default true. When false, failures emit "error" and return
   *  undefined/false (the @keyv/redis-style behaviour). Through
   *  a Keyv instance errors are non-fatal either way: Keyv core
   *  catches store errors and emits "error" itself. */
  throwOnErrors?: boolean;
  /** BEAT durability level 0-3 for writes. Default: server default. */
  durability?: 0 | 1 | 2 | 3;
  /** Client factory override; must return a connected beat-js
   *  ClientV2-shaped client. */
  createClient?: () => Promise<ClientV2>;
}

/** First constructor argument: "beat://host:port" / "host:port",
 *  beat-js connectV2 options, or an already-connected client. */
export type KeyvBeatConnect = string | ConnectV2Options | ClientV2;

/**
 * Keyv v6 storage adapter on BEAT. Values at the storage
 * boundary are strings (Keyv core serializes); expiry is an
 * absolute Unix-ms `expires`, enforced natively via BEAT SETEX
 * up to BEAT's ~24.8-day ttl cap.
 */
export declare class KeyvBeat
  extends Hookified
  implements KeyvStorageAdapter
{
  constructor(connect?: KeyvBeatConnect, options?: KeyvBeatOptions);
  constructor(options?: KeyvBeatOptions & ConnectV2Options);

  /** Declares the v6 absolute-`expires` contract. */
  get capabilities(): KeyvStorageCapability;
  get namespace(): string | undefined;
  set namespace(value: string | undefined);
  get namespaceSeparator(): string;
  set namespaceSeparator(value: string);
  get clearBatchSize(): number;
  set clearBatchSize(value: number);
  get batchSize(): number;
  set batchSize(value: number);
  get noNamespaceAffectsAll(): boolean;
  set noNamespaceAffectsAll(value: boolean);
  get throwOnErrors(): boolean;
  set throwOnErrors(value: boolean);

  /** The connected beat-js client, connecting on first use. */
  getClient(): Promise<ClientV2>;
  createKeyPrefix(key: string, namespace?: string): string;
  getKeyWithoutPrefix(key: string, namespace?: string): string;

  get(key: string): Promise<string | undefined>;
  getMany(keys: string[]): Promise<Array<string | undefined>>;
  set(
    key: string,
    value: string | Buffer | Uint8Array,
    expires?: number,
  ): Promise<boolean>;
  setMany(
    entries: Array<KeyvStorageEntry<string | Buffer | Uint8Array>>,
  ): Promise<boolean[]>;
  has(key: string): Promise<boolean>;
  hasMany(keys: string[]): Promise<boolean[]>;
  delete(key: string): Promise<boolean>;
  deleteMany(keys: string[]): Promise<boolean[]>;
  clear(): Promise<void>;
  iterator(): AsyncGenerator<[string, string | undefined], void>;
  /** Close the BEAT client. The next operation reconnects. */
  disconnect(): Promise<void>;
}

/** Create a Keyv instance backed by KeyvBeat, namespace applied
 *  on both so keys are prefixed once. */
export declare function createKeyv(
  connect?: KeyvBeatConnect,
  options?: KeyvBeatOptions,
): Keyv;

export default KeyvBeat;
