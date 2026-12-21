import type { TLSSocketOptions } from "node:tls";

/**
 * BEAT Protocol v2.2.1 client types (spec: docs/protocol-v2.md).
 * Safety contract: mutations are never auto-retried. A failure
 * after the frame flushed reports executionState MAYBE_COMMITTED;
 * before flush, NOT_EXECUTED. Reconnect redials + HELLO +
 * resubscribes only. BATCH is an envelope, not a transaction.
 * Values are binary-safe to 1 MiB; Buffer unless decode:"utf8".
 *
 * Ownership and bounds: caller-owned descriptors/BatchV2 may be
 * mutated between calls, Buffer contents included (cached plans
 * are snapshot-compared). Returned Buffers are caller-owned
 * copies. In-flight work is bounded by maxPending slots,
 * maxPendingBytes of admitted frame bytes, and subscription
 * iterator queues by maxQueue; excess work rejects
 * OVERLOADED / NOT_EXECUTED / retryable, nothing sent.
 */
/** Wire constants. Values are spec-frozen; do not renumber. */
export const OP: Readonly<Record<string, number>>;
export const REPLY: Readonly<Record<string, number>>;
export const FLAG: Readonly<Record<string, number>>;
export const FEATURE: Readonly<Record<string, number>>;
export const ALL_FEATURES: number;
export const ERR: Readonly<Record<number, string>>;
export const EXEC_STATE: readonly string[];
export const DURABILITY: Readonly<{ L0: 0; L1: 1; L2: 2; L3: 3 }>;

/** Whether a failed mutation may have applied. MAYBE_COMMITTED means: check before retrying. */
export type ExecutionState =
  | "NOT_EXECUTED" | "MAYBE_COMMITTED" | "EXECUTED_PARTIAL" | "EXECUTED_FAILED";

/** Structured v2 failure: branch on kind/code/executionState, not message. */
export class BeatV2Error extends Error {
  readonly kind: string;
  readonly code: number | null;
  readonly codeName: string | null;
  readonly executionState: ExecutionState;
  readonly maybeCommitted: boolean;
  readonly retryable: boolean;
  readonly details: Record<string, unknown> | null;
  constructor(kind: string, message: string, opts?: {
    code?: number | null; executionState?: ExecutionState;
    retryable?: boolean; details?: Record<string, unknown> | null;
    cause?: unknown;
  });
}
export class ServerErrorV2 extends BeatV2Error {
  readonly serverMessage: string;
}

/** Coerce a value to wire bytes; throws BeatV2Error on unsupported/oversize input. */
export function toBytes(v: string | Buffer | Uint8Array | number | bigint,
  what?: string): Buffer;
export function buildExt(opts?: OpOptions): Buffer | null;
export function parseExt(buf: Buffer, off: number, extLen: number):
  Record<string, unknown>;
/** Encode one frame. Codec helpers are exported for tests/golden vectors; prefer ClientV2. */
export function encodeFrame(opcode: number, key?: Buffer | null,
  args?: Buffer | null, opts?: { quiet?: boolean; id?: number | null;
  ext?: Buffer | null; batch?: boolean }): Buffer;
export interface ReplyFrame {
  type: number; flags: number; id: number | null;
  ext: Record<string, unknown> | null; body: Buffer; consumed: number;
}
/** Decode one reply frame, or null when `buf` holds only a partial frame. */
export function decodeFrame(buf: Buffer, off?: number, maxBody?: number):
  ReplyFrame | null;
export function parseArrayBody(body: Buffer, decode?: boolean, prefix?: number):
  unknown[];
export function parseMapBody(body: Buffer, decode?: boolean):
  Map<string, unknown>;
export function parseErrorBody(body: Buffer, ext?: Record<string, unknown> | null):
  ServerErrorV2;
export interface PushMessage {
  channel: string; pattern: string | null; seq: bigint; epoch: bigint;
  message: Buffer | string; gap?: boolean;
}
export function parsePushBody(body: Buffer, decode?: boolean): PushMessage;
export function encodeHelloRequest(opts?: Record<string, unknown>): Buffer;
/** Negotiated HELLO limits/features. Directional caps are already min()-ed with local ones. */
export interface HelloInfo {
  proto: number; features: number; maxKey: number; maxValue: number;
  maxFrameBody: number; maxBatchOps: number; maxInflightFrames: number;
  maxInflightBytes: number; maxPushPayload: number;
  defaultDurability: number; maxDurability: number; authRequired: boolean;
  serverEpoch: bigint; idempotencyWindowMs: number;
  maxFrameBodyToServer: number; maxValueToServer: number;
  nodeId: string | null; serverVersion: string | null;
}
export function decodeHelloReply(body: Buffer): HelloInfo;

/**
 * Per-op extensions. durability: 0 memory, 1 WAL buffered,
 * 2 WAL written, 3 WAL fsynced. idempotencyKey makes a retry safe
 * inside the server window; without it a MAYBE_COMMITTED write must
 * not be blindly replayed. quiet suppresses the reply (writes only).
 */
export interface OpOptions {
  quiet?: boolean;
  durability?: 0 | 1 | 2 | 3;
  deadlineMs?: number;
  idempotencyKey?: Buffer | Uint8Array;
  traceId?: Buffer | Uint8Array;
  id?: number;
  timeoutMs?: number;
  meta?: boolean;
  signal?: AbortSignal;
}
export interface OpDescriptor {
  name: string;
  key?: string | Buffer; value?: string | Buffer; member?: string | Buffer;
  field?: string | Buffer; delta?: number | bigint; ttlMs?: number;
  cursor?: bigint | number; count?: number; channel?: string;
  message?: string | Buffer; pattern?: string; keys?: Array<string | Buffer>;
  pairs?: Array<[string | Buffer, string | Buffer]>; token?: string | Buffer;
  targetId?: number; payload?: string | Buffer; opts?: OpOptions;
}
export type PipelineResult<T = unknown> =
  | { ok: true; value: T; quiet?: boolean }
  | { ok: false; error: BeatV2Error };

/** Reusable BATCH envelope; one WAL barrier for all sub-ops, not a
 *  transaction. Caller-owned and freely mutable — ops, ops[i]
 *  fields, nested keys/pairs, opts, Buffer contents: cached plans
 *  (per client + HELLO) are snapshot-compared per call, so no
 *  mutation can replay a stale plan. */
export class BatchV2 {
  ops: OpDescriptor[];
  readonly version: number;
  readonly length: number;
  add(d: OpDescriptor): this;
  reset(): this;
  ping(payload?: string | Buffer): this;
  get(key: string, opts?: OpOptions): this;
  set(key: string, value: string | Buffer, opts?: OpOptions): this;
  del(key: string, opts?: OpOptions): this;
  incr(key: string, opts?: OpOptions): this;
  incrBy(key: string, delta: number | bigint, opts?: OpOptions): this;
  decrBy(key: string, delta: number | bigint, opts?: OpOptions): this;
  setCtr(key: string, value: number | bigint, opts?: OpOptions): this;
  addSet(key: string, member: string, opts?: OpOptions): this;
  delSet(key: string, member: string, opts?: OpOptions): this;
  hasSet(key: string, member: string, opts?: OpOptions): this;
  card(key: string, opts?: OpOptions): this;
  members(key: string, opts?: OpOptions & { cursor?: bigint | number; count?: number }): this;
  addSetEx(key: string, ttlMs: number, member: string, opts?: OpOptions): this;
  hDel(key: string, field: string, opts?: OpOptions): this;
  hGetAll(key: string, opts?: OpOptions): this;
  hLen(key: string, opts?: OpOptions): this;
  hIncrBy(key: string, field: string, delta: number | bigint, opts?: OpOptions): this;
  scan(prefix?: string, opts?: OpOptions & { cursor?: bigint | number; count?: number }): this;
  channels(pattern?: string, opts?: OpOptions): this;
  stats(opts?: OpOptions): this;
  expire(key: string, ttlMs: number, opts?: OpOptions): this;
  ttl(key: string, opts?: OpOptions): this;
  setEx(key: string, ttlMs: number, value: string | Buffer, opts?: OpOptions): this;
  publish(channel: string, message: string | Buffer, opts?: OpOptions): this;
  hSet(key: string, field: string, value: string | Buffer, opts?: OpOptions): this;
  hGet(key: string, field: string, opts?: OpOptions): this;
  mGet(keys: Array<string | Buffer>, opts?: OpOptions): this;
  mSet(pairs: Array<[string | Buffer, string | Buffer]>, opts?: OpOptions): this;
}

/**
 * Dial + HELLO options. AUTH over plaintext is refused unless
 * allowInsecureAuth (loopback dev only).
 */
export interface ConnectV2Options {
  addr?: string; host?: string; port?: number;
  timeoutMs?: number; helloTimeoutMs?: number;
  tls?: TLSSocketOptions | null; localAddress?: string;
  decode?: "buffer" | "utf8";
  featuresRequired?: number; clientId?: Buffer | Uint8Array;
  clientName?: string; authToken?: string | Buffer;
  allowInsecureAuth?: boolean;
  /** AUTH even when the server does not require it. */
  authAlways?: boolean;
  autoReconnect?: boolean;
  /** Aborts dial/HELLO/auth; after connect it no longer applies. */
  signal?: AbortSignal;
  /** Sink for exceptions thrown by push/gap handlers (they never
   *  kill the connection). */
  onPushError?: (err: unknown, msg: PushMessage) => void;
  /** Auto-batch concurrent bursts into one BATCH envelope (default true). */
  autoBatch?: boolean;
  /** Max in-flight op slots (pipeline/batch/auto-batch sub-ops
   * count each; PoolV2 queue shares the cap). Excess calls reject
   * kind "overloaded", code OVERLOADED, NOT_EXECUTED, retryable.
   * Default 16384; 0 = unlimited (explicit opt-out). */
  maxPending?: number;
  /** Max admitted in-flight frame bytes (pipeline/batch payload
   * counts whole; auto-batch sub-op frames each count). Excess
   * calls reject kind "overloaded", NOT_EXECUTED, retryable.
   * Default 64MiB; 0 = unlimited (explicit opt-out). */
  maxPendingBytes?: number;
  /** Default subscription iterator queue cap (per-subscribe
   * opts.maxQueue overrides). Overflow closes the subscription
   * and rejects the iterator OVERLOADED. Default 1024; 0 =
   * unlimited. */
  maxQueue?: number;
  onPush?: (msg: PushMessage) => void;
  /** Fires on a sequence gap, including the server's GAP push
   * on slow-consumer overflow (queued push cap exceeded; the
   * connection then closes). GAP pushes go to onGap only,
   * never to push handlers. msg.seq is one past the first
   * dropped message, so loss count is derivable. */
  onGap?: (msg: PushMessage) => void;
  maxFrameBodyRecv?: number; maxValueRecv?: number;
  maxPushPayloadRecv?: number;
}

export interface Subscription extends AsyncIterable<PushMessage> {
  channel: string; pattern: boolean;
  close(): Promise<void>;
}

/**
 * One v2 connection, safe for concurrent calls. Missing keys
 * resolve to null. close() is final; reconnect() redials and
 * resubscribes but never replays writes.
 */
export class ClientV2 {
  private constructor(opts?: ConnectV2Options | string);
  readonly closed: boolean;
  readonly addr: string;
  /** In-flight op slots admitted against maxPending (0 when idle). */
  readonly pendingCount: number;
  /** Admitted in-flight frame bytes vs maxPendingBytes (0 idle). */
  readonly pendingBytes: number;
  hello: HelloInfo | null;
  protocolVersion: 2;
  lastMeta: Record<string, unknown> | null;
  static connect(opts?: ConnectV2Options | string): Promise<ClientV2>;
  static idempotencyKey(): Buffer;
  reconnect(): Promise<ClientV2>;
  close(): Promise<void>;
  nextCorrelationId(): number;
  ping(payload?: string | Buffer, opts?: OpOptions): Promise<Buffer | string | undefined>;
  get(key: string, opts?: OpOptions): Promise<Buffer | string | null>;
  getString(key: string, opts?: OpOptions): Promise<string | null>;
  set(key: string, value: string | Buffer, opts?: OpOptions): Promise<undefined>;
  del(key: string, opts?: OpOptions): Promise<number>;
  incr(key: string, opts?: OpOptions): Promise<number | bigint>;
  incrBy(key: string, delta: number | bigint, opts?: OpOptions): Promise<number | bigint>;
  decrBy(key: string, delta: number | bigint, opts?: OpOptions): Promise<number | bigint>;
  setCtr(key: string, value: number | bigint, opts?: OpOptions): Promise<undefined>;
  addSet(key: string, member: string, opts?: OpOptions): Promise<number>;
  delSet(key: string, member: string, opts?: OpOptions): Promise<number>;
  hasSet(key: string, member: string, opts?: OpOptions): Promise<boolean>;
  card(key: string, opts?: OpOptions): Promise<number>;
  membersPage(key: string, cursor?: bigint, count?: number, opts?: OpOptions):
    Promise<{ items: Array<Buffer | string>; nextCursor: bigint }>;
  members(key: string, opts?: OpOptions): Promise<Array<Buffer | string>>;
  expire(key: string, ttlMs: number, opts?: OpOptions): Promise<boolean>;
  ttl(key: string, opts?: OpOptions): Promise<number>;
  setEx(key: string, ttlMs: number, value: string | Buffer, opts?: OpOptions): Promise<undefined>;
  addSetEx(key: string, ttlMs: number, member: string, opts?: OpOptions): Promise<number>;
  publish(channel: string, message: string | Buffer, opts?: OpOptions): Promise<number>;
  channels(pattern?: string, opts?: OpOptions): Promise<Array<Buffer | string>>;
  stats(opts?: OpOptions): Promise<Map<string, unknown>>;
  auth(token: string | Buffer, opts?: OpOptions): Promise<undefined>;
  cancel(targetId: number, opts?: OpOptions): Promise<number>;
  hSet(key: string, field: string, value: string | Buffer, opts?: OpOptions): Promise<undefined>;
  hGet(key: string, field: string, opts?: OpOptions): Promise<Buffer | string | null>;
  hDel(key: string, field: string, opts?: OpOptions): Promise<number>;
  hGetAll(key: string, opts?: OpOptions): Promise<Map<string, unknown>>;
  hLen(key: string, opts?: OpOptions): Promise<number>;
  hIncrBy(key: string, field: string, delta: number | bigint, opts?: OpOptions): Promise<number | bigint>;
  scanPage(prefix?: string, cursor?: bigint, count?: number, opts?: OpOptions):
    Promise<{ items: Array<Buffer | string>; nextCursor: bigint }>;
  mGet(keys: Array<string | Buffer>, opts?: OpOptions):
    Promise<Array<Buffer | string | null>>;
  mSet(pairs: Array<[string | Buffer, string | Buffer]>, opts?: OpOptions): Promise<number>;
  /** opts: timeoutMs/signal only (per-sub-op durability etc. go on descriptors). */
  pipeline(ops: BatchV2 | OpDescriptor[], opts?: OpOptions):
    Promise<PipelineResult[]>;
  batch(ops: BatchV2 | OpDescriptor[], opts?: OpOptions):
    Promise<PipelineResult[]>;
  subscribe(channel: string, onMessage?: (msg: PushMessage) => void,
    opts?: { pattern?: boolean; maxQueue?: number }): Promise<Subscription>;
  pSubscribe(pattern: string, onMessage?: (msg: PushMessage) => void):
    Promise<Subscription>;
  unsubscribe(channel?: string): Promise<undefined>;
}

export interface PoolV2Options extends ConnectV2Options {
  size?: number; prewarm?: boolean;
}
/** Bounded pool of ClientV2, exclusive checkout; hot ops may dispatch round-robin. */
export class PoolV2 {
  constructor(opts?: PoolV2Options);
  static create(opts?: PoolV2Options): Promise<PoolV2>;
  readonly size: number;
  readonly idle: number;
  do<T>(fn: (c: ClientV2) => Promise<T> | T): Promise<T>;
  acquire(): Promise<ClientV2>;
  release(c?: ClientV2): void;
  close(): Promise<void>;
  get(key: string, opts?: OpOptions): Promise<Buffer | string | null>;
  set(key: string, value: string | Buffer, opts?: OpOptions): Promise<undefined>;
  del(key: string, opts?: OpOptions): Promise<number>;
  incr(key: string, opts?: OpOptions): Promise<number | bigint>;
  publish(channel: string, message: string | Buffer, opts?: OpOptions): Promise<number>;
  ping(payload?: string | Buffer, opts?: OpOptions): Promise<Buffer | string | undefined>;
  getString(key: string, opts?: OpOptions): Promise<string | null>;
  incrBy(key: string, delta: number | bigint, opts?: OpOptions): Promise<number | bigint>;
  decrBy(key: string, delta: number | bigint, opts?: OpOptions): Promise<number | bigint>;
  setCtr(key: string, value: number | bigint, opts?: OpOptions): Promise<undefined>;
  addSet(key: string, member: string, opts?: OpOptions): Promise<number>;
  delSet(key: string, member: string, opts?: OpOptions): Promise<number>;
  hasSet(key: string, member: string, opts?: OpOptions): Promise<boolean>;
  card(key: string, opts?: OpOptions): Promise<number>;
  members(key: string, opts?: OpOptions): Promise<Array<Buffer | string>>;
  expire(key: string, ttlMs: number, opts?: OpOptions): Promise<boolean>;
  ttl(key: string, opts?: OpOptions): Promise<number>;
  setEx(key: string, ttlMs: number, value: string | Buffer, opts?: OpOptions): Promise<undefined>;
  addSetEx(key: string, ttlMs: number, member: string, opts?: OpOptions): Promise<number>;
  channels(pattern?: string, opts?: OpOptions): Promise<Array<Buffer | string>>;
  stats(opts?: OpOptions): Promise<Map<string, unknown>>;
  hSet(key: string, field: string, value: string | Buffer, opts?: OpOptions): Promise<undefined>;
  hGet(key: string, field: string, opts?: OpOptions): Promise<Buffer | string | null>;
  hDel(key: string, field: string, opts?: OpOptions): Promise<number>;
  hGetAll(key: string, opts?: OpOptions): Promise<Map<string, unknown>>;
  hLen(key: string, opts?: OpOptions): Promise<number>;
  hIncrBy(key: string, field: string, delta: number | bigint, opts?: OpOptions): Promise<number | bigint>;
  mGet(keys: Array<string | Buffer>, opts?: OpOptions): Promise<Array<Buffer | string | null>>;
  mSet(pairs: Array<[string | Buffer, string | Buffer]>, opts?: OpOptions): Promise<number>;
  pipeline(ops: BatchV2 | OpDescriptor[], opts?: OpOptions): Promise<PipelineResult[]>;
  batch(ops: BatchV2 | OpDescriptor[], opts?: OpOptions): Promise<PipelineResult[]>;
}

/** Dial + HELLO. Rejects if negotiation fails; no silent v1 downgrade. */
export function connectV2(opts?: ConnectV2Options | string): Promise<ClientV2>;
/** Alias of connectV2 (kept name; no v1 fallback). */
export function connectAuto(opts?: ConnectV2Options): Promise<ClientV2>;
declare const _default: {
  ClientV2: typeof ClientV2; PoolV2: typeof PoolV2; BatchV2: typeof BatchV2;
  connectV2: typeof connectV2; connectAuto: typeof connectAuto;
};
export default _default;
