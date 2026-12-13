import type { TLSSocketOptions } from "node:tls";

export const OP: Readonly<Record<string, number>>;
export const REPLY: Readonly<Record<string, number>>;
export const FLAG: Readonly<Record<string, number>>;
export const FEATURE: Readonly<Record<string, number>>;
export const ALL_FEATURES: number;
export const ERR: Readonly<Record<number, string>>;
export const EXEC_STATE: readonly string[];
export const DURABILITY: Readonly<{ L0: 0; L1: 1; L2: 2; L3: 3 }>;

export type ExecutionState =
  | "NOT_EXECUTED" | "MAYBE_COMMITTED" | "EXECUTED_PARTIAL" | "EXECUTED_FAILED";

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

export function toBytes(v: string | Buffer | Uint8Array | number | bigint,
  what?: string): Buffer;
export function buildExt(opts?: OpOptions): Buffer | null;
export function parseExt(buf: Buffer, off: number, extLen: number):
  Record<string, unknown>;
export function encodeFrame(opcode: number, key?: Buffer | null,
  args?: Buffer | null, opts?: { quiet?: boolean; id?: number | null;
  ext?: Buffer | null; batch?: boolean }): Buffer;
export interface ReplyFrame {
  type: number; flags: number; id: number | null;
  ext: Record<string, unknown> | null; body: Buffer; consumed: number;
}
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
  members(key: string, opts?: OpOptions): this;
  expire(key: string, ttlMs: number, opts?: OpOptions): this;
  ttl(key: string, opts?: OpOptions): this;
  setEx(key: string, ttlMs: number, value: string | Buffer, opts?: OpOptions): this;
  publish(channel: string, message: string | Buffer, opts?: OpOptions): this;
  hSet(key: string, field: string, value: string | Buffer, opts?: OpOptions): this;
  hGet(key: string, field: string, opts?: OpOptions): this;
  mGet(keys: Array<string | Buffer>, opts?: OpOptions): this;
  mSet(pairs: Array<[string | Buffer, string | Buffer]>, opts?: OpOptions): this;
}

export interface ConnectV2Options {
  addr?: string; host?: string; port?: number;
  timeoutMs?: number; helloTimeoutMs?: number;
  tls?: TLSSocketOptions | null; localAddress?: string;
  decode?: "buffer" | "utf8";
  featuresRequired?: number; clientId?: Buffer | Uint8Array;
  clientName?: string; authToken?: string | Buffer;
  allowInsecureAuth?: boolean; allowV1Fallback?: boolean;
  autoReconnect?: boolean;
  /** Auto-batch concurrent bursts into one BATCH envelope (default true). */
  autoBatch?: boolean;
  onPush?: (msg: PushMessage) => void;
  onGap?: (msg: PushMessage) => void;
  maxFrameBodyRecv?: number; maxValueRecv?: number;
  maxPushPayloadRecv?: number;
}

export interface Subscription extends AsyncIterable<PushMessage> {
  channel: string; pattern: boolean;
  close(): Promise<void>;
}

export class ClientV2 {
  private constructor(opts?: ConnectV2Options | string);
  readonly closed: boolean;
  readonly addr: string;
  readonly pendingCount: number;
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
  addSetEx(key: string, ttlMs: number, member: string, opts?: OpOptions): Promise<undefined>;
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
  pipeline(ops: BatchV2 | OpDescriptor[], opts?: OpOptions):
    Promise<PipelineResult[]>;
  batch(ops: BatchV2 | OpDescriptor[], opts?: OpOptions):
    Promise<PipelineResult[]>;
  subscribe(channel: string, onMessage?: (msg: PushMessage) => void,
    opts?: { pattern?: boolean }): Promise<Subscription>;
  pSubscribe(pattern: string, onMessage?: (msg: PushMessage) => void):
    Promise<Subscription>;
  unsubscribe(channel?: string): Promise<undefined>;
}

export interface PoolV2Options extends ConnectV2Options {
  size?: number; prewarm?: boolean;
}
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
  incr(key: string, opts?: OpOptions): Promise<number | bigint>;
  pipeline(ops: BatchV2 | OpDescriptor[], opts?: OpOptions): Promise<PipelineResult[]>;
  batch(ops: BatchV2 | OpDescriptor[], opts?: OpOptions): Promise<PipelineResult[]>;
}

export function connectV2(opts?: ConnectV2Options | string): Promise<ClientV2>;
export function connectAuto(opts?: ConnectV2Options):
  Promise<ClientV2 | import("./index.js").Client>;
declare const _default: {
  ClientV2: typeof ClientV2; PoolV2: typeof PoolV2; BatchV2: typeof BatchV2;
  connectV2: typeof connectV2; connectAuto: typeof connectAuto;
};
export default _default;
