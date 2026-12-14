import type { TLSSocketOptions } from "node:tls";

/**
 * BEAT v1 client types. Contract summary (design: docs/sdk.md):
 * one connection per Client; concurrent calls queue FIFO and writes
 * coalesce per tick. No hidden retries — a failed write may or may
 * not have applied; reconnect redials only, never replays an op.
 * Tokens are printable ASCII 0x21..0x7e, 1-256 bytes, validated
 * client-side before anything is sent.
 *
 * Ownership and bounds: caller-owned command/Batch objects may be
 * mutated between calls (cached payloads are snapshot-compared).
 * In-flight work is bounded by maxPending slots and subscription
 * iterator queues by maxQueue; excess work rejects explicitly
 * (kind "overloaded") instead of queueing without bound.
 */
/** Stable error taxonomy; same kind strings as the Python SDK. */
export type ErrorKind =
  | "ok" | "invalid_token" | "server" | "io" | "timeout" | "closed"
  | "protocol" | "pool_exhausted" | "overloaded" | "tls" | "canceled" | "unknown";

/** Every SDK failure. Branch on `kind`, not on the message. */
export class BeatError extends Error {
  readonly name: "BeatError" | "ServerError";
  readonly kind: Exclude<ErrorKind, "ok" | "unknown">;
  cause?: unknown;
  constructor(kind: BeatError["kind"], message: string, cause?: unknown);
}
/** The server replied `-ERR`; `serverMessage` is its text verbatim. */
export class ServerError extends BeatError {
  serverMessage: string;
  constructor(message: string);
}
/** Classify any thrown value; non-SDK errors are `"unknown"`, falsy is `"ok"`. */
export function kind(e: unknown): ErrorKind;
/** True only when redialing may help (io/timeout). Never a reason to replay a write. */
export function dialRetryable(e: unknown): boolean;
/** Client-side token check mirroring the server; `max` defaults to 256. */
export function validToken(t: string | number, max?: number): boolean;

/** Dial options. `addr` ("host:port") wins over host/port when set. */
export interface ConnectOptions {
  addr?: string; // "host:port"
  host?: string; // default 127.0.0.1
  port?: number; // default 5555
  timeoutMs?: number; // connect + per-op deadline; 0 = none (default)
  tls?: TLSSocketOptions | null; // mTLS: {ca, cert, key, servername, rejectUnauthorized}
  signal?: AbortSignal | null;
  localAddress?: string; // source IP to bind (ephemeral-port spread at many conns)
  /** v1 line protocol only. protocol:2 (interim HELLO 2 framing) is
   *  not served by the server and rejects; use ClientV2 from beat-js/v2. */
  protocol?: 1;
  pattern?: boolean; // subscribe(): PSUBSCRIBE glob instead of SUBSCRIBE
  onError?: (err: unknown) => void; // subscribe(): handler-throw sink
  /** Max in-flight op slots (pipeline sub-commands count each).
   * Excess calls reject kind "overloaded", nothing sent.
   * Default 16384; 0 = unlimited (explicit opt-out). */
  maxPending?: number;
  /** subscribe(): max queued iterator messages (and concurrent
   * next() waiters). Overflow closes the subscription and the
   * iterator rejects "overloaded". Default 1024; 0 = unlimited. */
  maxQueue?: number;
}
/** Per-operation bound; mid-op abort/timeout kills the connection (reply-stream desync). A pre-aborted signal sends nothing. */
export interface OpOptions { signal?: AbortSignal; timeoutMs?: number }
/** Bounded dial-retry policy for connectWithBackoff/reconnect. Dialing only. */
export interface Backoff {
  maxAttempts?: number; initialMs?: number; maxMs?: number;
  multiplier?: number; jitter?: number;
  onRetry?: (attempt: number, err: unknown, delayMs: number) => void;
}
export function defaultBackoff(): Required<Omit<Backoff, "onRetry">>;

/** One prepared command line; build via cmd() or the *Cmd helpers. */
export interface Cmd { name: string; args: string[] }
export function cmd(name: string, ...args: Array<string | number>): Cmd;
export function pingCmd(): Cmd;
export function getCmd(key: string): Cmd;
export function setCmd(key: string, value: string | number): Cmd;
export function delCmd(key: string): Cmd;
export function incrCmd(key: string): Cmd;
export function addSetCmd(key: string, member: string): Cmd;
export function hasSetCmd(key: string, member: string): Cmd;
export function delSetCmd(key: string, member: string): Cmd;
export function expireCmd(key: string, seconds: number): Cmd;
export function publishCmd(channel: string, message: string): Cmd;
export function cardCmd(key: string): Cmd;
export function membersCmd(key: string): Cmd;
export function incrByCmd(key: string, delta: number): Cmd;
export function decrCmd(key: string): Cmd;
export function hsetCmd(key: string, field: string, value: string | number): Cmd;
export function hgetCmd(key: string, field: string): Cmd;
export function hdelCmd(key: string, field: string): Cmd;
export function hgetAllCmd(key: string): Cmd;
export function hlenCmd(key: string): Cmd;
export function hincrByCmd(key: string, field: string, delta: number): Cmd;
export function channelsCmd(pattern?: string): Cmd;

/** Generic reply: string, integer, null (missing), or nested array. */
export type ReplyValue = string | number | null | ReplyValue[];
export type PipelineResult =
  | { ok: true; value: ReplyValue }
  | { ok: false; error: BeatError };

/**
 * Reusable pipeline, caller-owned and freely mutable: mutating
 * `cmds`, a cmd object, or `cmds[i].args` between calls is always
 * honored (the cached payload is snapshot-compared per call).
 * `version` bumps on add/reset as a change hint only.
 */
export class Batch {
  cmds: Cmd[];
  readonly version: number; // bumps on add/reset; pipelineBatch cache key
  readonly length: number;
  add(c: Cmd): this;
  ping(): this; get(key: string): this; set(key: string, value: string | number): this;
  del(key: string): this; incr(key: string): this;
  addSet(key: string, member: string): this; hasSet(key: string, member: string): this;
  delSet(key: string, member: string): this; expire(key: string, seconds: number): this;
  publish(channel: string, message: string): this; card(key: string): this;
  members(key: string): this; incrBy(key: string, delta: number): this;
  decr(key: string): this;
  hset(key: string, field: string, value: string | number): this;
  hget(key: string, field: string): this;
  hdel(key: string, field: string): this;
  hgetAll(key: string): this;
  hlen(key: string): this;
  hincrBy(key: string, field: string, delta: number): this;
  channels(pattern?: string): this;
  command(name: string, ...args: Array<string | number>): this;
  reset(): this;
}

/**
 * One connection, safe for concurrent calls (FIFO queue, coalesced
 * writes). Obtain via connect()/Client.connect(); the constructor
 * is private because a client without a socket has no valid state.
 * Missing keys resolve to null; server errors reject as ServerError.
 */
export class Client {
  private constructor();
  readonly closed: boolean;
  readonly addr: string;
  /** In-flight slots admitted against maxPending (0 when idle). */
  readonly pendingCount: number;
  static connect(opts?: ConnectOptions | string): Promise<Client>;
  reconnect(backoff?: Backoff): Promise<Client>;
  close(): Promise<void>;
  command(name: string, ...args: Array<string | number>): Promise<ReplyValue>;
  commandOpts(c: Cmd, opts?: OpOptions): Promise<ReplyValue>;
  pipeline(cmds: Cmd[], opts?: OpOptions): Promise<PipelineResult[]>;
  pipelineBatch(batch: Batch, opts?: OpOptions): Promise<PipelineResult[]>;
  ping(opts?: OpOptions): Promise<void>;
  get(key: string, opts?: OpOptions): Promise<string | null>;
  set(key: string, value: string | number, opts?: OpOptions): Promise<void>;
  del(key: string, opts?: OpOptions): Promise<boolean>;
  incr(key: string, opts?: OpOptions): Promise<number>;
  addSet(key: string, member: string, opts?: OpOptions): Promise<void>;
  hasSet(key: string, member: string, opts?: OpOptions): Promise<boolean>;
  delSet(key: string, member: string, opts?: OpOptions): Promise<boolean>;
  expire(key: string, seconds: number, opts?: OpOptions): Promise<boolean>;
  publish(channel: string, message: string, opts?: OpOptions): Promise<number>;
  card(key: string, opts?: OpOptions): Promise<number>;
  members(key: string, opts?: OpOptions): Promise<string[]>;
  incrBy(key: string, delta: number, opts?: OpOptions): Promise<number>;
  decr(key: string, opts?: OpOptions): Promise<number>;
  hset(key: string, field: string, value: string | number, opts?: OpOptions): Promise<boolean>;
  hget(key: string, field: string, opts?: OpOptions): Promise<string | null>;
  hdel(key: string, field: string, opts?: OpOptions): Promise<boolean>;
  hgetAll(key: string, opts?: OpOptions): Promise<Record<string, string>>;
  hlen(key: string, opts?: OpOptions): Promise<number>;
  hincrBy(key: string, field: string, delta: number, opts?: OpOptions): Promise<number>;
  channels(pattern?: string, opts?: OpOptions): Promise<string[]>;
}

/** Pool dial options plus bounds. `dial` overrides how clients are created (tests, custom TLS). */
export interface PoolOptions extends ConnectOptions {
  size?: number; // default 8
  /** Max queued acquire waiters; excess rejects pool_exhausted.
   * Default 1024; 0 = unlimited. */
  maxWaiters?: number;
  prewarm?: boolean;
  pingOnAcquire?: boolean;
  dial?: () => Promise<Client>;
}
export interface AcquireOptions { signal?: AbortSignal; timeoutMs?: number; tryOnly?: boolean }
/**
 * Bounded pool, exclusive checkout. Broken clients are discarded on
 * release and replaced lazily; the pool never retries an operation.
 * Prefer do(fn) — it releases even when fn throws.
 */
export class Pool {
  constructor(opts?: PoolOptions);
  static create(opts?: PoolOptions): Promise<Pool>;
  readonly size: number;
  readonly idle: number;
  acquire(opts?: AcquireOptions): Promise<Client>;
  tryAcquire(opts?: AcquireOptions): Promise<Client>;
  release(c: Client): void;
  do<T>(fn: (c: Client) => Promise<T> | T, opts?: AcquireOptions): Promise<T>;
  close(): Promise<void>;
}

/** One pub/sub delivery on a dedicated connection. */
export interface PubSubMessage { channel: string; message: string }
export interface Subscription extends AsyncIterable<PubSubMessage> {
  readonly closed: boolean;
  close(): Promise<void>;
}
/**
 * Subscribe on a dedicated connection (pushes would desync a
 * request/response client). Deliveries go to onMessage and to the
 * async iterator (queued from subscribe time, bounded by
 * opts.maxQueue; overflow closes and rejects "overloaded").
 * close() ends both.
 */
export function subscribe(
  opts: ConnectOptions | string,
  channel: string,
  onMessage?: (message: string, channel: string) => void,
): Promise<Subscription>;

/** Dial one client. Rejects with BeatError; no retry unless connectWithBackoff. */
export function connect(opts?: ConnectOptions | string): Promise<Client>;
export function connectWithBackoff(opts?: ConnectOptions | string, backoff?: Backoff): Promise<Client>;

declare const _default: {
  Client: typeof Client; Pool: typeof Pool; Batch: typeof Batch;
  connect: typeof connect; connectWithBackoff: typeof connectWithBackoff;
  subscribe: typeof subscribe; cmd: typeof cmd; kind: typeof kind;
  dialRetryable: typeof dialRetryable;
  BeatError: typeof BeatError; ServerError: typeof ServerError;
};
export default _default;
