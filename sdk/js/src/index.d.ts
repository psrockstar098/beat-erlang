import type { TLSSocketOptions } from "node:tls";

export type ErrorKind =
  | "ok" | "invalid_token" | "server" | "io" | "timeout" | "closed"
  | "protocol" | "pool_exhausted" | "tls" | "canceled" | "unknown";

export class BeatError extends Error {
  readonly name: "BeatError" | "ServerError";
  readonly kind: Exclude<ErrorKind, "ok" | "unknown">;
  cause?: unknown;
  constructor(kind: BeatError["kind"], message: string, cause?: unknown);
}
export class ServerError extends BeatError {
  serverMessage: string;
  constructor(message: string);
}
export function kind(e: unknown): ErrorKind;
export function dialRetryable(e: unknown): boolean;
export function validToken(t: string | number, max?: number): boolean;

export interface ConnectOptions {
  addr?: string; // "host:port"
  host?: string; // default 127.0.0.1
  port?: number; // default 5555
  timeoutMs?: number; // connect + per-op deadline; 0 = none (default)
  tls?: TLSSocketOptions | null; // mTLS: {ca, cert, key, servername, rejectUnauthorized}
  signal?: AbortSignal | null;
  localAddress?: string; // source IP to bind (ephemeral-port spread at many conns)
}
export interface OpOptions { signal?: AbortSignal; timeoutMs?: number }
export interface Backoff {
  maxAttempts?: number; initialMs?: number; maxMs?: number;
  multiplier?: number; jitter?: number;
  onRetry?: (attempt: number, err: unknown, delayMs: number) => void;
}
export function defaultBackoff(): Required<Omit<Backoff, "onRetry">>;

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

export type ReplyValue = string | number | null | ReplyValue[];
export type PipelineResult =
  | { ok: true; value: ReplyValue }
  | { ok: false; error: BeatError };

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
  command(name: string, ...args: Array<string | number>): this;
  reset(): this;
}

export class Client {
  private constructor();
  readonly closed: boolean;
  readonly addr: string;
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
}

export interface PoolOptions extends ConnectOptions {
  size?: number; // default 8
  prewarm?: boolean;
  pingOnAcquire?: boolean;
  dial?: () => Promise<Client>;
}
export interface AcquireOptions { signal?: AbortSignal; timeoutMs?: number; tryOnly?: boolean }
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

export interface PubSubMessage { channel: string; message: string }
export interface Subscription extends AsyncIterable<PubSubMessage> {
  readonly closed: boolean;
  close(): Promise<void>;
}
export function subscribe(
  opts: ConnectOptions | string,
  channel: string,
  onMessage?: (message: string, channel: string) => void,
): Promise<Subscription>;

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
