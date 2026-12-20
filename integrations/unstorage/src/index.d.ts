import type { ClientV2, ConnectV2Options } from "beat-js";
import type { Driver } from "unstorage";

export interface BeatDriverOptions {
  /** BEAT host. Default "127.0.0.1". */
  host?: string;
  /** BEAT port. Default 5555. */
  port?: number;
  /** BEAT address as "host:port"; overrides host/port. */
  addr?: string;
  /**
   * Key namespace: items live at "<base>:<key>" and watch events on
   * "<base>:$watch". Default "unstorage", so clear() is scoped and
   * can never wipe a shared BEAT server. Pass "" for no namespace
   * (redis-driver behaviour; clear() then removes every key the
   * scan can see).
   */
  base?: string;
  /**
   * Default TTL in seconds for setItem/setItemRaw/setItems when the
   * call carries no ttl of its own. 0/omitted = no expiry. BEAT caps
   * TTL at 2147483647ms (~24.8 days); larger values throw.
   */
  ttl?: number;
  /**
   * BEAT durability level for writes: 0 memory, 1 WAL buffered,
   * 2 WAL written, 3 WAL fsynced. Default is the server default.
   * Requesting above the server maximum rejects the write.
   */
  durability?: 0 | 1 | 2 | 3;
  /**
   * Cross-instance watch over BEAT pub/sub (default true). Every
   * mutation publishes an event, so writes cost one extra publish
   * (coalesced with the write on the wire). Set false to omit the
   * driver's watch method entirely: unstorage core then synthesizes
   * local-only events and mutations publish nothing.
   */
  watch?: boolean;
  /** Keys requested per SCAN page in getKeys/clear. Default 1000. */
  scanCount?: number;
  /** Dial immediately instead of on first operation. Default false. */
  preConnect?: boolean;
  /** Extra beat-js connectV2 options (TLS, auth token, timeouts). */
  beat?: ConnectV2Options;
  /**
   * Existing beat-js client to use instead of dialing. dispose()
   * does not close a client supplied this way.
   */
  client?: ClientV2;
  /** Client factory override, called once (lazily). */
  createClient?: () => Promise<ClientV2>;
  /** Called when a watch subscription hits a sequence GAP. */
  onWatchGap?: (msg: unknown) => void;
  /** Sink for errors thrown by watch callbacks. */
  onError?: (error: unknown, context: string) => void;
}

declare const beatDriver: (
  opts?: BeatDriverOptions,
) => Driver<BeatDriverOptions, Promise<ClientV2>>;

export default beatDriver;
