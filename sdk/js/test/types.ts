// Compile-time API surface checks (not run). Verify with:
//   npx -p typescript tsc --noEmit --strict --target es2022 \
//     --module nodenext --moduleResolution nodenext test/types.ts
import {
  Client, Pool, Batch, connect, connectWithBackoff, subscribe,
  cmd, getCmd, setCmd, kind, dialRetryable, validToken, defaultBackoff,
  BeatError, ServerError,
  type ConnectOptions, type OpOptions, type PipelineResult, type ReplyValue,
  type ErrorKind, type PubSubMessage, type Subscription,
} from "../src/index.js";

type Equal<A, B> = (<T>() => T extends A ? 1 : 2) extends (<T>() => T extends B ? 1 : 2) ? true : false;
type Expect<T extends true> = T;

const opts: ConnectOptions = { addr: "127.0.0.1:5555", timeoutMs: 5000, localAddress: "127.0.0.1" };
const op: OpOptions = { timeoutMs: 100 };

async function checks(): Promise<void> {
  const c: Client = await connect(opts);
  const c2: Client = await Client.connect("127.0.0.1:5555");
  const c3: Client = await connectWithBackoff(opts, defaultBackoff());
  void c2; void c3;

  const v = await c.get("k", op);
  type _V = Expect<Equal<typeof v, string | null>>;
  const n = await c.incr("n");
  type _N = Expect<Equal<typeof n, number>>;
  const members: string[] = await c.members("s");
  void members;
  await c.set("k", "v");
  await c.set("k", 42);
  const existed: boolean = await c.del("k");
  void existed;
  await c.ping();

  const results: PipelineResult[] = await c.pipeline([setCmd("k", "v"), getCmd("k"), cmd("CARD", "s")]);
  for (const r of results) {
    if (r.ok) { const value: ReplyValue = r.value; void value; }
    else { const e: BeatError = r.error; void e.kind; }
  }
  const batch = new Batch().set("a", "1").get("a").incr("n");
  const version: number = batch.version;
  void version;
  await c.pipelineBatch(batch);

  const generic: ReplyValue = await c.command("GET", "k");
  void generic;

  const pool = await Pool.create({ ...opts, size: 4, prewarm: true });
  const pooled: string | null = await pool.do((client) => client.get("k"));
  void pooled;
  await pool.close();

  const sub: Subscription = await subscribe(opts, "chan", (message: string, channel: string) => {
    void message; void channel;
  });
  for await (const msg of sub) {
    const m: PubSubMessage = msg;
    void m.channel; void m.message;
    break;
  }
  await sub.close();

  const k: ErrorKind = kind(new ServerError("boom"));
  void k;
  const retry: boolean = dialRetryable(new BeatError("io", "x"));
  void retry;
  const ok: boolean = validToken("token", 256);
  void ok;
  await c.close();
  const closed: boolean = c.closed;
  void closed;
}
void checks;
