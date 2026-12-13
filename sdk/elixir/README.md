# Beat Elixir SDK

Thin, idiomatic Elixir wrapper over the Erlang SDK in
[`sdk/erlang`](../erlang) (`:beat` / `:beat_pool`) — zero Hex
dependencies, same semantics as Go/JS/Erlang: no hidden retries,
reconnect redials only and never replays a write, typed errors.
Design: [`docs/sdk.md`](../../docs/sdk.md).

The Mix project compiles `../erlang/src` as part of the app
(`erlc_paths`), so it is self-contained in this repo layout. To use
it elsewhere, vendor both `sdk/elixir` and `sdk/erlang` keeping
that relative layout, or depend on the Erlang app and copy
`lib/beat.ex`.

```elixir
{:ok, c} = Beat.connect(host: "127.0.0.1", port: 5555, timeout: 5_000)
:ok = Beat.set(c, "greeting", "hello")
{:ok, "hello"} = Beat.get(c, "greeting")        # {:ok, nil} = missing
{:ok, n} = Beat.incr(c, "visits")
{:ok, [:ok, {:ok, "1"}]} =
  Beat.pipeline(c, [{:set, "a", "1"}, {:get, "a"}])
:ok = Beat.close(c)

{:ok, pool} = Beat.Pool.start_link(host: "127.0.0.1", port: 5555, size: 16)
:ok = Beat.Pool.with_client(pool, &Beat.ping/1)
```

## API

- `Beat.connect/1`, `connect_retry/1,2`, `reconnect/1,2`, `close/1`,
  `closed?/1`
- Ops: `ping/get/set/del/incr/incrby/decr/addset/hasset/delset/
  card/members/expire/ttl/publish` → `:ok | {:ok, v} | {:error, _}`
- `Beat.command/3` — any protocol verb, generic reply parse
- `Beat.pipeline/2` — one write, N replies in order; invalid token
  anywhere sends nothing; partial failure fills the rest with the
  error
- Pub/sub: `Beat.subscribe_conn(opts, chan, pid \\ self())` forwards
  `{:beat_msg, chan, msg}` (stop with `send(sub, :beat_close)`);
  same-connection `Beat.subscribe/2` + `Beat.recv_msg/2`
- `Beat.Pool` — `start_link/1`, `with_client/2,3`, `checkout/2`,
  `try_checkout/1`, `checkin/3`, `stats/1`
- mTLS: `Beat.connect(tls: [cacertfile: ..., certfile: ...,
  keyfile: ..., server_name: ...])` — verify peer + hostname by
  default, TLS ≥ 1.2
- Errors: `{:error, {:invalid_token, _} | {:server, msg} | {:io, _} |
  :timeout | :closed | {:protocol, _} | {:tls, _} | :pool_exhausted}`;
  `Beat.kind/1`, `Beat.dial_retryable?/1`

One connection per client, driven directly by the calling process
(no GenServer hop per operation); the pool bounds connections for
concurrent callers. Tokens 1–256 printable ASCII bytes, values
1–4096, validated client-side.

## Test / bench

```sh
BEAT_ADDR=127.0.0.1:5555 mix test        # real-server integration
BEAT_ADDR=127.0.0.1:5555 mix run bench/bench.exs   # wrapper-overhead smoke
```

The full paired raw-vs-SDK and concurrent-ramp harness lives in
[`sdk/erlang/bench`](../erlang/bench) — Elixir calls the same
Erlang core, so those numbers are the SDK numbers; the Elixir
bench only checks the wrapper adds no measurable overhead.

## Protocol v2.2.1 (`Beat.V2` / `Beat.V2.Pool`)

Binary framing per the v2.2.1 spec: 8-byte header
(`HAS_ID`/`HAS_EXT`/`QUIET`/`BATCH`/`PUSH`), HELLO negotiation
(40-byte request / 50-byte reply, directional limits, feature
intersection), extension TLVs (durability L0-L3, deadline,
idempotency key, trace id), structured errors carrying
`execution_state` (`NOT_EXECUTED` / `MAYBE_COMMITTED` /
`EXECUTED_PARTIAL` / `EXECUTED_FAILED`). Mutations are never
auto-retried. BATCH is an envelope with per-op results in place,
**not** a transaction. AUTH is refused over plaintext by default.
v1 fallback happens only when explicitly enabled, never silently
and never with an auth token. No spec-v2.2.1 server exists on
`origin/main` yet: tests/bench run against a spec-faithful mock
plus v1-fallback mocks; real-server proof is pending the server.
Repeated identical hot ops (get/set/incr/del/publish, pipeline and
batch command lists) reuse prepared frames/wire and decode simple
replies in place; anything else takes the generic spec path.

`Beat.V2` wraps the Erlang `beat_v2` core (compiled in via
`erlc_paths`); missing keys read as `nil`. Client state is
process-affine: drive a handle from the process that connected or
checked it out — a push reader Task must own its subscription
connection.

```elixir
{:ok, c} = Beat.V2.connect(host: "127.0.0.1", port: 5555, fallback_v1: true)
{:ok, :ok} = Beat.V2.set(c, "greeting", "hello")
{:ok, v} = Beat.V2.get(c, "greeting")
{:ok, results} = Beat.V2.batch(c, [{:set, "a", "1"}, {:get, "a"}, {:incr, "visits"}])
```

Tests: `mix test test/beat_v2_test.exs` (mock; real server via
`BEAT_V2_ADDR=host:port`). Bench vs raw (10 workloads):
`BENCH_OPS=10000 mix run bench/bench_v2.exs` — see
`bench/RESULTS-v2.md`.
