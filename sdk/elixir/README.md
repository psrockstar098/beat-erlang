# Beat Elixir SDK

Thin, idiomatic Elixir wrapper over the Erlang SDK in
[`sdk/erlang`](../erlang) (`:beat` / `:beat_pool`) — zero Hex
dependencies, same semantics as Go/C/JS/Erlang: no hidden retries,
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
