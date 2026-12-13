# Beat Erlang SDK

Zero-dependency client for Erlang/OTP (only `gen_tcp` / `ssl` from
OTP), in lockstep with [`sdk/go`](../go) and
[`sdk/js`](../js) — design: [`docs/sdk.md`](../../docs/sdk.md),
wire spec: [`docs/protocol.md`](../../docs/protocol.md).
Elixir wrapper: [`sdk/elixir`](../elixir).

One connection per client handle, driven **directly by the calling
process** — there is no `gen_server` hop per operation, so a call
costs the same send/recv a hand-written `gen_tcp` client pays.
Use `beat_pool` to bound connections for concurrent callers.
No hidden retries: a failed write may or may not have applied;
reconnect is explicit and redials only, never replays an operation.

```erlang
{ok, C} = beat:connect(#{host => "127.0.0.1", port => 5555,
                         timeout => 5000}),
ok = beat:set(C, <<"greeting">>, <<"hello">>),
{ok, <<"hello">>} = beat:get(C, <<"greeting">>),   %% {ok, undefined} = missing
{ok, N} = beat:incr(C, <<"visits">>),
{ok, [ok, {ok, <<"1">>}]} =
    beat:pipeline(C, [{set, <<"a">>, <<"1">>}, {get, <<"a">>}]),
ok = beat:close(C),

{ok, Pool} = beat_pool:start_link(#{host => "127.0.0.1", port => 5555,
                                    size => 16}),
ok = beat_pool:with_client(Pool, fun(P) -> beat:ping(P) end).
```

Build with plain `erlc` (`make`), or drop `src/` into a rebar3
project (`rebar.config` included, zero deps).

## API parity with Go/JS

| Pattern | Erlang |
|---|---|
| Connect | `beat:connect(#{host, port, timeout, tls})`, `beat:connect(Host, Port)` |
| Ops | `ping/get/set/del/incr/incrby/decr/addset/hasset/delset/card/members/expire/ttl/publish` → `ok \| {ok, V} \| {error, _}`; `get` missing → `{ok, undefined}` |
| Generic | `beat:command(C, Name, Args)` — any verb, generic `+`/`$`/`:`/`*` parse |
| Pipeline | `beat:pipeline(C, [{set,K,V}, {get,K}, ...])` — one write, N replies in order; invalid token anywhere sends nothing; partial failure fills the rest with the error |
| Pool | `beat_pool:start_link(#{size, prewarm, ping_on_acquire, ...})`, `checkout/1,2` (`nowait` → `{error, pool_exhausted}`, ms → `{error, timeout}`), `checkin/2,3` (`broken` discards), `with_client/2,3`, `stats/1`. FIFO waiters, borrower-death reclaim |
| Reconnect | `beat:connect_retry(Opts[, Backoff])`, `beat:reconnect(C[, Backoff])` — dial-only, never replays writes. Default: 5 attempts, 100 ms doubling to 5 s, ±25% jitter |
| Deadlines | `timeout` option bounds connect and each operation (deadline, not per-byte). A timeout/IO/protocol failure closes the handle (reply stream can no longer be trusted in sync) |
| mTLS | `tls => #{cacertfile, certfile, keyfile, server_name, insecure_skip_verify}` — verify peer + hostname/SNI by default, TLS ≥ 1.2 |
| Errors | `{error, {invalid_token,_} \| {server,Msg} \| {io,_} \| timeout \| closed \| {protocol,_} \| {tls,_} \| pool_exhausted}`; classify with `beat:kind/1`, redial decision with `beat:dial_retryable/1` |

Tokens (key/member/channel): printable ASCII `0x21..0x7e`, 1–256
bytes; values (`SET` value, `PUBLISH` message) 1–4096 bytes.
Validated client-side before sending. Keys/values accept binaries
or strings; replies are binaries.

A client handle must be used by one process at a time (the pool
enforces exclusive checkout). If you hand a handle to another
process yourself, transfer the socket with
`beat:controlling_process/2` and the read-buffer state with
`beat:detach/1` + `beat:attach/2`, exactly as the pool does.

## Pub/sub

Dedicated connection (pushes would desync a request/response
client): `beat:subscribe_conn(Opts, Chan[, Pid])` spawns a receiver
that forwards `{beat_msg, Chan, Msg}`; stop it by sending it the
atom `beat_close`. Same-connection use is also supported:
`beat:subscribe(C, Chan)` then `beat:recv_msg(C[, Timeout])` —
deliveries that interleave with normal replies are stashed and
handed out in order. A `recv_msg` timeout does not close the
connection (no request is outstanding).

## Performance shape

- Caller-process socket, `TCP_NODELAY`, 128 KiB socket buffers,
  iolist sends (no binary concatenation on the build path).
- Prepared-line cache: the last command / pipeline shape is kept
  built+validated; repeats skip validation and building.
- Single-scan binary reply parser; pipeline replies are parsed
  straight out of the receive buffer.
- Pool checkout/checkin is the only `gen_server` contact;
  operations run in the borrower.

Benchmark vs competent hand-written raw `gen_tcp` (prebuilt lines,
buffered recv, prefix/newline-count check), paired interleaved
bursts against the real Zig server: `make bench` (paired) and
`make bench-ramp` (concurrent workers). Numbers from the
2026-12-13 run are in the section below; the box was shared with
other lanes (load 20–59 on a 1.5-CPU quota), so compare raw vs SDK
within the run, not absolute ops/s.

### Paired raw vs SDK (2026-12-13, real Zig server, --no-wal)

30 rounds x 200-op bursts, alternating order, same connection per
side. SDK overhead % (negative = SDK faster), two consecutive runs.
Load on the shared box was 6-15 (1.5-CPU quota, other lanes
ramping), so absolute ops/s are depressed and rows swing; the
honest read is parity within noise, SDK ahead on 7/12 then 4/12.

| Workload | Run 1 raw | Run 1 SDK | Run 1 % | Run 2 raw | Run 2 SDK | Run 2 % |
|---|---:|---:|---:|---:|---:|---:|
| ping | 4473 | 3808 | +17.4% | 1735 | 1563 | +11.0% |
| get_hit | 1486 | 1546 | -3.9% | 2034 | 1838 | +10.7% |
| get_miss | 1503 | 1559 | -3.6% | 2191 | 2156 | +1.6% |
| set | 2565 | 2253 | +13.8% | 4165 | 4001 | +4.1% |
| del_pair | 2080 | 2404 | -13.5% | 1345 | 1462 | -8.0% |
| incr_same | 3547 | 2598 | +36.5% | 1501 | 1238 | +21.3% |
| incr_distinct | 1649 | 2334 | -29.3% | 1610 | 1913 | -15.8% |
| addset | 859 | 847 | +1.3% | 528 | 512 | +3.1% |
| hasset | 2741 | 2211 | +24.0% | 3663 | 3786 | -3.2% |
| mixed | 1221 | 1437 | -15.0% | 1514 | 1476 | +2.6% |
| pipe10 | 16550 | 17894 | -7.5% | 18092 | 14416 | +25.5% |
| pipe100 | 100969 | 134536 | -25.0% | 80917 | 67537 | +19.8% |

Optimization pass that produced these: prepared-line cache,
caller-process socket (no gen_server hop), iolist sends, fast
reply clauses (+PONG/+OK/:1/:0/$-1), closure-free parser,
pipeline parsed straight from the receive buffer (pdict touched
once per pipeline, not per reply). Before that pass pipe100 was
+68% overhead; after, -25%/+20% across the two noisy runs.

### Concurrent ramp (2026-12-13)

N worker processes, own connection each, mixed SET/GET/INCR
single ops (50/worker, 30 at 1800), same Zig server. Both sides
held every level with zero errors. Latency is CPU-starvation
queueing on the shared box, not client overhead. SDK memory per
connection is leaner than raw from 500 up.

| Conns | Side | Held | Errors | Ops/s | p50 | p99 | Client mem MB | B/conn |
|---:|---|---:|---:|---:|---|---|---:|---:|
| 100 | raw | 100 | 0 | 8963 | 4.7ms | 37.5ms | 30.2 | 4816 |
| 100 | sdk | 100 | 0 | 8135 | 9.1ms | 39.1ms | 32.5 | 6345 |
| 500 | raw | 500 | 0 | 12343 | 34.3ms | 110.5ms | 38.7 | 11919 |
| 500 | sdk | 500 | 0 | 12506 | 34.5ms | 98.2ms | 41.8 | 8252 |
| 1000 | raw | 1000 | 0 | 11916 | 64.0ms | 241.3ms | 48.5 | 10898 |
| 1000 | sdk | 1000 | 0 | 10772 | 77.1ms | 257.8ms | 46.6 | 7987 |
| 1500 | raw | 1500 | 0 | 10809 | 105.2ms | 353.5ms | 55.0 | 9288 |
| 1500 | sdk | 1500 | 0 | 7604 | 163.7ms | 481.8ms | 55.7 | 6943 |
| 1800 | raw | 1800 | 0 | 9119 | 124.5ms | 401.7ms | 47.7 | 10416 |
| 1800 | sdk | 1800 | 0 | 9545 | 155.4ms | 384.3ms | 57.3 | 7799 |

50k ceiling on this box: the hard fd limit is 4096 and client +
server share the box, so ~1800 is the feasible ramp here
(1800 client fds + 1800 server fds). At the measured ~7.8 KB/conn
client-side, 50k SDK connections extrapolate to ~390 MB client
memory plus process/port headroom (+P/+Q flags in the bench
command) -- that needs a raised ulimit and separate client/server
hosts to prove, not more client code. Re-measure on a quiet box
before quoting absolute numbers.


## Test

```sh
make test                                   # starts ../../zig server if built
BEAT_ADDR=127.0.0.1:5555 make test          # real server
BEAT_TLS_ADDR=127.0.0.1:5556 BEAT_TLS_CA=ca.crt \
BEAT_TLS_CERT=client.crt BEAT_TLS_KEY=client.key \
BEAT_ADDR=127.0.0.1:5555 make test          # + mTLS
```

15 eunit integration cases: all commands, namespaces, 4096-byte
values, pipeline partial failure, validation, server errors,
pub/sub (dedicated + same-connection), pool (exhaustion, timeout,
broken discard, ping-on-acquire, 20 concurrent borrowers),
reconnect, closed-handle, mTLS (incl. no-cert rejection).

## Protocol v2.2.1 (`beat_v2` / `beat_v2_pool`)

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

Client state lives in the owning process dictionary: a client
handle is process-affine (drive it from the process that connected
or checked it out; `detach/1`+`attach/2` hand it over, which is
what the pool does — prepared frames travel with the detached
state). A push reader must own its subscription connection.

```erlang
{ok, C} = beat_v2:connect(#{host => "127.0.0.1", port => 5555,
                              fallback_v1 => true}),
{ok, ok} = beat_v2:set(C, <<"greeting">>, <<"hello">>),
{ok, V} = beat_v2:get(C, <<"greeting">>),
{ok, Results} = beat_v2:batch(C, [{set, <<"a">>, <<"1">>},
                                    {get, <<"a">>},
                                    {incr, <<"visits">>}]).
```

Errors are `{error, {server, Code, ExecState, Retryable, Msg}}`
style tuples; see `beat_v2` module docs.

Tests: `make test-v2` (golden vectors + mock eunit; real server
via `BEAT_V2_ADDR=host:port`). Bench vs raw (10 workloads):
`make bench-v2` — see `bench/RESULTS-v2.md`.
