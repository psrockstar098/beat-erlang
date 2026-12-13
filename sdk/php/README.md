# BEAT PHP SDK

Zero-dependency client for PHP ≥ 8.1, in lockstep with
[`sdk/go`](../go), [`sdk/c`](../c) and [`sdk/js`](../js)
(design: [`docs/sdk.md`](../../docs/sdk.md)). One connection per
`Client`; use `Pool` to bound connections and
`Pool::runConcurrent()` for select-driven fan-out in one process.
No hidden retries: a failed write may or may not have applied;
reconnect is explicit and retries dialing only, never an operation.

```php
require 'src/Beat.php'; // or Composer: beat/beat-php

use Beat\Client;
use Beat\Pool;
use Beat\Batch;

$c = Client::connect(['addr' => '127.0.0.1:5555', 'timeoutMs' => 5000]);
$c->set('greeting', 'hello');
$v = $c->get('greeting');        // 'hello' | null
$total = $c->incr('visits');     // int
$results = $c->pipelineBatch(
    (new Batch())->set('a', '1')->get('a')->incr('visits'));
// [['ok'=>true,'value'=>'OK'], ['ok'=>true,'value'=>'1'], ['ok'=>true,'value'=>2]]
$c->close();

$pool = new Pool(['addr' => '127.0.0.1:5555', 'size' => 16]);
$pool->do(fn(Client $client) => $client->set('k', 'v'));
$pool->close();
```

## API parity with Go/C/JS

| Pattern | PHP |
|---|---|
| Connect | `Client::connect(['addr' \| 'host','port','timeoutMs','tls','persistent','noFastPath'])` |
| Ops | `ping/get/set/del/incr/addSet/hasSet` (`get` → `?string`) + `incrBy/decr/delSet/card/members/expire/ttl/publish`, generic `command(name, ...args)` |
| Pool | `new Pool([...,'size','prewarm','pingOnAcquire'])`, `do(fn)`, `acquire(waitMs)/release`, `tryAcquire` → `pool_exhausted`, `runConcurrent(Batch[])` |
| Reconnect | `Client::connectWithBackoff(opts, Beat\defaultBackoff())`, `$client->reconnect()` — dial-only, never replays writes |
| Deadlines | `timeoutMs` bounds connect + each op; a timeout/protocol/IO failure closes the client (reply stream desync) — `reconnect()` or release to pool |
| Pipeline | `pipeline([Beat\setCmd(...), ...])`, reusable `Batch` + `pipelineBatch`; invalid token anywhere ⇒ nothing sent; per-command `['ok'=>bool,'value'\|'error']` |
| mTLS | `connect(['tls' => ['ca'=>file,'cert'=>file,'key'=>file,'serverName'=>s]])` for a server started with `--tls-cert/--tls-key/--tls-ca` |
| Errors | `BeatError->kind`: `invalid_token`, `server` (`ServerError->serverMessage`), `io`, `timeout`, `closed`, `protocol`, `pool_exhausted`, `tls`; classify with `Beat\kind($e)`, redial with `Beat\dialRetryable($e)` |

Tokens (key/member/channel): printable ASCII `0x21..0x7e`, 1–256
bytes; values (`SET` value, `PUBLISH` message) 1–4096 bytes.
Validated client-side before sending. Counters are PHP ints
(signed 64-bit on 64-bit builds).

Pub/sub uses a dedicated connection (pushes would desync a
request/response client):

```php
use Beat\Subscription;
$sub = Subscription::connect(['addr' => $addr], 'news');
$c->publish('news', 'hello');   // -> receiver count
$msg = $sub->poll(5000);        // ['channel'=>'news','message'=>'hello'] | null
$sub->close();                  // no UNSUBSCRIBE in protocol
```

## PHP-specific notes

- **Fast path**: plain TCP with ext-sockets uses direct
  `socket_write`/`socket_read` + `TCP_NODELAY`, a prepared-line
  cache (repeated commands skip validation/building), a
  prepared-payload cache on `Batch`, and buffered single-scan reply
  parsing. TLS/mTLS, IPv6 hosts, `'persistent' => true` (FPM
  connection reuse) and `'noFastPath' => true` use PHP streams
  (`stream_socket_client`, ssl context, TLS ≥ 1.2, peer + hostname
  verification on by default). Same API and errors either way.
- **Concurrency**: PHP is single-threaded per process. `Pool`
  bounds connections for Fiber-based servers (`acquire()` suspends
  the current Fiber while waiting) and `runConcurrent()` keeps one
  batch per connection in flight via `select`. PHP's `select`
  caps at `FD_SETSIZE` (1024) fds per process — for more
  connections, run more processes (FPM workers, CLI forks).
- In classic PHP-FPM, `'persistent' => true` reuses the connection
  across requests in a worker; don't combine it with `Pool`.

## Test

```sh
BEAT_ADDR=127.0.0.1:5555 php test/test.php
BEAT_TLS_ADDR=127.0.0.1:5556 BEAT_TLS_CA=ca.pem \
  BEAT_TLS_CERT=client.pem BEAT_TLS_KEY=client-key.pem \
  BEAT_ADDR=127.0.0.1:5555 php test/test.php   # + mTLS
```

## Benchmark

Raw PHP (competent hand-written `stream_socket_client` + prebuilt
lines + `fwrite`/`fgets`) vs SDK, same server, paired interleaved
bursts: `php bench/bench.php`. Connection ramp (forked workers,
raw vs SDK): `php bench/ramp.php`. Results: `bench/RESULTS.md`.
