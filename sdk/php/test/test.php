<?php
declare(strict_types=1);
/*
 * Integration tests against the real BEAT server.
 *   BEAT_ADDR=127.0.0.1:5555 php test/test.php
 * Optional mTLS: BEAT_TLS_ADDR + BEAT_TLS_CA/CERT/KEY.
 * No PHPUnit: zero dependencies, exits nonzero on any failure.
 */
require __DIR__ . '/../src/Beat.php';

use Beat\Client;
use Beat\Pool;
use Beat\Batch;
use Beat\Subscription;
use Beat\BeatError;
use Beat\ServerError;

$addr = getenv('BEAT_ADDR') ?: '127.0.0.1:5555';
$pass = 0;
$fail = 0;
$uniq = 'php' . getmypid() . 'x' . random_int(1000, 9999);

function check(string $name, bool $cond, mixed $extra = null): void
{
    global $pass, $fail;
    if ($cond) {
        $pass++;
        echo "ok   $name\n";
    } else {
        $fail++;
        echo "FAIL $name" . ($extra !== null ? ' — ' . var_export($extra, true) : '') . "\n";
    }
}

function expectKind(string $name, string $kind, callable $fn): void
{
    try {
        $fn();
        check($name, false, 'no exception');
    } catch (BeatError $e) {
        check($name, $e->kind === $kind, $e->kind . ': ' . $e->getMessage());
    }
}

$c = Client::connect(['addr' => $addr, 'timeoutMs' => 5000]);
check('ping', $c->ping() === true);
$c->set("$uniq:greeting", 'hello');
check('get hit', $c->get("$uniq:greeting") === 'hello');
check('get miss null', $c->get("$uniq:missing") === null);
check('del existing', $c->del("$uniq:greeting") === true);
check('del missing', $c->del("$uniq:greeting") === false);

$big = str_repeat('v', 4096);
$c->set("$uniq:big", $big);
check('4096-byte value', $c->get("$uniq:big") === $big);
expectKind('4097-byte value invalid_token', 'invalid_token',
    fn() => $c->set("$uniq:big", str_repeat('v', 4097)));
expectKind('space in key invalid_token', 'invalid_token', fn() => $c->get('bad key'));
expectKind('empty key invalid_token', 'invalid_token', fn() => $c->get(''));
expectKind('257-byte key invalid_token', 'invalid_token',
    fn() => $c->get(str_repeat('k', 257)));
check('usable after invalid_token', $c->ping() === true);

check('incr', $c->incr("$uniq:counter") === 1);
check('incr again', $c->incr("$uniq:counter") === 2);
check('incrBy', $c->incrBy("$uniq:counter", 10) === 12);
check('incrBy negative', $c->incrBy("$uniq:counter", -5) === 7);
check('decr', $c->decr("$uniq:counter") === 6);
check('decr delta', $c->decr("$uniq:counter", 6) === 0);

$c->addSet("$uniq:tags", 'b');
$c->addSet("$uniq:tags", 'a');
check('hasSet true', $c->hasSet("$uniq:tags", 'a') === true);
check('hasSet false', $c->hasSet("$uniq:tags", 'z') === false);
check('card', $c->card("$uniq:tags") === 2);
check('members sorted', $c->members("$uniq:tags") === ['a', 'b']);
check('members empty', $c->members("$uniq:noset") === []);
check('delSet existing', $c->delSet("$uniq:tags", 'a') === true);
check('delSet missing', $c->delSet("$uniq:tags", 'a') === false);
check('card after delSet', $c->card("$uniq:tags") === 1);

$c->set("$uniq:exp", 'x');
check('ttl no expiry -1', $c->ttl("$uniq:exp") === -1);
check('expire existing', $c->expire("$uniq:exp", 60) === true);
$ttl = $c->ttl("$uniq:exp");
check('ttl in range', $ttl > 0 && $ttl <= 60, $ttl);
check('expire missing false', $c->expire("$uniq:nope", 60) === false);
check('ttl missing -2', $c->ttl("$uniq:nope") === -2);
check('expire 0 deletes', $c->expire("$uniq:exp", 0) === true
    && $c->get("$uniq:exp") === null);

check('command generic', $c->command('PING') === 'PONG');
try {
    $c->command('NOSUCHCMD');
    check('server error kind', false, 'no exception');
} catch (ServerError $e) {
    check('server error kind', $e->kind === 'server' && $e->serverMessage !== '',
        $e->serverMessage);
}
check('usable after server error', $c->ping() === true);

$results = $c->pipeline([
    Beat\setCmd("$uniq:p", '1'),
    Beat\getCmd("$uniq:p"),
    Beat\cmd('NOSUCHCMD'),
    Beat\incrCmd("$uniq:pc"),
]);
check('pipeline count', count($results) === 4);
check('pipeline set ok', $results[0]['ok'] === true);
check('pipeline get value', ($results[1]['value'] ?? null) === '1');
check('pipeline server error isolated',
    $results[2]['ok'] === false && $results[2]['error']->kind === 'server');
check('pipeline continues after error', ($results[3]['value'] ?? null) === 1);

$batch = (new Batch())->set("$uniq:b", 'v')->get("$uniq:b")->members("$uniq:tags");
$r1 = $c->pipelineBatch($batch);
$r2 = $c->pipelineBatch($batch);
check('batch results', $r1[1]['value'] === 'v' && $r2[1]['value'] === 'v'
    && $r1[2]['value'] === ['b'], $r1);

expectKind('pipeline invalid token sends nothing', 'invalid_token',
    function () use ($c, $uniq) {
        $c->pipeline([Beat\setCmd("$uniq:never", 'x'), Beat\getCmd('bad key')]);
    });
check('pipeline invalid: first cmd not sent', $c->get("$uniq:never") === null);

$chan = "$uniq:chan";
$sub = Subscription::connect(['addr' => $addr, 'timeoutMs' => 5000], $chan);
$n = $c->publish($chan, 'hello-sub');
check('publish receiver count >= 1', $n >= 1, $n);
$msg = $sub->poll(5000);
check('subscribe delivery', $msg !== null && $msg['channel'] === $chan
    && $msg['message'] === 'hello-sub', $msg);
check('poll timeout null', $sub->poll(200) === null);
$sub->close();
check('publish no subscribers', $c->publish("$uniq:empty-chan", 'x') === 0);

$pool = new Pool(['addr' => $addr, 'timeoutMs' => 5000, 'size' => 2]);
$a = $pool->tryAcquire();
$b = $pool->tryAcquire();
expectKind('pool exhausted', 'pool_exhausted', fn() => $pool->tryAcquire());
$pool->release($a);
check('pool do', $pool->do(fn(Client $cl) => $cl->ping()) === true);
$pool->release($b);
$pool->close();
expectKind('pool closed', 'closed', fn() => $pool->tryAcquire());

$pool2 = new Pool(['addr' => $addr, 'timeoutMs' => 5000, 'size' => 8]);
$batches = [];
for ($i = 0; $i < 16; $i++) {
    $batches[] = (new Batch())->set("$uniq:c$i", "v$i")->get("$uniq:c$i")
        ->incr("$uniq:cc$i");
}
$conc = $pool2->runConcurrent($batches, 10000);
$concOk = count($conc) === 16;
foreach ($conc as $i => $res) {
    $concOk = $concOk && $res[1]['value'] === "v$i" && $res[2]['value'] === 1;
}
check('runConcurrent 16 batches / pool 8', $concOk);
$pool2->close();

$c->close();
expectKind('closed client op', 'closed', fn() => $c->ping());
$c->reconnect(['maxAttempts' => 3, 'initialMs' => 10]);
check('reconnect works', $c->ping() === true);
$c->close();

expectKind('connect refused io', 'io',
    fn() => Client::connect(['addr' => '127.0.0.1:1', 'timeoutMs' => 1000]));
check('dialRetryable io', Beat\dialRetryable(new BeatError('io', 'x')) === true);
check('dialRetryable server false', Beat\dialRetryable(new ServerError('x')) === false);
check('kind ok', Beat\kind(null) === 'ok');

$listener = @stream_socket_server('tcp://127.0.0.1:0', $errno, $errstr);
if ($listener !== false) {
    $name = stream_socket_get_name($listener, false);
    $slow = Client::connect(['addr' => $name, 'timeoutMs' => 300]);
    $held = @stream_socket_accept($listener, 2);
    $t0 = microtime(true);
    expectKind('op timeout kind', 'timeout', fn() => $slow->ping());
    check('timeout bounded', microtime(true) - $t0 < 3.0);
    check('timeout breaks client', $slow->isBroken());
    if ($held) fclose($held);
    fclose($listener);
} else {
    echo "skip timeout test (no listener)\n";
}

$cs = Client::connect(['addr' => $addr, 'timeoutMs' => 5000, 'noFastPath' => true]);
$cs->set("$uniq:stream", 's');
check('stream transport get', $cs->get("$uniq:stream") === 's');
$cs->close();

$tlsAddr = getenv('BEAT_TLS_ADDR');
if ($tlsAddr) {
    $tls = [
        'ca' => getenv('BEAT_TLS_CA') ?: null,
        'cert' => getenv('BEAT_TLS_CERT') ?: null,
        'key' => getenv('BEAT_TLS_KEY') ?: null,
    ];
    $ct = Client::connect(['addr' => $tlsAddr, 'timeoutMs' => 5000, 'tls' => $tls]);
    check('mTLS ping', $ct->ping() === true);
    $ct->set("$uniq:tls", 'secure');
    check('mTLS get', $ct->get("$uniq:tls") === 'secure');
    $ct->close();
    $noCertBlocked = false;
    try {
        $cn = Client::connect(['addr' => $tlsAddr, 'timeoutMs' => 5000,
            'tls' => ['ca' => $tls['ca']]]);
        $cn->ping();
        $cn->close();
    } catch (BeatError) {
        $noCertBlocked = true;
    }
    check('mTLS no-cert blocked', $noCertBlocked);
} else {
    echo "skip mTLS (BEAT_TLS_ADDR not set)\n";
}

echo "\n$pass passed, $fail failed\n";
exit($fail === 0 ? 0 : 1);
