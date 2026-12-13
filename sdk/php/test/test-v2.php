<?php
declare(strict_types=1);
/* BEAT v2.2.1 PHP SDK tests: golden vectors + mock integration.
 * Run: php test/test-v2.php   (real server: test/real-v2.php) */
require __DIR__ . '/../src/BeatV2.php';

use Beat\V2\{Client, Pool, Batch, BeatV2Error};
use function Beat\V2\{encodeFrame, decodeFrame, buildExt, encodeHelloRequest,
    decodeHelloReply, parseErrorBody, parsePushBody, parseArrayBody,
    connectAuto, idempotencyKey};
use const Beat\V2\{OP_GET, OP_SET, OP_INCRBY, OP_INCR, OP_BATCH, FEATURE_BATCH};

$pass = 0;
$fail = 0;
function check(string $name, bool $cond, string $extra = ''): void
{
    global $pass, $fail;
    if ($cond) {
        $pass++;
        echo "ok - $name\n";
    } else {
        $fail++;
        echo "FAIL - $name $extra\n";
    }
}
function eq(string $name, mixed $got, mixed $want): void
{
    check($name, $got === $want,
        'got ' . var_export($got, true) . ' want ' . var_export($want, true));
}
function throws(string $name, callable $fn, ?string $codeName = null): void
{
    try {
        $fn();
        check($name, false, 'no exception');
    } catch (BeatV2Error $e) {
        check($name, $codeName === null || $e->codeName === $codeName,
            'codeName=' . var_export($e->codeName, true));
    }
}

// ---------------------------------------------------------- golden vectors
eq('golden GET', bin2hex(encodeFrame(OP_GET, 'k')), '02000100010000006b');
eq('golden SET', bin2hex(encodeFrame(OP_SET, 'k', 'v')), '03000100020000006b76');
eq('golden INCRBY -2',
    bin2hex(encodeFrame(OP_INCRBY, 'k', pack('V2', 0xFFFFFFFE, 0xFFFFFFFF))),
    '06000100090000006bfeffffffffffffff');
eq('golden HAS_ID', bin2hex(encodeFrame(OP_GET, 'k', null, false, 0x01020304)),
    '0202010001000000040302016b');
eq('golden QUIET SET', bin2hex(encodeFrame(OP_SET, 'k', 'v', true)),
    '03010100020000006b76');
$ext = buildExt(durability: 3);
eq('golden durability ext', bin2hex($ext), '060001010003');
eq('golden SET+ext', bin2hex(encodeFrame(OP_SET, 'k', 'v', false, null, $ext)),
    '03100100080000000600010100036b76');
eq('golden deadline+idem ext',
    bin2hex(buildExt(deadlineMs: 250,
        idempotencyKey: str_repeat("\xab", 16))),
    '1c00' . '020400fa000000' . '031000' . str_repeat('ab', 16));
eq('golden HELLO request', bin2hex(encodeHelloRequest()),
    '000000003b000000' . '02000200' . 'ff030000' . '00000000' .
    '00000001' . '00001000' . '00000400' . str_repeat('00', 16) .
    '020800' . bin2hex('beat-php') . '030500' . bin2hex('0.2.0'));
$helloBody = hex2bin('0200' . 'ff030000' . '00040000' . '00001000' .
    '00000001' . '10270000' . '00040000' . '00000001' . '00000400' .
    '01' . '03' . '00' . '00' . '2a00000000000000' . '005c2605');
eq('golden HELLO reply len', strlen($helloBody), 50);
$h = decodeHelloReply($helloBody);
eq('golden HELLO reply fields',
    [$h['proto'], $h['features'], $h['maxKey'], $h['maxValue'],
     $h['maxFrameBody'], $h['maxBatchOps'], $h['defaultDurability'],
     $h['maxDurability'], $h['authRequired'], $h['serverEpoch'],
     $h['idempotencyWindowMs']],
    [2, 0x3FF, 1024, 1048576, 16777216, 10000, 1, 3, false, 42, 86400000]);
$f = decodeFrame(hex2bin('02000000080000002a00000000000000'));
eq('golden INT reply', [Beat\V2\readI64($f['body']), $f['consumed']], [42, 16]);
$ef = decodeFrame(hex2bin('070000000f000000' . '0500' . '00' . '00' . '0700' .
    '02' . '0400' . '04000000' . '6e6f'));
$e = parseErrorBody($ef['body']);
eq('golden ERROR reply',
    [$e->errorCode, $e->codeName, $e->executionState, $e->maybeCommitted,
     $e->details['missingFeatures'], $e->serverMessage],
    [5, 'FEATURE', 'NOT_EXECUTED', false, 4, 'no']);
$m = parsePushBody(hex2bin('0400' . '6e657773' . '0000' .
    '0100000000000000' . '2a00000000000000' . '6869'));
eq('golden PUSH', [$m['channel'], $m['pattern'], $m['seq'], $m['epoch'],
    $m['message']], ['news', null, 1, 42, 'hi']);
eq('golden ARRAY', parseArrayBody(hex2bin('03000000' . '01' . '01000000' .
    '61' . '00' . '00000000' . '02' . '08000000' . '0300000000000000')),
    ['a', null, 3]);
$sub = encodeFrame(OP_GET, 'a') . encodeFrame(OP_INCR, 'b');
eq('golden BATCH envelope',
    bin2hex(encodeFrame(OP_BATCH, null, $sub, false, null, null, true)),
    '1704000012000000' . '020001000100000061' . '050001000100000062');
eq('codec incomplete null', decodeFrame(hex2bin('02000100')), null);
throws('codec reserved flags', fn() => decodeFrame(hex2bin('0280000000000000')));
throws('codec MORE on INT', fn() => decodeFrame(hex2bin('0204000000000000')));

// ------------------------------------------------------------- integration
function startMock(array $args = []): array
{
    $cmd = array_merge([PHP_BINARY, __DIR__ . '/mock-v2-server.php'], $args);
    $proc = proc_open($cmd, [0 => ['pipe', 'r'], 1 => ['pipe', 'w'],
        2 => ['pipe', 'w']], $pipes);
    $line = fgets($pipes[1]);
    if (!preg_match('/PORT (\d+)/', $line ?: '', $mm)) {
        throw new RuntimeException('mock did not start: ' . $line);
    }
    return [$proc, (int)$mm[1]];
}
function stopMock($proc): void
{
    proc_terminate($proc);
    proc_close($proc);
}

[$proc, $port] = startMock();
try {
    $c = Client::connect(['port' => $port]);
    eq('hello proto', $c->hello['proto'], 2);
    check('hello batch feature', (bool)($c->hello['features'] & FEATURE_BATCH));
    eq('get missing', $c->get('missing'), null);
    $bin = "\x00\x01\x02\xfa\x0a\x20\xff";
    $c->set('bin', $bin);
    eq('binary value', $c->get('bin'), $bin);
    $c->set('empty', '');
    eq('empty value != null', $c->get('empty'), '');
    eq('incr', $c->incr('n'), 1);
    eq('incrBy', $c->incrBy('n', 41), 42);
    eq('decrBy', $c->decrBy('n', 2), 40);
    eq('del', [$c->del('n'), $c->del('n')], [1, 0]);
    eq('ping echo', $c->ping('echo'), 'echo');

    eq('addSet', [$c->addSet('s', 'b'), $c->addSet('s', 'b')], [1, 0]);
    $c->addSet('s', 'a');
    $c->addSet('s', 'c');
    eq('card', $c->card('s'), 3);
    eq('hasSet', $c->hasSet('s', 'a'), true);
    $page = $c->membersPage('s', 0, 2);
    eq('members page', [$page['items'], $page['nextCursor']], [['a', 'b'], 2]);
    eq('members', $c->members('s'), ['a', 'b', 'c']);
    eq('delSet', $c->delSet('s', 'b'), 1);
    $c->setEx('temp', 60000, 'v');
    eq('setex get', $c->get('temp'), 'v');
    check('ttl range', $c->ttl('temp') > 0 && $c->ttl('temp') <= 60000);
    eq('ttl missing', $c->ttl('nope'), -2);
    eq('expire', [$c->expire('temp', 60000), $c->expire('nope', 60000)],
        [true, false]);
    throws('expire ttl 0 rejected', fn() => $c->expire('temp', 0));

    $c->hSet('h', 'f1', 'v1');
    $c->hSet('h', 'f2', 'v2');
    eq('hGet', $c->hGet('h', 'f1'), 'v1');
    eq('hGet missing', $c->hGet('h', 'zz'), null);
    eq('hLen', $c->hLen('h'), 2);
    $all = $c->hGetAll('h');
    ksort($all);
    eq('hGetAll', $all, ['f1' => 'v1', 'f2' => 'v2']);
    eq('hIncrBy', $c->hIncrBy('h', 'count', 5), 5);
    eq('hDel', $c->hDel('h', 'f2'), 1);
    eq('mSet', $c->mSet([['a', '1'], ['b', '2']]), 2);
    eq('mGet', $c->mGet(['a', 'missing', 'b']), ['1', null, '2']);
    check('scan', in_array('a', $c->scanPage('', 0, 100)['items'], true));
    check('stats', $c->stats()['keys'] >= 2);

    $r = $c->pipeline((new Batch())->set('k', 'v')->get('k')->incr('pn')
        ->get('missing'));
    eq('pipeline', $r, [[true, null], [true, 'v'], [true, 1], [true, null]]);
    $b = $c->batch((new Batch())->set('k2', 'v2')->get('k2')
        ->set('quiet-key', 'q', ['quiet' => true])->incr('pn'));
    eq('batch', $b, [[true, null], [true, 'v2'], [true, null], [true, 2]]);
    eq('quiet in batch applied', $c->get('quiet-key'), 'q');
    throws('illegal in batch',
        fn() => $c->batch([['name' => 'subscribe', 'channel' => 'x']]));

    $c->set('q', '1', ['quiet' => true]);
    eq('quiet write', $c->get('q'), '1');
    $meta = $c->set('d', 'v', ['durability' => 3, 'meta' => true]);
    eq('durability achieved', $meta['ext']['durabilityAchieved'], 3);
    $key = idempotencyKey();
    eq('idem first', $c->incrBy('ctr', 5, ['idempotencyKey' => $key]), 5);
    eq('idem deduped', $c->incrBy('ctr', 5, ['idempotencyKey' => $key]), 5);
    throws('idem conflict',
        fn() => $c->incrBy('ctr', 7, ['idempotencyKey' => $key]),
        'IDEMPOTENCY_CONFLICT');
    throws('quiet on get rejected', fn() => $c->get('q', ['quiet' => true]));
    throws('idem on mset rejected',
        fn() => $c->mSet([['a', '1']], ['idempotencyKey' => $key]));

    $sub = $c->subscribe('news');
    eq('publish count', $c->publish('news', 'hello'), 1);
    $msg = $sub->poll(2.0);
    eq('push', [$msg['channel'], $msg['message'], $msg['seq'], $msg['gap']],
        ['news', 'hello', 1, false]);
    eq('reply demux after push', $c->get('x'), null);
    $psub = $c->pSubscribe('ev*');
    $c->publish('events', 'e1');
    eq('pattern push', $psub->poll(2.0)['pattern'], 'ev*');
    eq('channels', $c->channels('n*'), ['news']);
    $sub->close();
    $psub->close();
    eq('publish after unsub', $c->publish('news', 'after'), 0);

    throws('value too large', fn() => $c->set('k', str_repeat('x', 1048577)));
    throws('key too large', fn() => $c->set(str_repeat('x', 1025), 'v'));
    throws('push too large',
        fn() => $c->publish('ch', str_repeat('x', 262145)));
    $c->set('max', str_repeat("\x07", 1048576));
    eq('1MB value', strlen($c->get('max')), 1048576);

    $r = $c->get('k', ['id' => 777, 'meta' => true]);
    eq('correlation id', [$r['value'], $r['id']], ['v', 777]);

    $sub2 = $c->subscribe('news');
    $c->reconnect();
    eq('reconnect publish', $c->publish('news', 'after-reconnect'), 1);
    eq('reconnect resub push', $sub2->poll(2.0)['message'], 'after-reconnect');
    $c->close();

    $pool = Pool::create(['port' => $port, 'size' => 4]);
    for ($i = 0; $i < 64; $i++) $pool->set("k$i", "v$i");
    $vals = [];
    for ($i = 0; $i < 64; $i++) $vals[] = $pool->get("k$i");
    eq('pool ops', $vals, array_map(fn($i) => "v$i", range(0, 63)));
    $b100 = new Batch();
    for ($i = 0; $i < 100; $i++) $b100->incr('pipe-ctr');
    eq('pipeline-100', $pool->pipeline($b100)[99], [true, 100]);
    $batches = [];
    for ($i = 0; $i < 4; $i++) {
        $bb = new Batch();
        for ($j = 0; $j < 25; $j++) $bb->incr("conc-$i");
        $batches[] = $bb;
    }
    $conc = $pool->runConcurrent($batches);
    eq('runConcurrent', array_map(fn($r) => $r[24], $conc),
        [[true, 25], [true, 25], [true, 25], [true, 25]]);
    $pool->close();
} finally {
    stopMock($proc);
}

[$proc, $port] = startMock(['--max-frame-body', '64']);
try {
    $c = Client::connect(['port' => $port]);
    $c->set('big', str_repeat('x', 40));
    $b = $c->batch((new Batch())->get('big')->get('big')->get('big'));
    eq('batch MORE count', count($b), 3);
    check('batch MORE values',
        array_reduce($b, fn($ok, $r) => $ok && $r[0] && strlen($r[1]) === 40, true));
    $c->close();
} finally {
    stopMock($proc);
}

[$proc, $port] = startMock(['--features', '2']); // PUSH_SAME_CONN only
try {
    $c = Client::connect(['port' => $port]);
    $c->set('k', 'v');
    throws('feature quiet', fn() => $c->set('k', 'v', ['quiet' => true]),
        'FEATURE');
    throws('feature batch', fn() => $c->batch((new Batch())->get('k')),
        'FEATURE');
    throws('feature hash', fn() => $c->hSet('h', 'f', 'v'), 'FEATURE');
    $c->close();
} finally {
    stopMock($proc);
}

[$proc, $port] = startMock(['--auth', 's3cret']);
try {
    throws('auth plaintext refused',
        fn() => Client::connect(['port' => $port, 'authToken' => 's3cret']));
    $c = Client::connect(['port' => $port, 'authToken' => 's3cret',
        'allowInsecureAuth' => true]);
    $c->set('k', 'v');
    eq('auth ok get', $c->get('k'), 'v');
    $c->close();
    throws('auth wrong token',
        fn() => Client::connect(['port' => $port, 'authToken' => 'wrong',
            'allowInsecureAuth' => true]), 'UNAUTHENTICATED');
} finally {
    stopMock($proc);
}

[$proc, $port] = startMock(['--mode', 'v1']);
try {
    throws('v2 vs v1 server fails',
        fn() => Client::connect(['port' => $port, 'helloTimeout' => 0.3]));
    $c = connectAuto(['port' => $port, 'helloTimeout' => 0.3,
        'allowV1Fallback' => true]);
    check('fallback is v1 client', $c instanceof Beat\Client);
    $c->set('k', 'v');
    eq('fallback get', $c->get('k'), 'v');
    $c->close();
    throws('no fallback without opt-in',
        fn() => connectAuto(['port' => $port, 'helloTimeout' => 0.3]));
} finally {
    stopMock($proc);
}

echo "\n$pass passed, $fail failed\n";
exit($fail === 0 ? 0 : 1);
