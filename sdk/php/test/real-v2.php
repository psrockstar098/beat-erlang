<?php
declare(strict_types=1);
/* Real-server v2.2.1 check. BEAT_ADDR=127.0.0.1:5555 php test/real-v2.php
 * Exit 0 PASS, 2 server does not speak spec v2.2.1 HELLO, 1 other failure. */
require __DIR__ . '/../src/BeatV2.php';

use Beat\V2\{Client, Batch, BeatV2Error};

$addr = getenv('BEAT_ADDR') ?: '127.0.0.1:5555';
try {
    $c = Client::connect(['addr' => $addr, 'helloTimeout' => 2.0]);
    echo 'HELLO ok: ' . json_encode($c->hello) . "\n";
    $c->set('real-v2-k', 'v');
    echo 'get: ' . $c->get('real-v2-k') . "\n";
    echo 'incr: ' . $c->incr('real-v2-ctr') . "\n";
    echo 'batch: ' . json_encode(
        $c->batch((new Batch())->get('real-v2-k')->incr('real-v2-ctr'))) . "\n";
    $sub = $c->subscribe('real-v2-news');
    echo 'publish: ' . $c->publish('real-v2-news', 'hi') . "\n";
    echo 'push: ' . json_encode($sub->poll(2.0)) . "\n";
    $sub->close();
    $c->close();
    echo "PASS real-server v2.2.1\n";
} catch (BeatV2Error $e) {
    fwrite(STDERR, "FAIL real-server v2.2.1 @ $addr: [" .
        ($e->codeName ?? $e->kind) . '] ' . $e->getMessage() . "\n");
    exit($e->errorCode === 4 || $e->kind === 'version' ||
        $e->kind === 'timeout' ? 2 : 1);
}
