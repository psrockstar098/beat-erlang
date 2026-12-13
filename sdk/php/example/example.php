<?php
declare(strict_types=1);
require __DIR__ . '/../src/Beat.php';

use Beat\Client;
use Beat\Pool;
use Beat\Batch;
use Beat\Subscription;

$addr = getenv('BEAT_ADDR') ?: '127.0.0.1:5555';

$c = Client::connect(['addr' => $addr, 'timeoutMs' => 5000]);
$c->set('greeting', 'hello');
echo $c->get('greeting'), "\n";          // hello
echo $c->incr('visits'), "\n";           // counter total
$results = $c->pipelineBatch(
    (new Batch())->set('a', '1')->get('a')->incr('visits'));
var_export(array_column($results, 'value')); // ['OK', '1', <total>]
echo "\n";
$c->close();

$pool = new Pool(['addr' => $addr, 'size' => 16]);
$pool->do(fn(Client $client) => $client->set('k', 'v'));
$pool->close();

// Pub/sub on a dedicated connection
$sub = Subscription::connect(['addr' => $addr], 'news');
$c2 = Client::connect(['addr' => $addr]);
$c2->publish('news', 'hello-subscribers');
$msg = $sub->poll(5000);
echo $msg['channel'], ' ', $msg['message'], "\n";
$sub->close();
$c2->close();
