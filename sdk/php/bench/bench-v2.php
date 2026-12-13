<?php
declare(strict_types=1);
/* BEAT v2 PHP bench: SDK v2 vs competent hand-written raw v2.
 * 10 workloads: seq GET/SET/INCR, mixed, pipeline-10, pipeline-100,
 * batch-100, concurrent (8 conns x pipeline-100 select), pool
 * (rotating sequential ops over 8 conns), pubsub.
 * Same op counts both sides; sides alternate in small chunks inside
 * each repetition so scheduler drift cancels; median of 5.
 *   php bench/bench-v2.php
 *   BEAT_ADDR=127.0.0.1:5555 php bench/bench-v2.php  (real v2 server)
 * Mock numbers measure client overhead + mock ceiling, not the real
 * server. Raw collects bare values (less work than SDK [ok,value]).
 * BEAT_BENCH_SCALE=0.25 shrinks op counts. */
require __DIR__ . '/../src/BeatV2.php';

use Beat\V2\{Client, Pool, Batch};
use function Beat\V2\{encodeFrame, encodeHelloRequest};
use const Beat\V2\{OP_GET, OP_SET, OP_INCR, OP_PUBLISH, OP_SUBSCRIBE};

$SCALE = (float)(getenv('BEAT_BENCH_SCALE') ?: 1);
function sc(int $n): int
{
    global $SCALE;
    return max(25, (int)round($n * $SCALE));
}

function spawnMock(): array
{
    $proc = proc_open([PHP_BINARY, __DIR__ . '/../test/mock-v2-server.php',
        '--mode', 'v2'],
        [0 => ['pipe', 'r'], 1 => ['pipe', 'w'], 2 => ['pipe', 'w']], $pipes);
    $line = fgets($pipes[1]);
    preg_match('/PORT (\d+)/', $line ?: '', $m);
    return [$proc, (int)$m[1]];
}

$real = getenv('BEAT_ADDR');
$host = '127.0.0.1';
$port = 5555;
$procs = [];
if ($real) {
    [$host, $port] = explode(':', $real);
    $port = (int)$port;
} else {
    [$p, $port] = spawnMock();
    $procs[] = $p;
}
echo 'target: ' . ($real ? "real server $real"
    : 'MOCK v2 (client overhead only)') . " scale=$SCALE\n";

/* Competent hand-rolled raw v2: prebuilt frames, offset-scan parser. */
final class RawV2
{
    /** @var resource */
    public $sock;
    private string $buf = '';
    private int $off = 0;

    public function __construct(string $host, int $port)
    {
        $this->sock = stream_socket_client("tcp://$host:$port");
        stream_set_chunk_size($this->sock, 65536);
        if (function_exists('socket_import_stream')) {
            $raw = @socket_import_stream($this->sock);
            if ($raw !== false) @socket_set_option($raw, SOL_TCP, TCP_NODELAY, 1);
        }
        fwrite($this->sock, encodeHelloRequest());
        $this->readReply();
    }

    public function readReply(): mixed
    {
        $buf = $this->buf;
        $off = $this->off;
        while (true) {
            if (strlen($buf) - $off >= 8) {
                $bodyLen = unpack('V', $buf, $off + 4)[1];
                $total = 8 + ((ord($buf[$off + 1]) & 2) ? 4 : 0) + $bodyLen;
                if (strlen($buf) - $off >= $total) {
                    $type = ord($buf[$off]);
                    $p = $off + 8 + ((ord($buf[$off + 1]) & 2) ? 4 : 0);
                    if (ord($buf[$off + 1]) & 0x10) {
                        $p += unpack('v', $buf, $p)[1];
                    }
                    $body = substr($buf, $p, $off + $total - $p);
                    $off += $total;
                    $this->buf = $off < strlen($buf) ? substr($buf, $off) : '';
                    $this->off = 0;
                    return match ($type) {
                        1 => $body,
                        2 => Beat\V2\readI64($body),
                        default => null,
                    };
                }
            }
            $chunk = fread($this->sock, 65536);
            if ($chunk === false || $chunk === '') {
                throw new RuntimeException('closed');
            }
            $buf = $off > 0 ? substr($buf, $off) . $chunk : $buf . $chunk;
            $off = 0;
        }
    }

    public function feed(string $chunk): void
    {
        $this->buf = $this->off > 0
            ? substr($this->buf, $this->off) . $chunk : $this->buf . $chunk;
        $this->off = 0;
    }
    public function drainInto(array &$out, int $want): int
    {
        $buf = $this->buf;
        $off = $this->off;
        $len = strlen($buf);
        while (count($out) < $want && $len - $off >= 8) {
            $bodyLen = unpack('V', $buf, $off + 4)[1];
            $total = 8 + ((ord($buf[$off + 1]) & 2) ? 4 : 0) + $bodyLen;
            if ($len - $off < $total) break;
            $type = ord($buf[$off]);
            $p = $off + 8 + ((ord($buf[$off + 1]) & 2) ? 4 : 0);
            if (ord($buf[$off + 1]) & 0x10) $p += unpack('v', $buf, $p)[1];
            $out[] = $type === 1 ? substr($buf, $p, $off + $total - $p)
                : ($type === 2 ? Beat\V2\readI64($buf, $p) : null);
            $off += $total;
        }
        $this->buf = $off > 0 ? substr($buf, $off) : $buf;
        $this->off = 0;
        return $want - count($out);
    }

    public function op(string $frame): mixed
    {
        fwrite($this->sock, $frame);
        return $this->readReply();
    }

    public function pipeline(string $payload, int $n): array
    {
        fwrite($this->sock, $payload);
        $out = [];
        for ($i = 0; $i < $n; $i++) $out[] = $this->readReply();
        return $out;
    }

    public function close(): void
    {
        fclose($this->sock);
    }
}

function compare(string $label, int $chunkOps, int $chunks, array $fns,
                 bool $lat = false): void
{
    $keys = array_keys($fns);
    foreach ($keys as $k) {
        try {
            $null = null;
            $fns[$k]($null);
        } catch (Throwable) {
        }
    }
    $perRep = array_fill_keys($keys, []);
    for ($rep = 0; $rep < 5; $rep++) {
        $acc = [];
        foreach ($keys as $k) {
            $acc[$k] = ['ms' => 0.0, 'cpuMs' => 0.0, 'errors' => 0,
                'mem0' => memory_get_usage(true), 'lat' => $lat ? [] : null];
        }
        for ($c = 0; $c < $chunks; $c++) {
            $order = ($c + $rep) % 2 ? array_reverse($keys) : $keys;
            foreach ($order as $k) {
                $cpu0 = getrusage();
                $t0 = microtime(true);
                try {
                    $fns[$k]($acc[$k]['lat']);
                } catch (Throwable $e) {
                    $acc[$k]['errors']++;
                    echo '  ERR ' . $e->getMessage() . "\n";
                }
                $acc[$k]['ms'] += (microtime(true) - $t0) * 1000;
                $cpu1 = getrusage();
                $acc[$k]['cpuMs'] +=
                    ($cpu1['ru_utime.tv_sec'] - $cpu0['ru_utime.tv_sec']) * 1000 +
                    ($cpu1['ru_utime.tv_usec'] - $cpu0['ru_utime.tv_usec']) / 1000 +
                    ($cpu1['ru_stime.tv_sec'] - $cpu0['ru_stime.tv_sec']) * 1000 +
                    ($cpu1['ru_stime.tv_usec'] - $cpu0['ru_stime.tv_usec']) / 1000;
            }
        }
        foreach ($keys as $k) {
            $a = $acc[$k];
            $ops = $chunkOps * $chunks;
            $r = ['ops_s' => (int)round($ops / ($a['ms'] / 1000)),
                'cpu_pct' => round($a['cpuMs'] / $a['ms'] * 100, 1),
                'rss_delta_mb' => round(
                    (memory_get_usage(true) - $a['mem0']) / 1048576, 2),
                'errors' => $a['errors']];
            if ($a['lat']) {
                sort($a['lat']);
                $r['p50_us'] = (int)round($a['lat'][intdiv(count($a['lat']), 2)] * 1e6);
                $r['p99_us'] = (int)round($a['lat'][(int)(count($a['lat']) * 0.99)] * 1e6);
            }
            $perRep[$k][] = $r;
        }
    }
    $med = [];
    foreach ($keys as $k) {
        $rows = $perRep[$k];
        usort($rows, fn($a, $b) => $a['ops_s'] <=> $b['ops_s']);
        $med[$k] = $rows[2];
    }
    $base = $med['raw']['ops_s'];
    echo "\n$label (" . ($chunkOps * $chunks) . " ops/side/rep, median of 5, interleaved)\n";
    foreach ($keys as $k) {
        $m = $med[$k];
        $ratio = $k !== 'raw'
            ? sprintf('  %.2fx raw', $m['ops_s'] / $base) : '          ';
        $latS = isset($m['p50_us'])
            ? "  p50 {$m['p50_us']}us p99 {$m['p99_us']}us" : '';
        printf("  %-6s %9d ops/s%s%s  cpu %s%% rssΔ %sMB errors %d\n",
            $k, $m['ops_s'], $ratio, $latS, $m['cpu_pct'],
            $m['rss_delta_mb'], $m['errors']);
    }
}

$sdk = Client::connect(['host' => $host, 'port' => $port]);
$raw = new RawV2($host, $port);
$sdk->set('bench-k', 'bench-v');
$GET_F = encodeFrame(OP_GET, 'bench-k');
$SET_F = encodeFrame(OP_SET, 'bench-k', 'bench-v');
$INCR_F = encodeFrame(OP_INCR, 'bench-ctr');
$SEQ_N = sc(25);
$SEQ_CHUNKS = 120;
$seq = function (callable $fn) use ($SEQ_N): callable {
    return function (?array &$lat) use ($fn, $SEQ_N): void {
        for ($i = 0; $i < $SEQ_N; $i++) {
            $t = $lat !== null ? microtime(true) : 0;
            $fn();
            if ($lat !== null) $lat[] = microtime(true) - $t;
        }
    };
};

compare('1 sequential GET', $SEQ_N, $SEQ_CHUNKS, [
    'sdk' => $seq(fn() => $sdk->get('bench-k')),
    'raw' => $seq(fn() => $raw->op($GET_F)),
], true);
compare('2 sequential SET', $SEQ_N, $SEQ_CHUNKS, [
    'sdk' => $seq(fn() => $sdk->set('bench-k', 'bench-v')),
    'raw' => $seq(fn() => $raw->op($SET_F)),
], true);
compare('3 sequential INCR', $SEQ_N, $SEQ_CHUNKS, [
    'sdk' => $seq(fn() => $sdk->incr('bench-ctr')),
    'raw' => $seq(fn() => $raw->op($INCR_F)),
], true);
compare('4 mixed sequential GET/SET/INCR/GET', $SEQ_N * 4, $SEQ_CHUNKS, [
    'sdk' => function (?array &$lat) use ($sdk, $SEQ_N): void {
        for ($i = 0; $i < $SEQ_N; $i++) {
            $t = $lat !== null ? microtime(true) : 0;
            $sdk->get('bench-k');
            $sdk->set('bench-k', 'bench-v');
            $sdk->incr('bench-ctr');
            $sdk->get('bench-k');
            if ($lat !== null) $lat[] = (microtime(true) - $t) / 4;
        }
    },
    'raw' => function (?array &$lat) use ($raw, $GET_F, $SET_F, $INCR_F, $SEQ_N): void {
        for ($i = 0; $i < $SEQ_N; $i++) {
            $t = $lat !== null ? microtime(true) : 0;
            $raw->op($GET_F);
            $raw->op($SET_F);
            $raw->op($INCR_F);
            $raw->op($GET_F);
            if ($lat !== null) $lat[] = (microtime(true) - $t) / 4;
        }
    },
], true);

$PIPE_ROUNDS = sc(120);
foreach ([['5 pipeline-10 GET', 10], ['6 pipeline-100 GET', 100]] as [$label, $n]) {
    $rounds = max(1, (int)round(100 / $n));
    $b = new Batch();
    for ($i = 0; $i < $n; $i++) $b->get('bench-k');
    $payload = str_repeat($GET_F, $n);
    $chunks = max(10, (int)round($PIPE_ROUNDS * 100 / ($n * $rounds)));
    compare($label, $n * $rounds, $chunks, [
        'sdk' => function () use ($sdk, $b, $rounds): void {
            for ($r = 0; $r < $rounds; $r++) $sdk->pipeline($b);
        },
        'raw' => function () use ($raw, $payload, $n, $rounds): void {
            for ($r = 0; $r < $rounds; $r++) $raw->pipeline($payload, $n);
        },
    ]);
}
$b100 = new Batch();
for ($i = 0; $i < 100; $i++) $b100->get('bench-k');
compare('7 batch-100 envelope GET (raw=pipeline-100)', 100, $PIPE_ROUNDS, [
    'sdk' => function () use ($sdk, $b100): void {
        $sdk->batch($b100);
    },
    'raw' => function () use ($raw, $GET_F): void {
        $raw->pipeline(str_repeat($GET_F, 100), 100);
    },
]);

$pool = Pool::create(['host' => $host, 'port' => $port, 'size' => 8]);
$batches = [];
for ($i = 0; $i < 8; $i++) {
    $bb = new Batch();
    for ($j = 0; $j < 100; $j++) $bb->get('bench-k');
    $batches[] = $bb;
}
$rawConns = [];
for ($i = 0; $i < 8; $i++) $rawConns[] = new RawV2($host, $port);
compare('8 concurrent 8 conns x pipeline-100 GET (select)', 800, sc(30), [
    'sdk' => function () use ($pool, $batches): void {
        $pool->runConcurrent($batches);
    },
    'raw' => function () use ($rawConns, $GET_F): void {
        $payload = str_repeat($GET_F, 100);
        $outs = array_fill(0, 8, []);
        foreach ($rawConns as $c) {
            stream_set_blocking($c->sock, false);
            fwrite($c->sock, $payload);
        }
        $remaining = 8;
        while ($remaining > 0) {
            $read = [];
            $map = [];
            foreach ($rawConns as $i => $c) {
                if (count($outs[$i]) < 100) {
                    $read[] = $c->sock;
                    $map[(int)$c->sock] = $i;
                }
            }
            if (!$read) break;
            $write = $except = null;
            if (@stream_select($read, $write, $except, 5) < 1) break;
            foreach ($read as $sock) {
                $i = $map[(int)$sock];
                $chunk = fread($sock, 65536);
                if ($chunk !== false && $chunk !== '') {
                    $rawConns[$i]->feed($chunk);
                }
                if ($rawConns[$i]->drainInto($outs[$i], 100) === 0) {
                    $remaining--;
                }
            }
        }
        foreach ($rawConns as $c) stream_set_blocking($c->sock, true);
    },
]);

$POOL_N = sc(100);
compare('9 pool rotating sequential GET, 8 conns', $POOL_N, 30, [
    'sdk' => function (?array &$lat) use ($pool, $POOL_N): void {
        for ($i = 0; $i < $POOL_N; $i++) {
            $t = $lat !== null ? microtime(true) : 0;
            $pool->get('bench-k');
            if ($lat !== null) $lat[] = microtime(true) - $t;
        }
    },
    'raw' => function (?array &$lat) use ($rawConns, $GET_F, $POOL_N): void {
        for ($i = 0; $i < $POOL_N; $i++) {
            $t = $lat !== null ? microtime(true) : 0;
            $rawConns[$i % 8]->op($GET_F);
            if ($lat !== null) $lat[] = microtime(true) - $t;
        }
    },
], true);
$pool->close();

$sdkSub = Client::connect(['host' => $host, 'port' => $port]);
$sdkGot = 0;
$sub = $sdkSub->subscribe('bench-chan-sdk',
    function (array $m) use (&$sdkGot): void {
        $sdkGot++;
    });
$rawSub = new RawV2($host, $port);
$rawSub->op(encodeFrame(OP_SUBSCRIBE, 'bench-chan-raw'));
$pubBatch = new Batch();
for ($i = 0; $i < 100; $i++) $pubBatch->publish('bench-chan-sdk', 'hello');
$PUB_PAYLOAD = str_repeat(
    encodeFrame(OP_PUBLISH, 'bench-chan-raw', 'hello'), 100);
$rawGot = 0;
$rawBuf = '';
compare('10 pubsub publish-pipeline-100 -> 1 subscriber (deliveries/s)',
    100, sc(90), [
    'sdk' => function () use ($sdk, $sdkSub, $pubBatch, &$sdkGot): void {
        $sdkGot = 0;
        $sdk->pipeline($pubBatch);
        while ($sdkGot < 100) $sdkSub->pump(1.0);
    },
    'raw' => function () use ($raw, $rawSub, $PUB_PAYLOAD, &$rawGot, &$rawBuf): void {
        $rawGot = 0;
        $raw->pipeline($PUB_PAYLOAD, 100);
        $buf = $rawBuf;
        while ($rawGot < 100) {
            $chunk = fread($rawSub->sock, 65536);
            if ($chunk === false || $chunk === '') {
                throw new RuntimeException('closed');
            }
            $buf .= $chunk;
            $off = 0;
            $len = strlen($buf);
            while ($len - $off >= 8) {
                $bodyLen = unpack('V', $buf, $off + 4)[1];
                $total = 8 + $bodyLen;
                if ($len - $off < $total) break;
                if (ord($buf[$off]) === 8) {
                    $p = $off + 8;
                    $clen = unpack('v', $buf, $p)[1];
                    $p += 2;
                    $channel = substr($buf, $p, $clen);
                    $p += $clen;
                    $plen = unpack('v', $buf, $p)[1];
                    $p += 2 + $plen + 16;
                    $message = substr($buf, $p, $off + $total - $p);
                    $rawGot++;
                }
                $off += $total;
            }
            $buf = substr($buf, $off);
        }
        $rawBuf = $buf;
    },
]);
$sub->close();
$sdkSub->close();
$rawSub->close();
foreach ($rawConns as $c) $c->close();
$raw->close();
$sdk->close();
foreach ($procs as $p) proc_terminate($p);
echo "\ndone. Ceilings: 2-CPU VM shared with other lanes; mock is PHP "
    . "single-process select loop.\n";
