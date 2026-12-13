<?php
declare(strict_types=1);
/* BEAT v2 PHP bench: SDK v2 vs competent raw stream v2 vs SDK v1.
 *   php bench/bench-v2.php                       (own mocks, subprocesses)
 *   BEAT_ADDR=127.0.0.1:5555 php bench/bench-v2.php  (real v2; v1 skipped)
 * Mock numbers measure client overhead + mock ceiling, not the real server.
 * Same op counts, interleaved rounds, median reported. */
require __DIR__ . '/../src/BeatV2.php';
require __DIR__ . '/../src/Beat.php';

use Beat\V2\{Client, Pool, Batch};
use function Beat\V2\{encodeFrame, encodeHelloRequest, readU32, readI64};
use const Beat\V2\{OP_GET, OP_SET, OP_INCR};

function spawnMock(string $mode): array
{
    $proc = proc_open([PHP_BINARY, __DIR__ . '/../test/mock-v2-server.php',
        '--mode', $mode],
        [0 => ['pipe', 'r'], 1 => ['pipe', 'w'], 2 => ['pipe', 'w']], $pipes);
    $line = fgets($pipes[1]);
    preg_match('/PORT (\d+)/', $line ?: '', $m);
    return [$proc, (int)$m[1]];
}

$real = getenv('BEAT_ADDR');
$host = '127.0.0.1';
$port = 5555;
$portV1 = null;
$procs = [];
if ($real) {
    [$host, $port] = explode(':', $real);
    $port = (int)$port;
} else {
    [$p, $port] = spawnMock('v2');
    $procs[] = $p;
    [$p, $portV1] = spawnMock('v1');
    $procs[] = $p;
}
echo 'target: ' . ($real ? "real server $real"
    : 'MOCK v2+v1 (client overhead only)') . "\n";

/* Competent hand-rolled raw v2: prebuilt frames, buffered header scan. */
final class RawV2
{
    /** @var resource */
    private $sock;
    private string $buf = '';

    public function __construct(string $host, int $port)
    {
        $this->sock = stream_socket_client("tcp://$host:$port");
        stream_set_chunk_size($this->sock, 65536);
        fwrite($this->sock, encodeHelloRequest());
        $this->readReply();
    }

    private function readReply(): mixed
    {
        while (true) {
            if (strlen($this->buf) >= 8) {
                $bodyLen = readU32($this->buf, 4);
                $total = 8 + ((ord($this->buf[1]) & 2) ? 4 : 0) + $bodyLen;
                if (strlen($this->buf) >= $total) {
                    $type = ord($this->buf[0]);
                    $p = 8 + ((ord($this->buf[1]) & 2) ? 4 : 0);
                    if (ord($this->buf[1]) & 0x10) {
                        $p += Beat\V2\readU16($this->buf, $p);
                    }
                    $body = substr($this->buf, $p, $total - $p);
                    $this->buf = substr($this->buf, $total);
                    return match ($type) {
                        1 => $body,
                        2 => readI64($body),
                        default => null,
                    };
                }
            }
            $chunk = fread($this->sock, 65536);
            if ($chunk === false || $chunk === '') {
                throw new RuntimeException('closed');
            }
            $this->buf .= $chunk;
        }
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

function timed(int $ops, callable $fn, ?array &$lat): array
{
    $mem0 = memory_get_usage(true);
    $cpu0 = getrusage();
    $t0 = microtime(true);
    $errors = 0;
    try {
        $fn($lat);
    } catch (Throwable $e) {
        $errors++;
        echo '  ERR ' . $e->getMessage() . "\n";
    }
    $ms = (microtime(true) - $t0) * 1000;
    $cpu1 = getrusage();
    $cpuMs = ($cpu1['ru_utime.tv_sec'] - $cpu0['ru_utime.tv_sec']) * 1000 +
        ($cpu1['ru_utime.tv_usec'] - $cpu0['ru_utime.tv_usec']) / 1000 +
        ($cpu1['ru_stime.tv_sec'] - $cpu0['ru_stime.tv_sec']) * 1000 +
        ($cpu1['ru_stime.tv_usec'] - $cpu0['ru_stime.tv_usec']) / 1000;
    $r = ['ops_s' => (int)round($ops / ($ms / 1000)), 'errors' => $errors,
        'cpu_pct' => round($cpuMs / $ms * 100, 1),
        'rss_delta_mb' => round((memory_get_usage(true) - $mem0) / 1048576, 2)];
    if ($lat) {
        sort($lat);
        $r['p50_us'] = (int)round($lat[intdiv(count($lat), 2)] * 1e6);
        $r['p99_us'] = (int)round($lat[(int)(count($lat) * 0.99)] * 1e6);
    }
    return $r;
}

function compare(string $label, int $ops, array $fns, bool $lat = false): void
{
    $acc = array_fill_keys(array_keys($fns), []);
    $keys = array_keys($fns);
    for ($r = 0; $r < 3; $r++) {
        foreach ($r % 2 ? array_reverse($keys) : $keys as $k) {
            $samples = $lat ? [] : null;
            $acc[$k][] = timed($ops, $fns[$k], $samples);
        }
    }
    $med = [];
    foreach ($acc as $k => $rows) {
        usort($rows, fn($a, $b) => $a['ops_s'] <=> $b['ops_s']);
        $med[$k] = $rows[1];
    }
    $base = $med['raw']['ops_s'] ?? null;
    echo "\n$label ($ops ops/round, median of 3)\n";
    foreach ($keys as $k) {
        $m = $med[$k];
        $ratio = ($base && $k !== 'raw')
            ? sprintf('  %.2fx raw', $m['ops_s'] / $base) : '          ';
        $latS = isset($m['p50_us'])
            ? "  p50 {$m['p50_us']}us p99 {$m['p99_us']}us" : '';
        printf("  %-10s %9d ops/s%s%s  cpu %s%% rssΔ %sMB errors %d\n",
            $k, $m['ops_s'], $ratio, $latS, $m['cpu_pct'],
            $m['rss_delta_mb'], $m['errors']);
    }
}

$sdk = Client::connect(['host' => $host, 'port' => $port]);
$raw = new RawV2($host, $port);
$v1 = $portV1 ? Beat\Client::connect(['host' => $host, 'port' => $portV1])
    : null;
$sdk->set('bench-k', 'bench-v');
$GET_F = encodeFrame(OP_GET, 'bench-k');
$SET_F = encodeFrame(OP_SET, 'bench-k', 'bench-v');
$INCR_F = encodeFrame(OP_INCR, 'bench-ctr');
$N = 1500;
$seq = function (callable $fn) use ($N): callable {
    return function (?array &$lat) use ($fn, $N): void {
        for ($i = 0; $i < $N; $i++) {
            $t = $lat !== null ? microtime(true) : 0;
            $fn();
            if ($lat !== null) $lat[] = microtime(true) - $t;
        }
    };
};
$sdkPipe = function (int $n) use ($sdk): callable {
    return function () use ($sdk, $n): void {
        $b = new Batch();
        for ($i = 0; $i < $n; $i++) $b->get('bench-k');
        for ($r = 0; $r < intdiv(12000, $n); $r++) $sdk->pipeline($b);
    };
};
$rawPipe = function (int $n) use ($raw, $GET_F): callable {
    $payload = str_repeat($GET_F, $n);
    return function () use ($raw, $payload, $n): void {
        for ($r = 0; $r < intdiv(12000, $n); $r++) $raw->pipeline($payload, $n);
    };
};
$v1Pipe = function (int $n) use ($v1): callable {
    return function () use ($v1, $n): void {
        $b = new Beat\Batch();
        for ($i = 0; $i < $n; $i++) $b->get('bench-k');
        for ($r = 0; $r < intdiv(12000, $n); $r++) $v1->pipelineBatch($b);
    };
};

$warm = null;
$seq(fn() => $sdk->get('bench-k'))($warm);
$seq(fn() => $raw->op($GET_F))($warm);

compare('sequential GET', $N, array_filter([
    'sdk' => $seq(fn() => $sdk->get('bench-k')),
    'raw' => $seq(fn() => $raw->op($GET_F)),
    'v1sdk' => $v1 ? $seq(fn() => $v1->get('bench-k')) : null,
]), true);
compare('sequential SET', $N, array_filter([
    'sdk' => $seq(fn() => $sdk->set('bench-k', 'bench-v')),
    'raw' => $seq(fn() => $raw->op($SET_F)),
    'v1sdk' => $v1 ? $seq(fn() => $v1->set('bench-k', 'bench-v')) : null,
]), true);
compare('sequential INCR', $N, array_filter([
    'sdk' => $seq(fn() => $sdk->incr('bench-ctr')),
    'raw' => $seq(fn() => $raw->op($INCR_F)),
    'v1sdk' => $v1 ? $seq(fn() => $v1->incr('bench-ctr')) : null,
]), true);
compare('pipeline-10 GET', 12000, array_filter([
    'sdk' => $sdkPipe(10), 'raw' => $rawPipe(10),
    'v1sdk' => $v1 ? $v1Pipe(10) : null,
]));
compare('pipeline-100 GET', 12000, array_filter([
    'sdk' => $sdkPipe(100), 'raw' => $rawPipe(100),
    'v1sdk' => $v1 ? $v1Pipe(100) : null,
]));
compare('batch-100 envelope GET (sdk) vs pipeline-100 raw', 12000, [
    'sdk' => function () use ($sdk): void {
        $b = new Batch();
        for ($i = 0; $i < 100; $i++) $b->get('bench-k');
        for ($r = 0; $r < 120; $r++) $sdk->batch($b);
    },
    'raw' => $rawPipe(100),
]);

$pool = Pool::create(['host' => $host, 'port' => $port, 'size' => 8]);
compare('pool concurrent 8 conns x pipeline-100 GET (raw=1 conn pipeline-100)',
    12000, [
        'sdk' => function () use ($pool): void {
            for ($r = 0; $r < 15; $r++) {
                $batches = [];
                for ($i = 0; $i < 8; $i++) {
                    $b = new Batch();
                    for ($j = 0; $j < 100; $j++) $b->get('bench-k');
                    $batches[] = $b;
                }
                $pool->runConcurrent($batches);
            }
        },
        'raw' => $rawPipe(100),
    ]);
$pool->close();
$raw->close();
$sdk->close();
$v1?->close();
foreach ($procs as $p) proc_terminate($p);
echo "\ndone. Ceilings: 2-CPU VM shared with other lanes; mock is PHP "
    . "single-process select loop.\n";
