<?php
declare(strict_types=1);
/*
 * Raw PHP vs SDK PHP, same server, paired interleaved bursts
 * (alternating order so load drift hits both sides equally).
 *
 * Raw = competent hand-written client: stream_socket_client with
 * tcp_nodelay, prebuilt lines, fwrite + fgets, manual prefix parse.
 * Pipeline raw: one fwrite, fgets per reply, checks for '-'.
 * Concurrent raw: non-blocking streams + stream_select + fread,
 * newline counting.
 *
 *   BEAT_ADDR=127.0.0.1:5555 php -d opcache.enable_cli=1 bench/bench.php
 * Env: ROUNDS (default 7), BURST (default 2000 single ops/burst/side)
 */
require __DIR__ . '/../src/Beat.php';

use Beat\Client;
use Beat\Pool;
use Beat\Batch;

$addr = getenv('BEAT_ADDR') ?: '127.0.0.1:5555';
[$host, $port] = explode(':', $addr);
$port = (int)$port;
$rounds = (int)(getenv('ROUNDS') ?: 5);
$burst = (int)(getenv('BURST') ?: 600);
$K = 'bench:php:' . getmypid();

// ------------------------------------------------------------ raw client
final class Raw
{
    /** @var resource */
    public $s;
    public function __construct(string $host, int $port)
    {
        $ctx = stream_context_create(['socket' => ['tcp_nodelay' => true]]);
        $this->s = stream_socket_client("tcp://$host:$port", $e, $es, 5, STREAM_CLIENT_CONNECT, $ctx);
        if ($this->s === false) throw new RuntimeException("raw connect: $es");
        stream_set_chunk_size($this->s, 65536);
        stream_set_read_buffer($this->s, 0);
        stream_set_write_buffer($this->s, 0);
    }
    public function op(string $line): string
    {
        fwrite($this->s, $line);
        $r = fgets($this->s, 8192);
        if ($r === false || $r[0] === '-') throw new RuntimeException('raw reply: ' . var_export($r, true));
        return $r;
    }
    public function pipeline(string $payload, int $n): void
    {
        fwrite($this->s, $payload);
        for ($i = 0; $i < $n; $i++) {
            $r = fgets($this->s, 8192);
            if ($r === false || $r[0] === '-') throw new RuntimeException('raw pipe reply');
        }
    }
}

function median(array $xs): float
{
    sort($xs);
    $n = count($xs);
    return $n % 2 ? $xs[intdiv($n, 2)] : ($xs[$n / 2 - 1] + $xs[$n / 2]) / 2;
}

/** Paired bursts: returns [rawOpsPerSec, sdkOpsPerSec] medians. */
function paired(callable $rawFn, callable $sdkFn, int $opsPerBurst, int $rounds): array
{
    // warmup both
    $rawFn();
    $sdkFn();
    $rawRates = [];
    $sdkRates = [];
    for ($r = 0; $r < $rounds; $r++) {
        $order = $r % 2 === 0 ? ['raw', 'sdk'] : ['sdk', 'raw'];
        foreach ($order as $side) {
            $t0 = hrtime(true);
            if ($side === 'raw') $rawFn(); else $sdkFn();
            $dt = (hrtime(true) - $t0) / 1e9;
            if ($side === 'raw') $rawRates[] = $opsPerBurst / $dt;
            else $sdkRates[] = $opsPerBurst / $dt;
        }
    }
    return [median($rawRates), median($sdkRates)];
}

$raw = new Raw($host, $port);
$sdk = Client::connect(['addr' => $addr, 'timeoutMs' => 10000]);

// setup state
$sdk->set("$K:hit", 'value');
$sdk->addSet("$K:set", 'member');
$sdk->del("$K:counter");

$results = [];
$run = function (string $name, callable $rawFn, callable $sdkFn, int $ops) use (&$results, $rounds) {
    [$r, $s] = paired($rawFn, $sdkFn, $ops, $rounds);
    $overhead = ($r / $s - 1) * 100; // positive = SDK slower
    $results[] = [$name, $r, $s, $overhead];
    printf("%-22s raw %10.0f ops/s   sdk %10.0f ops/s   overhead %+6.1f%%\n",
        $name, $r, $s, $overhead);
    fflush(STDOUT);
};

$B = $burst;
$run('PING',
    function () use ($raw, $B) { for ($i = 0; $i < $B; $i++) $raw->op("PING\n"); },
    function () use ($sdk, $B) { for ($i = 0; $i < $B; $i++) $sdk->ping(); },
    $B);
$run('GET hit',
    function () use ($raw, $B, $K) { $l = "GET $K:hit\n"; for ($i = 0; $i < $B; $i++) { $r = $raw->op($l); $v = substr($r, 1, -1); } },
    function () use ($sdk, $B, $K) { for ($i = 0; $i < $B; $i++) $v = $sdk->get("$K:hit"); },
    $B);
$run('GET miss',
    function () use ($raw, $B, $K) { $l = "GET $K:miss\n"; for ($i = 0; $i < $B; $i++) $raw->op($l); },
    function () use ($sdk, $B, $K) { for ($i = 0; $i < $B; $i++) $v = $sdk->get("$K:miss"); },
    $B);
$run('SET',
    function () use ($raw, $B, $K) { $l = "SET $K:setkey value\n"; for ($i = 0; $i < $B; $i++) $raw->op($l); },
    function () use ($sdk, $B, $K) { for ($i = 0; $i < $B; $i++) $sdk->set("$K:setkey", 'value'); },
    $B);
$run('INCR same key',
    function () use ($raw, $B, $K) { $l = "INCR $K:counter\n"; for ($i = 0; $i < $B; $i++) { $r = $raw->op($l); $v = (int)substr($r, 1); } },
    function () use ($sdk, $B, $K) { for ($i = 0; $i < $B; $i++) $v = $sdk->incr("$K:counter"); },
    $B);
$run('ADDSET same member',
    function () use ($raw, $B, $K) { $l = "ADDSET $K:set member\n"; for ($i = 0; $i < $B; $i++) $raw->op($l); },
    function () use ($sdk, $B, $K) { for ($i = 0; $i < $B; $i++) $sdk->addSet("$K:set", 'member'); },
    $B);
$run('HASSET',
    function () use ($raw, $B, $K) { $l = "HASSET $K:set member\n"; for ($i = 0; $i < $B; $i++) $raw->op($l); },
    function () use ($sdk, $B, $K) { for ($i = 0; $i < $B; $i++) $v = $sdk->hasSet("$K:set", 'member'); },
    $B);
$mixedBurst = intdiv($B, 4);
$run('mixed (set/get/incr/hasset)',
    function () use ($raw, $mixedBurst, $K) {
        $lines = ["SET $K:m v\n", "GET $K:m\n", "INCR $K:mc\n", "HASSET $K:set member\n"];
        for ($i = 0; $i < $mixedBurst; $i++) foreach ($lines as $l) $raw->op($l);
    },
    function () use ($sdk, $mixedBurst, $K) {
        for ($i = 0; $i < $mixedBurst; $i++) {
            $sdk->set("$K:m", 'v');
            $sdk->get("$K:m");
            $sdk->incr("$K:mc");
            $sdk->hasSet("$K:set", 'member');
        }
    },
    $mixedBurst * 4);

// pipelines: depth 10 / 100, repeated identical batch (prepared cache)
foreach ([10, 100] as $depth) {
    $batch = new Batch();
    $payload = '';
    for ($i = 0; $i < $depth; $i++) {
        if ($i % 2 === 0) {
            $batch->set("$K:p", 'v');
            $payload .= "SET $K:p v\n";
        } else {
            $batch->get("$K:p");
            $payload .= "GET $K:p\n";
        }
    }
    $reps = max(20, intdiv(10000, $depth));
    $run("pipeline depth $depth",
        function () use ($raw, $payload, $depth, $reps) {
            for ($i = 0; $i < $reps; $i++) $raw->pipeline($payload, $depth);
        },
        function () use ($sdk, $batch, $reps) {
            for ($i = 0; $i < $reps; $i++) $sdk->pipelineBatch($batch);
        },
        $reps * $depth);
}

// concurrent: N connections, each pipeline-10 in flight, repeated waves
foreach ([10, 100] as $conns) {
    $depth = 10;
    $waves = $conns === 10 ? 30 : 6;
    $payload = str_repeat("SET $K:cc v\nGET $K:cc\n", intdiv($depth, 2));

    $rawConns = [];
    for ($i = 0; $i < $conns; $i++) {
        $r = new Raw($host, $port);
        stream_set_blocking($r->s, false);
        $rawConns[] = $r->s;
    }
    $pool = new Pool(['addr' => $addr, 'timeoutMs' => 10000, 'size' => $conns, 'prewarm' => true]);
    $batches = [];
    for ($i = 0; $i < $conns; $i++) {
        $b = new Batch();
        for ($j = 0; $j < intdiv($depth, 2); $j++) $b->set("$K:cc", 'v')->get("$K:cc");
        $batches[] = $b;
    }

    $run("concurrent $conns conns x pipe$depth",
        function () use ($rawConns, $payload, $depth, $waves) {
            for ($w = 0; $w < $waves; $w++) {
                $need = [];
                foreach ($rawConns as $s) {
                    fwrite($s, $payload);
                    $need[(int)$s] = $depth;
                }
                $bufs = array_fill_keys(array_keys($need), '');
                while ($need !== []) {
                    $read = [];
                    foreach ($rawConns as $s) if (isset($need[(int)$s])) $read[] = $s;
                    $write = $except = null;
                    stream_select($read, $write, $except, 5);
                    foreach ($read as $s) {
                        $chunk = fread($s, 65536);
                        if ($chunk === false || $chunk === '') throw new RuntimeException('raw conc read');
                        $bufs[(int)$s] .= $chunk;
                        if (substr_count($bufs[(int)$s], "\n") >= $need[(int)$s]) {
                            unset($need[(int)$s]);
                        }
                    }
                }
            }
        },
        function () use ($pool, $batches, $waves) {
            for ($w = 0; $w < $waves; $w++) $pool->runConcurrent($batches, 10000);
        },
        $conns * $depth * $waves);

    foreach ($rawConns as $s) fclose($s);
    $pool->close();
}

$wins = 0;
foreach ($results as [, , , $o]) if ($o < 0) $wins++;
echo "\nSDK faster on $wins/" . count($results) . " workloads (median of $rounds paired bursts)\n";
