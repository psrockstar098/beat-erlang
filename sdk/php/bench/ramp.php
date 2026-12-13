<?php
declare(strict_types=1);
/*
 * Connection ramp: raw PHP vs SDK PHP, same server, mixed workload.
 * PHP select() caps at FD_SETSIZE (1024) fds per process, so levels
 * above ~900 fan out over forked worker processes (pcntl), each
 * holding <= 750 connections. Server + clients share this box; the
 * server process fd limit (ulimit -n) is the hard ceiling.
 *
 *   BEAT_ADDR=127.0.0.1:5555 php bench/ramp.php [levels...]
 * Default levels: 100 500 1000 2000 3000. ~30k ops per level/side.
 */
require __DIR__ . '/../src/Beat.php';

use Beat\Pool;
use Beat\Batch;

$addr = getenv('BEAT_ADDR') ?: '127.0.0.1:5555';
[$host, $port] = explode(':', $addr);
$port = (int)$port;
$levels = array_map('intval', array_slice($argv, 1)) ?: [100, 500, 1000, 2000, 3000];
$opsTarget = (int)(getenv('RAMP_OPS') ?: 30000);
$depth = 10; // mixed ops per connection per wave

if (!extension_loaded('pcntl')) {
    fwrite(STDERR, "pcntl required for ramp workers\n");
    exit(2);
}

function rssMb(): float
{
    $s = @file_get_contents('/proc/self/status');
    if ($s && preg_match('/VmRSS:\s+(\d+) kB/', $s, $m)) return (int)$m[1] / 1024;
    return 0.0;
}

/** One worker: hold $conns connections, run waves until $ops done. */
function worker(string $side, int $conns, int $ops, string $host, int $port, int $depth, string $keyPrefix): array
{
    $errors = 0;
    $done = 0;
    $t0 = hrtime(true);
    try {
        if ($side === 'sdk') {
            $pool = new Pool(['addr' => "$host:$port", 'timeoutMs' => 30000,
                              'size' => $conns, 'prewarm' => true]);
            $batches = [];
            for ($i = 0; $i < $conns; $i++) {
                $b = new Batch();
                for ($j = 0; $j < intdiv($depth, 2); $j++) {
                    $b->set("$keyPrefix:$i", 'v')->get("$keyPrefix:$i");
                }
                $batches[] = $b;
            }
            while ($done < $ops) {
                $res = $pool->runConcurrent($batches, 30000);
                foreach ($res as $r) {
                    foreach ($r as $one) if (!$one['ok']) $errors++;
                    $done += count($r);
                }
            }
            $rss = rssMb();
            $pool->close();
        } else {
            $ctx = stream_context_create(['socket' => ['tcp_nodelay' => true]]);
            $socks = [];
            for ($i = 0; $i < $conns; $i++) {
                $s = stream_socket_client("tcp://$host:$port", $e, $es, 10,
                    STREAM_CLIENT_CONNECT, $ctx);
                if ($s === false) throw new RuntimeException("raw connect: $es");
                stream_set_blocking($s, false);
                stream_set_chunk_size($s, 65536);
                $socks[] = $s;
            }
            $payloads = [];
            for ($i = 0; $i < $conns; $i++) {
                $payloads[] = str_repeat("SET $keyPrefix:$i v\nGET $keyPrefix:$i\n",
                    intdiv($depth, 2));
            }
            while ($done < $ops) {
                $need = [];
                foreach ($socks as $i => $s) {
                    fwrite($s, $payloads[$i]);
                    $need[(int)$s] = $depth;
                }
                $bufs = array_fill_keys(array_keys($need), '');
                while ($need !== []) {
                    $read = [];
                    foreach ($socks as $s) if (isset($need[(int)$s])) $read[] = $s;
                    $write = $except = null;
                    $ready = stream_select($read, $write, $except, 10);
                    if ($ready === false || $ready === 0) {
                        $errors += count($need);
                        break 2;
                    }
                    foreach ($read as $s) {
                        $chunk = fread($s, 65536);
                        if ($chunk === false || $chunk === '') {
                            $errors++;
                            unset($need[(int)$s]);
                            continue;
                        }
                        $bufs[(int)$s] .= $chunk;
                        if (substr_count($bufs[(int)$s], "\n") >= $need[(int)$s]) {
                            $done += $need[(int)$s];
                            unset($need[(int)$s]);
                        }
                    }
                }
            }
            $rss = rssMb();
            foreach ($socks as $s) fclose($s);
        }
    } catch (Throwable $e) {
        $errors++;
        fwrite(STDERR, "worker $side error: {$e->getMessage()}\n");
        $rss = rssMb();
    }
    return ['ops' => $done, 'errors' => $errors, 'rssMb' => $rss,
            'secs' => (hrtime(true) - $t0) / 1e9];
}

function runLevel(string $side, int $level, int $opsTarget, string $host, int $port, int $depth): array
{
    $workers = max(1, (int)ceil($level / 750));
    $perWorker = intdiv($level, $workers);
    $extra = $level - $perWorker * $workers;
    $opsPerWorker = intdiv($opsTarget, $workers);
    $pipes = [];
    $pids = [];
    $t0 = hrtime(true);
    for ($w = 0; $w < $workers; $w++) {
        $conns = $perWorker + ($w < $extra ? 1 : 0);
        $pair = stream_socket_pair(STREAM_PF_UNIX, STREAM_SOCK_STREAM, STREAM_IPPROTO_IP);
        $pid = pcntl_fork();
        if ($pid === 0) {
            fclose($pair[0]);
            $r = worker($side, $conns, $opsPerWorker, $host, $port, $depth,
                'ramp:php:' . $side . ':' . getmypid());
            fwrite($pair[1], json_encode($r));
            fclose($pair[1]);
            exit(0);
        }
        fclose($pair[1]);
        $pipes[] = $pair[0];
        $pids[] = $pid;
    }
    $ops = 0;
    $errors = 0;
    $rss = 0.0;
    foreach ($pipes as $p) {
        $data = stream_get_contents($p);
        fclose($p);
        $r = json_decode($data ?: '{}', true) ?: [];
        $ops += $r['ops'] ?? 0;
        $errors += $r['errors'] ?? 1;
        $rss += $r['rssMb'] ?? 0;
    }
    foreach ($pids as $pid) pcntl_waitpid($pid, $status);
    $secs = (hrtime(true) - $t0) / 1e9;
    return ['ops' => $ops, 'errors' => $errors, 'rssMb' => $rss,
            'secs' => $secs, 'workers' => $workers,
            'opsPerSec' => $secs > 0 ? $ops / $secs : 0];
}

printf("%-8s %-6s %8s %8s %10s %10s %12s\n",
    'Conns', 'Side', 'Held', 'Errors', 'Ops/s', 'RSS MB', 'Client B/conn');
foreach ($levels as $level) {
    foreach (['raw', 'sdk'] as $side) {
        $r = runLevel($side, $level, $opsTarget, $host, $port, $depth);
        printf("%-8d %-6s %8d %8d %10.0f %10.1f %12.0f  (%d workers, %.1fs)\n",
            $level, $side, $level, $r['errors'], $r['opsPerSec'],
            $r['rssMb'], $level > 0 ? $r['rssMb'] * 1048576 / $level : 0,
            $r['workers'], $r['secs']);
        fflush(STDOUT);
    }
}
