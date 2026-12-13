<?php
declare(strict_types=1);
/* Own-code mock of BEAT Protocol v2.2.1 for PHP SDK tests/bench.
 * NOT the real server: bench numbers measure client overhead only.
 * Usage: php mock-v2-server.php [--mode v1] [--features N] [--auth token]
 *        [--max-frame-body N]   -> prints "PORT <n>" */
require __DIR__ . '/../src/BeatV2.php';

use function Beat\V2\{readU16, readU32, readI64, i64le};
use const Beat\V2\{ALL_FEATURES, FLAG_QUIET, FLAG_HAS_ID, FLAG_HAS_EXT,
    FLAG_MORE, FEATURE_BATCH, FEATURE_QUIET, FEATURE_HAS_ID, FEATURE_HASH,
    FEATURE_MGET_MSET, FEATURE_DURABILITY};

$mode = 'v2';
$features = ALL_FEATURES;
$authToken = null;
$maxFrameBody = 16777216;
for ($i = 1; $i < $argc; $i++) {
    if ($argv[$i] === '--mode') $mode = $argv[++$i];
    elseif ($argv[$i] === '--features') $features = (int)$argv[++$i];
    elseif ($argv[$i] === '--auth') $authToken = $argv[++$i];
    elseif ($argv[$i] === '--max-frame-body') $maxFrameBody = (int)$argv[++$i];
}
$EPOCH = 42;
$kv = $ctr = $sets = $hash = $exp = [];
$subs = $psubs = $seqs = $dedup = [];
$W = [0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0E, 0x10, 0x11,
    0x20, 0x22, 0x25, 0x28];

function reply(int $type, string $body = '', ?int $id = null,
               ?string $ext = null, bool $more = false): string
{
    $flags = ($id !== null ? FLAG_HAS_ID : 0) | ($more ? FLAG_MORE : 0) |
        ($ext !== null ? FLAG_HAS_EXT : 0);
    $head = chr($type) . chr($flags) . pack('v', 0) .
        pack('V', strlen($body) + ($ext !== null ? strlen($ext) : 0));
    if ($id !== null) $head .= pack('V', $id);
    return $head . ($ext ?? '') . $body;
}
function extBlock(array $tlvs): ?string
{
    if (!$tlvs) return null;
    $body = implode('', $tlvs);
    return pack('v', strlen($body) + 2) . $body;
}
function errReply(int $code, int $state, bool $retryable, string $msg,
                  ?int $id = null, array $details = []): string
{
    $det = implode('', $details);
    $body = pack('v', $code) . chr($state) . chr($retryable ? 1 : 0) .
        pack('v', strlen($det)) . $det . $msg;
    return reply(7, $body, $id);
}
function intReply(int $n, ?int $id): string
{
    return reply(2, i64le($n), $id);
}
function arrayReply(array $items, ?int $id, ?int $cursor = null): string
{
    $parts = '';
    if ($cursor !== null) $parts .= i64le($cursor);
    $parts .= pack('V', count($items));
    foreach ($items as $it) {
        if ($it === null) $parts .= "\x00\x00\x00\x00\x00";
        else $parts .= chr(1) . pack('V', strlen($it)) . $it;
    }
    return reply(5, $parts, $id);
}

$alive = function (string $k) use (&$kv, &$ctr, &$sets, &$hash, &$exp): bool {
    if (isset($exp[$k]) && microtime(true) > $exp[$k]) {
        unset($kv[$k], $ctr[$k], $sets[$k], $hash[$k], $exp[$k]);
        return false;
    }
    return isset($kv[$k]) || isset($ctr[$k]) || isset($sets[$k]) ||
        isset($hash[$k]);
};

function parseRequest(string $buf, int $off): ?array
{
    if (strlen($buf) - $off < 8) return null;
    $op = ord($buf[$off]);
    $flags = ord($buf[$off + 1]);
    $keyLen = readU16($buf, $off + 2);
    $bodyLen = readU32($buf, $off + 4);
    $hasId = (bool)($flags & FLAG_HAS_ID);
    $total = 8 + ($hasId ? 4 : 0) + $bodyLen;
    if (strlen($buf) - $off < $total) return null;
    $p = $off + 8;
    $id = null;
    if ($hasId) {
        $id = readU32($buf, $p);
        $p += 4;
    }
    $extLen = 0;
    $ext = [];
    if ($flags & FLAG_HAS_EXT) {
        $extLen = readU16($buf, $p);
        $q = $p + 2;
        $end = $p + $extLen;
        while ($q < $end) {
            $type = ord($buf[$q]);
            $len = readU16($buf, $q + 1);
            $q += 3;
            $v = substr($buf, $q, $len);
            $q += $len;
            if ($type === 0x01) $ext['durability'] = ord($v[0]);
            elseif ($type === 0x02) $ext['deadlineMs'] = readU32($v);
            elseif ($type === 0x03) $ext['idempotencyKey'] = $v;
            elseif ($type === 0x04) $ext['traceId'] = $v;
        }
    }
    $key = substr($buf, $p + $extLen, $keyLen);
    $args = substr($buf, $p + $extLen + $keyLen, $off + $total - $p - $extLen - $keyLen);
    return ['op' => $op, 'flags' => $flags, 'keyLen' => $keyLen, 'key' => $key,
        'args' => $args, 'id' => $id, 'ext' => $ext,
        'fp' => isset($ext['idempotencyKey']) ? chr($op) . $key . $args : null,
        'consumed' => $total, 'rawBody' => substr($buf, $p, $bodyLen)];
}

$execFrame = function (array $f, array &$conn) use (
    &$kv, &$ctr, &$sets, &$hash, &$exp, &$subs, &$psubs, &$seqs, &$dedup,
    $alive, $W, $EPOCH, $authToken
): ?string {
    $op = $f['op'];
    $flags = $f['flags'];
    $key = $f['key'];
    $args = $f['args'];
    $id = $f['id'];
    $ext = $f['ext'];
    $quiet = (bool)($flags & FLAG_QUIET);
    if ($quiet && !in_array($op, $W, true) && $op !== 0x12) {
        return errReply(1, 0, false, 'QUIET illegal on this op', $id);
    }
    if ($quiet && !($conn['features'] & FEATURE_QUIET)) {
        return errReply(5, 0, false, 'QUIET not negotiated', $id);
    }
    if ($id !== null && !($conn['features'] & FEATURE_HAS_ID)) {
        return errReply(5, 0, false, 'HAS_ID not negotiated', $id);
    }
    if (in_array($op, [0x20, 0x21, 0x22, 0x23, 0x24, 0x25], true) &&
        !($conn['features'] & FEATURE_HASH)) {
        return errReply(5, 0, false, 'HASH_OPS not negotiated', $id);
    }
    if (($op === 0x27 || $op === 0x28) &&
        !($conn['features'] & FEATURE_MGET_MSET)) {
        return errReply(5, 0, false, 'MGET_MSET not negotiated', $id);
    }
    if (isset($ext['durability']) &&
        !($conn['features'] & FEATURE_DURABILITY)) {
        return errReply(5, 0, false, 'DURABILITY_LEVELS not negotiated', $id);
    }
    if ($authToken !== null && !$conn['authed'] &&
        !in_array($op, [0x00, 0x19, 0x01, 0x1A], true)) {
        return errReply(8, 0, false, 'unauthenticated', $id);
    }
    $dedupKey = null;
    if (isset($ext['idempotencyKey'])) {
        if (!in_array($op, $W, true) || $op === 0x28) {
            return errReply(1, 0, false, 'idempotency illegal here', $id);
        }
        $dedupKey = $conn['clientId'] . '|' . $key . '|' . $ext['idempotencyKey'];
        if (isset($dedup[$dedupKey])) {
            [$fp, $prev] = $dedup[$dedupKey];
            if ($fp !== $f['fp']) {
                return errReply(16, 0, false, 'idempotency conflict', $id);
            }
            $body = substr($prev, 8 + ((ord($prev[1]) & 2) ? 4 : 0));
            return reply(ord($prev[0]), $body, $id,
                extBlock([chr(0x43) . pack('v', 1) . "\x01"]));
        }
    }
    $k = $key;
    $member = function () use ($args): string {
        return substr($args, 2, readU16($args));
    };
    $out = null;
    switch ($op) {
        case 0x01:
            $out = $args !== '' ? reply(1, $args, $id) : reply(0, '', $id);
            break;
        case 0x02:
            $out = ($alive($k) && isset($kv[$k])) ? reply(1, $kv[$k], $id)
                : reply(4, '', $id);
            break;
        case 0x03:
            $kv[$k] = $args;
            unset($exp[$k]);
            $out = reply(0, '', $id);
            break;
        case 0x04:
            $had = $alive($k);
            unset($kv[$k], $ctr[$k], $sets[$k], $hash[$k], $exp[$k]);
            $out = intReply($had ? 1 : 0, $id);
            break;
        case 0x05: case 0x06: case 0x07:
            $delta = $op === 0x05 ? 1 : readI64($args) * ($op === 0x07 ? -1 : 1);
            $n = ($ctr[$k] ?? 0) + $delta;
            $ctr[$k] = $n;
            $out = intReply($n, $id);
            break;
        case 0x08:
            $ctr[$k] = readI64($args);
            $out = reply(0, '', $id);
            break;
        case 0x09:
            $m = $member();
            $had = isset($sets[$k][$m]);
            $sets[$k][$m] = true;
            $out = intReply($had ? 0 : 1, $id);
            break;
        case 0x0A:
            $m = $member();
            $had = isset($sets[$k][$m]);
            unset($sets[$k][$m]);
            $out = intReply($had ? 1 : 0, $id);
            break;
        case 0x0B:
            $out = reply(3, isset($sets[$k][$member()]) ? "\x01" : "\x00", $id);
            break;
        case 0x0C:
            $out = intReply(count($sets[$k] ?? []), $id);
            break;
        case 0x0D:
            $cursor = readI64($args);
            $count = readU32($args, 8);
            $all = array_keys($sets[$k] ?? []);
            sort($all, SORT_STRING);
            $page = array_slice($all, $cursor, $count);
            $next = $cursor + $count < count($all) ? $cursor + $count : 0;
            $out = arrayReply($page, $id, $next);
            break;
        case 0x0E:
            $ttl = readI64($args);
            if ($ttl < 1 || $ttl > 2147483647) {
                $out = errReply(1, 0, false, 'bad ttl', $id);
            } elseif (!$alive($k)) {
                $out = reply(3, "\x00", $id);
            } else {
                $exp[$k] = microtime(true) + $ttl / 1000;
                $out = reply(3, "\x01", $id);
            }
            break;
        case 0x0F:
            $out = intReply(!$alive($k) ? -2
                : (isset($exp[$k])
                    ? max(0, (int)(($exp[$k] - microtime(true)) * 1000)) : -1), $id);
            break;
        case 0x10:
            $kv[$k] = substr($args, 8);
            $exp[$k] = microtime(true) + readI64($args) / 1000;
            $out = reply(0, '', $id);
            break;
        case 0x11:
            $n = readU16($args, 8);
            $added = isset($sets[$k][substr($args, 10, $n)]) ? 0 : 1;
            $sets[$k][substr($args, 10, $n)] = true;
            $exp[$k] = microtime(true) + readI64($args) / 1000;
            $out = intReply($added, $id);
            break;
        case 0x12:
            if (strlen($args) > 262144) {
                $out = errReply(10, 0, false, 'push payload too large', $id);
                break;
            }
            $seq = ($seqs[$k] ?? 0) + 1;
            $seqs[$k] = $seq;
            $delivered = 0;
            $push = function (?string $pattern) use ($k, $seq, $args, $EPOCH): string {
                $pat = $pattern ?? '';
                $body = pack('v', strlen($k)) . $k . pack('v', strlen($pat)) .
                    $pat . i64le($seq) . i64le($EPOCH) . $args;
                return reply(8, $body);
            };
            foreach ($subs[$k] ?? [] as $s) {
                if (@fwrite($s, $push(null)) !== false) $delivered++;
            }
            foreach ($psubs as $pat => $socks) {
                $prefix = str_ends_with($pat, '*') ? substr($pat, 0, -1) : $pat;
                if (str_starts_with($k, $prefix)) {
                    foreach ($socks as $s) {
                        if (@fwrite($s, $push($pat)) !== false) $delivered++;
                    }
                }
            }
            $out = intReply($delivered, $id);
            break;
        case 0x13:
            $subs[$k][(int)$conn["sock"]] = $conn['sock'];
            $conn['chans'][$k] = true;
            $out = reply(0, '', $id);
            break;
        case 0x14:
            $psubs[$k][(int)$conn["sock"]] = $conn['sock'];
            $conn['pchans'][$k] = true;
            $out = reply(0, '', $id);
            break;
        case 0x15:
            if ($k !== '') {
                unset($subs[$k][(int)$conn["sock"]], $conn['chans'][$k]);
            } else {
                foreach (array_keys($conn['chans']) as $c) {
                    unset($subs[$c][(int)$conn["sock"]]);
                }
                $conn['chans'] = [];
            }
            $out = reply(0, '', $id);
            break;
        case 0x16:
            $prefix = str_ends_with($k, '*') ? substr($k, 0, -1) : $k;
            $chans = [];
            foreach ($subs as $c => $socks) {
                if ($socks && str_starts_with($c, $prefix)) $chans[] = $c;
            }
            $out = arrayReply($chans, $id);
            break;
        case 0x18:
            $entries = [['keys', count($kv)], ['connections', 1],
                ['epoch', $EPOCH]];
            $parts = pack('V', count($entries));
            foreach ($entries as [$name, $v]) {
                $parts .= pack('v', strlen($name)) . $name .
                    chr(2) . pack('V', 8) . i64le($v);
            }
            $out = reply(6, $parts, $id);
            break;
        case 0x19:
            if ($authToken !== null && $args === $authToken) {
                $conn['authed'] = true;
                $out = reply(0, '', $id);
            } else {
                $out = errReply(8, 0, false, 'unauthenticated', $id);
            }
            break;
        case 0x1A:
            $out = reply(0, '', $id);
            $conn['quit'] = true;
            break;
        case 0x1B:
            $out = intReply(0, $id);
            break;
        case 0x20:
            $n = readU16($args);
            $hash[$k][substr($args, 2, $n)] = substr($args, 2 + $n);
            $out = reply(0, '', $id);
            break;
        case 0x21:
            $n = readU16($args);
            $v = $hash[$k][substr($args, 2, $n)] ?? null;
            $out = $v !== null ? reply(1, $v, $id) : reply(4, '', $id);
            break;
        case 0x22:
            $n = readU16($args);
            $f = substr($args, 2, $n);
            $had = isset($hash[$k][$f]);
            unset($hash[$k][$f]);
            $out = intReply($had ? 1 : 0, $id);
            break;
        case 0x23:
            $m = $hash[$k] ?? [];
            $parts = pack('V', count($m));
            foreach ($m as $f => $v) {
                $parts .= pack('v', strlen($f)) . $f .
                    chr(1) . pack('V', strlen($v)) . $v;
            }
            $out = reply(6, $parts, $id);
            break;
        case 0x24:
            $out = intReply(count($hash[$k] ?? []), $id);
            break;
        case 0x25:
            $n = readU16($args);
            $f = substr($args, 2, $n);
            $v = (isset($hash[$k][$f]) ? (int)$hash[$k][$f] : 0) +
                readI64($args, 2 + $n);
            $hash[$k][$f] = (string)$v;
            $out = intReply($v, $id);
            break;
        case 0x26:
            $cursor = readI64($args);
            $count = readU32($args, 8);
            $all = array_filter(array_keys($kv),
                fn($x) => str_starts_with($x, $k));
            sort($all, SORT_STRING);
            $all = array_values($all);
            $page = array_slice($all, $cursor, $count);
            $next = $cursor + $count < count($all) ? $cursor + $count : 0;
            $out = arrayReply($page, $id, $next);
            break;
        case 0x27:
            $count = readU32($args);
            $p = 4;
            $items = [];
            for ($i = 0; $i < $count; $i++) {
                $n = readU16($args, $p);
                $p += 2;
                $kk = substr($args, $p, $n);
                $p += $n;
                $items[] = ($alive($kk) && isset($kv[$kk])) ? $kv[$kk] : null;
            }
            $out = arrayReply($items, $id);
            break;
        case 0x28:
            $count = readU32($args);
            $p = 4;
            for ($i = 0; $i < $count; $i++) {
                $n = readU16($args, $p);
                $p += 2;
                $kk = substr($args, $p, $n);
                $p += $n;
                $vl = readU32($args, $p);
                $p += 4;
                $kv[$kk] = substr($args, $p, $vl);
                $p += $vl;
            }
            $out = intReply($count, $id);
            break;
        default:
            $out = errReply(2, 0, false, 'unknown opcode', $id);
    }
    if ($dedupKey !== null && ord($out[0]) !== 7) {
        $dedup[$dedupKey] = [$f['fp'], $out];
    }
    if ($quiet) return null;
    if (in_array($op, $W, true) &&
        ($conn['features'] & FEATURE_DURABILITY) && ord($out[0]) !== 7) {
        $body = substr($out, 8 + ((ord($out[1]) & 2) ? 4 : 0));
        $lvl = $ext['durability'] ?? 1;
        $out = reply(ord($out[0]), $body, $id,
            extBlock([chr(0x41) . pack('v', 1) . chr($lvl)]));
    }
    return $out;
};

$handleV1 = function (string $line, array &$conn) use (
    &$kv, &$ctr, &$sets, &$subs, $alive
): string {
    $parts = explode(' ', $line);
    $c = $parts[0];
    $a = $parts[1] ?? null;
    $b = $parts[2] ?? null;
    switch ($c) {
        case 'PING': return "+PONG\n";
        case 'QUIT': return "+OK\n";
        case 'SET': $kv[$a] = $b; return "+OK\n";
        case 'GET': return isset($kv[$a]) ? '$' . $kv[$a] . "\n" : "$-1\n";
        case 'DEL':
            $had = isset($kv[$a]);
            unset($kv[$a]);
            return ':' . ($had ? 1 : 0) . "\n";
        case 'INCR': $ctr[$a] = ($ctr[$a] ?? 0) + 1; return ':' . $ctr[$a] . "\n";
        case 'INCRBY': $ctr[$a] = ($ctr[$a] ?? 0) + (int)$b; return ':' . $ctr[$a] . "\n";
        case 'DECR': $ctr[$a] = ($ctr[$a] ?? 0) - (int)($b ?? 1); return ':' . $ctr[$a] . "\n";
        case 'ADDSET': $sets[$a][$b] = true; return "+OK\n";
        case 'HASSET': return ':' . (isset($sets[$a][$b]) ? 1 : 0) . "\n";
        case 'DELSET':
            $had = isset($sets[$a][$b]);
            unset($sets[$a][$b]);
            return ':' . ($had ? 1 : 0) . "\n";
        case 'CARD': return ':' . count($sets[$a] ?? []) . "\n";
        case 'MEMBERS':
            $m = array_keys($sets[$a] ?? []);
            sort($m, SORT_STRING);
            return '*' . count($m) . "\n" .
                implode('', array_map(fn($x) => '$' . $x . "\n", $m));
        case 'EXPIRE': return $alive($a) ? ":1\n" : ":0\n";
        case 'TTL': return $alive($a) ? ":-1\n" : ":-2\n";
        case 'PUBLISH':
            $targets = $subs[$a] ?? [];
            foreach ($targets as $s) @fwrite($s, "! $a $b\n");
            return ':' . count($targets) . "\n";
        case 'SUBSCRIBE':
            $subs[$a][(int)$conn["sock"]] = $conn['sock'];
            $conn['chans'][$a] = true;
            return "+OK 1\n";
        case 'UNSUBSCRIBE':
            unset($subs[$a][(int)$conn["sock"]]);
            return "+OK\n";
        default: return "-ERR unknown command\n";
    }
};

$ctx = stream_context_create(['socket' => ['backlog' => 128]]);
$server = stream_socket_server('tcp://127.0.0.1:0', $errno, $errstr,
    STREAM_SERVER_BIND | STREAM_SERVER_LISTEN, $ctx);
if (!$server) {
    fwrite(STDERR, "listen failed: $errstr\n");
    exit(1);
}
$name = stream_socket_get_name($server, false);
$port = (int)substr($name, strrpos($name, ':') + 1);
fwrite(STDOUT, "PORT $port\n");
fflush(STDOUT);
stream_set_blocking($server, false);

$clients = []; // uid => ['sock'=>, 'buf'=>, 'conn'=>] (uid never reused:
// PHP resource ids ARE reused after fclose, which raced accept vs EOF)
$nextClientId = 1;
while (true) {
    $read = [$server];
    foreach ($clients as $cl) $read[] = $cl['sock'];
    $write = $except = null;
    if (@stream_select($read, $write, $except, 5) < 1) continue;
    foreach ($read as $sock) {
        if ($sock === $server) {
            $accepted = @stream_socket_accept($server, 0);
            if ($accepted) {
                stream_set_blocking($accepted, false);
                $clients[$nextClientId++] = ['sock' => $accepted, 'buf' => '',
                    'conn' => ['sock' => $accepted, 'features' => 0,
                        'negotiated' => false, 'chans' => [], 'pchans' => [],
                        'authed' => $authToken === null, 'clientId' => '',
                        'quit' => false]];
            }
            continue;
        }
        $id = null;
        foreach ($clients as $uid => $cl) {
            if ($cl['sock'] === $sock) {
                $id = $uid;
                break;
            }
        }
        if ($id === null) continue;
        $chunk = @fread($sock, 65536);
        if ($chunk === false || $chunk === '') {
            foreach (array_keys($clients[$id]['conn']['chans']) as $c) {
                unset($subs[$c][(int)$sock]);
            }
            foreach (array_keys($clients[$id]['conn']['pchans']) as $c) {
                unset($psubs[$c][(int)$sock]);
            }
            fclose($sock);
            unset($clients[$id]);
            continue;
        }
        $clients[$id]['buf'] .= $chunk;
        $conn = &$clients[$id]['conn'];
        if ($mode === 'v1') {
            $out = '';
            while (($i = strpos($clients[$id]['buf'], "\n")) !== false) {
                $line = rtrim(substr($clients[$id]['buf'], 0, $i), "\r");
                $clients[$id]['buf'] = substr($clients[$id]['buf'], $i + 1);
                $out .= $handleV1($line, $conn);
                if ($line === 'QUIT') {
                    fwrite($sock, $out);
                    fclose($sock);
                    unset($clients[$id]);
                    continue 2;
                }
            }
            if ($out !== '') fwrite($sock, $out);
            continue;
        }
        $out = '';
        $off = 0;
        $buf = $clients[$id]['buf'];
        $close = false;
        while ($off < strlen($buf)) {
            $f = parseRequest($buf, $off);
            if ($f === null) break;
            $off += $f['consumed'];
            if (!$conn['negotiated'] && $f['op'] !== 0x00) {
                $out .= errReply(6, 0, false, 'not negotiated', $f['id']);
                $close = true;
                break;
            }
            if ($f['op'] === 0x00) {
                if ($conn['negotiated']) {
                    $out .= errReply(7, 0, false, 'already negotiated', $f['id']);
                    continue;
                }
                $body = $f['rawBody'];
                $protoMin = readU16($body);
                $protoMax = readU16($body, 2);
                $supported = readU32($body, 4);
                $required = readU32($body, 8);
                if ($protoMax < 2 || $protoMin > 2) {
                    $out .= errReply(4, 0, false, 'version', $f['id']);
                    continue;
                }
                $conn['features'] = $supported & $features;
                if ($required & ~$features) {
                    $det = chr(0x02) . pack('v', 4) .
                        pack('V', $required & ~$features);
                    $out .= errReply(5, 0, false, 'missing features',
                        $f['id'], [$det]);
                    continue;
                }
                $conn['clientId'] = substr($body, 24, 16);
                $conn['negotiated'] = true;
                $fixed = pack('v', 2) . pack('V', $conn['features']) .
                    pack('V', 1024) . pack('V', 1048576) .
                    pack('V', min(readU32($body, 12), $maxFrameBody)) .
                    pack('V', 10000) . pack('V', 1024) .
                    pack('V', 16777216) .
                    pack('V', min(readU32($body, 20), 262144)) .
                    chr(1) . chr(3) . chr($authToken !== null ? 1 : 0) .
                    chr(0) . i64le($EPOCH) . pack('V', 86400000);
                $tlv = fn(int $t, string $v): string =>
                    chr($t) . pack('v', strlen($v)) . $v;
                $u32 = fn(int $t, int $v): string =>
                    chr($t) . pack('v', 4) . pack('V', $v);
                $bodyOut = $fixed . $tlv(0x41, 'mock-node') .
                    $tlv(0x42, 'mock-2.2.1') . $u32(0x43, 16777216) .
                    $u32(0x44, 1048576);
                $out .= reply(0, $bodyOut, $f['id']);
                continue;
            }
            if ($f['op'] === 0x17) {
                if ($f['flags'] & FLAG_QUIET) {
                    $out .= errReply(1, 0, false, 'QUIET on outer BATCH', $f['id']);
                    continue;
                }
                if (!($conn['features'] & FEATURE_BATCH)) {
                    $out .= errReply(5, 0, false, 'BATCH not negotiated', $f['id']);
                    continue;
                }
                if ($f['keyLen'] !== 0) {
                    $close = true;
                    break;
                }
                $sub = $f['rawBody'];
                if ($f['flags'] & FLAG_HAS_EXT) {
                    $sub = substr($sub, readU16($sub));
                }
                $subs2 = [];
                $soff = 0;
                $bad = false;
                while ($soff < strlen($sub)) {
                    $sf = parseRequest($sub, $soff);
                    if ($sf === null) {
                        $bad = true;
                        break;
                    }
                    $soff += $sf['consumed'];
                    $subs2[] = $sf;
                }
                if ($bad || $soff !== strlen($sub)) {
                    $close = true;
                    break;
                }
                $slots = [];
                foreach ($subs2 as $sf) {
                    if (in_array($sf['op'], [0x17, 0x00, 0x1A, 0x13, 0x14], true)) {
                        if (!($sf['flags'] & FLAG_QUIET)) {
                            $slots[] = errReply(1, 0, false,
                                'illegal in batch', $sf['id']);
                        }
                        continue;
                    }
                    $r = $execFrame($sf, $conn);
                    if ($r !== null) $slots[] = $r;
                }
                $chunks = [];
                $cur = [];
                $curLen = 0;
                foreach ($slots as $s) {
                    if ($curLen + strlen($s) > $maxFrameBody && $cur) {
                        $chunks[] = $cur;
                        $cur = [];
                        $curLen = 0;
                    }
                    $cur[] = $s;
                    $curLen += strlen($s);
                }
                $chunks[] = $cur;
                foreach ($chunks as $i => $c) {
                    $out .= reply(9, implode('', $c), $f['id'], null,
                        $i < count($chunks) - 1);
                }
                continue;
            }
            $r = $execFrame($f, $conn);
            if ($r !== null) $out .= $r;
            if ($conn['quit']) {
                $close = true;
                break;
            }
        }
        $clients[$id]['buf'] = substr($buf, $off);
        if ($out !== '') @fwrite($sock, $out);
        unset($conn);
        if ($close) {
            fclose($sock);
            unset($clients[$id]);
        }
    }
}
