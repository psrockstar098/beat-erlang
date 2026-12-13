<?php
declare(strict_types=1);

/*
 * BEAT Protocol v2.2.1 client for PHP >= 8.1. Zero dependencies,
 * streams only (no ext-sockets required; openssl stream context for TLS).
 * Spec: beat-protocol-design.md v2.2.1 (8-byte header, HELLO negotiation,
 * BATCH/QUIET/PUSH, extension TLVs, durability L0-L3, structured errors).
 * v1 stays in Beat.php untouched; connectAuto() falls back to it only when
 * the caller allows (never silently with auth requirements).
 *
 * Safety contract (spec 9E/22): mutations are NEVER auto-retried. IO
 * failure or timeout after the frame was flushed surfaces
 * executionState="MAYBE_COMMITTED" (maybeCommitted=true); before flush it
 * is "NOT_EXECUTED". Reconnect redials + HELLO + resubscribes only.
 * BATCH is an envelope, not a transaction (9A).
 */

namespace Beat\V2;

const OP_HELLO = 0x00, OP_PING = 0x01, OP_GET = 0x02, OP_SET = 0x03,
    OP_DEL = 0x04, OP_INCR = 0x05, OP_INCRBY = 0x06, OP_DECRBY = 0x07,
    OP_SETCTR = 0x08, OP_ADDSET = 0x09, OP_DELSET = 0x0A, OP_HASSET = 0x0B,
    OP_CARD = 0x0C, OP_MEMBERS = 0x0D, OP_EXPIRE = 0x0E, OP_TTL = 0x0F,
    OP_SETEX = 0x10, OP_ADDSETEX = 0x11, OP_PUBLISH = 0x12,
    OP_SUBSCRIBE = 0x13, OP_PSUBSCRIBE = 0x14, OP_UNSUBSCRIBE = 0x15,
    OP_CHANNELS = 0x16, OP_BATCH = 0x17, OP_STATS = 0x18, OP_AUTH = 0x19,
    OP_QUIT = 0x1A, OP_CANCEL = 0x1B, OP_HSET = 0x20, OP_HGET = 0x21,
    OP_HDEL = 0x22, OP_HGETALL = 0x23, OP_HLEN = 0x24, OP_HINCRBY = 0x25,
    OP_SCAN = 0x26, OP_MGET = 0x27, OP_MSET = 0x28;
const REPLY_OK = 0, REPLY_VALUE = 1, REPLY_INT = 2, REPLY_BOOL = 3,
    REPLY_NULL = 4, REPLY_ARRAY = 5, REPLY_MAP = 6, REPLY_ERROR = 7,
    REPLY_PUSH = 8, REPLY_BATCH = 9;
const FLAG_QUIET = 0x01, FLAG_HAS_ID = 0x02, FLAG_BATCH = 0x04,
    FLAG_HAS_EXT = 0x10, FLAG_MORE = 0x04;
const FEATURE_BATCH = 1, FEATURE_PUSH_SAME_CONN = 2, FEATURE_QUIET = 4,
    FEATURE_HAS_ID = 8, FEATURE_DEADLINE = 16, FEATURE_IDEMPOTENCY = 32,
    FEATURE_DURABILITY = 64, FEATURE_AUTH = 128, FEATURE_HASH = 256,
    FEATURE_MGET_MSET = 512, ALL_FEATURES = 0x3FF;
const MAX_VALUE = 1048576, MAX_FRAME = 16777216, MAX_PUSH = 262144;

const ERR_NAMES = [1 => 'MALFORMED', 2 => 'UNKNOWN_OP',
    3 => 'UNKNOWN_EXTENSION', 4 => 'VERSION', 5 => 'FEATURE',
    6 => 'NOT_NEGOTIATED', 7 => 'ALREADY_NEGOTIATED', 8 => 'UNAUTHENTICATED',
    9 => 'FORBIDDEN', 10 => 'TOO_LARGE', 11 => 'OVERLOADED',
    12 => 'DEADLINE_EXCEEDED', 13 => 'CANCELLED', 14 => 'TYPE_ERROR',
    15 => 'OVERFLOW', 16 => 'IDEMPOTENCY_CONFLICT', 17 => 'IN_PROGRESS',
    18 => 'DURABILITY_UNSUPPORTED', 19 => 'CURSOR_EXPIRED',
    20 => 'UNAVAILABLE', 21 => 'INTERNAL'];
const EXEC_STATES = ['NOT_EXECUTED', 'MAYBE_COMMITTED', 'EXECUTED_PARTIAL',
    'EXECUTED_FAILED'];

class BeatV2Error extends \RuntimeException
{
    public readonly ?string $codeName;
    public readonly bool $maybeCommitted;

    public function __construct(
        public readonly string $kind,
        string $message,
        public readonly ?int $errorCode = null,
        public readonly string $executionState = 'NOT_EXECUTED',
        public readonly bool $retryable = false,
        public readonly array $details = [],
        ?\Throwable $previous = null,
    ) {
        parent::__construct($message, 0, $previous);
        $this->codeName = $errorCode !== null ? (ERR_NAMES[$errorCode] ?? "CODE_$errorCode") : null;
        $this->code = $errorCode ?? 0;
        $this->maybeCommitted = $executionState === 'MAYBE_COMMITTED';
    }
}

class ServerErrorV2 extends BeatV2Error
{
    public function __construct(
        int $code, string $executionState, bool $retryable, array $details,
        public readonly string $serverMessage,
    ) {
        parent::__construct('server',
            'beat v2: ' . (ERR_NAMES[$code] ?? $code) . ': ' . $serverMessage,
            $code, $executionState, $retryable, $details);
    }
}

function localErr(string $msg, int $code = 1): BeatV2Error
{
    return new BeatV2Error('invalid', "beat v2: $msg", $code);
}
function protoErr(string $msg): BeatV2Error
{
    return new BeatV2Error('protocol', "beat v2: protocol error: $msg",
        null, 'MAYBE_COMMITTED');
}
function idempotencyKey(): string
{
    return random_bytes(16);
}

// ------------------------------------------------------------------- codec
function i64le(int $v): string
{
    return pack('V2', $v & 0xFFFFFFFF, ($v >> 32) & 0xFFFFFFFF);
}
function u64le(int $v): string
{
    return pack('V2', $v & 0xFFFFFFFF, ($v >> 32) & 0xFFFFFFFF);
}
function readI64(string $b, int $off = 0): int
{
    $p = unpack('V2', $b, $off);
    $v = $p[1] | ($p[2] << 32);
    return $v; // PHP int is signed 64; high bit already sign-extends via <<
}
function readU32(string $b, int $off = 0): int
{
    return unpack('V', $b, $off)[1];
}
function readU16(string $b, int $off = 0): int
{
    return unpack('v', $b, $off)[1];
}

function buildExt(?int $durability = null, ?int $deadlineMs = null,
                  ?string $idempotencyKey = null, ?string $traceId = null): ?string
{
    $parts = [];
    if ($durability !== null) {
        if ($durability < 0 || $durability > 3) {
            throw localErr('durability must be 0..3 (L0..L3)');
        }
        $parts[] = chr(0x01) . pack('v', 1) . chr($durability);
    }
    if ($deadlineMs !== null) {
        if ($deadlineMs < 0 || $deadlineMs > 600000) {
            throw localErr('deadlineMs must be 0..600000');
        }
        $parts[] = chr(0x02) . pack('v', 4) . pack('V', $deadlineMs);
    }
    foreach ([[0x03, $idempotencyKey, 'idempotencyKey'],
              [0x04, $traceId, 'traceId']] as [$type, $v, $what]) {
        if ($v === null) continue;
        if (strlen($v) !== 16) throw localErr("$what must be exactly 16 bytes");
        $parts[] = chr($type) . pack('v', 16) . $v;
    }
    if (!$parts) return null;
    $body = implode('', $parts);
    return pack('v', strlen($body) + 2) . $body;
}

function parseExt(string $buf, int $off, int $extLen): array
{
    $ext = [];
    $p = $off + 2;
    $end = $off + $extLen;
    while ($p < $end) {
        if ($p + 3 > $end) throw protoErr('truncated extension TLV');
        $type = ord($buf[$p]);
        $len = readU16($buf, $p + 1);
        $p += 3;
        if ($p + $len > $end) throw protoErr('extension TLV overruns block');
        $v = substr($buf, $p, $len);
        $p += $len;
        if ($type === 0x41 && $len === 1) $ext['durabilityAchieved'] = ord($v[0]);
        elseif ($type === 0x42 && $len === 4) $ext['appliedCount'] = readU32($v);
        elseif ($type === 0x43 && $len === 1) $ext['deduped'] = $v[0] === "\x01";
        elseif ($type === 0x44 && $len === 8) $ext['serverEpoch'] = readI64($v);
        elseif ($type === 0x45) $ext['outcomeBitmap'] = $v;
        elseif ($type < 0x80) $ext['unknown'][] = [$type, $v];
        else throw protoErr(sprintf('critical unknown reply extension 0x%02x', $type));
    }
    if ($p !== $end) throw protoErr('extension block does not tile');
    return $ext;
}

function encodeFrame(int $opcode, ?string $key = null, ?string $args = null,
                     bool $quiet = false, ?int $id = null, ?string $ext = null,
                     bool $batch = false): string
{
    $key ??= '';
    $args ??= '';
    $ext ??= '';
    $flags = ($quiet ? FLAG_QUIET : 0) | ($id !== null ? FLAG_HAS_ID : 0) |
        ($batch ? FLAG_BATCH : 0) | ($ext !== '' ? FLAG_HAS_EXT : 0);
    $bodyLen = strlen($ext) + strlen($key) + strlen($args);
    $head = chr($opcode) . chr($flags) . pack('v', strlen($key)) .
        pack('V', $bodyLen);
    if ($id !== null) $head .= pack('V', $id & 0xFFFFFFFF);
    return $head . $ext . $key . $args;
}

/** Parse one reply frame at $buf[$off..]; null if incomplete. */
function decodeFrame(string $buf, int $off = 0, int $maxBody = MAX_FRAME): ?array
{
    if (strlen($buf) - $off < 8) return null;
    $type = ord($buf[$off]);
    $flags = ord($buf[$off + 1]);
    if ($flags & ~0x16) {
        throw protoErr(sprintf('reserved reply flag bits set (0x%02x)', $flags));
    }
    if (($flags & FLAG_MORE) && $type !== REPLY_BATCH) {
        throw protoErr('MORE flag on non-BATCH_REPLY');
    }
    $bodyLen = readU32($buf, $off + 4);
    if ($bodyLen > $maxBody) {
        throw protoErr("reply body_len $bodyLen exceeds negotiated cap $maxBody");
    }
    $hasId = (bool)($flags & FLAG_HAS_ID);
    $total = 8 + ($hasId ? 4 : 0) + $bodyLen;
    if (strlen($buf) - $off < $total) return null;
    $p = $off + 8;
    $id = null;
    if ($hasId) {
        $id = readU32($buf, $p);
        $p += 4;
    }
    $ext = null;
    $extLen = 0;
    if ($flags & FLAG_HAS_EXT) {
        if ($bodyLen < 2) throw protoErr('HAS_EXT with body_len < 2');
        $extLen = readU16($buf, $p);
        if ($extLen < 2 || $extLen > $bodyLen) {
            throw protoErr('ext_len out of range');
        }
        $ext = parseExt($buf, $p, $extLen);
    }
    return ['type' => $type, 'flags' => $flags, 'id' => $id, 'ext' => $ext,
        'body' => substr($buf, $p + $extLen, $off + $total - $p - $extLen),
        'consumed' => $total];
}

function parseElement(string $buf, int $p, int $end): array
{
    if ($p + 5 > $end) throw protoErr('truncated collection element');
    $tag = ord($buf[$p]);
    $len = readU32($buf, $p + 1);
    $p += 5;
    if ($p + $len > $end) throw protoErr('collection element overruns body');
    $v = substr($buf, $p, $len);
    $value = match ($tag) {
        0 => $len === 0 ? null : throw protoErr('NULL element with len != 0'),
        1 => $v,
        2 => $len === 8 ? readI64($v) : throw protoErr('INT element len != 8'),
        3 => ($len === 1 && ord($v[0]) <= 1) ? $v[0] === "\x01"
            : throw protoErr('bad BOOL element'),
        default => throw protoErr("unknown element tag $tag"),
    };
    return [$value, $p + $len];
}

function parseArrayBody(string $body, int $prefix = 0): array
{
    if (strlen($body) < $prefix + 4) throw protoErr('truncated ARRAY');
    $count = readU32($body, $prefix);
    if ($count > 40000) throw protoErr("ARRAY count $count over cap");
    $out = [];
    $p = $prefix + 4;
    for ($i = 0; $i < $count; $i++) {
        [$v, $p] = parseElement($body, $p, strlen($body));
        $out[] = $v;
    }
    if ($p !== strlen($body)) throw protoErr('ARRAY body does not tile');
    return $out;
}

function parseMapBody(string $body): array
{
    if (strlen($body) < 4) throw protoErr('truncated MAP');
    $count = readU32($body);
    if ($count > 40000) throw protoErr("MAP count $count over cap");
    $out = [];
    $p = 4;
    for ($i = 0; $i < $count; $i++) {
        if ($p + 2 > strlen($body)) throw protoErr('truncated MAP key');
        $klen = readU16($body, $p);
        $p += 2;
        if ($p + $klen > strlen($body)) throw protoErr('MAP key overruns body');
        $k = substr($body, $p, $klen);
        $p += $klen;
        if (array_key_exists($k, $out)) throw protoErr('duplicate MAP key');
        [$v, $p] = parseElement($body, $p, strlen($body));
        $out[$k] = $v;
    }
    if ($p !== strlen($body)) throw protoErr('MAP body does not tile');
    return $out;
}

function parseErrorBody(string $body, ?array $ext = null): ServerErrorV2
{
    if (strlen($body) < 6) throw protoErr('truncated ERROR body');
    $code = readU16($body);
    $state = EXEC_STATES[ord($body[2])] ?? 'MAYBE_COMMITTED';
    $retryable = $body[3] === "\x01";
    $detailLen = readU16($body, 4);
    if (6 + $detailLen > strlen($body)) throw protoErr('ERROR detail overruns body');
    $details = [];
    $p = 6;
    $end = 6 + $detailLen;
    while ($p < $end) {
        if ($p + 3 > $end) throw protoErr('truncated ERROR detail TLV');
        $type = ord($body[$p]);
        $len = readU16($body, $p + 1);
        $p += 3;
        if ($p + $len > $end) throw protoErr('ERROR detail TLV overruns');
        $v = substr($body, $p, $len);
        $p += $len;
        if ($type === 0x01 && $len === 4) $details['appliedCount'] = readU32($v);
        elseif ($type === 0x02 && $len === 4) $details['missingFeatures'] = readU32($v);
        elseif ($type === 0x03) $details['limitName'] = $v;
        elseif ($type === 0x04 && $len === 8) $details['limitValue'] = readI64($v);
        elseif ($type === 0x05 && $len === 4) $details['targetId'] = readU32($v);
        elseif ($type === 0x06) $details['outcomeBitmap'] = $v;
        elseif ($type === 0x07 && $len === 16) $details['traceId'] = $v;
    }
    if ($ext !== null) {
        $details['appliedCount'] ??= $ext['appliedCount'] ?? null;
        if ($details['appliedCount'] === null) unset($details['appliedCount']);
        if (isset($ext['outcomeBitmap']) && !isset($details['outcomeBitmap'])) {
            $details['outcomeBitmap'] = $ext['outcomeBitmap'];
        }
    }
    return new ServerErrorV2($code, $state, $retryable, $details,
        substr($body, $end));
}

function parsePushBody(string $body): array
{
    $p = 0;
    $readStr = function () use ($body, &$p): string {
        if ($p + 2 > strlen($body)) throw protoErr('truncated PUSH');
        $n = readU16($body, $p);
        $p += 2;
        if ($p + $n > strlen($body)) throw protoErr('PUSH field overruns body');
        $s = substr($body, $p, $n);
        $p += $n;
        return $s;
    };
    $channel = $readStr();
    $pattern = $readStr();
    if ($p + 16 > strlen($body)) throw protoErr('truncated PUSH seq/epoch');
    $seq = readI64($body, $p);
    $epoch = readI64($body, $p + 8);
    $p += 16;
    return ['channel' => $channel, 'pattern' => $pattern ?: null,
        'seq' => $seq, 'epoch' => $epoch, 'message' => substr($body, $p),
        'gap' => false];
}

// ------------------------------------------------------------------- HELLO
function encodeHelloRequest(array $o = []): string
{
    $tlvs = '';
    foreach ([[0x01, $o['clientName'] ?? null, 64],
              [0x02, $o['sdkName'] ?? 'beat-php', 64],
              [0x03, $o['sdkVersion'] ?? '0.2.0', 32]] as [$type, $v, $max]) {
        if (!$v) continue;
        $b = substr((string)$v, 0, $max);
        $tlvs .= chr($type) . pack('v', strlen($b)) . $b;
    }
    $fixed = pack('v2', 2, 2) .
        pack('V', $o['featuresSupported'] ?? ALL_FEATURES) .
        pack('V', $o['featuresRequired'] ?? 0) .
        pack('V', $o['maxFrameBodyRecv'] ?? MAX_FRAME) .
        pack('V', $o['maxValueRecv'] ?? MAX_VALUE) .
        pack('V', $o['maxPushPayloadRecv'] ?? MAX_PUSH);
    $cid = isset($o['clientId']) ? substr($o['clientId'], 0, 16) : '';
    $fixed .= $cid . str_repeat("\x00", 16 - strlen($cid));
    return encodeFrame(OP_HELLO, null, $fixed . $tlvs);
}

function decodeHelloReply(string $body): array
{
    if (strlen($body) < 50) throw protoErr('HELLO reply fixed part < 50 bytes');
    $h = [
        'proto' => readU16($body), 'features' => readU32($body, 2),
        'maxKey' => readU32($body, 6), 'maxValue' => readU32($body, 10),
        'maxFrameBody' => readU32($body, 14),
        'maxBatchOps' => readU32($body, 18),
        'maxInflightFrames' => readU32($body, 22),
        'maxInflightBytes' => readU32($body, 26),
        'maxPushPayload' => readU32($body, 30),
        'defaultDurability' => ord($body[34]),
        'maxDurability' => ord($body[35]),
        'authRequired' => $body[36] === "\x01",
        'serverEpoch' => readI64($body, 38),
        'idempotencyWindowMs' => readU32($body, 46),
        'maxFrameBodyToServer' => MAX_FRAME, 'maxValueToServer' => MAX_VALUE,
        'nodeId' => null, 'serverVersion' => null,
    ];
    $p = 50;
    while ($p < strlen($body)) {
        if ($p + 3 > strlen($body)) throw protoErr('truncated HELLO TLV');
        $type = ord($body[$p]);
        $len = readU16($body, $p + 1);
        $p += 3;
        if ($p + $len > strlen($body)) throw protoErr('HELLO TLV overruns body');
        $v = substr($body, $p, $len);
        $p += $len;
        if ($type === 0x41) $h['nodeId'] = $v;
        elseif ($type === 0x42) $h['serverVersion'] = $v;
        elseif ($type === 0x43 && $len === 4) $h['maxFrameBodyToServer'] = readU32($v);
        elseif ($type === 0x44 && $len === 4) $h['maxValueToServer'] = readU32($v);
    }
    return $h;
}

// ------------------------------------------------------------ op encoding
const WRITE_OPS = ['set' => 1, 'del' => 1, 'incr' => 1, 'incrby' => 1,
    'decrby' => 1, 'setctr' => 1, 'addset' => 1, 'delset' => 1,
    'expire' => 1, 'setex' => 1, 'addsetex' => 1, 'hset' => 1, 'hdel' => 1,
    'hincrby' => 1, 'mset' => 1];
const EXPECT = ['ping' => 'any', 'get' => 'value', 'hget' => 'value',
    'set' => 'ok', 'setex' => 'ok', 'addsetex' => 'ok', 'setctr' => 'ok',
    'subscribe' => 'ok', 'psubscribe' => 'ok', 'unsubscribe' => 'ok',
    'hset' => 'ok', 'auth' => 'ok', 'quit' => 'ok', 'del' => 'int',
    'incr' => 'int', 'incrby' => 'int', 'decrby' => 'int', 'addset' => 'int',
    'delset' => 'int', 'card' => 'int', 'ttl' => 'int', 'publish' => 'int',
    'hdel' => 'int', 'hlen' => 'int', 'hincrby' => 'int', 'cancel' => 'int',
    'mset' => 'int', 'hasset' => 'bool', 'expire' => 'bool',
    'members' => 'members', 'scan' => 'scan', 'channels' => 'array',
    'mget' => 'array', 'hgetall' => 'map', 'stats' => 'map'];
const OPCODES = ['ping' => OP_PING, 'get' => OP_GET, 'set' => OP_SET,
    'del' => OP_DEL, 'incr' => OP_INCR, 'incrby' => OP_INCRBY,
    'decrby' => OP_DECRBY, 'setctr' => OP_SETCTR, 'addset' => OP_ADDSET,
    'delset' => OP_DELSET, 'hasset' => OP_HASSET, 'card' => OP_CARD,
    'members' => OP_MEMBERS, 'expire' => OP_EXPIRE, 'ttl' => OP_TTL,
    'setex' => OP_SETEX, 'addsetex' => OP_ADDSETEX, 'publish' => OP_PUBLISH,
    'subscribe' => OP_SUBSCRIBE, 'psubscribe' => OP_PSUBSCRIBE,
    'unsubscribe' => OP_UNSUBSCRIBE, 'channels' => OP_CHANNELS,
    'stats' => OP_STATS, 'auth' => OP_AUTH, 'quit' => OP_QUIT,
    'cancel' => OP_CANCEL, 'hset' => OP_HSET, 'hget' => OP_HGET,
    'hdel' => OP_HDEL, 'hgetall' => OP_HGETALL, 'hlen' => OP_HLEN,
    'hincrby' => OP_HINCRBY, 'scan' => OP_SCAN, 'mget' => OP_MGET,
    'mset' => OP_MSET];

function u16len(string $b, string $what): string
{
    if (strlen($b) > 0xFFFF) throw localErr("$what too long", 10);
    return pack('v', strlen($b)) . $b;
}

function encodeOp(array $d, array $lim): string
{
    $name = $d['name'];
    $opts = $d['opts'] ?? [];
    if (!isset(OPCODES[$name])) throw localErr("unknown op $name", 2);
    if (!empty($opts['quiet']) && !isset(WRITE_OPS[$name]) && $name !== 'publish') {
        throw localErr("QUIET not legal on $name (spec 5)");
    }
    if (isset($opts['idempotencyKey']) &&
        (!isset(WRITE_OPS[$name]) || $name === 'mset')) {
        throw localErr("idempotencyKey not legal on $name (spec 18)");
    }
    $keyOf = function ($v, string $what = 'key', bool $allowEmpty = false) use ($lim): string {
        $b = (string)$v;
        if (!$allowEmpty && $b === '') throw localErr("$what must not be empty");
        if (strlen($b) > $lim['maxKey']) {
            throw localErr("$what " . strlen($b) . " > max_key {$lim['maxKey']}", 10);
        }
        return $b;
    };
    $valueOf = function ($v, string $what = 'value') use ($lim): string {
        $b = (string)$v;
        if (strlen($b) > $lim['maxValueToServer']) {
            throw localErr("$what " . strlen($b) .
                " > max_value {$lim['maxValueToServer']}", 10);
        }
        return $b;
    };
    $ttlOf = function () use ($d): string {
        $t = $d['ttlMs'] ?? null;
        if (!is_int($t) || $t < 1 || $t > 2147483647) {
            throw localErr('ttlMs must be 1..2147483647 (spec 23)');
        }
        return i64le($t);
    };
    $pageOf = function () use ($d): string {
        $count = $d['count'] ?? 1000;
        if (!is_int($count) || $count < 1 || $count > 10000) {
            throw localErr('count must be 1..10000');
        }
        return u64le($d['cursor'] ?? 0) . pack('V', $count);
    };
    $key = null;
    $args = null;
    switch ($name) {
        case 'ping':
            $args = isset($d['payload']) ? (string)$d['payload'] : null;
            break;
        case 'get': case 'del': case 'incr': case 'card': case 'ttl':
        case 'hgetall': case 'hlen':
            $key = $keyOf($d['key']);
            break;
        case 'set':
            $key = $keyOf($d['key']);
            $args = $valueOf($d['value']);
            break;
        case 'incrby': case 'decrby': case 'setctr':
            $key = $keyOf($d['key']);
            $args = i64le($d['delta'] ?? $d['value']);
            break;
        case 'addset': case 'delset': case 'hasset':
            $key = $keyOf($d['key']);
            $args = u16len((string)$d['member'], 'member');
            break;
        case 'members':
            $key = $keyOf($d['key']);
            $args = $pageOf();
            break;
        case 'scan':
            $key = $keyOf($d['key'] ?? '', 'prefix', true);
            $args = $pageOf();
            break;
        case 'expire':
            $key = $keyOf($d['key']);
            $args = $ttlOf();
            break;
        case 'setex':
            $key = $keyOf($d['key']);
            $args = $ttlOf() . $valueOf($d['value']);
            break;
        case 'addsetex':
            $key = $keyOf($d['key']);
            $args = $ttlOf() . u16len((string)$d['member'], 'member');
            break;
        case 'publish':
            $key = $keyOf($d['channel'], 'channel');
            $m = (string)$d['message'];
            if (strlen($m) > $lim['maxPushPayload']) {
                throw localErr('publish payload ' . strlen($m) .
                    " > max_push_payload {$lim['maxPushPayload']}", 10);
            }
            $args = $m;
            break;
        case 'subscribe':
            $key = $keyOf($d['channel'], 'channel');
            break;
        case 'psubscribe':
            $key = $keyOf($d['pattern'], 'pattern');
            break;
        case 'unsubscribe':
            $key = isset($d['channel']) ? $keyOf($d['channel'], 'channel') : null;
            break;
        case 'channels':
            $key = isset($d['pattern']) ? $keyOf($d['pattern'], 'pattern') : null;
            break;
        case 'stats': case 'quit':
            break;
        case 'auth':
            $t = (string)$d['token'];
            if (strlen($t) > 4096) throw localErr('auth token > 4096 bytes', 10);
            $args = $t;
            break;
        case 'cancel':
            $args = pack('V', ($d['targetId'] ?? 0) & 0xFFFFFFFF);
            break;
        case 'hset':
            $key = $keyOf($d['key']);
            $args = u16len((string)$d['field'], 'field') . $valueOf($d['value']);
            break;
        case 'hget': case 'hdel':
            $key = $keyOf($d['key']);
            $args = u16len((string)$d['field'], 'field');
            break;
        case 'hincrby':
            $key = $keyOf($d['key']);
            $args = u16len((string)$d['field'], 'field') . i64le($d['delta']);
            break;
        case 'mget':
            $keys = $d['keys'] ?? [];
            if (count($keys) < 1 || count($keys) > 10000) {
                throw localErr('mget count must be 1..10000');
            }
            $args = pack('V', count($keys));
            foreach ($keys as $k) $args .= u16len($keyOf($k), 'key');
            break;
        case 'mset':
            $pairs = $d['pairs'] ?? [];
            if (count($pairs) < 1 || count($pairs) > 10000) {
                throw localErr('mset count must be 1..10000');
            }
            $args = pack('V', count($pairs));
            foreach ($pairs as [$k, $v]) {
                $vb = $valueOf($v);
                $args .= u16len($keyOf($k), 'key') . pack('V', strlen($vb)) . $vb;
            }
            break;
    }
    $ext = buildExt($opts['durability'] ?? null, $opts['deadlineMs'] ?? null,
        $opts['idempotencyKey'] ?? null, $opts['traceId'] ?? null);
    $frame = encodeFrame(OPCODES[$name], $key, $args,
        !empty($opts['quiet']), $opts['id'] ?? null, $ext);
    if (strlen($frame) - 8 - (isset($opts['id']) ? 4 : 0) >
        $lim['maxFrameBodyToServer']) {
        throw localErr('frame body exceeds max_frame_body_to_server', 10);
    }
    return $frame;
}

function featureGate(array $d, int $features): void
{
    $opts = $d['opts'] ?? [];
    $need = [];
    if (!empty($opts['quiet'])) $need[] = FEATURE_QUIET;
    if (isset($opts['id'])) $need[] = FEATURE_HAS_ID;
    if (isset($opts['deadlineMs'])) $need[] = FEATURE_DEADLINE;
    if (isset($opts['idempotencyKey'])) $need[] = FEATURE_IDEMPOTENCY;
    if (isset($opts['durability'])) $need[] = FEATURE_DURABILITY;
    if (in_array($d['name'], ['hset', 'hget', 'hdel', 'hgetall', 'hlen',
        'hincrby'], true)) $need[] = FEATURE_HASH;
    if ($d['name'] === 'mget' || $d['name'] === 'mset') $need[] = FEATURE_MGET_MSET;
    if ($d['name'] === 'auth') $need[] = FEATURE_AUTH;
    foreach ($need as $f) {
        if (!($features & $f)) {
            throw new BeatV2Error('server', 'beat v2: FEATURE not negotiated',
                5, 'NOT_EXECUTED', false, ['missingFeatures' => $f]);
        }
    }
}

function convertReply(string $expect, array $frame): mixed
{
    $type = $frame['type'];
    $body = $frame['body'];
    switch ($expect) {
        case 'ok':
            if ($type !== REPLY_OK) throw protoErr("expected OK, got type $type");
            return null;
        case 'value':
            if ($type === REPLY_NULL) return null;
            if ($type !== REPLY_VALUE) {
                throw protoErr("expected VALUE/NULL, got type $type");
            }
            return $body;
        case 'int':
            if ($type !== REPLY_INT || strlen($body) !== 8) {
                throw protoErr("expected INT(8), got type $type");
            }
            return readI64($body);
        case 'bool':
            if ($type !== REPLY_BOOL || strlen($body) !== 1 ||
                ord($body[0]) > 1) throw protoErr('expected BOOL(1)');
            return $body[0] === "\x01";
        case 'array':
            if ($type !== REPLY_ARRAY) throw protoErr("expected ARRAY, got $type");
            return parseArrayBody($body);
        case 'map':
            if ($type !== REPLY_MAP) throw protoErr("expected MAP, got $type");
            return parseMapBody($body);
        case 'members': case 'scan':
            if ($type !== REPLY_ARRAY || strlen($body) < 8) {
                throw protoErr('expected ARRAY with cursor prefix');
            }
            return ['items' => parseArrayBody($body, 8),
                'nextCursor' => readI64($body)];
        default:
            return match ($type) {
                REPLY_OK => null,
                REPLY_VALUE => $body,
                REPLY_NULL => null,
                REPLY_INT => readI64($body),
                REPLY_BOOL => $body[0] === "\x01",
                REPLY_ARRAY => parseArrayBody($body),
                REPLY_MAP => parseMapBody($body),
                default => throw protoErr("unexpected reply type $type"),
            };
    }
}

/** Reusable batch/pipeline builder. BATCH is not a transaction (9A). */
final class Batch
{
    public array $ops = [];
    public int $version = 0;
    public ?array $cache = null;
    public ?array $batchCache = null;

    public function add(array $d): static
    {
        $this->ops[] = $d;
        $this->version++;
        return $this;
    }
    public function length(): int
    {
        return count($this->ops);
    }
    public function reset(): static
    {
        $this->ops = [];
        $this->version++;
        return $this;
    }
    public function ping(?string $payload = null): static
    {
        return $this->add(['name' => 'ping', 'payload' => $payload]);
    }
    public function get(string $k, array $opts = []): static
    {
        return $this->add(['name' => 'get', 'key' => $k, 'opts' => $opts]);
    }
    public function set(string $k, string $v, array $opts = []): static
    {
        return $this->add(['name' => 'set', 'key' => $k, 'value' => $v, 'opts' => $opts]);
    }
    public function del(string $k, array $opts = []): static
    {
        return $this->add(['name' => 'del', 'key' => $k, 'opts' => $opts]);
    }
    public function incr(string $k, array $opts = []): static
    {
        return $this->add(['name' => 'incr', 'key' => $k, 'opts' => $opts]);
    }
    public function incrBy(string $k, int $d, array $opts = []): static
    {
        return $this->add(['name' => 'incrby', 'key' => $k, 'delta' => $d, 'opts' => $opts]);
    }
    public function decrBy(string $k, int $d, array $opts = []): static
    {
        return $this->add(['name' => 'decrby', 'key' => $k, 'delta' => $d, 'opts' => $opts]);
    }
    public function addSet(string $k, string $m, array $opts = []): static
    {
        return $this->add(['name' => 'addset', 'key' => $k, 'member' => $m, 'opts' => $opts]);
    }
    public function delSet(string $k, string $m, array $opts = []): static
    {
        return $this->add(['name' => 'delset', 'key' => $k, 'member' => $m, 'opts' => $opts]);
    }
    public function hasSet(string $k, string $m, array $opts = []): static
    {
        return $this->add(['name' => 'hasset', 'key' => $k, 'member' => $m, 'opts' => $opts]);
    }
    public function card(string $k, array $opts = []): static
    {
        return $this->add(['name' => 'card', 'key' => $k, 'opts' => $opts]);
    }
    public function members(string $k, array $opts = []): static
    {
        return $this->add(['name' => 'members', 'key' => $k, 'opts' => $opts]);
    }
    public function expire(string $k, int $ttlMs, array $opts = []): static
    {
        return $this->add(['name' => 'expire', 'key' => $k, 'ttlMs' => $ttlMs, 'opts' => $opts]);
    }
    public function ttl(string $k, array $opts = []): static
    {
        return $this->add(['name' => 'ttl', 'key' => $k, 'opts' => $opts]);
    }
    public function setEx(string $k, int $ttlMs, string $v, array $opts = []): static
    {
        return $this->add(['name' => 'setex', 'key' => $k, 'ttlMs' => $ttlMs, 'value' => $v, 'opts' => $opts]);
    }
    public function publish(string $ch, string $m, array $opts = []): static
    {
        return $this->add(['name' => 'publish', 'channel' => $ch, 'message' => $m, 'opts' => $opts]);
    }
    public function hSet(string $k, string $f, string $v, array $opts = []): static
    {
        return $this->add(['name' => 'hset', 'key' => $k, 'field' => $f, 'value' => $v, 'opts' => $opts]);
    }
    public function hGet(string $k, string $f, array $opts = []): static
    {
        return $this->add(['name' => 'hget', 'key' => $k, 'field' => $f, 'opts' => $opts]);
    }
    public function mGet(array $keys, array $opts = []): static
    {
        return $this->add(['name' => 'mget', 'keys' => $keys, 'opts' => $opts]);
    }
    public function mSet(array $pairs, array $opts = []): static
    {
        return $this->add(['name' => 'mset', 'pairs' => $pairs, 'opts' => $opts]);
    }
}

function normalizeOpts(array|string $opts): array
{
    if (is_string($opts)) $opts = ['addr' => $opts];
    $host = $opts['host'] ?? '127.0.0.1';
    $port = $opts['port'] ?? 5555;
    if (isset($opts['addr'])) {
        $i = strrpos($opts['addr'], ':');
        $host = substr($opts['addr'], 0, $i);
        $port = (int)substr($opts['addr'], $i + 1);
    }
    return [
        'host' => $host, 'port' => $port,
        'timeout' => $opts['timeout'] ?? null, // seconds, null = none
        'helloTimeout' => $opts['helloTimeout'] ?? 1.0,
        'featuresRequired' => $opts['featuresRequired'] ?? 0,
        'clientId' => $opts['clientId'] ?? null,
        'clientName' => $opts['clientName'] ?? null,
        'authToken' => $opts['authToken'] ?? null,
        'allowInsecureAuth' => $opts['allowInsecureAuth'] ?? false,
        'allowV1Fallback' => $opts['allowV1Fallback'] ?? false,
        'autoReconnect' => $opts['autoReconnect'] ?? false,
        'onPush' => $opts['onPush'] ?? null,
        'onGap' => $opts['onGap'] ?? null,
        // TLS/mTLS stream context options: ca, cert, key, servername, insecure
        'tls' => $opts['tls'] ?? null,
        'persistent' => $opts['persistent'] ?? false,
    ];
}

final class Client
{
    private array $opts;
    /** @var resource|null */
    private $sock = null;
    private string $buf = '';
    private bool $closed = true;
    private bool $everConnected = false;
    private array $subs = []; // channel or "p:pattern" => list of callables
    private array $seqSeen = [];
    private array $hot = [];
    private int $nextId = 1;
    public ?array $hello = null;
    public int $protocolVersion = 2;
    public ?array $lastMeta = null;

    private function __construct(array $opts)
    {
        $this->opts = $opts;
    }

    public static function connect(array|string $opts = []): Client
    {
        $c = new Client(normalizeOpts($opts));
        $c->dial();
        return $c;
    }

    public function isClosed(): bool
    {
        return $this->closed;
    }

    private function lim(): array
    {
        $h = $this->hello;
        if ($h) {
            return ['maxKey' => $h['maxKey'],
                'maxValueToServer' => $h['maxValueToServer'],
                'maxFrameBodyToServer' => $h['maxFrameBodyToServer'],
                'maxPushPayload' => $h['maxPushPayload']];
        }
        return ['maxKey' => 1024, 'maxValueToServer' => MAX_VALUE,
            'maxFrameBodyToServer' => MAX_FRAME, 'maxPushPayload' => MAX_PUSH];
    }

    private function dial(): void
    {
        $o = $this->opts;
        $remote = ($o['tls'] ? 'tls://' : 'tcp://') . $o['host'] . ':' . $o['port'];
        $ctxOpts = [];
        if ($o['tls']) {
            $t = is_array($o['tls']) ? $o['tls'] : [];
            $ctxOpts['ssl'] = [
                'verify_peer' => !($t['insecure'] ?? false),
                'verify_peer_name' => !($t['insecure'] ?? false),
                'allow_self_signed' => $t['insecure'] ?? false,
                'cafile' => $t['ca'] ?? null,
                'local_cert' => $t['cert'] ?? null,
                'local_pk' => $t['key'] ?? null,
                'peer_name' => $t['servername'] ?? $o['host'],
                'SNI_enabled' => true,
            ];
        }
        $flags = STREAM_CLIENT_CONNECT |
            ($o['persistent'] ? STREAM_CLIENT_PERSISTENT : 0);
        $sock = @stream_socket_client($remote, $errno, $errstr,
            $o['timeout'] ?? 5.0, $flags, stream_context_create($ctxOpts));
        if ($sock === false) {
            throw new BeatV2Error('io', "beat v2: connect failed: $errstr ($errno)");
        }
        stream_set_blocking($sock, true);
        if (function_exists('stream_set_chunk_size')) {
            stream_set_chunk_size($sock, 65536);
        }
        $this->sock = $sock;
        $this->buf = '';
        try {
            $this->helloSync();
            $this->closed = false;
            $this->everConnected = true;
            if ($o['authToken'] && $this->hello['authRequired']) $this->authInternal();
            foreach (array_keys($this->subs) as $key) {
                if (str_starts_with($key, 'p:')) {
                    $this->op(['name' => 'psubscribe', 'pattern' => substr($key, 2)]);
                } else {
                    $this->op(['name' => 'subscribe', 'channel' => $key]);
                }
            }
        } catch (\Throwable $e) {
            $this->closed = true;
            fclose($sock);
            $this->sock = null;
            throw $e;
        }
    }

    private function helloSync(): void
    {
        $this->setTimeout($this->opts['helloTimeout']);
        try {
            $this->writeAll(encodeHelloRequest([
                'featuresRequired' => $this->opts['featuresRequired'],
                'clientId' => $this->opts['clientId'],
                'clientName' => $this->opts['clientName'],
            ]), false);
            while (true) {
                if (strlen($this->buf) >= 8) {
                    $frame = decodeFrame($this->buf, 0, MAX_FRAME);
                    if ($frame !== null) {
                        $this->buf = substr($this->buf, $frame['consumed']);
                        break;
                    }
                }
                if ($this->buf !== '' &&
                    ($this->buf[0] === '-' || $this->buf[0] === '+')) {
                    throw new BeatV2Error('version',
                        'beat v2: server answered v1 text to HELLO', 4);
                }
                $chunk = fread($this->sock, 65536);
                if ($chunk === false || $chunk === '') {
                    $meta = stream_get_meta_data($this->sock);
                    if (!empty($meta['timed_out'])) {
                        throw new BeatV2Error('timeout',
                            'beat v2: HELLO timeout (server may be v1-only)', 4);
                    }
                    throw new BeatV2Error('version',
                        'beat v2: connection closed during HELLO (server may be v1-only)', 4);
                }
                $this->buf .= $chunk;
            }
        } finally {
            $this->setTimeout($this->opts['timeout']);
        }
        if ($frame['type'] === REPLY_ERROR) {
            throw parseErrorBody($frame['body'], $frame['ext']);
        }
        if ($frame['type'] !== REPLY_OK) {
            throw protoErr('HELLO reply type ' . $frame['type']);
        }
        $this->hello = decodeHelloReply($frame['body']);
        if ($this->hello['proto'] !== 2) {
            throw new BeatV2Error('version',
                'beat v2: server selected proto ' . $this->hello['proto'], 4);
        }
    }

    private function setTimeout(?float $seconds): void
    {
        if ($this->sock === null) return;
        if ($seconds === null) {
            stream_set_timeout($this->sock, 86400);
        } else {
            $sec = (int)$seconds;
            stream_set_timeout($this->sock, $sec,
                (int)(($seconds - $sec) * 1000000));
        }
    }

    private function authInternal(): void
    {
        if (!$this->opts['tls'] && !$this->opts['allowInsecureAuth']) {
            throw new BeatV2Error('forbidden',
                'beat v2: refusing AUTH over plaintext (spec 23)', 9);
        }
        $this->op(['name' => 'auth', 'token' => $this->opts['authToken']]);
    }

    public function reconnect(): void
    {
        $subs = $this->subs;
        $this->teardown();
        $this->subs = $subs;
        $this->dial();
    }

    private function teardown(): void
    {
        $this->closed = true;
        if ($this->sock !== null) {
            fclose($this->sock);
            $this->sock = null;
        }
    }

    public function close(): void
    {
        if ($this->closed) return;
        try {
            $this->op(['name' => 'quit']);
        } catch (BeatV2Error) {
        }
        $this->teardown();
    }

    private function ensure(): void
    {
        if (!$this->closed) return;
        if ($this->opts['autoReconnect'] && $this->everConnected) {
            $this->reconnect();
            return;
        }
        throw new BeatV2Error('closed', 'beat v2: client is closed');
    }

    private function writeAll(string $payload, bool $mutation): void
    {
        $len = strlen($payload);
        $written = 0;
        while ($written < $len) {
            $n = @fwrite($this->sock, substr($payload, $written));
            if ($n === false || $n === 0) {
                $this->teardown();
                throw new BeatV2Error('io', 'beat v2: write failed', null,
                    $mutation ? 'MAYBE_COMMITTED' : 'NOT_EXECUTED');
            }
            $written += $n;
        }
    }

    private function readFrame(bool $mutation, ?float $deadline = null): array
    {
        while (true) {
            if (strlen($this->buf) >= 8) {
                $frame = decodeFrame($this->buf, 0, $this->hello['maxFrameBody']);
                if ($frame !== null) {
                    $this->buf = substr($this->buf, $frame['consumed']);
                    return $frame;
                }
            }
            if ($deadline !== null) {
                $remain = $deadline - microtime(true);
                if ($remain <= 0) {
                    $this->teardown();
                    throw new BeatV2Error('timeout',
                        'beat v2: operation timed out', null,
                        $mutation ? 'MAYBE_COMMITTED' : 'NOT_EXECUTED');
                }
                $this->setTimeout($remain);
            }
            $chunk = @fread($this->sock, 65536);
            if ($deadline !== null && $this->sock !== null) {
                $this->setTimeout($this->opts['timeout']);
            }
            if ($chunk === false || $chunk === '') {
                $meta = $this->sock ? stream_get_meta_data($this->sock) : [];
                $timedOut = !empty($meta['timed_out']);
                $this->teardown();
                throw new BeatV2Error($timedOut ? 'timeout' : 'closed',
                    $timedOut ? 'beat v2: operation timed out'
                        : 'beat v2: connection closed',
                    null, $mutation ? 'MAYBE_COMMITTED' : 'NOT_EXECUTED');
            }
            $this->buf .= $chunk;
        }
    }

    private function routePush(array $frame): array
    {
        $msg = parsePushBody($frame['body']);
        $seenKey = $msg['epoch'] . ':' . $msg['channel'];
        $prev = $this->seqSeen[$seenKey] ?? null;
        $msg['gap'] = $prev !== null && $msg['seq'] !== $prev + 1;
        $this->seqSeen[$seenKey] = $msg['seq'];
        if ($msg['gap'] && $this->opts['onGap']) ($this->opts['onGap'])($msg);
        $delivered = false;
        foreach ($this->subs[$msg['channel']] ?? [] as $h) {
            $h($msg);
            $delivered = true;
        }
        if ($msg['pattern'] !== null) {
            foreach ($this->subs['p:' . $msg['pattern']] ?? [] as $h) {
                $h($msg);
                $delivered = true;
            }
        }
        if (!$delivered && $this->opts['onPush']) ($this->opts['onPush'])($msg);
        return $msg;
    }

    /** Read available pushes for up to $timeout seconds (subscribe poll). */
    public function pump(?float $timeout): void
    {
        if (strlen($this->buf) >= 8) {
            $frame = decodeFrame($this->buf, 0, $this->hello['maxFrameBody']);
            if ($frame !== null) {
                $this->buf = substr($this->buf, $frame['consumed']);
                if ($frame['type'] === REPLY_PUSH) $this->routePush($frame);
                return;
            }
        }
        $read = [$this->sock];
        $write = $except = null;
        $sec = $timeout === null ? null : (int)$timeout;
        $usec = $timeout === null ? 0 : (int)(($timeout - $sec) * 1000000);
        if (@stream_select($read, $write, $except, $sec, $usec) < 1) return;
        $chunk = fread($this->sock, 65536);
        if ($chunk === false || $chunk === '') {
            $this->teardown();
            throw new BeatV2Error('closed', 'beat v2: connection closed');
        }
        $this->buf .= $chunk;
        while (strlen($this->buf) >= 8) {
            $frame = decodeFrame($this->buf, 0, $this->hello['maxFrameBody']);
            if ($frame === null) break;
            $this->buf = substr($this->buf, $frame['consumed']);
            if ($frame['type'] === REPLY_PUSH) $this->routePush($frame);
        }
    }

    private function op(array $d): mixed
    {
        $this->ensure();
        $opts = $d['opts'] ?? [];
        featureGate($d, $this->hello['features']);
        $frame = null;
        if (!$opts && in_array($d['name'], ['get', 'incr', 'set'], true)) {
            $h = $this->hot[$d['name']] ?? null;
            if ($h !== null && $h[0] === ($d['key'] ?? null) &&
                $h[1] === ($d['value'] ?? null)) {
                $frame = $h[2];
            } else {
                $frame = encodeOp($d, $this->lim());
                $this->hot[$d['name']] = [$d['key'] ?? null, $d['value'] ?? null, $frame];
            }
        } else {
            $frame = encodeOp($d, $this->lim());
        }
        $mutation = isset(WRITE_OPS[$d['name']]) || $d['name'] === 'publish';
        $this->writeAll($frame, $mutation);
        if (!empty($opts['quiet'])) return null;
        $t = $opts['timeout'] ?? $this->opts['timeout'];
        $deadline = $t ? microtime(true) + $t : null;
        do {
            $reply = $this->readFrame($mutation, $deadline);
            if ($reply['type'] === REPLY_PUSH) $this->routePush($reply);
        } while ($reply['type'] === REPLY_PUSH);
        $this->lastMeta = $reply['ext'];
        if ($reply['type'] === REPLY_ERROR) {
            throw parseErrorBody($reply['body'], $reply['ext']);
        }
        $value = convertReply(EXPECT[$d['name']] ?? 'any', $reply);
        if (!empty($opts['meta'])) {
            return ['value' => $value, 'ext' => $reply['ext'], 'id' => $reply['id']];
        }
        return $value;
    }

    /** Pipeline: N frames, one write, per-op [ok, value|error] results. */
    public function pipeline(Batch|array $ops, ?float $timeout = null): array
    {
        $this->ensure();
        $isBatch = $ops instanceof Batch;
        $list = $isBatch ? $ops->ops : $ops;
        if ($isBatch && ($ops->cache['version'] ?? null) === $ops->version) {
            $payload = $ops->cache['payload'];
            $slots = $ops->cache['slots'];
            $results = $ops->cache['results'];
        } else {
            $frames = [];
            foreach ($list as $d) {
                featureGate($d, $this->hello['features']);
                $frames[] = encodeOp($d, $this->lim());
            }
            $payload = implode('', $frames);
            $slots = [];
            $results = array_fill(0, count($list), null);
            foreach ($list as $i => $d) {
                if (!empty($d['opts']['quiet'])) {
                    $results[$i] = [true, null];
                } else {
                    $slots[] = [$i, EXPECT[$d['name']] ?? 'any'];
                }
            }
            if ($isBatch) {
                $ops->cache = ['version' => $ops->version, 'payload' => $payload,
                    'slots' => $slots, 'results' => $results];
            }
        }
        $mutation = false;
        foreach ($list as $d) {
            if (isset(WRITE_OPS[$d['name']])) $mutation = true;
        }
        $this->writeAll($payload, $mutation);
        $deadline = $timeout ? microtime(true) + $timeout : null;
        try {
            foreach ($slots as [$i, $expect]) {
                do {
                    $reply = $this->readFrame($mutation, $deadline);
                    if ($reply['type'] === REPLY_PUSH) $this->routePush($reply);
                } while ($reply['type'] === REPLY_PUSH);
                if ($reply['type'] === REPLY_ERROR) {
                    $results[$i] = [false, parseErrorBody($reply['body'], $reply['ext'])];
                } else {
                    try {
                        $results[$i] = [true, convertReply($expect, $reply)];
                    } catch (BeatV2Error $e) {
                        $results[$i] = [false, $e];
                    }
                }
            }
        } catch (BeatV2Error $e) {
            foreach ($slots as [$i]) {
                $results[$i] ??= [false, $e];
            }
        }
        return $results;
    }

    /** BATCH envelope (9A): one frame, one WAL barrier, NOT atomic. */
    public function batch(Batch|array $ops, array $opts = []): array
    {
        $this->ensure();
        $isBatch = $ops instanceof Batch;
        $list = $isBatch ? $ops->ops : $ops;
        if (!($this->hello['features'] & FEATURE_BATCH)) {
            throw new BeatV2Error('server', 'beat v2: BATCH not negotiated', 5);
        }
        if (count($list) > ($this->hello['maxBatchOps'] ?: 10000)) {
            throw localErr('batch ' . count($list) . ' > maxBatchOps', 10);
        }
        if (isset($opts['idempotencyKey'])) {
            throw localErr('idempotencyKey on outer BATCH invalid '
                . '(per-sub-op only, spec 14)');
        }
        foreach ($list as $d) {
            if (in_array($d['name'], ['hello', 'quit', 'subscribe',
                'psubscribe', 'unsubscribe', 'auth', 'batch'], true)) {
                throw localErr($d['name'] . ' illegal inside BATCH (spec 9A)');
            }
        }
        $cacheable = $isBatch && !isset($opts['id']) &&
            !isset($opts['durability']) && !isset($opts['deadlineMs']) &&
            !isset($opts['idempotencyKey']) && !isset($opts['traceId']);
        if ($cacheable && ($ops->batchCache['version'] ?? null) === $ops->version) {
            $frame = $ops->batchCache['frame'];
            $slots = $ops->batchCache['slots'];
            $all = $ops->batchCache['all'];
        } else {
            $frames = [];
            foreach ($list as $d) {
                featureGate($d, $this->hello['features']);
                $frames[] = encodeOp($d, $this->lim());
            }
            $ext = buildExt($opts['durability'] ?? null,
                $opts['deadlineMs'] ?? null, $opts['idempotencyKey'] ?? null,
                $opts['traceId'] ?? null);
            $frame = encodeFrame(OP_BATCH, null, implode('', $frames),
                false, $opts['id'] ?? null, $ext, true);
            $slots = [];
            $all = [];
            foreach ($list as $i => $d) {
                $s = [$i, EXPECT[$d['name']] ?? 'any',
                    !empty($d['opts']['quiet'])];
                $all[] = $s;
                if (!$s[2]) $slots[] = $s;
            }
            if ($cacheable) {
                $ops->batchCache = ['version' => $ops->version,
                    'frame' => $frame, 'slots' => $slots, 'all' => $all];
            }
        }
        $results = array_fill(0, count($list), null);
        foreach ($all as [$i, , $quiet]) {
            if ($quiet) $results[$i] = [true, null];
        }
        $mutation = false;
        foreach ($list as $d) {
            if (isset(WRITE_OPS[$d['name']])) $mutation = true;
        }
        $this->writeAll($frame, $mutation);
        $next = 0;
        while (true) {
            $reply = $this->readFrame($mutation);
            if ($reply['type'] === REPLY_PUSH) {
                $this->routePush($reply);
                continue;
            }
            if ($reply['type'] === REPLY_ERROR) {
                throw parseErrorBody($reply['body'], $reply['ext']);
            }
            if ($reply['type'] !== REPLY_BATCH) {
                throw protoErr('expected BATCH_REPLY, got type ' . $reply['type']);
            }
            $this->lastMeta = $reply['ext'];
            $next = $this->collectBatch($reply, $slots, $results, $next);
            if (!($reply['flags'] & FLAG_MORE)) break;
        }
        if ($next !== count($slots)) {
            throw protoErr("batch reply slots $next != sub-ops " . count($slots));
        }
        if (!empty($opts['meta'])) {
            return ['value' => $results, 'ext' => $this->lastMeta];
        }
        return $results;
    }

    private function collectBatch(array $frame, array $slots,
                                  array &$results, int $next): int
    {
        $body = $frame['body'];
        $off = 0;
        while ($off < strlen($body)) {
            $sub = decodeFrame($body, $off, $this->hello['maxFrameBody']);
            if ($sub === null || $sub['consumed'] === 0) {
                throw protoErr('BATCH_REPLY sub-frames do not tile body');
            }
            if ($sub['type'] === REPLY_BATCH || $sub['type'] === REPLY_PUSH) {
                throw protoErr('nested BATCH_REPLY/PUSH inside batch');
            }
            $off += $sub['consumed'];
            if ($next >= count($slots)) {
                throw protoErr('more batch reply slots than sub-ops');
            }
            [$i, $expect] = $slots[$next++];
            if ($sub['type'] === REPLY_ERROR) {
                $results[$i] = [false, parseErrorBody($sub['body'], $sub['ext'])];
            } else {
                try {
                    $results[$i] = [true, convertReply($expect, $sub)];
                } catch (BeatV2Error $e) {
                    $results[$i] = [false, $e];
                }
            }
        }
        if ($off !== strlen($body)) {
            throw protoErr('BATCH_REPLY body does not tile');
        }
        return $next;
    }

    // ------------------------------------------------------------ public ops
    public function ping(?string $payload = null, array $opts = []): mixed
    {
        return $this->op(['name' => 'ping', 'payload' => $payload, 'opts' => $opts]);
    }
    public function get(string $key, array $opts = []): mixed
    {
        return $this->op(['name' => 'get', 'key' => $key, 'opts' => $opts]);
    }
    public function set(string $key, string $value, array $opts = []): mixed
    {
        return $this->op(['name' => 'set', 'key' => $key, 'value' => $value, 'opts' => $opts]);
    }
    public function del(string $key, array $opts = []): int
    {
        return $this->op(['name' => 'del', 'key' => $key, 'opts' => $opts]);
    }
    public function incr(string $key, array $opts = []): int
    {
        return $this->op(['name' => 'incr', 'key' => $key, 'opts' => $opts]);
    }
    public function incrBy(string $key, int $delta, array $opts = []): int
    {
        return $this->op(['name' => 'incrby', 'key' => $key, 'delta' => $delta, 'opts' => $opts]);
    }
    public function decrBy(string $key, int $delta, array $opts = []): int
    {
        return $this->op(['name' => 'decrby', 'key' => $key, 'delta' => $delta, 'opts' => $opts]);
    }
    public function setCtr(string $key, int $value, array $opts = []): mixed
    {
        return $this->op(['name' => 'setctr', 'key' => $key, 'value' => $value, 'opts' => $opts]);
    }
    public function addSet(string $key, string $member, array $opts = []): int
    {
        return $this->op(['name' => 'addset', 'key' => $key, 'member' => $member, 'opts' => $opts]);
    }
    public function delSet(string $key, string $member, array $opts = []): int
    {
        return $this->op(['name' => 'delset', 'key' => $key, 'member' => $member, 'opts' => $opts]);
    }
    public function hasSet(string $key, string $member, array $opts = []): bool
    {
        return $this->op(['name' => 'hasset', 'key' => $key, 'member' => $member, 'opts' => $opts]);
    }
    public function card(string $key, array $opts = []): int
    {
        return $this->op(['name' => 'card', 'key' => $key, 'opts' => $opts]);
    }
    public function membersPage(string $key, int $cursor = 0, int $count = 1000,
                                array $opts = []): array
    {
        return $this->op(['name' => 'members', 'key' => $key,
            'cursor' => $cursor, 'count' => $count, 'opts' => $opts]);
    }
    public function members(string $key, array $opts = []): array
    {
        $out = [];
        $cursor = 0;
        do {
            $page = $this->membersPage($key, $cursor, 1000, $opts);
            $out = array_merge($out, $page['items']);
            $cursor = $page['nextCursor'];
        } while ($cursor !== 0);
        return $out;
    }
    public function expire(string $key, int $ttlMs, array $opts = []): bool
    {
        return $this->op(['name' => 'expire', 'key' => $key, 'ttlMs' => $ttlMs, 'opts' => $opts]);
    }
    public function ttl(string $key, array $opts = []): int
    {
        return $this->op(['name' => 'ttl', 'key' => $key, 'opts' => $opts]);
    }
    public function setEx(string $key, int $ttlMs, string $value,
                          array $opts = []): mixed
    {
        return $this->op(['name' => 'setex', 'key' => $key, 'ttlMs' => $ttlMs,
            'value' => $value, 'opts' => $opts]);
    }
    public function addSetEx(string $key, int $ttlMs, string $member,
                             array $opts = []): mixed
    {
        return $this->op(['name' => 'addsetex', 'key' => $key, 'ttlMs' => $ttlMs,
            'member' => $member, 'opts' => $opts]);
    }
    public function publish(string $channel, string $message,
                            array $opts = []): int
    {
        return $this->op(['name' => 'publish', 'channel' => $channel,
            'message' => $message, 'opts' => $opts]);
    }
    public function channels(?string $pattern = null, array $opts = []): array
    {
        return $this->op(['name' => 'channels', 'pattern' => $pattern, 'opts' => $opts]);
    }
    public function stats(array $opts = []): array
    {
        return $this->op(['name' => 'stats', 'opts' => $opts]);
    }
    public function auth(string $token, array $opts = []): mixed
    {
        if (!$this->opts['tls'] && !$this->opts['allowInsecureAuth']) {
            throw new BeatV2Error('forbidden',
                'beat v2: refusing AUTH over plaintext (spec 23)', 9);
        }
        return $this->op(['name' => 'auth', 'token' => $token, 'opts' => $opts]);
    }
    public function cancel(int $targetId, array $opts = []): int
    {
        return $this->op(['name' => 'cancel', 'targetId' => $targetId, 'opts' => $opts]);
    }
    public function hSet(string $key, string $field, string $value,
                         array $opts = []): mixed
    {
        return $this->op(['name' => 'hset', 'key' => $key, 'field' => $field,
            'value' => $value, 'opts' => $opts]);
    }
    public function hGet(string $key, string $field, array $opts = []): mixed
    {
        return $this->op(['name' => 'hget', 'key' => $key, 'field' => $field, 'opts' => $opts]);
    }
    public function hDel(string $key, string $field, array $opts = []): int
    {
        return $this->op(['name' => 'hdel', 'key' => $key, 'field' => $field, 'opts' => $opts]);
    }
    public function hGetAll(string $key, array $opts = []): array
    {
        return $this->op(['name' => 'hgetall', 'key' => $key, 'opts' => $opts]);
    }
    public function hLen(string $key, array $opts = []): int
    {
        return $this->op(['name' => 'hlen', 'key' => $key, 'opts' => $opts]);
    }
    public function hIncrBy(string $key, string $field, int $delta,
                            array $opts = []): int
    {
        return $this->op(['name' => 'hincrby', 'key' => $key, 'field' => $field,
            'delta' => $delta, 'opts' => $opts]);
    }
    public function scanPage(string $prefix = '', int $cursor = 0,
                             int $count = 1000, array $opts = []): array
    {
        return $this->op(['name' => 'scan', 'key' => $prefix,
            'cursor' => $cursor, 'count' => $count, 'opts' => $opts]);
    }
    public function mGet(array $keys, array $opts = []): array
    {
        return $this->op(['name' => 'mget', 'keys' => $keys, 'opts' => $opts]);
    }
    public function mSet(array $pairs, array $opts = []): int
    {
        return $this->op(['name' => 'mset', 'pairs' => $pairs, 'opts' => $opts]);
    }
    public function nextCorrelationId(): int
    {
        $this->nextId = ($this->nextId + 1) & 0xFFFFFFFF ?: 1;
        return $this->nextId;
    }

    public function subscribe(string $channel, ?callable $onMessage = null,
                              bool $pattern = false): Subscription
    {
        $this->ensure();
        $queue = [];
        $handler = function (array $msg) use (&$queue, $onMessage): void {
            $queue[] = $msg;
            if ($onMessage) $onMessage($msg);
        };
        $key = $pattern ? 'p:' . $channel : $channel;
        $this->subs[$key][] = $handler;
        try {
            if ($pattern) {
                $this->op(['name' => 'psubscribe', 'pattern' => $channel]);
            } else {
                $this->op(['name' => 'subscribe', 'channel' => $channel]);
            }
        } catch (\Throwable $e) {
            array_pop($this->subs[$key]);
            throw $e;
        }
        $sub = new Subscription($this, $channel, $pattern);
        $sub->queue = &$queue;
        return $sub;
    }
    public function pSubscribe(string $pattern, ?callable $onMessage = null): Subscription
    {
        return $this->subscribe($pattern, $onMessage, true);
    }
    public function unsubscribeLocal(string $channel, bool $pattern): void
    {
        unset($this->subs[$pattern ? 'p:' . $channel : $channel]);
        if (!$this->closed) {
            try {
                $this->op(['name' => 'unsubscribe',
                    'channel' => $pattern ? null : $channel]);
            } catch (BeatV2Error) {
            }
        }
    }
    public function unsubscribe(?string $channel = null): mixed
    {
        if ($channel !== null) unset($this->subs[$channel]);
        else $this->subs = [];
        return $this->op(['name' => 'unsubscribe', 'channel' => $channel]);
    }

    // Pool concurrent support: non-blocking pipeline drive.
    /** @return resource */
    public function socket()
    {
        return $this->sock;
    }
    public function setBlocking(bool $b): void
    {
        stream_set_blocking($this->sock, $b);
    }
    /** Send a pipeline payload; returns [slots, results] to collect. */
    public function beginPipeline(Batch|array $ops): array
    {
        $this->ensure();
        $list = $ops instanceof Batch ? $ops->ops : $ops;
        $frames = [];
        foreach ($list as $d) {
            featureGate($d, $this->hello['features']);
            $frames[] = encodeOp($d, $this->lim());
        }
        $slots = [];
        $results = array_fill(0, count($list), null);
        foreach ($list as $i => $d) {
            if (!empty($d['opts']['quiet'])) $results[$i] = [true, null];
            else $slots[] = [$i, EXPECT[$d['name']] ?? 'any'];
        }
        $this->writeAll(implode('', $frames), true);
        return [$slots, $results];
    }
    /** Collect one reply if buffered/available; returns remaining count. */
    public function pollPipeline(array &$slots, array &$results): int
    {
        while ($slots) {
            if (strlen($this->buf) < 8) break;
            $frame = decodeFrame($this->buf, 0, $this->hello['maxFrameBody']);
            if ($frame === null) break;
            $this->buf = substr($this->buf, $frame['consumed']);
            if ($frame['type'] === REPLY_PUSH) {
                $this->routePush($frame);
                continue;
            }
            [$i, $expect] = array_shift($slots);
            if ($frame['type'] === REPLY_ERROR) {
                $results[$i] = [false, parseErrorBody($frame['body'], $frame['ext'])];
            } else {
                try {
                    $results[$i] = [true, convertReply($expect, $frame)];
                } catch (BeatV2Error $e) {
                    $results[$i] = [false, $e];
                }
            }
        }
        return count($slots);
    }
    public function feedBuffer(string $chunk): void
    {
        $this->buf .= $chunk;
    }
}

final class Subscription
{
    public array $queue = [];
    public bool $closed = false;

    public function __construct(
        private Client $client,
        public readonly string $channel,
        public readonly bool $pattern,
    ) {
    }

    /** Next push message, or null on timeout. */
    public function poll(?float $timeout = null): ?array
    {
        $deadline = $timeout === null ? null : microtime(true) + $timeout;
        while (!$this->queue) {
            if ($this->closed) return null;
            $remain = $deadline === null ? null : $deadline - microtime(true);
            if ($remain !== null && $remain <= 0) return null;
            $this->client->pump($remain);
        }
        return array_shift($this->queue);
    }

    public function close(): void
    {
        if ($this->closed) return;
        $this->closed = true;
        $this->client->unsubscribeLocal($this->channel, $this->pattern);
    }
}

final class Pool
{
    /** @var Client[] */
    private array $idle = [];
    private int $size;
    private array $opts;

    public function __construct(array $opts = [])
    {
        $this->size = $opts['size'] ?? 8;
        $this->opts = $opts;
    }

    public static function create(array $opts = []): Pool
    {
        $p = new Pool($opts);
        if ($opts['prewarm'] ?? true) {
            for ($i = 0; $i < $p->size; $i++) {
                $p->idle[] = Client::connect($opts);
            }
        }
        return $p;
    }

    public function acquire(): Client
    {
        if ($this->idle) return array_pop($this->idle);
        return Client::connect($this->opts);
    }

    public function release(Client $c): void
    {
        if (!$c->isClosed() && count($this->idle) < $this->size) {
            $this->idle[] = $c;
        } else {
            $c->close();
        }
    }

    public function do(callable $fn): mixed
    {
        $c = $this->acquire();
        try {
            return $fn($c);
        } finally {
            $this->release($c);
        }
    }

    /**
     * Run one pipeline per client concurrently via stream_select.
     * @param Batch[] $batches one per connection (<= pool size used)
     * @return array list of per-batch results
     */
    public function runConcurrent(array $batches): array
    {
        $clients = [];
        $states = [];
        foreach ($batches as $i => $b) {
            $c = $this->acquire();
            $c->setBlocking(false);
            [$slots, $results] = $c->beginPipeline($b);
            $clients[$i] = $c;
            $states[$i] = [$slots, $results];
        }
        $remaining = count($batches);
        while ($remaining > 0) {
            $read = [];
            $map = [];
            foreach ($clients as $i => $c) {
                if ($states[$i][0]) {
                    $read[] = $c->socket();
                    $map[(int)$c->socket()] = $i;
                }
            }
            if (!$read) break;
            $write = $except = null;
            if (@stream_select($read, $write, $except, 5) < 1) break;
            foreach ($read as $sock) {
                $i = $map[(int)$sock];
                $chunk = fread($sock, 65536);
                if ($chunk !== false && $chunk !== '') {
                    $clients[$i]->feedBuffer($chunk);
                }
                if ($clients[$i]->pollPipeline($states[$i][0], $states[$i][1]) === 0) {
                    $remaining--;
                }
            }
            // also drain buffered replies without waiting for select
            foreach ($clients as $i => $c) {
                if ($states[$i][0] &&
                    $c->pollPipeline($states[$i][0], $states[$i][1]) === 0) {
                    $remaining--;
                }
            }
        }
        $out = [];
        foreach ($clients as $i => $c) {
            $c->setBlocking(true);
            $out[$i] = $states[$i][1];
            $this->release($c);
        }
        return $out;
    }

    public function close(): void
    {
        foreach ($this->idle as $c) $c->close();
        $this->idle = [];
    }

    public function __call(string $name, array $args): mixed
    {
        return $this->do(fn(Client $c) => $c->$name(...$args));
    }
}

function connectV2(array|string $opts = []): Client
{
    return Client::connect($opts);
}

/**
 * Try v2; fall back to v1 \Beat\Client only if allowV1Fallback and no
 * auth token was declared. Returns Client (v2) or \Beat\Client (v1).
 */
function connectAuto(array|string $opts = []): Client|\Beat\Client
{
    $o = normalizeOpts($opts);
    try {
        return Client::connect($opts);
    } catch (BeatV2Error $e) {
        $downgrade = $e->errorCode === 4 || $e->kind === 'version' ||
            ($e->kind === 'timeout' && str_contains($e->getMessage(), 'HELLO'));
        if (!$downgrade || !$o['allowV1Fallback'] || $o['authToken']) throw $e;
        require_once __DIR__ . '/Beat.php';
        return \Beat\Client::connect(['host' => $o['host'], 'port' => $o['port']]);
    }
}
