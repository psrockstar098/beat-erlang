<?php
declare(strict_types=1);

/*
 * BEAT PHP SDK — zero dependencies, PHP >= 8.1.
 * Protocol + patterns: docs/sdk.md (in lockstep with sdk/c, sdk/go, sdk/js).
 *
 * One connection per Client; a Client is not safe to share across
 * Fibers concurrently (use Pool for bounded concurrency, or
 * Pool::runConcurrent() for select-driven fan-out in one process).
 *
 * No hidden retries: a failed write may or may not have applied.
 * Reconnect is explicit and retries dialing only, never an operation
 * (INCR/DEL replay could double-apply).
 *
 * Fast path (plain TCP, ext-sockets present): direct socket_write /
 * socket_read with TCP_NODELAY, a prepared-line cache (repeated
 * commands skip validation + building), and one buffered reply scan.
 * TLS/mTLS and persistent (FPM) connections use PHP streams
 * (stream_socket_client with an ssl context). Same API either way.
 */

namespace Beat;

// ---------------------------------------------------------------- errors
// Taxonomy in lockstep with C beat_status / Go ErrorKind / JS kind strings.
class BeatError extends \RuntimeException
{
    public function __construct(
        public readonly string $kind, // invalid_token|server|io|timeout|closed|protocol|pool_exhausted|tls
        string $message,
        ?\Throwable $previous = null,
    ) {
        parent::__construct($message, 0, $previous);
    }
}

class ServerError extends BeatError
{
    public function __construct(public readonly string $serverMessage)
    {
        parent::__construct('server', 'beat: server error: ' . $serverMessage);
    }
}

function kind(?\Throwable $e): string
{
    if ($e === null) return 'ok';
    return $e instanceof BeatError ? $e->kind : 'unknown';
}

/** Only dial failures are worth redialing. Never a reason to replay a write. */
function dialRetryable(?\Throwable $e): bool
{
    $k = kind($e);
    return $k === 'io' || $k === 'timeout';
}

function invalidToken(): BeatError
{
    return new BeatError('invalid_token',
        'beat: token must be printable ASCII 0x21..0x7e, 1..256 bytes (value/message 1..4096), no spaces');
}

/** Token = printable ASCII 0x21..0x7e, no spaces. ctype_graph is one C call. */
function validToken(string $t, int $max = 256): bool
{
    $n = strlen($t);
    return $n >= 1 && $n <= $max && ctype_graph($t);
}

// ---------------------------------------------------------------- commands
/** One pipeline command. cmd("ANYNAME", ...args) works for future verbs. */
final class Cmd
{
    /** @param string[] $args */
    public function __construct(
        public readonly string $name,
        public readonly array $args = [],
    ) {}
}

function cmd(string $name, string|int ...$args): Cmd
{
    return new Cmd($name, array_map(static fn($a) => (string)$a, $args));
}
function pingCmd(): Cmd { return new Cmd('PING'); }
function getCmd(string $k): Cmd { return new Cmd('GET', [$k]); }
function setCmd(string $k, string $v): Cmd { return new Cmd('SET', [$k, $v]); }
function delCmd(string $k): Cmd { return new Cmd('DEL', [$k]); }
function incrCmd(string $k): Cmd { return new Cmd('INCR', [$k]); }
function incrByCmd(string $k, int $d): Cmd { return new Cmd('INCRBY', [$k, (string)$d]); }
function decrCmd(string $k, ?int $d = null): Cmd
{
    return new Cmd('DECR', $d === null ? [$k] : [$k, (string)$d]);
}
function addSetCmd(string $k, string $m): Cmd { return new Cmd('ADDSET', [$k, $m]); }
function hasSetCmd(string $k, string $m): Cmd { return new Cmd('HASSET', [$k, $m]); }
function delSetCmd(string $k, string $m): Cmd { return new Cmd('DELSET', [$k, $m]); }
function cardCmd(string $k): Cmd { return new Cmd('CARD', [$k]); }
function membersCmd(string $k): Cmd { return new Cmd('MEMBERS', [$k]); }
function expireCmd(string $k, int $s): Cmd { return new Cmd('EXPIRE', [$k, (string)$s]); }
function ttlCmd(string $k): Cmd { return new Cmd('TTL', [$k]); }
function publishCmd(string $ch, string $m): Cmd { return new Cmd('PUBLISH', [$ch, $m]); }

/** Reusable pipeline builder (twin of Go Batch / JS Batch). */
final class Batch
{
    /** @var Cmd[] */
    public array $cmds = [];
    // Prepared-payload cache: same Batch re-run skips validate+build.
    public ?string $preparedPayload = null;
    public int $preparedCount = -1;
    public bool $hasArrayReply = false;

    public function add(Cmd $c): static
    {
        $this->cmds[] = $c;
        if ($c->name === 'MEMBERS') $this->hasArrayReply = true;
        $this->preparedPayload = null;
        return $this;
    }
    public function ping(): static { return $this->add(pingCmd()); }
    public function get(string $k): static { return $this->add(getCmd($k)); }
    public function set(string $k, string $v): static { return $this->add(setCmd($k, $v)); }
    public function del(string $k): static { return $this->add(delCmd($k)); }
    public function incr(string $k): static { return $this->add(incrCmd($k)); }
    public function incrBy(string $k, int $d): static { return $this->add(incrByCmd($k, $d)); }
    public function decr(string $k, ?int $d = null): static { return $this->add(decrCmd($k, $d)); }
    public function addSet(string $k, string $m): static { return $this->add(addSetCmd($k, $m)); }
    public function hasSet(string $k, string $m): static { return $this->add(hasSetCmd($k, $m)); }
    public function delSet(string $k, string $m): static { return $this->add(delSetCmd($k, $m)); }
    public function card(string $k): static { return $this->add(cardCmd($k)); }
    public function members(string $k): static { return $this->add(membersCmd($k)); }
    public function expire(string $k, int $s): static { return $this->add(expireCmd($k, $s)); }
    public function ttl(string $k): static { return $this->add(ttlCmd($k)); }
    public function publish(string $ch, string $m): static { return $this->add(publishCmd($ch, $m)); }
    public function command(string $name, string|int ...$args): static
    {
        return $this->add(cmd($name, ...$args));
    }
    public function length(): int { return count($this->cmds); }
    public function reset(): static
    {
        $this->cmds = [];
        $this->hasArrayReply = false;
        $this->preparedPayload = null;
        $this->preparedCount = -1;
        return $this;
    }
}

// Build + validate one wire line. Throws invalid_token before sending.
function buildLine(Cmd $c): string
{
    if (!preg_match('/\A[A-Z][A-Z0-9_]*\z/', $c->name)) throw invalidToken();
    $line = $c->name;
    $last = count($c->args) - 1;
    foreach ($c->args as $i => $a) {
        // SET value / PUBLISH message may be 1..4096 bytes; rest 1..256.
        $max = ($c->name === 'SET' || $c->name === 'PUBLISH') && $i === $last ? 4096 : 256;
        if (!validToken($a, $max)) throw invalidToken();
        $line .= ' ' . $a;
    }
    return $line . "\n";
}

// ---------------------------------------------------------------- backoff
/** @return array{maxAttempts:int,initialMs:int,maxMs:int,multiplier:float,jitter:float} */
function defaultBackoff(): array
{
    return ['maxAttempts' => 5, 'initialMs' => 100, 'maxMs' => 5000,
            'multiplier' => 2.0, 'jitter' => 0.25];
}

function normalizeOpts(array|string $opts): array
{
    if (is_string($opts)) $opts = ['addr' => $opts];
    $host = $opts['host'] ?? '127.0.0.1';
    $port = (int)($opts['port'] ?? 5555);
    if (!empty($opts['addr'])) {
        $addr = (string)$opts['addr'];
        if (preg_match('/\A\[(.+)\]:(\d+)\z/', $addr, $m)) {
            $host = $m[1];
            $port = (int)$m[2];
        } else {
            $i = strrpos($addr, ':');
            $host = substr($addr, 0, $i);
            $port = (int)substr($addr, $i + 1);
        }
    }
    return [
        'host' => (string)$host,
        'port' => $port,
        // 0 = no timeout (Go/C/JS parity). Bounds connect + each op.
        'timeoutMs' => (int)($opts['timeoutMs'] ?? 0),
        // null | ['ca'=>file,'cert'=>file,'key'=>file,'serverName'=>s,
        //         'verifyPeer'=>bool,'verifyPeerName'=>bool]
        'tls' => $opts['tls'] ?? null,
        // FPM-style persistent stream connection (plain or TLS).
        'persistent' => (bool)($opts['persistent'] ?? false),
        // Force the stream transport even when ext-sockets exists.
        'noFastPath' => (bool)($opts['noFastPath'] ?? false),
    ];
}

// ---------------------------------------------------------------- client
final class Client
{
    /** @var \Socket|resource|null */
    private mixed $sock = null;
    private bool $isSocket = false;   // ext-sockets fast path
    private bool $closed = true;
    private bool $broken = false;     // transport failed; pool discards
    private string $buf = '';         // unread reply bytes
    private int $off = 0;             // parse offset into $buf
    /** @var array<string,array{0:?string,1:?string,2:string}> verb => [a,b,line] */
    private array $cache = [];
    /** @var array<int,array{channel:string,message:string}> */
    private array $pushes = [];

    private function __construct(private array $opts) {}

    public static function connect(array|string $opts = []): Client
    {
        $c = new Client(normalizeOpts($opts));
        $c->dial();
        return $c;
    }

    /** Connect, retrying dial failures only (io/timeout), bounded backoff. */
    public static function connectWithBackoff(array|string $opts = [], ?array $backoff = null): Client
    {
        $o = normalizeOpts($opts);
        $b = array_merge(defaultBackoff(), $backoff ?? []);
        $delay = max(1, (int)$b['initialMs']);
        for ($attempt = 1; ; $attempt++) {
            try {
                $c = new Client($o);
                $c->dial();
                return $c;
            } catch (BeatError $e) {
                if ($attempt >= (int)$b['maxAttempts'] || !dialRetryable($e)) throw $e;
                $d = min($delay, (int)$b['maxMs']);
                $j = (float)$b['jitter'];
                if ($j > 0) $d = (int)($d * (1 - $j + 2 * $j * (mt_rand() / mt_getrandmax())));
                if (isset($b['onRetry'])) ($b['onRetry'])($attempt, $e, $d);
                usleep(max(0, $d) * 1000);
                $delay = (int)($delay * (float)$b['multiplier']);
            }
        }
    }

    /**
     * Redial this client (same options incl. TLS identity), retrying
     * dial failures only. The operation that failed is NEVER replayed;
     * re-issuing it is the caller's decision.
     */
    public function reconnect(?array $backoff = null): void
    {
        $this->closeSocket();
        $b = array_merge(defaultBackoff(), $backoff ?? []);
        $delay = max(1, (int)$b['initialMs']);
        for ($attempt = 1; ; $attempt++) {
            try {
                $this->dial();
                return;
            } catch (BeatError $e) {
                if ($attempt >= (int)$b['maxAttempts'] || !dialRetryable($e)) throw $e;
                $d = min($delay, (int)$b['maxMs']);
                $j = (float)$b['jitter'];
                if ($j > 0) $d = (int)($d * (1 - $j + 2 * $j * (mt_rand() / mt_getrandmax())));
                if (isset($b['onRetry'])) ($b['onRetry'])($attempt, $e, $d);
                usleep(max(0, $d) * 1000);
                $delay = (int)($delay * (float)$b['multiplier']);
            }
        }
    }

    public function isClosed(): bool { return $this->closed; }
    public function isBroken(): bool { return $this->broken || $this->closed; }
    public function addr(): string { return $this->opts['host'] . ':' . $this->opts['port']; }

    /** Pub/sub deliveries that interleaved on this connection, if any. */
    public function drainPushes(): array
    {
        $p = $this->pushes;
        $this->pushes = [];
        return $p;
    }

    private function dial(): void
    {
        $host = $this->opts['host'];
        $port = $this->opts['port'];
        $timeoutMs = $this->opts['timeoutMs'];
        $this->buf = '';
        $this->off = 0;
        $this->cache = [];
        $this->pushes = [];

        $useSocket = $this->opts['tls'] === null
            && !$this->opts['persistent']
            && !$this->opts['noFastPath']
            && extension_loaded('sockets')
            && !str_contains($host, ':'); // IPv6 host: stream path
        if ($useSocket) {
            $s = @socket_create(AF_INET, SOCK_STREAM, SOL_TCP);
            if ($s === false) throw $this->ioError('socket_create');
            socket_set_option($s, SOL_TCP, TCP_NODELAY, 1);
            if ($timeoutMs > 0) {
                $tv = ['sec' => intdiv($timeoutMs, 1000), 'usec' => ($timeoutMs % 1000) * 1000];
                socket_set_option($s, SOL_SOCKET, SO_RCVTIMEO, $tv);
                socket_set_option($s, SOL_SOCKET, SO_SNDTIMEO, $tv);
            }
            // Resolve hostname (socket_connect wants an IP for AF_INET).
            $ip = filter_var($host, FILTER_VALIDATE_IP, FILTER_FLAG_IPV4)
                ? $host : gethostbyname($host);
            if (!@socket_connect($s, $ip, $port)) {
                $err = socket_last_error($s);
                socket_close($s);
                throw $this->connectError($err, $host, $port);
            }
            $this->sock = $s;
            $this->isSocket = true;
        } else {
            $tls = $this->opts['tls'];
            $remote = ($tls !== null ? 'ssl' : 'tcp') . '://'
                . (str_contains($host, ':') ? "[$host]" : $host) . ':' . $port;
            $ctxOpts = ['socket' => ['tcp_nodelay' => true]];
            if ($tls !== null) {
                $ctxOpts['ssl'] = [
                    'verify_peer' => $tls['verifyPeer'] ?? true,
                    'verify_peer_name' => $tls['verifyPeerName'] ?? true,
                    'peer_name' => $tls['serverName'] ?? $host,
                    'SNI_enabled' => true,
                    'crypto_method' => STREAM_CRYPTO_METHOD_TLSv1_2_CLIENT
                        | STREAM_CRYPTO_METHOD_TLSv1_3_CLIENT,
                    'disable_compression' => true,
                ];
                if (!empty($tls['ca'])) $ctxOpts['ssl']['cafile'] = $tls['ca'];
                if (!empty($tls['cert'])) $ctxOpts['ssl']['local_cert'] = $tls['cert'];
                if (!empty($tls['key'])) $ctxOpts['ssl']['local_pk'] = $tls['key'];
            }
            $ctx = stream_context_create($ctxOpts);
            $flags = STREAM_CLIENT_CONNECT
                | ($this->opts['persistent'] ? STREAM_CLIENT_PERSISTENT : 0);
            $timeout = $timeoutMs > 0 ? $timeoutMs / 1000.0 : 30.0;
            $errno = 0;
            $errstr = '';
            $s = @stream_socket_client($remote, $errno, $errstr, $timeout, $flags, $ctx);
            if ($s === false) {
                $kind = $tls !== null ? 'tls' : 'io';
                throw new BeatError($kind,
                    "beat: connect $host:$port failed: $errstr ($errno)");
            }
            stream_set_blocking($s, true);
            stream_set_chunk_size($s, 65536);
            stream_set_read_buffer($s, 0);
            stream_set_write_buffer($s, 0);
            if ($timeoutMs > 0) {
                stream_set_timeout($s, intdiv($timeoutMs, 1000), ($timeoutMs % 1000) * 1000);
            }
            $this->sock = $s;
            $this->isSocket = false;
        }
        $this->closed = false;
        $this->broken = false;
    }

    private function connectError(int $err, string $host, int $port): BeatError
    {
        $msg = socket_strerror($err);
        // 110 ETIMEDOUT / 11 EAGAIN (SO_SNDTIMEO) => timeout kind.
        $kind = ($err === 110 || $err === 11) ? 'timeout' : 'io';
        return new BeatError($kind, "beat: connect $host:$port failed: $msg ($err)");
    }

    private function ioError(string $what): BeatError
    {
        $err = $this->isSocket && $this->sock !== null
            ? socket_last_error($this->sock) : 0;
        $msg = $err ? socket_strerror($err) : 'connection closed by server';
        return new BeatError('io', "beat: $what failed: $msg" . ($err ? " ($err)" : ''));
    }

    private function fail(BeatError $e): BeatError
    {
        // Transport/protocol/timeout failure: reply stream can no
        // longer be trusted in sync. Close; caller may reconnect().
        // A write interrupted this way may or may not have applied.
        $this->broken = true;
        $this->closeSocket();
        return $e;
    }

    private function closeSocket(): void
    {
        if ($this->sock !== null && !$this->opts['persistent']) {
            if ($this->isSocket) @socket_close($this->sock);
            else @fclose($this->sock);
        }
        $this->sock = null;
        $this->closed = true;
        $this->buf = '';
        $this->off = 0;
    }

    public function close(): void
    {
        if ($this->closed) return;
        // QUIT has no reply; just drop the connection (parity: server
        // closes either way). Persistent streams return to the FPM pool.
        $this->closeSocket();
    }

    // ------------------------------------------------------------ wire IO
    private function writeAll(string $data): void
    {
        if ($this->closed || $this->sock === null) {
            throw new BeatError('closed', 'beat: client is closed');
        }
        $len = strlen($data);
        $sent = 0;
        while ($sent < $len) {
            if ($this->isSocket) {
                $n = @socket_write($this->sock, $sent === 0 ? $data : substr($data, $sent));
                if ($n === false || $n === 0) {
                    $err = socket_last_error($this->sock);
                    if ($err === 11 || $err === 110) {
                        throw $this->fail(new BeatError('timeout', 'beat: write timeout'));
                    }
                    throw $this->fail($this->ioError('write'));
                }
            } else {
                $n = @fwrite($this->sock, $sent === 0 ? $data : substr($data, $sent));
                if ($n === false || $n === 0) {
                    $meta = stream_get_meta_data($this->sock);
                    if (!empty($meta['timed_out'])) {
                        throw $this->fail(new BeatError('timeout', 'beat: write timeout'));
                    }
                    throw $this->fail($this->ioError('write'));
                }
            }
            $sent += $n;
        }
    }

    /** Read one \n-terminated line (without \n; trailing \r stripped). */
    private function readLine(): string
    {
        $deadline = 0.0;
        for (;;) {
            $nl = strpos($this->buf, "\n", $this->off);
            if ($nl !== false) {
                $line = substr($this->buf, $this->off, $nl - $this->off);
                $this->off = $nl + 1;
                if ($this->off >= strlen($this->buf)) {
                    $this->buf = '';
                    $this->off = 0;
                }
                return str_ends_with($line, "\r") ? substr($line, 0, -1) : $line;
            }
            if ($this->off > 0) { // compact partial line
                $this->buf = substr($this->buf, $this->off);
                $this->off = 0;
            }
            if (strlen($this->buf) > 16384) {
                throw $this->fail(new BeatError('protocol',
                    'beat: reply line exceeds protocol maximum'));
            }
            // Per-op deadline across partial reads (first read relies on
            // the socket timeout set at dial; no clock call on fast path).
            if ($this->opts['timeoutMs'] > 0 && $this->buf !== '') {
                $now = microtime(true);
                if ($deadline === 0.0) $deadline = $now + $this->opts['timeoutMs'] / 1000.0;
                elseif ($now > $deadline) {
                    throw $this->fail(new BeatError('timeout', 'beat: operation timeout'));
                }
            }
            $this->buf .= $this->readChunk();
        }
    }

    /** Parse one reply (handles *n arrays and interleaved ! pushes). */
    private function readReply(): mixed
    {
        for (;;) {
            $line = $this->readLine();
            $t = $line[0] ?? '';
            if ($t === '!') { // pub/sub delivery: stash, keep reading
                $sp = strpos($line, ' ', 2);
                if ($sp !== false) {
                    $this->pushes[] = [
                        'channel' => substr($line, 2, $sp - 2),
                        'message' => substr($line, $sp + 1),
                    ];
                }
                continue;
            }
            if ($t === '+') return substr($line, 1);
            if ($t === '$') return $line === '$-1' ? null : substr($line, 1);
            if ($t === ':') {
                $v = substr($line, 1);
                if (!preg_match('/\A-?\d+\z/', $v)) {
                    throw $this->fail(new BeatError('protocol',
                        "beat: bad integer reply '$line'"));
                }
                return (int)$v;
            }
            if ($t === '*') {
                $n = (int)substr($line, 1);
                if ($n < 0) return null;
                $items = [];
                for ($i = 0; $i < $n; $i++) {
                    $item = $this->readLine();
                    if (($item[0] ?? '') !== '$') {
                        throw $this->fail(new BeatError('protocol',
                            "beat: bad array item reply '$item'"));
                    }
                    $items[] = substr($item, 1);
                }
                return $items;
            }
            if ($t === '-' && str_starts_with($line, '-ERR')) {
                // Server error: connection stays usable (protocol spec).
                throw new ServerError(ltrim(substr($line, 4), ' '));
            }
            throw $this->fail(new BeatError('protocol',
                "beat: reply did not match the protocol spec: '$line'"));
        }
    }

    // Prepared-line cache: repeat of same verb+args skips validation.
    private function line1(string $verb, string $a): string
    {
        $c = $this->cache[$verb] ?? null;
        if ($c !== null && $c[0] === $a && $c[1] === null) return $c[2];
        if (!validToken($a)) throw invalidToken();
        $line = $verb . ' ' . $a . "\n";
        $this->cache[$verb] = [$a, null, $line];
        return $line;
    }

    private function line2(string $verb, string $a, string $b, int $maxB = 256): string
    {
        $c = $this->cache[$verb] ?? null;
        if ($c !== null && $c[0] === $a && $c[1] === $b) return $c[2];
        if (!validToken($a) || !validToken($b, $maxB)) throw invalidToken();
        $line = $verb . ' ' . $a . ' ' . $b . "\n";
        $this->cache[$verb] = [$a, $b, $line];
        return $line;
    }

    private function exec(string $line): mixed
    {
        // Fast path: ext-sockets, nothing buffered. One write, one
        // read, parse in place; anything unusual (partial reply,
        // array, push, error) falls through to the general path
        // with the bytes already buffered.
        if ($this->isSocket && $this->buf === '' && !$this->closed) {
            $n = @socket_write($this->sock, $line);
            if ($n === false || $n === 0) {
                $err = socket_last_error($this->sock);
                if ($err === 11 || $err === 110) {
                    throw $this->fail(new BeatError('timeout', 'beat: write timeout'));
                }
                throw $this->fail($this->ioError('write'));
            }
            if ($n < strlen($line)) {
                $this->writeAll(substr($line, $n));
            }
            $chunk = @socket_read($this->sock, 65536, PHP_BINARY_READ);
            if ($chunk === false || $chunk === '') {
                $err = socket_last_error($this->sock);
                if ($err === 11 || $err === 110) {
                    throw $this->fail(new BeatError('timeout', 'beat: operation timeout'));
                }
                throw $this->fail($this->ioError('read'));
            }
            $nl = strpos($chunk, "\n");
            if ($nl !== false && $nl === strlen($chunk) - 1) {
                $t = $chunk[0];
                if ($t === '+') return substr($chunk, 1, $nl - 1);
                if ($t === '$') {
                    return $chunk === "$-1\n" ? null : substr($chunk, 1, $nl - 1);
                }
                if ($t === ':') return (int)substr($chunk, 1, $nl - 1);
            }
            $this->buf = $chunk;
            $this->off = 0;
            return $this->readReply();
        }
        $this->writeAll($line);
        return $this->readReply();
    }

    // ------------------------------------------------------------ typed ops
    public function ping(): bool
    {
        return $this->exec("PING\n") === 'PONG';
    }

    public function get(string $key): ?string
    {
        $v = $this->exec($this->line1('GET', $key));
        return is_string($v) ? $v : null;
    }

    public function set(string $key, string $value): void
    {
        $this->exec($this->line2('SET', $key, $value, 4096));
    }

    public function del(string $key): bool
    {
        return $this->exec($this->line1('DEL', $key)) === 1;
    }

    public function incr(string $key): int
    {
        return (int)$this->exec($this->line1('INCR', $key));
    }

    public function incrBy(string $key, int $delta): int
    {
        return (int)$this->exec($this->line2('INCRBY', $key, (string)$delta));
    }

    public function decr(string $key, ?int $delta = null): int
    {
        if ($delta === null) return (int)$this->exec($this->line1('DECR', $key));
        if ($delta < 0) throw invalidToken();
        return (int)$this->exec($this->line2('DECR', $key, (string)$delta));
    }

    public function addSet(string $key, string $member): void
    {
        $this->exec($this->line2('ADDSET', $key, $member));
    }

    public function hasSet(string $key, string $member): bool
    {
        return $this->exec($this->line2('HASSET', $key, $member)) === 1;
    }

    public function delSet(string $key, string $member): bool
    {
        return $this->exec($this->line2('DELSET', $key, $member)) === 1;
    }

    public function card(string $key): int
    {
        return (int)$this->exec($this->line1('CARD', $key));
    }

    /** @return string[] sorted members ([] when no set) */
    public function members(string $key): array
    {
        $v = $this->exec($this->line1('MEMBERS', $key));
        if (is_array($v)) return $v;
        if ($v === null) return [];
        if (is_string($v)) return $v === '' ? [] : explode(' ', $v);
        throw $this->fail(new BeatError('protocol', 'beat: unexpected MEMBERS reply'));
    }

    public function expire(string $key, int $seconds): bool
    {
        if ($seconds < 0 || $seconds > 2147483647) throw invalidToken();
        $v = $this->exec($this->line2('EXPIRE', $key, (string)$seconds));
        return $v === 1 || $v === 'OK';
    }

    /** -2 no such key, -1 no expiry, else seconds remaining. */
    public function ttl(string $key): int
    {
        return (int)$this->exec($this->line1('TTL', $key));
    }

    /** @return int local subscribers the message was queued to */
    public function publish(string $channel, string $message): int
    {
        $v = $this->exec($this->line2('PUBLISH', $channel, $message, 4096));
        return is_int($v) ? $v : 0;
    }

    /** Generic verb: any current/future protocol command. */
    public function command(string $name, string|int ...$args): mixed
    {
        return $this->exec(buildLine(cmd($name, ...$args)));
    }

    // ------------------------------------------------------------ pipeline
    /**
     * One write, N replies in order. Invalid token anywhere sends
     * nothing. Per-command results: ['ok'=>true,'value'=>mixed] or
     * ['ok'=>false,'error'=>BeatError]. A server -ERR fails only its
     * command; a transport failure fails the rest (never replayed).
     *
     * @param Cmd[] $cmds
     */
    public function pipeline(array $cmds): array
    {
        $payload = '';
        $hasArray = false;
        foreach ($cmds as $c) {
            $payload .= buildLine($c); // validate all first
            if ($c->name === 'MEMBERS') $hasArray = true;
        }
        return $this->runPipeline($payload, count($cmds), $hasArray);
    }

    public function pipelineBatch(Batch $batch): array
    {
        if ($batch->preparedPayload === null) {
            $payload = '';
            foreach ($batch->cmds as $c) $payload .= buildLine($c);
            $batch->preparedPayload = $payload;
            $batch->preparedCount = count($batch->cmds);
        }
        return $this->runPipeline($batch->preparedPayload, $batch->preparedCount, $batch->hasArrayReply);
    }

    private function readChunk(): string
    {
        if ($this->isSocket) {
            $chunk = @socket_read($this->sock, 65536, PHP_BINARY_READ);
            if ($chunk === false || $chunk === '') {
                $err = socket_last_error($this->sock);
                if ($err === 11 || $err === 110) {
                    throw $this->fail(new BeatError('timeout', 'beat: operation timeout'));
                }
                throw $this->fail($this->ioError('read'));
            }
            return $chunk;
        }
        $chunk = @fread($this->sock, 65536);
        if ($chunk === false || $chunk === '') {
            $meta = stream_get_meta_data($this->sock);
            if (!empty($meta['timed_out'])) {
                throw $this->fail(new BeatError('timeout', 'beat: operation timeout'));
            }
            throw $this->fail($this->ioError('read'));
        }
        return $chunk;
    }


    /**
     * Pipeline fast path (no *n array replies): read until $count
     * reply lines are buffered, then parse with a single explode.
     * '!' push lines are stashed and do not count as replies.
     */
    private function readPipelineFast(int $count): array
    {
        $buf = $this->off > 0 ? substr($this->buf, $this->off) : $this->buf;
        $this->buf = '';
        $this->off = 0;
        $lines = substr_count($buf, "\n");
        while ($lines < $count) {
            $chunk = $this->readChunk();
            $buf .= $chunk;
            $lines += substr_count($chunk, "\n");
            // Pushes inflate the line count; if any present, recount
            // reply lines only (rare: subscribed connection).
            if (str_contains($chunk, "\n!") || str_starts_with($buf, '!')) {
                $replyLines = 0;
                foreach (explode("\n", $buf) as $l) {
                    if ($l !== '' && $l[0] !== '!') $replyLines++;
                }
                $lines = $replyLines;
            }
        }
        $parts = explode("\n", $buf);
        $results = [];
        $got = 0;
        $consumed = 0;
        foreach ($parts as $line) {
            if ($got >= $count) break;
            $consumed++;
            if ($line === '') continue;
            $t = $line[0];
            if ($t === '!') {
                $sp = strpos($line, ' ', 2);
                if ($sp !== false) {
                    $this->pushes[] = ['channel' => substr($line, 2, $sp - 2),
                                       'message' => substr($line, $sp + 1)];
                }
                continue;
            }
            if ($t === '+') {
                $got++; $results[] = ['ok' => true, 'value' => substr($line, 1)];
            } elseif ($t === '$') {
                $got++; $results[] = ['ok' => true,
                    'value' => $line === '$-1' ? null : substr($line, 1)];
            } elseif ($t === ':') {
                $got++; $results[] = ['ok' => true, 'value' => (int)substr($line, 1)];
            } elseif ($t === '-' && str_starts_with($line, '-ERR')) {
                $got++; $results[] = ['ok' => false,
                    'error' => new ServerError(ltrim(substr($line, 4), ' '))];
            } else {
                throw $this->fail(new BeatError('protocol',
                    "beat: reply did not match the protocol spec: '$line'"));
            }
        }
        // Leftover bytes after the consumed lines stay buffered.
        $this->buf = $consumed >= count($parts) - 1
            ? '' : implode("\n", array_slice($parts, $consumed));
        $this->off = 0;
        return $results;
    }

    private function runPipeline(string $payload, int $count, bool $hasArray = false): array
    {
        if ($count === 0) return [];
        $this->writeAll($payload);
        if (!$hasArray) {
            try {
                return $this->readPipelineFast($count);
            } catch (BeatError $e) {
                // Transport failure mid-pipeline: which replies were
                // received is unknowable without parsing; report the
                // error for every command (never replayed).
                $results = [];
                for ($i = 0; $i < $count; $i++) {
                    $results[] = ['ok' => false, 'error' => $e];
                }
                return $results;
            }
        }
        $results = [];
        for ($i = 0; $i < $count; $i++) {
            try {
                $results[] = ['ok' => true, 'value' => $this->readReply()];
            } catch (ServerError $e) {
                $results[] = ['ok' => false, 'error' => $e];
            } catch (BeatError $e) {
                // Transport/protocol/timeout: remaining replies unknown.
                for (; $i < $count; $i++) {
                    $results[] = ['ok' => false, 'error' => $e];
                }
                break;
            }
        }
        return $results;
    }

    // ------------------------------------------------- concurrent fan-out
    /**
     * Internal: non-blocking helpers for Pool::runConcurrent().
     * @internal
     */
    public function _socket(): mixed { return $this->sock; }
    /** @internal */
    public function _isSocket(): bool { return $this->isSocket; }
    /** @internal */
    public function _writeRaw(string $data): void { $this->writeAll($data); }
    /** @internal */
    public function _buffered(): string { return substr($this->buf, $this->off); }
    /** @internal */
    public function _setBuffered(string $b): void { $this->buf = $b; $this->off = 0; }
    /** @internal */
    public function _failTransport(string $msg): void
    {
        $this->fail(new BeatError('io', $msg));
    }
}

// ---------------------------------------------------------------- subscribe
/**
 * Dedicated SUBSCRIBE connection (pushes would desync a
 * request/response client). Deliveries: "! <channel> <message>".
 * There is no UNSUBSCRIBE in the protocol; close() ends it.
 */
final class Subscription
{
    private string $buf = '';
    /** @var array<int,array{channel:string,message:string}> */
    private array $queue = [];
    private bool $closed = false;

    private function __construct(private Client $client, private string $channel) {}

    public static function connect(array|string $opts, string $channel): Subscription
    {
        if (!validToken($channel)) throw invalidToken();
        $client = Client::connect($opts);
        try {
            // +OK <n> ack; a server without SUBSCRIBE replies -ERR.
            $client->command('SUBSCRIBE', $channel);
        } catch (\Throwable $e) {
            $client->close();
            throw $e;
        }
        $sub = new Subscription($client, $channel);
        $sub->queue = $client->drainPushes();
        return $sub;
    }

    public function channel(): string { return $this->channel; }

    /**
     * Next delivery, waiting up to $timeoutMs (0 = wait forever).
     * Returns ['channel'=>..,'message'=>..] or null on timeout.
     */
    public function poll(int $timeoutMs = 0): ?array
    {
        if ($this->queue !== []) return array_shift($this->queue);
        if ($this->closed) throw new BeatError('closed', 'beat: subscription is closed');
        $sock = $this->client->_socket();
        $deadline = $timeoutMs > 0 ? microtime(true) + $timeoutMs / 1000.0 : null;
        for (;;) {
            $nl = strpos($this->buf, "\n");
            if ($nl !== false) {
                $line = substr($this->buf, 0, $nl);
                $this->buf = substr($this->buf, $nl + 1);
                $line = rtrim($line, "\r");
                if (str_starts_with($line, '! ')) {
                    $sp = strpos($line, ' ', 2);
                    if ($sp !== false) {
                        return ['channel' => substr($line, 2, $sp - 2),
                                'message' => substr($line, $sp + 1)];
                    }
                }
                continue; // ignore non-delivery lines
            }
            $wait = null;
            if ($deadline !== null) {
                $wait = $deadline - microtime(true);
                if ($wait <= 0) return null;
            }
            if ($this->client->_isSocket()) {
                $read = [$sock];
                $write = $except = null;
                $sec = $wait === null ? null : (int)$wait;
                $usec = $wait === null ? 0 : (int)(($wait - (int)$wait) * 1_000_000);
                $ready = @socket_select($read, $write, $except, $sec, $usec);
                if ($ready === false) {
                    throw new BeatError('io', 'beat: subscribe select failed');
                }
                if ($ready === 0) return null;
                $chunk = @socket_read($sock, 65536, PHP_BINARY_READ);
            } else {
                $read = [$sock];
                $write = $except = null;
                $sec = $wait === null ? null : (int)$wait;
                $usec = $wait === null ? 0 : (int)(($wait - (int)$wait) * 1_000_000);
                $ready = @stream_select($read, $write, $except, $sec, $usec);
                if ($ready === false) {
                    throw new BeatError('io', 'beat: subscribe select failed');
                }
                if ($ready === 0) return null;
                $chunk = @fread($sock, 65536);
            }
            if ($chunk === false || $chunk === '') {
                $this->closed = true;
                throw new BeatError('io', 'beat: subscription connection closed');
            }
            $this->buf .= $chunk;
        }
    }

    /** Run $onMessage(channel, message) until it returns false or timeout. */
    public function run(callable $onMessage, int $timeoutMs = 0): void
    {
        while (($m = $this->poll($timeoutMs)) !== null) {
            if ($onMessage($m['channel'], $m['message']) === false) return;
        }
    }

    public function close(): void
    {
        $this->closed = true;
        $this->client->close();
    }
}

// ---------------------------------------------------------------- pool
/**
 * Bounded pool, exclusive checkout, lazy dial, broken-client discard.
 * PHP is single-threaded per request/process: the pool bounds
 * connections for Fiber-based servers and for runConcurrent()
 * fan-out; in classic FPM use 'persistent' => true instead.
 */
final class Pool
{
    /** @var Client[] idle */
    private array $idle = [];
    private int $total = 0;      // idle + checked out
    private bool $closed = false;
    private array $opts;
    private int $size;
    private bool $pingOnAcquire;

    /**
     * Options: client options (addr/host/port/timeoutMs/tls/...) plus
     * size (default 16), prewarm (bool), pingOnAcquire (bool).
     */
    public function __construct(array $opts = [])
    {
        $this->size = max(1, (int)($opts['size'] ?? 16));
        $this->pingOnAcquire = (bool)($opts['pingOnAcquire'] ?? false);
        $prewarm = (bool)($opts['prewarm'] ?? false);
        unset($opts['size'], $opts['prewarm'], $opts['pingOnAcquire']);
        $this->opts = $opts;
        if ($prewarm) {
            for ($i = 0; $i < $this->size; $i++) {
                $this->idle[] = Client::connect($this->opts);
                $this->total++;
            }
        }
    }

    public function size(): int { return $this->size; }
    public function idleCount(): int { return count($this->idle); }

    /** Non-blocking checkout; throws pool_exhausted when full. */
    public function tryAcquire(): Client
    {
        if ($this->closed) throw new BeatError('closed', 'beat: pool is closed');
        while ($this->idle !== []) {
            $c = array_pop($this->idle);
            if ($c->isBroken()) {
                $this->total--;
                continue;
            }
            if ($this->pingOnAcquire) {
                try {
                    $c->ping();
                } catch (\Throwable) {
                    $c->close();
                    $this->total--;
                    continue;
                }
            }
            return $c;
        }
        if ($this->total < $this->size) {
            $c = Client::connect($this->opts);
            $this->total++;
            return $c;
        }
        throw new BeatError('pool_exhausted', 'beat: pool exhausted');
    }

    /**
     * Checkout waiting up to $waitMs for a release (Fiber-friendly:
     * suspends the current Fiber when inside one, else polls).
     * $waitMs = 0 is tryAcquire; -1 waits forever.
     */
    public function acquire(int $waitMs = 0): Client
    {
        $deadline = $waitMs > 0 ? microtime(true) + $waitMs / 1000.0 : null;
        for (;;) {
            try {
                return $this->tryAcquire();
            } catch (BeatError $e) {
                if ($e->kind !== 'pool_exhausted' || $waitMs === 0) throw $e;
                if ($deadline !== null && microtime(true) >= $deadline) {
                    throw new BeatError('timeout', 'beat: pool acquire timeout');
                }
                if (\Fiber::getCurrent() !== null) \Fiber::suspend();
                else usleep(200);
            }
        }
    }

    public function release(Client $c): void
    {
        if ($this->closed || $c->isBroken()) {
            $c->close();
            $this->total--;
            return;
        }
        $this->idle[] = $c;
    }

    /** Checkout, run $fn(Client), always release. Never retries $fn. */
    public function do(callable $fn, int $waitMs = 0): mixed
    {
        $c = $this->acquire($waitMs);
        try {
            return $fn($c);
        } finally {
            $this->release($c);
        }
    }

    /**
     * Concurrent fan-out in one process: run one Batch per connection
     * (up to pool size at a time), all in flight together via select.
     * Returns per-batch pipeline results, in input order.
     *
     * @param Batch[] $batches
     */
    public function runConcurrent(array $batches, int $timeoutMs = 0): array
    {
        $results = array_fill(0, count($batches), null);
        $pending = array_keys($batches);
        while ($pending !== []) {
            if ($this->closed) throw new BeatError('closed', 'beat: pool is closed');
            $wave = [];
            while ($pending !== [] && count($wave) < $this->size) {
                $idx = array_shift($pending);
                // Fast checkout: pop idle directly (broken checked on
                // release and by pingOnAcquire pools via tryAcquire).
                if ($this->idle !== [] && !$this->pingOnAcquire) {
                    $client = array_pop($this->idle);
                    if ($client->isBroken()) {
                        $this->total--;
                        array_unshift($pending, $idx);
                        continue;
                    }
                } else {
                    try {
                        $client = $this->tryAcquire();
                    } catch (BeatError $e) {
                        if ($e->kind === 'pool_exhausted') {
                            array_unshift($pending, $idx);
                            break;
                        }
                        throw $e;
                    }
                }
                $wave[] = [$idx, $client, $batches[$idx]];
            }
            if ($wave === []) {
                throw new BeatError('pool_exhausted',
                    'beat: pool exhausted (all connections checked out)');
            }
            try {
                $this->runWave($wave, $results, $timeoutMs);
            } finally {
                if ($this->closed) {
                    foreach ($wave as [, $client]) $this->release($client);
                } else {
                    foreach ($wave as [, $client]) {
                        if ($client->isBroken()) {
                            $client->close();
                            $this->total--;
                        } else {
                            $this->idle[] = $client;
                        }
                    }
                }
            }
        }
        return $results;
    }

    /** @param array<int,array{0:int,1:Client,2:Batch}> $wave */
    private function runWave(array $wave, array &$results, int $timeoutMs): void
    {
        // Build all payloads first: invalid token anywhere sends nothing
        // on that connection (other waves already sent are reported).
        $state = [];
        foreach ($wave as [$idx, $client, $batch]) {
            if ($batch->preparedPayload === null) {
                $payload = '';
                foreach ($batch->cmds as $c) $payload .= buildLine($c);
                $batch->preparedPayload = $payload;
                $batch->preparedCount = count($batch->cmds);
            }
            $state[$idx] = [
                'client' => $client,
                'need' => $batch->preparedCount,
                'got' => [],
                'buf' => $client->_buffered(),
                'done' => $batch->preparedCount === 0,
            ];
            if (!$state[$idx]['done']) $client->_writeRaw($batch->preparedPayload);
        }

        $deadline = $timeoutMs > 0 ? microtime(true) + $timeoutMs / 1000.0 : null;
        $remaining = 0;
        $byFd = [];
        $socks = [];
        foreach ($state as $idx => $s) {
            if ($s['done']) continue;
            $remaining++;
            $sock = $s['client']->_socket();
            $socks[$idx] = $sock;
            $byFd[is_object($sock) ? spl_object_id($sock) : (int)$sock] = $idx;
        }

        while ($remaining > 0) {
            $read = [];
            foreach ($socks as $idx => $sock) {
                if (!$state[$idx]['done']) $read[] = $sock;
            }
            $wait = null;
            if ($deadline !== null) {
                $wait = $deadline - microtime(true);
                if ($wait <= 0) {
                    foreach ($state as $idx => &$s) {
                        if (!$s['done']) {
                            $s['client']->_failTransport('beat: concurrent timeout');
                            $this->fillError($s, new BeatError('timeout',
                                'beat: operation timeout'));
                            $s['done'] = true;
                            $remaining--;
                        }
                    }
                    unset($s);
                    break;
                }
            }
            $write = $except = null;
            $sec = $wait === null ? null : (int)$wait;
            $usec = $wait === null ? 0 : (int)(($wait - (int)$wait) * 1_000_000);
            // socket_select/stream_select both cap at FD_SETSIZE (1024)
            // fds per process; pool size above that needs more processes.
            $useSockets = false;
            foreach ($state as $s) {
                if (!$s['done']) { $useSockets = $s['client']->_isSocket(); break; }
            }
            $ready = $useSockets
                ? @socket_select($read, $write, $except, $sec, $usec)
                : @stream_select($read, $write, $except, $sec, $usec);
            if ($ready === false) {
                throw new BeatError('io', 'beat: select failed');
            }
            if ($ready === 0) continue;
            foreach ($read as $sock) {
                $key = is_object($sock) ? spl_object_id($sock) : (int)$sock;
                $idx = $byFd[$key] ?? null;
                if ($idx === null || $state[$idx]['done']) continue;
                $client = $state[$idx]['client'];
                $chunk = $client->_isSocket()
                    ? @socket_read($sock, 65536, PHP_BINARY_READ)
                    : @fread($sock, 65536);
                if ($chunk === false || $chunk === '') {
                    $client->_failTransport('beat: read failed: connection closed');
                    $this->fillError($state[$idx], new BeatError('io',
                        'beat: read failed: connection closed by server'));
                    $state[$idx]['done'] = true;
                    $remaining--;
                    continue;
                }
                $state[$idx]['buf'] .= $chunk;
                $this->drainReplies($state[$idx]);
                if ($state[$idx]['done']) $remaining--;
            }
        }

        foreach ($state as $idx => $s) {
            // Leftover bytes (e.g. pushes) stay with the client.
            if (!$s['client']->isBroken()) $s['client']->_setBuffered($s['buf']);
            $results[$idx] = $s['got'];
        }
    }

    private function fillError(array &$s, BeatError $e): void
    {
        while (count($s['got']) < $s['need']) {
            $s['got'][] = ['ok' => false, 'error' => $e];
        }
    }

    /** Parse complete replies out of $s['buf'] (explode = one C pass). */
    private function drainReplies(array &$s): void
    {
        $buf = $s['buf'];
        // Fast path: complete lines, no array/push replies.
        if (str_ends_with($buf, "\n")
            && substr_count($buf, "\n") <= $s['need'] - count($s['got'])
            && !str_contains($buf, "\n*")
            && !str_contains($buf, "\n!") && $buf[0] !== '*' && $buf[0] !== '!') {
            foreach (explode("\n", $buf) as $line) {
                if ($line === '' || count($s['got']) >= $s['need']) continue;
                $t = $line[0];
                if ($t === '+') {
                    $s['got'][] = ['ok' => true, 'value' => substr($line, 1)];
                } elseif ($t === '$') {
                    $s['got'][] = ['ok' => true,
                        'value' => $line === '$-1' ? null : substr($line, 1)];
                } elseif ($t === ':') {
                    $s['got'][] = ['ok' => true, 'value' => (int)substr($line, 1)];
                } elseif ($t === '-' && str_starts_with($line, '-ERR')) {
                    $s['got'][] = ['ok' => false,
                        'error' => new ServerError(ltrim(substr($line, 4), ' '))];
                } else {
                    $s['client']->_failTransport('beat: protocol error');
                    $this->fillError($s, new BeatError('protocol',
                        "beat: reply did not match the protocol spec: '$line'"));
                    $s['done'] = true;
                    break;
                }
            }
            $s['buf'] = '';
            if (count($s['got']) >= $s['need']) $s['done'] = true;
            return;
        }
        $pos = 0;
        $len = strlen($buf);
        while (count($s['got']) < $s['need']) {
            $nl = strpos($buf, "\n", $pos);
            if ($nl === false) break;
            $t = $buf[$pos] ?? '';
            if ($t === '*') {
                $n = (int)substr($buf, $pos + 1, $nl - $pos - 1);
                if ($n < 0) {
                    $pos = $nl + 1;
                    $s['got'][] = ['ok' => true, 'value' => null];
                    continue;
                }
                if (substr_count($buf, "\n", $pos) < $n + 1) break;
                $items = [];
                $p = $nl + 1;
                for ($i = 0; $i < $n; $i++) {
                    $e = strpos($buf, "\n", $p);
                    $items[] = substr($buf, $p + 1, $e - $p - 1);
                    $p = $e + 1;
                }
                $pos = $p;
                $s['got'][] = ['ok' => true, 'value' => $items];
                continue;
            }
            $line = substr($buf, $pos, $nl - $pos);
            $pos = $nl + 1;
            if ($t === '!') continue;
            if ($t === '+') {
                $s['got'][] = ['ok' => true, 'value' => substr($line, 1)];
            } elseif ($t === '$') {
                $s['got'][] = ['ok' => true,
                    'value' => $line === '$-1' ? null : substr($line, 1)];
            } elseif ($t === ':') {
                $s['got'][] = ['ok' => true, 'value' => (int)substr($line, 1)];
            } elseif ($t === '-' && str_starts_with($line, '-ERR')) {
                $s['got'][] = ['ok' => false,
                    'error' => new ServerError(ltrim(substr($line, 4), ' '))];
            } else {
                $s['client']->_failTransport('beat: protocol error');
                $this->fillError($s, new BeatError('protocol',
                    "beat: reply did not match the protocol spec: '$line'"));
                $s['done'] = true;
                break;
            }
        }
        $s['buf'] = $pos >= $len ? '' : substr($buf, $pos);
        if (count($s['got']) >= $s['need']) $s['done'] = true;
    }

        public function close(): void
    {
        $this->closed = true;
        foreach ($this->idle as $c) $c->close();
        $this->total -= count($this->idle);
        $this->idle = [];
        // Checked-out clients close on release.
    }
}
