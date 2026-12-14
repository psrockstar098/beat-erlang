"""BEAT Python SDK — zero-dependency sync + asyncio clients.

In lockstep with sdk/js (design: docs/sdk.md;
wire protocol: docs/protocol.md). One connection per client.

Sync ``Client`` is not thread-safe; concurrency goes through ``Pool``
(exclusive checkout). ``AsyncClient`` is safe for concurrent tasks on
one connection: calls queue FIFO and writes coalesce per event-loop
tick into one socket write (auto-pipeline, like the JS SDK). Use
``AsyncPool`` to bound connections.

No hidden retries: a failed write may or may not have applied.
Reconnect is explicit, opt-in, and retries *dialing only* — never an
operation.

Keys/values/members/channels accept ``bytes`` (fast path) or ``str``
(encoded ASCII). ``get``/``members`` return ``bytes`` (``None`` for a
missing key); pass ``decode_responses=True`` to get ``str`` instead.

Performance shape: prepared-line cache (repeated commands skip
validation and building), ``TCP_NODELAY``, one ``recv_into`` into a
reused buffer with in-place scan, C-speed pipeline reply splitting,
async write coalescing.
"""

from __future__ import annotations

import asyncio
import queue
import random
import re
import socket
import ssl
import threading
import time
from collections import deque
from dataclasses import dataclass

__all__ = [
    "Client", "AsyncClient", "Pool", "AsyncPool", "Batch",
    "Subscription", "AsyncSubscription",
    "connect", "connect_with_backoff", "subscribe",
    "aconnect", "aconnect_with_backoff", "asubscribe",
    "Backoff", "default_backoff",
    "BeatError", "InvalidToken", "ServerError", "BeatIOError",
    "BeatTimeout", "Closed", "ProtocolError", "PoolExhausted",
    "TLSError", "Canceled", "PipelineError",
    "kind", "dial_retryable",
]

# ---------------------------------------------------------------- errors

class BeatError(Exception):
    """Base of every SDK failure. Branch on ``kind`` (same strings as JS), not the message."""
    kind = "error"

class InvalidToken(BeatError):
    """Token/value failed client-side validation; nothing was sent."""
    kind = "invalid_token"

class ServerError(BeatError):
    """Server replied ``-ERR``; ``server_message`` is its text verbatim."""
    kind = "server"
    def __init__(self, message):
        if isinstance(message, bytes):
            message = message.decode("ascii", "replace")
        self.server_message = message
        super().__init__(message)

class BeatIOError(BeatError):
    """Connection/IO failure. A write in flight may or may not have applied."""
    kind = "io"

class BeatTimeout(BeatError):
    """Deadline expired; the connection is killed (reply stream desync)."""
    kind = "timeout"

class Closed(BeatError):
    """Operation on a closed client/pool/subscription."""
    kind = "closed"

class ProtocolError(BeatError):
    """Reply did not match the protocol; connection cannot be trusted."""
    kind = "protocol"

class PoolExhausted(BeatError):
    """No pooled client became free within the acquire timeout."""
    kind = "pool_exhausted"

class TLSError(BeatError):
    """TLS handshake/verification failure while dialing."""
    kind = "tls"

class Canceled(BeatError):
    """Operation canceled by the caller."""
    kind = "canceled"

class PipelineError(BeatIOError):
    """Partial pipeline failure: ``results`` holds replies received
    before the failure; the rest may or may not have applied."""
    def __init__(self, message, results):
        super().__init__(message)
        self.results = results

def kind(err):
    """Stable kind string for any SDK error (``"error"`` for foreign ones)."""
    return getattr(err, "kind", "error")

def dial_retryable(err):
    """True only when redialing may help (io/timeout). Never a reason to replay a write."""
    return kind(err) in ("io", "timeout")

# ------------------------------------------------------------- validation

_TOKEN_RE = re.compile(rb"[!-~]{1,256}\Z")
_VALUE_RE = re.compile(rb"[!-~]{1,4096}\Z")
_CACHE_MAX = 8192
# A reply line is bounded by the protocol (values <= 4096 bytes);
# cap buffered partial lines so a peer that never sends \n cannot
# grow client memory without bound.
_MAX_LINE = 1 << 20

def _as_bytes(v):
    if type(v) is bytes:
        return v
    if isinstance(v, bytes):  # bytes subclass
        return bytes(v)
    if isinstance(v, str):
        try:
            return v.encode("ascii")
        except UnicodeEncodeError:
            raise InvalidToken(f"not printable ASCII: {v!r}") from None
    if isinstance(v, (bytearray, memoryview)):
        return bytes(v)
    raise InvalidToken(f"expected bytes or str, got {type(v).__name__}")

def _token(v):
    b = _as_bytes(v)
    if _TOKEN_RE.match(b) is None:
        raise InvalidToken("key/member/channel must be printable ASCII, 1-256 bytes")
    return b

def _value(v):
    b = _as_bytes(v)
    if _VALUE_RE.match(b) is None:
        raise InvalidToken("value/message must be printable ASCII, 1-4096 bytes")
    return b

def _int_arg(v, lo, hi, what):
    if isinstance(v, bool) or not isinstance(v, int) or not (lo <= v <= hi):
        raise InvalidToken(f"{what} must be an int in [{lo}, {hi}]")
    return str(v).encode()

_I64_LO, _I64_HI = -(1 << 63), (1 << 63) - 1

# Command kinds (reply shape)
_OK, _BULK, _INT, _BOOL, _MEMBERS, _GENERIC = range(6)

# verb -> (kind, arg validators) for generic command()/pipeline tuples
_VERBS = {
    b"PING": (_OK, ()),
    b"SET": (_OK, (_token, _value)),
    b"GET": (_BULK, (_token,)),
    b"DEL": (_BOOL, (_token,)),
    b"INCR": (_INT, (_token,)),
    b"INCRBY": (_INT, (_token, lambda v: _int_arg(v, _I64_LO, _I64_HI, "delta"))),
    b"DECR": (_INT, (_token,)),  # optional delta handled in typed helper
    b"ADDSET": (_OK, (_token, _token)),
    b"HASSET": (_BOOL, (_token, _token)),
    b"DELSET": (_BOOL, (_token, _token)),
    b"CARD": (_INT, (_token,)),
    b"MEMBERS": (_MEMBERS, (_token,)),
    b"EXPIRE": (_BOOL, (_token, lambda v: _int_arg(v, 0, 2147483647, "seconds"))),
    b"TTL": (_INT, (_token,)),
    b"PUBLISH": (_INT, (_token, _value)),
    b"SUBSCRIBE": (_OK, (_token,)),
}

def _build_line(verb, args):
    # The verb itself must be one token: a verb containing a space or
    # newline would inject extra commands and desync the reply stream.
    if _TOKEN_RE.match(verb) is None:
        raise InvalidToken("command name must be printable ASCII, 1-256 bytes")
    spec = _VERBS.get(verb)
    if spec is None:
        # Unknown verb: still validate token shape, let server -ERR.
        parts = [verb] + [_token(a) if not isinstance(a, int) else _int_arg(a, _I64_LO, _I64_HI, "arg") for a in args]
        return b" ".join(parts) + b"\n", _GENERIC
    k, validators = spec
    if verb == b"DECR" and len(args) == 2:
        parts = [verb, _token(args[0]), _int_arg(args[1], 0, _I64_HI, "delta")]
    else:
        if len(args) != len(validators):
            raise InvalidToken(f"{verb.decode()} takes {len(validators)} args, got {len(args)}")
        parts = [verb] + [fn(a) for fn, a in zip(validators, args)]
    return b" ".join(parts) + b"\n", k

_INT_RE = re.compile(rb"-?[0-9]+\Z")


def _parse_int(b):
    # int() alone accepts b" 1", b"+1" and b"1_0"; the wire allows none.
    if _INT_RE.match(b) is None:
        raise ProtocolError(f"bad integer reply: {b!r}")
    return int(b)

def _parse_reply(line, k, decode):
    """line without trailing \\n. Returns value or raises ServerError/
    ProtocolError. MEMBERS header handled by caller (needs more lines);
    here a ``*n`` line returns (``_MEMBERS``, n) marker tuple."""
    if not line:
        raise ProtocolError("empty reply")
    p = line[0:1]
    if p == b"+":
        if decode:
            try:
                return line[1:].decode()
            except UnicodeDecodeError:
                raise ProtocolError("status reply is not valid UTF-8") from None
        return line[1:]
    if p == b"$":
        if line == b"$-1":
            return None
        if line[1:2] == b"-":
            raise ProtocolError(f"bad bulk reply: {line!r}")
        v = line[1:]
        if decode:
            try:
                return v.decode()
            except UnicodeDecodeError:
                raise ProtocolError("bulk reply is not valid UTF-8") from None
        return v
    if p == b":":
        n = _parse_int(line[1:])
        return bool(n) if k == _BOOL else n
    if p == b"-":
        msg = line[5:] if line.startswith(b"-ERR ") else line[1:]
        raise ServerError(msg)
    if p == b"*":
        n = _parse_int(line[1:])
        if n < 0:
            raise ProtocolError(f"bad array reply: {line!r}")
        return (_MEMBERS, n)
    raise ProtocolError(f"off-spec reply: {line[:64]!r}")

def _coerce(value, k):
    # +OK status replies become True for typed OK ops; SUBSCRIBE's
    # "+OK n" keeps its payload. Generic keeps raw payload.
    if k == _OK and value in (b"OK", "OK", b"PONG", "PONG"):
        return True
    return value

# ---------------------------------------------------------------- backoff

@dataclass
class Backoff:
    """Bounded dial-retry policy. Retries dialing only, never an operation."""
    attempts: int = 5
    initial: float = 0.1
    max_delay: float = 5.0
    multiplier: float = 2.0
    jitter: float = 0.25

    def __post_init__(self):
        if isinstance(self.attempts, bool) or not isinstance(self.attempts, int) \
                or not 1 <= self.attempts <= 1000:
            raise InvalidToken("backoff attempts must be an int in [1, 1000]")
        for name in ("initial", "max_delay", "multiplier", "jitter"):
            v = getattr(self, name)
            if isinstance(v, bool) or not isinstance(v, (int, float)) \
                    or v != v or v in (float("inf"), float("-inf")) or v < 0:
                raise InvalidToken(f"backoff {name} must be a finite number >= 0")
        if self.jitter > 1:
            raise InvalidToken("backoff jitter must be <= 1")

    def delay(self, attempt):
        d = min(self.max_delay, self.initial * self.multiplier ** attempt)
        if self.jitter:
            d *= 1.0 + random.uniform(-self.jitter, self.jitter)
        return max(0.0, d)

def default_backoff():
    """Default Backoff used by connect_with_backoff/reconnect."""
    return Backoff()

# ------------------------------------------------------------------- TLS

def _ssl_context(tls_ca=None, tls_cert=None, tls_key=None,
                 insecure_skip_verify=False, ssl_context=None):
    if ssl_context is not None:
        return ssl_context
    if tls_ca is None and tls_cert is None and not insecure_skip_verify:
        return None
    ctx = ssl.create_default_context(cafile=tls_ca)
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2
    if insecure_skip_verify:
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
    if tls_cert is not None:
        ctx.load_cert_chain(tls_cert, tls_key)
    return ctx

def _parse_addr(addr, host, port):
    if addr is not None:
        if isinstance(addr, tuple):
            if len(addr) != 2:
                raise InvalidToken(f"addr tuple must be (host, port), got {addr!r}")
            host, port = addr
        else:
            a = str(addr)
            if a.startswith("["):  # [ipv6]:port
                end = a.find("]")
                if end < 0 or a[end + 1:end + 2] != ":":
                    raise InvalidToken(f"addr must be [host]:port, got {addr!r}")
                host, port = a[1:end], a[end + 2:]
            else:
                host, _, port = a.rpartition(":")
                if not host or not port:
                    raise InvalidToken(f"addr must be host:port, got {addr!r}")
    if not isinstance(host, str) or not host:
        raise InvalidToken(f"host must be a non-empty string, got {host!r}")
    if isinstance(port, bool):
        raise InvalidToken(f"port must be an int in [1, 65535], got {port!r}")
    try:
        port = int(port)
    except (TypeError, ValueError):
        raise InvalidToken(f"port must be an int in [1, 65535], got {port!r}") from None
    if not 1 <= port <= 65535:
        raise InvalidToken(f"port must be an int in [1, 65535], got {port!r}")
    return host, port


def _check_timeout(timeout, allow_zero=False):
    if timeout is None:
        return timeout
    if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) \
            or timeout != timeout or timeout == float("inf") \
            or timeout < 0 or (timeout == 0 and not allow_zero):
        raise InvalidToken("timeout must be None or a finite number > 0"
                           + (" (>= 0)" if allow_zero else ""))
    return timeout

# ------------------------------------------------------------ sync client

class Client:
    """Blocking client. Not thread-safe; use Pool for concurrency."""

    __slots__ = ("_sock", "_buf", "_rbuf", "_rmv", "_host", "_port",
                 "_timeout", "_ctx", "_server_hostname", "_decode",
                 "_closed", "_cache", "_on_message", "_lc_verb",
                 "_lc_args", "_lc_line", "_subs")

    def __init__(self, host="127.0.0.1", port=5555, *, addr=None,
                 timeout=5.0, decode_responses=False,
                 tls_ca=None, tls_cert=None, tls_key=None,
                 server_hostname=None, insecure_skip_verify=False,
                 ssl_context=None):
        self._host, self._port = _parse_addr(addr, host, port)
        self._timeout = _check_timeout(timeout)
        self._decode = decode_responses
        self._ctx = _ssl_context(tls_ca, tls_cert, tls_key,
                                 insecure_skip_verify, ssl_context)
        self._server_hostname = server_hostname or self._host
        self._sock = None
        self._buf = bytearray()
        # 16KiB pinned RX (was 64KiB): replies bigger than this just
        # take another recv; at 10k connections the difference is
        # ~480MiB of idle buffers.
        self._rbuf = bytearray(16384)
        self._rmv = memoryview(self._rbuf)
        self._subs = set()
        self._closed = False
        self._cache = {}
        self._on_message = None
        self._lc_verb = self._lc_args = self._lc_line = None
        self._dial()

    # -- connection ----------------------------------------------------
    def _dial(self):
        try:
            sock = socket.create_connection((self._host, self._port),
                                            timeout=self._timeout)
        except socket.timeout as e:
            raise BeatTimeout(f"connect timeout: {e}") from e
        except OSError as e:
            raise BeatIOError(f"connect failed: {e}") from e
        try:
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            if self._ctx is not None:
                sock = self._ctx.wrap_socket(
                    sock, server_hostname=self._server_hostname)
        except ssl.SSLError as e:
            sock.close()
            raise TLSError(f"TLS handshake failed: {e}") from e
        except socket.timeout as e:
            sock.close()
            raise BeatTimeout(f"connect timeout: {e}") from e
        except OSError as e:
            sock.close()
            raise BeatIOError(f"connect failed: {e}") from e
        sock.settimeout(self._timeout)
        self._sock = sock
        self._buf = bytearray()
        self._closed = False

    def reconnect(self, backoff=None):
        """Redial only (bounded backoff). Never replays an operation."""
        self._close_sock()
        policy = backoff or default_backoff()
        last = None
        for attempt in range(policy.attempts):
            try:
                self._dial()
                break
            except BeatError as e:
                last = e
                if not dial_retryable(e) or attempt == policy.attempts - 1:
                    raise
                time.sleep(policy.delay(attempt))
        else:  # pragma: no cover - attempts >= 1 is validated
            raise last
        # Resubscribe only; never replay an operation.
        for channel in list(self._subs):
            self._cmd(b"SUBSCRIBE", _OK, channel)
        return self

    def _close_sock(self):
        sock, self._sock = self._sock, None
        if sock is not None:
            try:
                sock.close()
            except OSError:
                pass

    def close(self):
        self._closed = True
        self._close_sock()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    @property
    def closed(self):
        return self._closed or self._sock is None

    def set_timeout(self, timeout):
        self._timeout = _check_timeout(timeout)
        if self._sock is not None:
            self._sock.settimeout(timeout)

    # -- wire ----------------------------------------------------------
    def _fail(self, exc):
        # Any IO/timeout/protocol failure desyncs the reply stream:
        # kill the connection (parity with Go). Caller may reconnect().
        self._close_sock()
        raise exc

    def _readline(self, keep_open_on_timeout=False):
        # keep_open_on_timeout: subscription poll expiry is not a
        # desync -- no reply is owed, and a partial line stays in
        # _buf for the next poll. Operation timeouts still kill.
        if self._sock is None:
            raise Closed("client is closed; call reconnect()")
        buf = self._buf
        while True:
            i = buf.find(b"\n")
            if i >= 0:
                line = bytes(buf[:i])
                del buf[:i + 1]
                if line.endswith(b"\r"):
                    line = line[:-1]
                return line
            if len(buf) > _MAX_LINE:
                self._fail(ProtocolError("reply line exceeds cap"))
            try:
                n = self._sock.recv_into(self._rbuf)
            except socket.timeout as e:
                if keep_open_on_timeout:
                    raise BeatTimeout(f"operation timed out: {e}") from e
                self._fail(BeatTimeout(f"operation timed out: {e}"))
            except ssl.SSLError as e:
                self._fail(TLSError(str(e)))
            except OSError as e:
                self._fail(BeatIOError(str(e)))
            if n == 0:
                self._fail(BeatIOError("connection closed by server"))
            buf += self._rmv[:n]

    def _execute(self, line, k):
        sock = self._sock
        if sock is None:
            raise Closed("client is closed; call reconnect()")
        try:
            sock.sendall(line)
        except socket.timeout as e:
            self._fail(BeatTimeout(f"operation timed out: {e}"))
        except ssl.SSLError as e:
            self._fail(TLSError(str(e)))
        except OSError as e:
            self._fail(BeatIOError(str(e)))
        # Inline readline fast path: reply usually in one recv.
        buf = self._buf
        while True:
            i = buf.find(b"\n")
            if i >= 0:
                reply = bytes(buf[:i])
                del buf[:i + 1]
                if reply[:1] != b"!":
                    break
                try:
                    self._deliver(reply)  # pub/sub delivery interleaved
                except ProtocolError as e:
                    self._fail(e)
                continue
            if len(buf) > _MAX_LINE:
                self._fail(ProtocolError("reply line exceeds cap"))
            try:
                n = sock.recv_into(self._rbuf)
            except socket.timeout as e:
                self._fail(BeatTimeout(f"operation timed out: {e}"))
            except ssl.SSLError as e:
                self._fail(TLSError(str(e)))
            except OSError as e:
                self._fail(BeatIOError(str(e)))
            if n == 0:
                self._fail(BeatIOError("connection closed by server"))
            buf += self._rmv[:n]
        if reply.endswith(b"\r"):
            reply = reply[:-1]
        try:
            v = _parse_reply(reply, k, self._decode)
        except ServerError:
            raise
        except ProtocolError as e:
            self._fail(e)
        if type(v) is tuple:  # MEMBERS header
            return self._read_members(v[1])
        return _coerce(v, k)

    def _read_members(self, n):
        out = []
        while len(out) < n:
            reply = self._readline()
            if reply[:1] == b"!":
                self._deliver(reply)
                continue
            if reply[:1] != b"$":
                self._fail(ProtocolError(f"bad MEMBERS item: {reply[:64]!r}"))
            v = reply[1:]
            if self._decode:
                try:
                    v = v.decode()
                except UnicodeDecodeError:
                    self._fail(ProtocolError("member is not valid UTF-8"))
            out.append(v)
        return out

    def _deliver(self, line):
        # "! <channel> <msg>"
        parts = line[2:].split(b" ", 1)
        if len(parts) == 2 and self._on_message is not None:
            ch, msg = parts
            if self._decode:
                try:
                    ch, msg = ch.decode(), msg.decode()
                except UnicodeDecodeError:
                    raise ProtocolError("push is not valid UTF-8") from None
            self._on_message(ch, msg)

    def _cached(self, verb, args):
        """Prepared-line cache: repeat commands skip validation/build.
        Single-entry hot cache first (no hashing), dict behind it.
        Only exact bytes/str/int args are cacheable: equality alone
        would let incrby(k, True) or incrby(k, 1.0) ride the cached
        incrby(k, 1) line past validation, and bytearray args are
        unhashable (and mutable)."""
        if verb is self._lc_verb and args == self._lc_args and \
                all(type(a) is type(b) for a, b in zip(args, self._lc_args)):
            return self._lc_line
        if not all(type(a) in (bytes, str, int) for a in args):
            line, _ = _build_line(verb, args)
            return line
        key = (verb, args)
        line = self._cache.get(key)
        if line is None:
            line, _ = _build_line(verb, args)
            if len(self._cache) >= _CACHE_MAX:
                self._cache.clear()
            self._cache[key] = line
        self._lc_verb, self._lc_args, self._lc_line = verb, args, line
        return line

    def _cmd(self, verb, k, *args):
        # Hot path inlined: cache check, send, recv, parse — no
        # helper calls between the typed method and the socket.
        if verb is self._lc_verb and args == self._lc_args and \
                all(type(a) is type(b) for a, b in zip(args, self._lc_args)):
            line = self._lc_line
        else:
            line = self._cached(verb, args)
        sock = self._sock
        if sock is None:
            raise Closed("client is closed; call reconnect()")
        try:
            sock.sendall(line)
        except socket.timeout as e:
            self._fail(BeatTimeout(f"operation timed out: {e}"))
        except ssl.SSLError as e:
            self._fail(TLSError(str(e)))
        except OSError as e:
            self._fail(BeatIOError(str(e)))
        buf = self._buf
        while True:
            i = buf.find(b"\n")
            if i >= 0:
                reply = bytes(buf[:i])
                del buf[:i + 1]
                if reply[:1] != b"!":
                    break
                try:
                    self._deliver(reply)
                except ProtocolError as e:
                    self._fail(e)
                continue
            if len(buf) > _MAX_LINE:
                self._fail(ProtocolError("reply line exceeds cap"))
            try:
                n = sock.recv_into(self._rbuf)
            except socket.timeout as e:
                self._fail(BeatTimeout(f"operation timed out: {e}"))
            except ssl.SSLError as e:
                self._fail(TLSError(str(e)))
            except OSError as e:
                self._fail(BeatIOError(str(e)))
            if n == 0:
                self._fail(BeatIOError("connection closed by server"))
            buf += self._rmv[:n]
        if reply.endswith(b"\r"):
            reply = reply[:-1]
        p = reply[:1]
        if p == b"+":
            v = reply[1:]
            if k == _OK and v in (b"OK", b"PONG"):
                return True
            if self._decode:
                try:
                    return v.decode()
                except UnicodeDecodeError:
                    self._fail(ProtocolError("status reply is not valid UTF-8"))
            return v
        if p == b"$":
            if reply == b"$-1":
                return None
            if reply[1:2] == b"-":
                self._fail(ProtocolError(f"bad bulk reply: {reply!r}"))
            v = reply[1:]
            if self._decode:
                try:
                    return v.decode()
                except UnicodeDecodeError:
                    self._fail(ProtocolError("bulk reply is not valid UTF-8"))
            return v
        if p == b":":
            try:
                num = _parse_int(reply[1:])
            except ProtocolError as e:
                self._fail(e)
            return bool(num) if k == _BOOL else num
        if p == b"-":
            raise ServerError(reply[5:] if reply.startswith(b"-ERR ") else reply[1:])
        if p == b"*":
            try:
                n = _parse_int(reply[1:])
            except ProtocolError as e:
                self._fail(e)
            if n < 0:
                self._fail(ProtocolError(f"bad array reply: {reply!r}"))
            return self._read_members(n)
        self._fail(ProtocolError(f"off-spec reply: {reply[:64]!r}"))

    # -- typed ops -----------------------------------------------------
    def ping(self):
        return self._execute(b"PING\n", _OK)

    def get(self, key):
        return self._cmd(b"GET", _BULK, key)

    def set(self, key, value):
        return self._cmd(b"SET", _OK, key, value)

    def delete(self, key):
        return self._cmd(b"DEL", _BOOL, key)
    del_ = delete

    def incr(self, key):
        return self._cmd(b"INCR", _INT, key)

    def incrby(self, key, delta):
        return self._cmd(b"INCRBY", _INT, key, delta)

    def decr(self, key, delta=None):
        if delta is None:
            return self._cmd(b"DECR", _INT, key)
        return self._cmd(b"DECR", _INT, key, delta)

    def addset(self, key, member):
        return self._cmd(b"ADDSET", _OK, key, member)

    def hasset(self, key, member):
        return self._cmd(b"HASSET", _BOOL, key, member)

    def delset(self, key, member):
        return self._cmd(b"DELSET", _BOOL, key, member)

    def card(self, key):
        return self._cmd(b"CARD", _INT, key)

    def members(self, key):
        return self._cmd(b"MEMBERS", _MEMBERS, key)

    def expire(self, key, seconds):
        return self._cmd(b"EXPIRE", _BOOL, key, seconds)

    def ttl(self, key):
        return self._cmd(b"TTL", _INT, key)

    def publish(self, channel, message):
        return self._cmd(b"PUBLISH", _INT, channel, message)

    def subscribe(self, channel, on_message=None):
        """Subscribe on this connection. Deliveries go to on_message
        (channel, message) when they interleave with replies; for a
        blocking stream use the dedicated ``subscribe()`` helper."""
        if on_message is not None:
            self._on_message = on_message
        result = self._cmd(b"SUBSCRIBE", _OK, channel)
        self._subs.add(_token(channel))
        return result

    def command(self, name, *args):
        verb = _as_bytes(name).upper()
        line, k = _build_line(verb, args)
        return self._execute(line, k)

    # -- pipeline ------------------------------------------------------
    def pipeline(self, commands):
        """commands: iterable of (name, *args) tuples, or a Batch.
        One write, replies in order. Server -ERR replies come back as
        ServerError instances in place; IO failure raises PipelineError
        carrying the results received so far. An invalid token anywhere
        sends nothing."""
        if isinstance(commands, Batch):
            return self._pipeline_lines(commands._lines, commands._kinds,
                                        commands._joined())
        lines, kinds = [], []
        for cmd in commands:
            if not isinstance(cmd, (tuple, list)) or not cmd:
                raise InvalidToken(
                    "pipeline commands must be non-empty (name, *args) tuples")
            verb = _as_bytes(cmd[0]).upper()
            line, k = _build_line(verb, tuple(cmd[1:]))
            lines.append(line)
            kinds.append(k)
        return self._pipeline_lines(lines, kinds, b"".join(lines))

    def pipeline_batch(self, batch):
        return self.pipeline(batch)

    def _pipeline_lines(self, lines, kinds, payload):
        n = len(lines)
        if n == 0:
            return []
        if self._sock is None:
            raise Closed("client is closed; call reconnect()")
        try:
            self._sock.sendall(payload)
        except socket.timeout as e:
            self._close_sock()
            raise PipelineError(f"operation timed out: {e}", []) from e
        except OSError as e:
            self._close_sock()
            raise PipelineError(str(e), []) from e
        # Fast path: no MEMBERS expected — read until n newlines are
        # buffered, then split in C and parse the list in one pass.
        if _MEMBERS not in kinds:
            return self._pipeline_fast(n, kinds)
        results = []
        try:
            while len(results) < n:
                reply = self._readline()
                if reply[:1] == b"!":
                    try:
                        self._deliver(reply)
                    except ProtocolError as e:
                        self._fail(e)
                    continue
                k = kinds[len(results)]
                try:
                    v = _parse_reply(reply, k, self._decode)
                except ServerError as e:
                    results.append(e)
                    continue
                if type(v) is tuple:
                    results.append(self._read_members(v[1]))
                else:
                    results.append(_coerce(v, k))
        except BeatError as e:
            if isinstance(e, PipelineError):
                raise
            raise PipelineError(str(e), results) from e
        return results

    def _pipeline_fast(self, n, kinds):
        buf = self._buf
        # Count incrementally: recounting the whole buffer after
        # every recv is O(n^2) on a large fragmented pipeline.
        newlines = buf.count(b"\n")
        try:
            while newlines < n:
                if len(buf) > (n + 1) * _MAX_LINE:
                    self._fail(ProtocolError("pipeline replies exceed cap"))
                try:
                    got = self._sock.recv_into(self._rbuf)
                except socket.timeout as e:
                    self._fail(BeatTimeout(f"operation timed out: {e}"))
                except ssl.SSLError as e:
                    self._fail(TLSError(str(e)))
                except OSError as e:
                    self._fail(BeatIOError(str(e)))
                if got == 0:
                    self._fail(BeatIOError("connection closed by server"))
                newlines += self._rbuf.count(b"\n", 0, got)
                buf += self._rmv[:got]
        except BeatError as e:
            # Replies already buffered still count as received.
            done = bytes(buf).split(b"\n")[:-1]
            results = []
            ki = 0
            for line in done:
                if line[:1] == b"!":
                    continue  # push lines do not consume a kind slot
                if ki >= len(kinds):
                    break
                k = kinds[ki]
                ki += 1
                try:
                    results.append(_coerce(_parse_reply(line, k, self._decode), k))
                except ServerError as se:
                    results.append(se)
                except ProtocolError:
                    break
            raise PipelineError(str(e), results) from e
        parts = bytes(buf).split(b"\n", n)
        lines, rest = parts[:n], parts[n]
        if any(line[:1] == b"!" for line in lines):
            # Pub/sub delivery interleaved: put it all back and take
            # the sequential path (rare; correctness over speed).
            self._buf = bytearray(b"\n".join(lines) + b"\n" + rest)
            results = []
            while len(results) < n:
                reply = self._readline()
                if reply[:1] == b"!":
                    try:
                        self._deliver(reply)
                    except ProtocolError as e:
                        self._fail(e)
                    continue
                k = kinds[len(results)]
                try:
                    results.append(_coerce(_parse_reply(reply, k, self._decode), k))
                except ServerError as e:
                    results.append(e)
            return results
        self._buf = bytearray(rest)
        if lines and lines[0].endswith(b"\r"):
            lines = [line[:-1] if line.endswith(b"\r") else line
                     for line in lines]
        # All-+OK fast path (bulk SET/ADDSET): one C compare.
        if lines.count(b"+OK") == n and all(k == _OK for k in kinds):
            return [True] * n
        # Status/bulk-only pipeline (the common SET+GET mix): one
        # list comprehension instead of a Python parse loop. Guarded
        # by C scans so -ERR/:int replies take the exact path below.
        if not self._decode and all(k in (_OK, _BULK) for k in kinds):
            joined = b"\n".join(lines)
            # $-1 (null) is fine; any other $- line is off-spec and
            # must take the exact path below.
            stripped = joined.replace(b"$-1\n", b"\n")
            if stripped.endswith(b"$-1"):
                stripped = stripped[:-3]
            if b"\n-" not in joined and b"\n:" not in joined \
                    and b"\n*" not in joined and b"\n\n" not in joined \
                    and b"$-" not in stripped \
                    and joined[:1] not in (b"-", b":", b"*", b"\n") \
                    and not joined.endswith(b"\n"):
                # +OK is True only for OK-kind ops; a bulk op that
                # somehow got +OK keeps the payload (sequential path
                # parity). $-2 etc. fall through to exact parsing.
                return [True if k == _OK
                        and line in (b"+OK", b"+PONG")
                        else None if line == b"$-1"
                        else line[1:]
                        for line, k in zip(lines, kinds)]
        decode = self._decode
        results = []
        append = results.append
        for line, k in zip(lines, kinds):
            p = line[:1]
            if p == b"+":
                v = line[1:]
                append(True if v in (b"OK", b"PONG") and k == _OK
                       else (v.decode() if decode else v))
            elif p == b"$":
                if line == b"$-1":
                    append(None)
                elif line[1:2] == b"-":
                    self._close_sock()
                    raise PipelineError(f"bad bulk reply: {line!r}",
                                        results) from None
                else:
                    v = line[1:]
                    append(v.decode() if decode else v)
            elif p == b":":
                try:
                    num = _parse_int(line[1:])
                except ProtocolError:
                    self._close_sock()
                    raise PipelineError(f"bad integer reply: {line!r}", results) from None
                append(bool(num) if k == _BOOL else num)
            elif p == b"-":
                append(ServerError(line[5:] if line.startswith(b"-ERR ") else line[1:]))
            else:
                self._close_sock()
                raise PipelineError(f"off-spec reply: {line[:64]!r}", results)
        return results

def connect(host="127.0.0.1", port=5555, **kw):
    """Dial one sync Client. Keyword args mirror Client (timeout, tls_*, decode_responses, addr=)."""
    return Client(host, port, **kw)

def connect_with_backoff(host="127.0.0.1", port=5555, backoff=None, **kw):
    """Dial with bounded backoff retries. Dialing only; no operation is replayed."""
    policy = backoff or default_backoff()
    last = None
    for attempt in range(policy.attempts):
        try:
            return Client(host, port, **kw)
        except BeatError as e:
            last = e
            if not dial_retryable(e) or attempt == policy.attempts - 1:
                raise
            time.sleep(policy.delay(attempt))
    raise last  # pragma: no cover

# ------------------------------------------------------------------ batch

class Batch:
    """Reusable pipeline builder. The joined payload is cached, so
    re-running the same batch skips building and validation."""
    __slots__ = ("_lines", "_kinds", "_payload")

    def __init__(self):
        self._lines = []
        self._kinds = []
        self._payload = None

    def _add(self, verb, k, *args):
        line, _ = _build_line(verb, args)
        self._lines.append(line)
        self._kinds.append(k)
        self._payload = None
        return self

    def _joined(self):
        if self._payload is None:
            self._payload = b"".join(self._lines)
        return self._payload

    def __len__(self):
        return len(self._lines)

    def ping(self): return self._add(b"PING", _OK)
    def get(self, key): return self._add(b"GET", _BULK, key)
    def set(self, key, value): return self._add(b"SET", _OK, key, value)
    def delete(self, key): return self._add(b"DEL", _BOOL, key)
    del_ = delete
    def incr(self, key): return self._add(b"INCR", _INT, key)
    def incrby(self, key, delta): return self._add(b"INCRBY", _INT, key, delta)
    def decr(self, key, delta=None):
        return self._add(b"DECR", _INT, key) if delta is None else self._add(b"DECR", _INT, key, delta)
    def addset(self, key, member): return self._add(b"ADDSET", _OK, key, member)
    def hasset(self, key, member): return self._add(b"HASSET", _BOOL, key, member)
    def delset(self, key, member): return self._add(b"DELSET", _BOOL, key, member)
    def card(self, key): return self._add(b"CARD", _INT, key)
    def members(self, key): return self._add(b"MEMBERS", _MEMBERS, key)
    def expire(self, key, seconds): return self._add(b"EXPIRE", _BOOL, key, seconds)
    def ttl(self, key): return self._add(b"TTL", _INT, key)
    def publish(self, channel, message): return self._add(b"PUBLISH", _INT, channel, message)
    def command(self, name, *args):
        verb = _as_bytes(name).upper()
        line, k = _build_line(verb, args)
        self._lines.append(line); self._kinds.append(k); self._payload = None
        return self

# --------------------------------------------------------------- sync pool

_POOL_WAKE = object()

class Pool:
    """Bounded pool, exclusive checkout, lazy dial, broken-client
    discard. Never retries an operation."""
    def __init__(self, host="127.0.0.1", port=5555, *, size=16,
                 prewarm=0, ping_on_acquire=False, **client_kw):
        if isinstance(size, bool) or not isinstance(size, int) or size < 1:
            raise InvalidToken("pool size must be an int >= 1")
        if isinstance(prewarm, bool) or not isinstance(prewarm, int) \
                or prewarm < 0:
            raise InvalidToken("prewarm must be an int >= 0")
        self._host, self._port, self._kw = host, port, client_kw
        self._size = size
        self._ping = ping_on_acquire
        self._idle = queue.SimpleQueue()
        self._created = 0
        self._closed = False
        self._lock = threading.Lock()
        self._borrowed = set()  # ids checked out; double release is a bug
        try:
            for _ in range(min(prewarm, size)):
                self._idle.put(self._new_client())
                self._created += 1
        except BaseException:
            self.close()
            raise

    def _new_client(self):
        return Client(self._host, self._port, **self._kw)

    def acquire(self, timeout=None):
        """timeout=None waits forever; timeout=0 is non-blocking
        (PoolExhausted); otherwise BeatTimeout after the wait."""
        if timeout is not None:
            _check_timeout(timeout, allow_zero=True)
        deadline = None if timeout is None else time.monotonic() + timeout
        while True:
            if self._closed:
                raise Closed("pool is closed")
            # Fast path: idle client, no lock.
            try:
                c = self._idle.get_nowait()
            except queue.Empty:
                c = None
            if c is _POOL_WAKE:
                if self._closed:
                    self._idle.put(c)  # keep waking the next waiter
                    raise Closed("pool is closed")
                continue
            if c is not None:
                if self._closed:
                    c.close()
                    with self._lock:
                        self._created -= 1
                    self._idle.put(_POOL_WAKE)
                    raise Closed("pool is closed")
                if c.closed:
                    with self._lock:
                        self._created -= 1
                    continue
                if self._ping:
                    try:
                        c.ping()
                    except BeatError:
                        c.close()
                        with self._lock:
                            self._created -= 1
                        continue
                with self._lock:
                    self._borrowed.add(id(c))
                return c
            with self._lock:
                if self._created < self._size:
                    self._created += 1
                    break
            # Pool full: wait for a release.
            if deadline is None:
                wait = None
            else:
                wait = deadline - time.monotonic()
                if wait <= 0:
                    if timeout == 0:
                        raise PoolExhausted("pool exhausted")
                    raise BeatTimeout("pool acquire timed out")
            try:
                c = self._idle.get(timeout=wait)
            except queue.Empty:
                if timeout == 0:
                    raise PoolExhausted("pool exhausted") from None
                raise BeatTimeout("pool acquire timed out") from None
            # Loop to validate the client we just took.
            self._idle.put(c)
        try:
            c = self._new_client()
        except BaseException:
            with self._lock:
                self._created -= 1
            self._idle.put(_POOL_WAKE)
            raise
        with self._lock:
            self._borrowed.add(id(c))
        return c

    def try_acquire(self):
        return self.acquire(timeout=0)

    def release(self, client):
        with self._lock:
            if id(client) not in self._borrowed:
                raise BeatError(
                    "release of a client not borrowed from this pool "
                    "(double release?)")
            self._borrowed.discard(id(client))
        if self._closed or client.closed:
            client.close()
            with self._lock:
                self._created -= 1
            # Wake a waiter so it can dial a replacement.
            self._idle.put(_POOL_WAKE)
        else:
            self._idle.put(client)

    def do(self, fn, timeout=None):
        client = self.acquire(timeout)
        try:
            return fn(client)
        finally:
            self.release(client)

    def checkout(self, timeout=None):
        pool = self
        class _Checkout:
            def __enter__(self):
                self.client = pool.acquire(timeout)
                return self.client
            def __exit__(self, *exc):
                pool.release(self.client)
        return _Checkout()

    def close(self):
        self._closed = True
        while True:
            try:
                c = self._idle.get_nowait()
            except queue.Empty:
                break
            if c is not _POOL_WAKE:
                c.close()
                with self._lock:
                    self._created -= 1
        # Wake blocked acquirers so they raise Closed instead of
        # hanging until some unrelated release.
        self._idle.put(_POOL_WAKE)

# ------------------------------------------------------- sync subscription

class Subscription:
    """Dedicated pub/sub connection (pushes would desync a
    request/response client). Iterate or call recv()."""
    def __init__(self, channel, host="127.0.0.1", port=5555, **kw):
        self._client = Client(host, port, **kw)
        self._queue = deque()
        self._client._on_message = lambda ch, msg: self._queue.append((ch, msg))
        try:
            self._client.subscribe(channel)
        except BaseException:
            self._client.close()
            raise

    def recv(self, timeout=None):
        """Next (channel, message); raises BeatTimeout on expiry, Closed when ended.
        timeout=0 polls once without blocking."""
        if timeout is not None:
            _check_timeout(timeout, allow_zero=True)
        if self._queue:
            return self._queue.popleft()
        c = self._client
        if timeout == 0 and b"\n" not in c._buf:
            raise BeatTimeout("recv timed out")
        old = c._timeout
        if timeout:
            c.set_timeout(timeout)
        try:
            while True:
                line = c._readline(keep_open_on_timeout=True)
                if line[:1] == b"!":
                    parts = line[2:].split(b" ", 1)
                    if len(parts) == 2:
                        ch, msg = parts
                        if c._decode:
                            try:
                                ch, msg = ch.decode(), msg.decode()
                            except UnicodeDecodeError:
                                raise ProtocolError(
                                    "push is not valid UTF-8") from None
                        return ch, msg
                # Non-delivery line on a subscription connection: ignore
                # only +OK acks; anything else is off-spec.
                if line[:1] != b"+":
                    raise ProtocolError(f"unexpected line: {line[:64]!r}")
        finally:
            if timeout:
                c.set_timeout(old)

    def __iter__(self):
        return self

    def __next__(self):
        # Iteration blocks indefinitely (the client op timeout must
        # not end the stream); it ends when the connection does.
        c = self._client
        old = c._timeout
        c.set_timeout(None)
        try:
            return self.recv()
        except BeatIOError:
            raise StopIteration from None
        finally:
            c.set_timeout(old)

    def close(self):
        self._client.close()

def subscribe(channel, host="127.0.0.1", port=5555, **kw):
    """Subscribe on a dedicated connection (pushes would desync a request/response client)."""
    return Subscription(channel, host, port, **kw)

# ------------------------------------------------------------ async client

class _AsyncProtocol(asyncio.Protocol):
    def __init__(self, client):
        self.client = client
        self.transport = None

    def connection_made(self, transport):
        self.transport = transport
        sock = transport.get_extra_info("socket")
        if sock is not None:
            try:
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            except OSError:
                pass
        self.client._on_connected(transport)

    def data_received(self, data):
        self.client._on_data(data)

    def connection_lost(self, exc):
        self.client._on_lost(exc)

class AsyncClient:
    """asyncio client. Concurrent calls queue FIFO; writes coalesce
    per tick into one socket write. ``timeout`` bounds the head of
    the queue; on expiry the connection is killed (stream desync)
    and every pending call fails — nothing is replayed."""

    __slots__ = ("_host", "_port", "_timeout", "_ctx", "_server_hostname",
                 "_decode", "_transport", "_buf", "_pending", "_outbox",
                 "_flush_scheduled", "_closed", "_cache", "_timer",
                 "_on_message", "_connect_fut", "_lc_verb", "_lc_args",
                 "_lc_line", "_subs", "_lost_callbacks")

    def __init__(self, host="127.0.0.1", port=5555, *, addr=None,
                 timeout=5.0, decode_responses=False,
                 tls_ca=None, tls_cert=None, tls_key=None,
                 server_hostname=None, insecure_skip_verify=False,
                 ssl_context=None):
        self._host, self._port = _parse_addr(addr, host, port)
        self._timeout = _check_timeout(timeout, allow_zero=True)
        self._decode = decode_responses
        self._ctx = _ssl_context(tls_ca, tls_cert, tls_key,
                                 insecure_skip_verify, ssl_context)
        self._server_hostname = server_hostname or self._host
        self._subs = set()
        self._lost_callbacks = []
        self._transport = None
        self._buf = bytearray()
        self._pending = deque()   # [future, kind, members_left, members, deadline]
        self._outbox = []
        self._flush_scheduled = False
        self._closed = False
        self._cache = {}
        self._timer = None
        self._on_message = None
        self._connect_fut = None
        self._lc_verb = self._lc_args = self._lc_line = None

    async def connect(self):
        if self._transport is not None:
            raise BeatError("client is already connected")
        loop = asyncio.get_running_loop()
        self._connect_fut = loop.create_future()
        # The timeout bounds the dial itself, not just the wait for
        # connection_made after create_connection returns.
        try:
            coro = loop.create_connection(
                lambda: _AsyncProtocol(self), self._host, self._port,
                ssl=self._ctx,
                server_hostname=self._server_hostname if self._ctx else None)
            if self._timeout:
                await asyncio.wait_for(coro, self._timeout)
            else:
                await coro
        except asyncio.TimeoutError:
            self.close()
            raise BeatTimeout("connect timeout") from None
        except ssl.SSLError as e:
            raise TLSError(f"TLS handshake failed: {e}") from e
        except OSError as e:
            raise BeatIOError(f"connect failed: {e}") from e
        self._closed = False
        # Resubscribe only; never replay an operation.
        for channel in list(self._subs):
            await self._cmd(b"SUBSCRIBE", _OK, channel)
        return self

    def _on_connected(self, transport):
        self._transport = transport
        if self._connect_fut is not None and not self._connect_fut.done():
            self._connect_fut.set_result(True)

    def _on_lost(self, exc):
        self._transport = None
        self._cancel_timer()
        msg = f"connection lost: {exc}" if exc else "connection closed"
        while self._pending:
            fut = self._pending.popleft()[0]
            if not fut.done():
                fut.set_exception(BeatIOError(msg))
        self._outbox.clear()
        callbacks, self._lost_callbacks = self._lost_callbacks, []
        for cb in callbacks:
            cb()

    def _on_data(self, data):
        buf = self._buf
        buf += data
        if len(buf) > _MAX_LINE and buf.find(b"\n") < 0:
            self._kill(ProtocolError("reply line exceeds cap"))
            return
        pending = self._pending
        decode = self._decode
        start = 0
        while True:
            i = buf.find(b"\n", start)
            if i < 0:
                break
            line = bytes(buf[start:i])
            start = i + 1
            if line.endswith(b"\r"):
                line = line[:-1]
            if line[:1] == b"!":
                try:
                    self._deliver(line)
                except ProtocolError as e:
                    self._kill(e)
                    return
                except Exception as e:
                    # Handler raised on the loop: no caller to
                    # propagate to, and the unadvanced buffer would
                    # re-deliver forever. Kill, naming the handler.
                    self._kill(BeatError(
                        f"on_message handler raised: {e!r}"))
                    return
                continue
            if not pending:
                self._kill(ProtocolError(f"unsolicited reply: {line[:64]!r}"))
                return
            entry = pending[0]
            fut, k = entry[0], entry[1]
            if entry[2] is not None:  # collecting MEMBERS items
                if line[:1] != b"$":
                    pending.popleft()
                    if not fut.done():
                        fut.set_exception(ProtocolError("bad MEMBERS item"))
                    continue
                v = line[1:]
                if decode:
                    try:
                        v = v.decode()
                    except UnicodeDecodeError:
                        self._kill(ProtocolError(
                            "member is not valid UTF-8"))
                        return
                entry[3].append(v)
                entry[2] -= 1
                if entry[2] == 0:
                    pending.popleft()
                    if not fut.done():
                        fut.set_result(entry[3])
                continue
            try:
                v = _parse_reply(line, k, decode)
            except ServerError as e:
                pending.popleft()
                if not fut.done():
                    # Pipeline entries collect errors in place.
                    if getattr(fut, "_beat_pipeline", False):
                        fut.set_result(e)
                    else:
                        fut.set_exception(e)
                continue
            except ProtocolError as e:
                self._kill(e)
                return
            if type(v) is tuple:  # MEMBERS header
                if v[1] == 0:
                    pending.popleft()
                    if not fut.done():
                        fut.set_result([])
                else:
                    entry[2] = v[1]
                    entry[3] = []
                continue
            pending.popleft()
            if not fut.done():
                fut.set_result(_coerce(v, k))
        del buf[:start]
        self._arm_timer()

    def _deliver(self, line):
        parts = line[2:].split(b" ", 1)
        if len(parts) == 2 and self._on_message is not None:
            ch, msg = parts
            if self._decode:
                try:
                    ch, msg = ch.decode(), msg.decode()
                except UnicodeDecodeError:
                    raise ProtocolError("push is not valid UTF-8") from None
            self._on_message(ch, msg)

    def _kill(self, err):
        transport, self._transport = self._transport, None
        self._cancel_timer()
        while self._pending:
            fut = self._pending.popleft()[0]
            if not fut.done():
                fut.set_exception(err)
        self._outbox.clear()
        callbacks, self._lost_callbacks = self._lost_callbacks, []
        for cb in callbacks:
            cb()
        if transport is not None:
            transport.close()

    def _cancel_timer(self):
        if self._timer is not None:
            self._timer.cancel()
            self._timer = None

    def _arm_timer(self):
        # One deadline timer for the queue head, not one per call.
        # The deadline is fixed at enqueue: rearming a full timeout
        # on every flush/data chunk would let steady traffic push
        # the head's deadline out forever.
        self._cancel_timer()
        if self._timeout and self._pending and self._transport is not None:
            loop = asyncio.get_running_loop()
            remain = self._pending[0][4] - loop.time()
            self._timer = loop.call_later(max(0.0, remain),
                                          self._on_timeout)

    def _on_timeout(self):
        self._timer = None
        self._kill(BeatTimeout("operation timed out"))

    def _flush(self):
        self._flush_scheduled = False
        if not self._outbox:
            return
        payload = b"".join(self._outbox)
        self._outbox.clear()
        if self._transport is None:
            return  # _on_lost already failed the pending futures
        self._transport.write(payload)
        self._arm_timer()

    def _enqueue(self, line, k, pipeline=False):
        if self._transport is None or self._closed:
            raise Closed("client is closed; call reconnect()")
        loop = asyncio.get_running_loop()
        fut = loop.create_future()
        if pipeline:
            fut._beat_pipeline = True
        was_idle = not self._pending
        deadline = loop.time() + self._timeout if self._timeout else None
        self._pending.append([fut, k, None, None, deadline])
        if was_idle and not self._outbox:
            # Sequential call: write now, don't pay a loop iteration.
            # Concurrent calls queued behind it still coalesce per tick.
            self._transport.write(line)
            self._arm_timer()
            return fut
        self._outbox.append(line)
        if not self._flush_scheduled:
            self._flush_scheduled = True
            loop.call_soon(self._flush)
        return fut

    def _cached(self, verb, args):
        """Prepared-line cache (see Client._cached)."""
        if verb is self._lc_verb and args == self._lc_args and \
                all(type(a) is type(b) for a, b in zip(args, self._lc_args)):
            return self._lc_line
        if not all(type(a) in (bytes, str, int) for a in args):
            line, _ = _build_line(verb, args)
            return line
        key = (verb, args)
        line = self._cache.get(key)
        if line is None:
            line, _ = _build_line(verb, args)
            if len(self._cache) >= _CACHE_MAX:
                self._cache.clear()
            self._cache[key] = line
        self._lc_verb, self._lc_args, self._lc_line = verb, args, line
        return line

    async def _cmd(self, verb, k, *args):
        return await self._enqueue(self._cached(verb, args), k)

    async def ping(self):
        return await self._enqueue(b"PING\n", _OK)

    async def get(self, key):
        return await self._cmd(b"GET", _BULK, key)

    async def set(self, key, value):
        return await self._cmd(b"SET", _OK, key, value)

    async def delete(self, key):
        return await self._cmd(b"DEL", _BOOL, key)
    del_ = delete

    async def incr(self, key):
        return await self._cmd(b"INCR", _INT, key)

    async def incrby(self, key, delta):
        return await self._cmd(b"INCRBY", _INT, key, delta)

    async def decr(self, key, delta=None):
        if delta is None:
            return await self._cmd(b"DECR", _INT, key)
        return await self._cmd(b"DECR", _INT, key, delta)

    async def addset(self, key, member):
        return await self._cmd(b"ADDSET", _OK, key, member)

    async def hasset(self, key, member):
        return await self._cmd(b"HASSET", _BOOL, key, member)

    async def delset(self, key, member):
        return await self._cmd(b"DELSET", _BOOL, key, member)

    async def card(self, key):
        return await self._cmd(b"CARD", _INT, key)

    async def members(self, key):
        return await self._cmd(b"MEMBERS", _MEMBERS, key)

    async def expire(self, key, seconds):
        return await self._cmd(b"EXPIRE", _BOOL, key, seconds)

    async def ttl(self, key):
        return await self._cmd(b"TTL", _INT, key)

    async def publish(self, channel, message):
        return await self._cmd(b"PUBLISH", _INT, channel, message)

    async def subscribe(self, channel, on_message=None):
        if on_message is not None:
            self._on_message = on_message
        result = await self._cmd(b"SUBSCRIBE", _OK, channel)
        self._subs.add(_token(channel))
        return result

    async def command(self, name, *args):
        verb = _as_bytes(name).upper()
        line, k = _build_line(verb, args)
        return await self._enqueue(line, k)

    async def pipeline(self, commands):
        """One write (coalesced with other queued calls), replies in
        order; -ERR replies come back as ServerError in place."""
        if isinstance(commands, Batch):
            lines, kinds = commands._lines, commands._kinds
        else:
            lines, kinds = [], []
            for cmd in commands:
                if not isinstance(cmd, (tuple, list)) or not cmd:
                    raise InvalidToken(
                        "pipeline commands must be non-empty "
                        "(name, *args) tuples")
                verb = _as_bytes(cmd[0]).upper()
                line, k = _build_line(verb, tuple(cmd[1:]))
                lines.append(line); kinds.append(k)
        if not lines:
            return []
        # One joined payload on the first entry; the rest enqueue
        # empty writes so the whole pipeline is a single socket write.
        payload = commands._joined() if isinstance(commands, Batch) else b"".join(lines)
        futs = [self._enqueue(payload, kinds[0], pipeline=True)]
        futs += [self._enqueue(b"", k, pipeline=True) for k in kinds[1:]]
        results = []
        for fut in futs:
            try:
                results.append(await fut)
            except BeatError as e:
                raise PipelineError(str(e), results) from e
        return results

    pipeline_batch = pipeline

    async def reconnect(self, backoff=None):
        """Redial only. Never replays an operation."""
        self.close()
        self._closed = False
        policy = backoff or default_backoff()
        last = None
        for attempt in range(policy.attempts):
            try:
                return await self.connect()
            except BeatError as e:
                last = e
                if not dial_retryable(e) or attempt == policy.attempts - 1:
                    raise
                await asyncio.sleep(policy.delay(attempt))
        raise last  # pragma: no cover

    def close(self):
        self._closed = True
        self._cancel_timer()
        transport, self._transport = self._transport, None
        while self._pending:
            fut = self._pending.popleft()[0]
            if not fut.done():
                fut.set_exception(Closed("client closed"))
        self._outbox.clear()
        callbacks, self._lost_callbacks = self._lost_callbacks, []
        for cb in callbacks:
            cb()
        if transport is not None:
            transport.close()

    @property
    def closed(self):
        return self._closed or self._transport is None

    async def __aenter__(self):
        if self._transport is None:
            await self.connect()
        return self

    async def __aexit__(self, *exc):
        self.close()

async def aconnect(host="127.0.0.1", port=5555, **kw):
    """Dial one AsyncClient (safe for concurrent tasks on one connection)."""
    return await AsyncClient(host, port, **kw).connect()

async def aconnect_with_backoff(host="127.0.0.1", port=5555, backoff=None, **kw):
    """Async dial with bounded backoff retries. Dialing only."""
    policy = backoff or default_backoff()
    last = None
    for attempt in range(policy.attempts):
        try:
            return await AsyncClient(host, port, **kw).connect()
        except BeatError as e:
            last = e
            if not dial_retryable(e) or attempt == policy.attempts - 1:
                raise
            await asyncio.sleep(policy.delay(attempt))
    raise last  # pragma: no cover

# -------------------------------------------------------------- async pool

class AsyncPool:
    """Bounded async pool, exclusive checkout, lazy dial,
    broken-client discard. Never retries an operation."""
    def __init__(self, host="127.0.0.1", port=5555, *, size=16,
                 ping_on_acquire=False, **client_kw):
        if isinstance(size, bool) or not isinstance(size, int) or size < 1:
            raise InvalidToken("pool size must be an int >= 1")
        self._host, self._port, self._kw = host, port, client_kw
        self._size = size
        self._ping = ping_on_acquire
        self._idle = []
        self._created = 0
        self._closed = False
        self._sem = None
        self._lock = None
        self._borrowed = set()

    def _ensure(self):
        if self._sem is None:
            self._sem = asyncio.Semaphore(self._size)
            self._lock = asyncio.Lock()

    async def acquire(self, timeout=None):
        self._ensure()
        if self._closed:
            raise Closed("pool is closed")
        if timeout is not None:
            _check_timeout(timeout, allow_zero=True)
            try:
                await asyncio.wait_for(self._sem.acquire(), timeout)
            except asyncio.TimeoutError:
                if timeout == 0:
                    raise PoolExhausted("pool exhausted") from None
                raise BeatTimeout("pool acquire timed out") from None
        else:
            await self._sem.acquire()
        # Semaphore slot held from here; every exit path either
        # returns a borrowed client or releases the slot.
        c = None
        reserved = False
        try:
            while True:
                if self._closed:
                    raise Closed("pool is closed")
                async with self._lock:
                    c = self._idle.pop() if self._idle else None
                    if c is not None and c.closed:
                        self._created -= 1
                        c = None
                        continue
                    if c is None:
                        self._created += 1
                        reserved = True
                if c is not None and self._ping:
                    # Ping outside the lock: holding it would stall
                    # every other acquire for a full RTT.
                    try:
                        await c.ping()
                    except BeatError:
                        c.close()
                        async with self._lock:
                            self._created -= 1
                        c = None
                        continue
                if c is None:
                    c = await AsyncClient(
                        self._host, self._port, **self._kw).connect()
                self._borrowed.add(id(c))
                return c
        except BaseException:
            if c is not None:
                c.close()
            if c is not None or reserved:
                async with self._lock:
                    if self._created > 0:
                        self._created -= 1
            self._sem.release()
            raise

    async def try_acquire(self):
        return await self.acquire(timeout=0)

    def release(self, client):
        self._ensure()
        if id(client) not in self._borrowed:
            raise BeatError(
                "release of a client not borrowed from this pool "
                "(double release?)")
        self._borrowed.discard(id(client))
        if self._closed or client.closed:
            client.close()
            if self._created > 0:
                self._created -= 1
        else:
            self._idle.append(client)
        self._sem.release()

    async def do(self, fn, timeout=None):
        client = await self.acquire(timeout)
        try:
            return await fn(client)
        finally:
            self.release(client)

    def checkout(self, timeout=None):
        pool = self
        class _Checkout:
            async def __aenter__(self):
                self.client = await pool.acquire(timeout)
                return self.client
            async def __aexit__(self, *exc):
                pool.release(self.client)
        return _Checkout()

    def close(self):
        self._closed = True
        idle, self._idle = self._idle, []
        for c in idle:
            c.close()
        # Wake blocked acquirers: each wakes, sees closed, releases
        # the slot for the next waiter, and raises Closed.
        if self._sem is not None:
            for _ in range(self._size):
                self._sem.release()

# ------------------------------------------------------ async subscription

class AsyncSubscription:
    """Asyncio pub/sub delivery stream on a dedicated connection."""
    def __init__(self, channel, host="127.0.0.1", port=5555, **kw):
        self._channel = channel
        self._client = AsyncClient(host, port, **kw)
        self._queue = asyncio.Queue()

    async def connect(self):
        await self._client.connect()
        self._client._on_message = lambda ch, msg: self._queue.put_nowait((ch, msg))
        # Connection loss ends the stream instead of hanging recv().
        self._client._lost_callbacks.append(
            lambda: self._queue.put_nowait(None))
        try:
            await self._client.subscribe(self._channel)
        except BaseException:
            self._client.close()
            raise
        return self

    async def recv(self, timeout=None):
        if timeout is not None:
            _check_timeout(timeout, allow_zero=True)
        if timeout is None:
            item = await self._queue.get()
        else:
            try:
                item = await asyncio.wait_for(self._queue.get(), timeout)
            except asyncio.TimeoutError:
                raise BeatTimeout("recv timed out") from None
        if item is None:
            self._queue.put_nowait(None)  # stay ended for later calls
            raise Closed("subscription connection closed")
        return item

    def __aiter__(self):
        return self

    async def __anext__(self):
        try:
            return await self.recv()
        except Closed:
            raise StopAsyncIteration from None

    def close(self):
        self._client.close()

async def asubscribe(channel, host="127.0.0.1", port=5555, **kw):
    """Async subscribe on a dedicated connection; see subscribe()."""
    return await AsyncSubscription(channel, host, port, **kw).connect()
