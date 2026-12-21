"""BEAT Protocol v2.2.1 client for Python >= 3.9. Stdlib only.

Spec: beat-protocol-design.md v2.2.1 (8-byte header, HELLO negotiation,
BATCH/QUIET/PUSH, extension TLVs, durability L0-L3, structured errors).
One SDK client: the binary protocol. (The server still serves the
v1 line protocol for other clients; this SDK no longer ships it.)

Safety contract (spec 9E/22): mutations are NEVER auto-retried. IO failure
or timeout after the frame was flushed surfaces
execution_state="MAYBE_COMMITTED" (maybe_committed=True); before flush it
is "NOT_EXECUTED". Reconnect redials + HELLO + resubscribes only.
BATCH is an envelope, not a transaction (9A).
"""
import asyncio
from array import array
from collections import deque
import os
import select
import socket
import ssl
import struct
import threading
import time

__all__ = [
    "OP", "REPLY", "FLAG", "FEATURE", "ALL_FEATURES", "ERR", "EXEC_STATE",
    "BeatV2Error", "ServerErrorV2", "encode_frame", "decode_frame",
    "build_ext", "parse_ext", "encode_hello_request", "decode_hello_reply",
    "parse_error_body", "parse_push_body", "parse_array_body", "parse_map_body",
    "BatchV2", "ClientV2", "PoolV2", "AsyncClientV2", "AsyncPoolV2",
    "connect_v2", "connect_auto", "idempotency_key",
    "maybe_install_uvloop",
]

OP = dict(HELLO=0x00, PING=0x01, GET=0x02, SET=0x03, DEL=0x04, INCR=0x05,
          INCRBY=0x06, DECRBY=0x07, SETCTR=0x08, ADDSET=0x09, DELSET=0x0A,
          HASSET=0x0B, CARD=0x0C, MEMBERS=0x0D, EXPIRE=0x0E, TTL=0x0F,
          SETEX=0x10, ADDSETEX=0x11, PUBLISH=0x12, SUBSCRIBE=0x13,
          PSUBSCRIBE=0x14, UNSUBSCRIBE=0x15, CHANNELS=0x16, BATCH=0x17,
          STATS=0x18, AUTH=0x19, QUIT=0x1A, CANCEL=0x1B, HSET=0x20,
          HGET=0x21, HDEL=0x22, HGETALL=0x23, HLEN=0x24, HINCRBY=0x25,
          SCAN=0x26, MGET=0x27, MSET=0x28)
REPLY = dict(OK=0, VALUE=1, INT=2, BOOL=3, NULL=4, ARRAY=5, MAP=6,
             ERROR=7, PUSH=8, BATCH_REPLY=9)
FLAG = dict(QUIET=0x01, HAS_ID=0x02, BATCH=0x04, HAS_EXT=0x10, MORE=0x04)
FEATURE = dict(BATCH=1, PUSH_SAME_CONN=2, QUIET=4, HAS_ID=8, DEADLINE=16,
               IDEMPOTENCY=32, DURABILITY_LEVELS=64, AUTH=128, HASH_OPS=256,
               MGET_MSET=512)
ALL_FEATURES = 0x3FF
ERR = {1: "MALFORMED", 2: "UNKNOWN_OP", 3: "UNKNOWN_EXTENSION", 4: "VERSION",
       5: "FEATURE", 6: "NOT_NEGOTIATED", 7: "ALREADY_NEGOTIATED",
       8: "UNAUTHENTICATED", 9: "FORBIDDEN", 10: "TOO_LARGE",
       11: "OVERLOADED", 12: "DEADLINE_EXCEEDED", 13: "CANCELLED",
       14: "TYPE_ERROR", 15: "OVERFLOW", 16: "IDEMPOTENCY_CONFLICT",
       17: "IN_PROGRESS", 18: "DURABILITY_UNSUPPORTED", 19: "CURSOR_EXPIRED",
       20: "UNAVAILABLE", 21: "INTERNAL"}
EXEC_STATE = ["NOT_EXECUTED", "MAYBE_COMMITTED", "EXECUTED_PARTIAL",
              "EXECUTED_FAILED"]
MAX_VALUE = 1024 * 1024
MAX_FRAME = 16 * 1024 * 1024
MAX_PUSH = 256 * 1024
_WRITE = {"set", "del", "incr", "incrby", "decrby", "setctr", "addset",
          "delset", "expire", "setex", "addsetex", "hset", "hdel",
          "hincrby", "mset"}
_QUIET_OK = _WRITE | {"publish"}
_IDEM_OK = _WRITE - {"mset"}
_EXPECT = {"ping": "any", "get": "value", "hget": "value", "set": "ok",
           "setex": "ok", "addsetex": "int", "setctr": "ok", "subscribe": "ok",
           "psubscribe": "ok", "unsubscribe": "ok", "hset": "ok",
           "auth": "ok", "quit": "ok", "del": "int", "incr": "int",
           "incrby": "int", "decrby": "int", "addset": "int",
           "delset": "int", "card": "int", "ttl": "int", "publish": "int",
           "hdel": "int", "hlen": "int", "hincrby": "int", "cancel": "int",
           "mset": "int", "hasset": "bool", "expire": "bool",
           "members": "members", "scan": "scan", "channels": "array",
           "mget": "array", "hgetall": "map", "stats": "map"}


class BeatV2Error(Exception):
    """Structured v2 failure: branch on kind/code/execution_state, not message. maybe_committed means check before retrying a write."""
    def __init__(self, kind, message, code=None,
                 execution_state="NOT_EXECUTED", retryable=False,
                 details=None):
        super().__init__(message)
        self.kind = kind
        self.code = code
        self.code_name = ERR.get(code, f"CODE_{code}") if code is not None else None
        self.execution_state = execution_state
        self.maybe_committed = execution_state == "MAYBE_COMMITTED"
        self.retryable = retryable
        self.details = details or {}


class ServerErrorV2(BeatV2Error):
    """Server ERROR frame; code/code_name/details carry the structured payload."""
    def __init__(self, code, execution_state, retryable, details, server_message):
        super().__init__("server",
                         f"beat v2: {ERR.get(code, code)}: {server_message}",
                         code, execution_state, retryable, details)
        self.server_message = server_message


def _local(msg, code=1):
    return BeatV2Error("invalid", f"beat v2: {msg}", code)


def _proto(msg):
    return BeatV2Error("protocol", f"beat v2: protocol error: {msg}",
                       execution_state="MAYBE_COMMITTED")


def _check_timeout(t, what="timeout", allow_zero=False):
    """Validate a timeout option BEFORE anything is sent: a bad
    timeout discovered after the frame left would desync the reply
    stream (the reply would be read as the next op's answer)."""
    if t is None:
        return None
    if isinstance(t, bool) or not isinstance(t, (int, float)) \
            or t != t or t in (float("inf"), float("-inf")) \
            or t < 0 or (t == 0 and not allow_zero):
        raise _local(f"{what} must be None or a finite number "
                     + (">= 0" if allow_zero else "> 0"))
    return t


_OPTS_OK = {"quiet", "meta", "timeout", "id", "durability",
            "deadline_ms", "idempotency_key", "trace_id"}


def _check_opts(opts):
    if opts:
        bad = set(opts) - _OPTS_OK
        if bad:
            raise _local(f"unknown op option(s): {sorted(bad)}")
        if "timeout" in opts:
            _check_timeout(opts["timeout"])


def _chan_name(channel, what="channel"):
    """Canonical subscription name: str. Bytes are decoded UTF-8
    (push frames carry the channel as text); anything else, empty,
    or non-UTF-8 is a local error before any state changes."""
    if type(channel) is str:
        name = channel
    elif isinstance(channel, (bytes, bytearray, memoryview)):
        try:
            name = bytes(channel).decode()
        except UnicodeDecodeError:
            raise _local(f"{what} is not valid UTF-8") from None
    else:
        raise _local(f"{what} must be str or bytes")
    if not name:
        raise _local(f"{what} must not be empty")
    return name


def _check_max_n(max_n):
    if isinstance(max_n, bool) or not isinstance(max_n, int):
        raise _local("max_n must be an int")
    return max_n


def _check_max_queue(max_queue):
    if max_queue is not None and (isinstance(max_queue, bool)
                                  or not isinstance(max_queue, int)
                                  or max_queue < 1):
        raise _local("max_queue must be None or an int >= 1")
    return max_queue


def to_bytes(v, what="value"):
    """Coerce a value to wire bytes; raises BeatV2Error on unsupported/oversize input."""
    if v is None:
        raise _local(f"{what} is required")
    if isinstance(v, bytes):
        return v
    if isinstance(v, (bytearray, memoryview)):
        return bytes(v)
    if isinstance(v, str):
        return v.encode()
    if isinstance(v, bool):
        raise _local(f"{what} must be str or bytes, not bool")
    if isinstance(v, int):
        return str(v).encode()
    raise _local(f"{what} must be str or bytes")


def idempotency_key():
    """Fresh 128-bit idempotency key for safe mutation retry (spec 18)."""
    return os.urandom(16)


def maybe_install_uvloop():
    """Install uvloop as the asyncio event-loop policy if it is importable.

    Returns True when uvloop was installed, False when it is not
    available (the stdlib loop is used; uvloop is never required).
    Call before creating the event loop / asyncio.run(); installing a
    policy does not affect a loop that is already running. The SDK
    itself only uses add_reader/add_writer/sendmsg, which uvloop
    supports, so no client option is needed either way.
    """
    try:
        import uvloop
    except ImportError:
        return False
    uvloop.install()
    return True


# ------------------------------------------------------------------- codec
def build_ext(durability=None, deadline_ms=None, idempotency_key=None,
              trace_id=None):
    """Encode extension TLVs (durability/deadline/idempotency/trace); None when empty."""
    # Validate first, then pack_into one pre-sized buffer: no per-TLV
    # bytes objects and no join on this (cold but per-op) path.
    size = 2
    if durability is not None:
        if isinstance(durability, bool) or not isinstance(durability, int) \
                or not 0 <= durability <= 3:
            raise _local("durability must be 0..3 (L0..L3)")
        size += 4
    if deadline_ms is not None:
        if isinstance(deadline_ms, bool) or not isinstance(deadline_ms, int) \
                or not 0 <= deadline_ms <= 600000:
            raise _local("deadline_ms must be 0..600000")
        size += 7
    keys = []
    for typ, v, what in ((0x03, idempotency_key, "idempotency_key"),
                         (0x04, trace_id, "trace_id")):
        if v is None:
            continue
        b = to_bytes(v, what)
        if len(b) != 16:
            raise _local(f"{what} must be exactly 16 bytes")
        keys.append((typ, b))
        size += 19
    if size == 2:
        return None
    buf = bytearray(size)
    struct.pack_into("<H", buf, 0, size)
    p = 2
    if durability is not None:
        buf[p:p + 4] = bytes((0x01, 1, 0, durability))
        p += 4
    if deadline_ms is not None:
        struct.pack_into("<BHI", buf, p, 0x02, 4, deadline_ms)
        p += 7
    for typ, b in keys:
        struct.pack_into("<BH", buf, p, typ, 16)
        buf[p + 3:p + 19] = b
        p += 19
    return bytes(buf)


def parse_ext(buf, off, ext_len):
    """Decode an extension TLV block into a dict; malformed input raises BeatV2Error."""
    ext = {}
    p, end = off + 2, off + ext_len
    while p < end:
        if p + 3 > end:
            raise _proto("truncated extension TLV")
        typ, ln = buf[p], struct.unpack_from("<H", buf, p + 1)[0]
        p += 3
        if p + ln > end:
            raise _proto("extension TLV overruns block")
        v = bytes(buf[p:p + ln])
        p += ln
        if typ == 0x41 and ln == 1:
            ext["durability_achieved"] = v[0]
        elif typ == 0x42 and ln == 4:
            ext["applied_count"] = struct.unpack("<I", v)[0]
        elif typ == 0x43 and ln == 1:
            ext["deduped"] = v[0] == 1
        elif typ == 0x44 and ln == 8:
            ext["server_epoch"] = struct.unpack("<Q", v)[0]
        elif typ == 0x45:
            ext["outcome_bitmap"] = v
        elif typ < 0x80:
            ext.setdefault("unknown", []).append((typ, v))
        else:
            raise _proto(f"critical unknown reply extension 0x{typ:02x}")
    if p != end:
        raise _proto("extension block does not tile")
    return ext


def encode_frame(opcode, key=None, args=None, quiet=False, corr_id=None,
                 ext=None, batch=False):
    """Encode one v2 frame. Codec helpers are public for tests/golden vectors; prefer ClientV2."""
    if isinstance(opcode, bool) or not isinstance(opcode, int) \
            or not 0 <= opcode <= 255:
        raise _local(f"opcode must be an int in [0, 255], got {opcode!r}")
    if corr_id is not None and (isinstance(corr_id, bool)
                                 or not isinstance(corr_id, int)
                                 or not 0 <= corr_id <= 0xFFFFFFFF):
        raise _local(f"corr_id must be an int in [0, 2^32), got {corr_id!r}")
    key = key or b""
    args = args or b""
    ext = ext or b""
    if len(key) > 0xFFFF:
        raise _local(f"key {len(key)} > 65535 (u16 key_len)", 10)
    flags = ((FLAG["QUIET"] if quiet else 0) |
             (FLAG["HAS_ID"] if corr_id is not None else 0) |
             (FLAG["BATCH"] if batch else 0) |
             (FLAG["HAS_EXT"] if ext else 0))
    body_len = len(ext) + len(key) + len(args)
    id_len = 4 if corr_id is not None else 0
    buf = bytearray(8 + id_len + body_len)
    struct.pack_into("<BBHI", buf, 0, opcode, flags, len(key), body_len)
    p = 8
    if corr_id is not None:
        struct.pack_into("<I", buf, p, corr_id)
        p += 4
    if ext:
        buf[p:p + len(ext)] = ext
        p += len(ext)
    if key:
        buf[p:p + len(key)] = key
        p += len(key)
    if args:
        buf[p:] = args
    return bytes(buf)


class Frame:
    """One decoded reply frame (type, flags, corr id, ext, body, consumed)."""
    __slots__ = ("type", "flags", "id", "ext", "body", "consumed")

    def __init__(self, typ, flags, cid, ext, body, consumed):
        self.type, self.flags, self.id = typ, flags, cid
        self.ext, self.body, self.consumed = ext, body, consumed


def decode_frame(buf, off=0, max_body=MAX_FRAME):
    """Parse one reply frame at buf[off:]; None if incomplete."""
    if len(buf) - off < 8:
        return None
    typ, flags = buf[off], buf[off + 1]
    if typ > REPLY["BATCH_REPLY"]:
        raise _proto(f"unknown reply type {typ}")
    if buf[off + 2] or buf[off + 3]:
        raise _proto("reply key_len must be 0")
    if flags & ~0x16:
        raise _proto(f"reserved reply flag bits set (0x{flags:02x})")
    if flags & FLAG["MORE"] and typ != REPLY["BATCH_REPLY"]:
        raise _proto("MORE flag on non-BATCH_REPLY")
    body_len = struct.unpack_from("<I", buf, off + 4)[0]
    if body_len > max_body:
        raise _proto(f"reply body_len {body_len} exceeds negotiated cap {max_body}")
    has_id = bool(flags & FLAG["HAS_ID"])
    total = 8 + (4 if has_id else 0) + body_len
    if len(buf) - off < total:
        return None
    p = off + 8
    cid = None
    if has_id:
        cid = struct.unpack_from("<I", buf, p)[0]
        p += 4
    ext, ext_len = None, 0
    if flags & FLAG["HAS_EXT"]:
        if body_len < 2:
            raise _proto("HAS_EXT with body_len < 2")
        ext_len = struct.unpack_from("<H", buf, p)[0]
        if ext_len < 2 or ext_len > body_len:
            raise _proto("ext_len out of range")
        ext = parse_ext(buf, p, ext_len)
    return Frame(typ, flags, cid, ext,
                 bytes(buf[p + ext_len:off + total]), total)


def _utf8(b, what="value"):
    try:
        return bytes(b).decode()
    except UnicodeDecodeError:
        raise _proto(f"{what} is not valid UTF-8") from None


def _element(buf, p, end, decode):
    if p + 5 > end:
        raise _proto("truncated collection element")
    tag = buf[p]
    ln = struct.unpack_from("<I", buf, p + 1)[0]
    p += 5
    if p + ln > end:
        raise _proto("collection element overruns body")
    v = bytes(buf[p:p + ln])
    if tag == 0:
        if ln != 0:
            raise _proto("NULL element with len != 0")
        value = None
    elif tag == 1:
        value = _utf8(v, "element") if decode else v
    elif tag == 2:
        if ln != 8:
            raise _proto("INT element len != 8")
        value = struct.unpack("<q", v)[0]
    elif tag == 3:
        if ln != 1 or v[0] > 1:
            raise _proto("bad BOOL element")
        value = v[0] == 1
    else:
        raise _proto(f"unknown element tag {tag}")
    return value, p + ln


def parse_array_body(body, decode=False, prefix=0):
    """Decode an ARRAY reply body to a list (bytes unless decode=True)."""
    if len(body) < prefix + 4:
        raise _proto("truncated ARRAY")
    count = struct.unpack_from("<I", body, prefix)[0]
    if count > 40000:
        raise _proto(f"ARRAY count {count} over cap")
    out, p = [], prefix + 4
    for _ in range(count):
        v, p = _element(body, p, len(body), decode)
        out.append(v)
    if p != len(body):
        raise _proto("ARRAY body does not tile")
    return out


def parse_map_body(body, decode=False):
    """Decode a MAP reply body to a dict (bytes unless decode=True)."""
    if len(body) < 4:
        raise _proto("truncated MAP")
    count = struct.unpack_from("<I", body, 0)[0]
    if count > 40000:
        raise _proto(f"MAP count {count} over cap")
    out, p = {}, 4
    for _ in range(count):
        if p + 2 > len(body):
            raise _proto("truncated MAP key")
        klen = struct.unpack_from("<H", body, p)[0]
        p += 2
        if p + klen > len(body):
            raise _proto("MAP key overruns body")
        k = _utf8(body[p:p + klen], "MAP key")
        p += klen
        if k in out:
            raise _proto("duplicate MAP key")
        v, p = _element(body, p, len(body), decode)
        out[k] = v
    if p != len(body):
        raise _proto("MAP body does not tile")
    return out


def parse_error_body(body, ext=None):
    """Build ServerErrorV2 from an ERROR frame body (+ ext, for execution_state)."""
    if len(body) < 6:
        raise _proto("truncated ERROR body")
    code = struct.unpack_from("<H", body, 0)[0]
    state = EXEC_STATE[body[2]] if body[2] < 4 else "MAYBE_COMMITTED"
    retryable = body[3] == 1
    detail_len = struct.unpack_from("<H", body, 4)[0]
    if 6 + detail_len > len(body):
        raise _proto("ERROR detail overruns body")
    details, p, end = {}, 6, 6 + detail_len
    while p < end:
        if p + 3 > end:
            raise _proto("truncated ERROR detail TLV")
        typ, ln = body[p], struct.unpack_from("<H", body, p + 1)[0]
        p += 3
        if p + ln > end:
            raise _proto("ERROR detail TLV overruns")
        v = bytes(body[p:p + ln])
        p += ln
        if typ == 0x01 and ln == 4:
            details["applied_count"] = struct.unpack("<I", v)[0]
        elif typ == 0x02 and ln == 4:
            details["missing_features"] = struct.unpack("<I", v)[0]
        elif typ == 0x03:
            details["limit_name"] = _utf8(v, "ERROR limit_name")
        elif typ == 0x04 and ln == 8:
            details["limit_value"] = struct.unpack("<Q", v)[0]
        elif typ == 0x05 and ln == 4:
            details["target_id"] = struct.unpack("<I", v)[0]
        elif typ == 0x06:
            details["outcome_bitmap"] = v
        elif typ == 0x07 and ln == 16:
            details["trace_id"] = v
    if ext:
        details.setdefault("applied_count", ext.get("applied_count"))
        if details["applied_count"] is None:
            del details["applied_count"]
        if ext.get("outcome_bitmap") and "outcome_bitmap" not in details:
            details["outcome_bitmap"] = ext["outcome_bitmap"]
    return ServerErrorV2(code, state, retryable, details,
                         bytes(body[end:]).decode(errors="replace"))


def parse_push_body(body, decode=False):
    """Decode a PUSH body: channel/pattern/seq/epoch/message (+ gap flag)."""
    p = 0

    def read_str():
        nonlocal p
        if p + 2 > len(body):
            raise _proto("truncated PUSH")
        n = struct.unpack_from("<H", body, p)[0]
        p += 2
        if p + n > len(body):
            raise _proto("PUSH field overruns body")
        s = _utf8(body[p:p + n], "PUSH field")
        p += n
        return s

    channel, pattern = read_str(), read_str()
    if p + 16 > len(body):
        raise _proto("truncated PUSH seq/epoch")
    seq, epoch = struct.unpack_from("<QQ", body, p)
    p += 16
    payload = bytes(body[p:])
    return {"channel": channel, "pattern": pattern or None, "seq": seq,
            "epoch": epoch,
            "message": _utf8(payload, "PUSH message") if decode else payload,
            "gap": False}


# ------------------------------------------------------------------- HELLO
def encode_hello_request(features_supported=ALL_FEATURES, features_required=0,
                         max_frame_body_recv=MAX_FRAME,
                         max_value_recv=MAX_VALUE,
                         max_push_payload_recv=MAX_PUSH, client_id=None,
                         client_name=None, sdk_name="beat-py",
                         sdk_version="0.2.0"):
    """Encode the HELLO negotiation request frame."""
    for what, v in (("features_supported", features_supported),
                    ("features_required", features_required)):
        if isinstance(v, bool) or not isinstance(v, int) \
                or not 0 <= v <= 0xFFFFFFFF:
            raise _local(f"{what} must be an int in [0, 2^32)")
    if features_required & ~features_supported:
        raise _local("features_required must be a subset of "
                     "features_supported")
    for what, v in (("max_frame_body_recv", max_frame_body_recv),
                    ("max_value_recv", max_value_recv),
                    ("max_push_payload_recv", max_push_payload_recv)):
        if isinstance(v, bool) or not isinstance(v, int) \
                or not 1 <= v <= 0xFFFFFFFF:
            raise _local(f"{what} must be an int in [1, 2^32)")
    tlvs = []
    for typ, v, mx in ((0x01, client_name, 64), (0x02, sdk_name, 64),
                       (0x03, sdk_version, 32)):
        if v:
            b = str(v).encode()
            if len(b) > mx:
                raise _local(f"HELLO name field {len(b)} > {mx} bytes", 10)
            tlvs.append(struct.pack("<BH", typ, len(b)) + b)
    fixed = struct.pack("<HHIIIII", 2, 2, features_supported,
                        features_required, max_frame_body_recv,
                        max_value_recv, max_push_payload_recv)
    cid = to_bytes(client_id, "client_id") if client_id else b""
    if len(cid) > 16:
        # Truncating would silently collide distinct client ids.
        raise _local("client_id must be at most 16 bytes", 10)
    fixed += cid + b"\x00" * (16 - len(cid))
    assert len(fixed) == 40
    return encode_frame(OP["HELLO"], None, fixed + b"".join(tlvs))


def decode_hello_reply(body):
    """Decode HELLO reply into negotiated limits/features dict."""
    if len(body) < 50:
        raise _proto("HELLO reply fixed part < 50 bytes")
    (proto, features, max_key, max_value, max_frame, max_batch,
     max_inflight, max_inflight_bytes, max_push) = struct.unpack_from(
        "<HIIIIIIII", body, 0)
    h = {"proto": proto, "features": features, "max_key": max_key,
         "max_value": max_value, "max_frame_body": max_frame,
         "max_batch_ops": max_batch, "max_inflight_frames": max_inflight,
         "max_inflight_bytes": max_inflight_bytes,
         "max_push_payload": max_push, "default_durability": body[34],
         "max_durability": body[35], "auth_required": body[36] == 1,
         "server_epoch": struct.unpack_from("<Q", body, 38)[0],
         "idempotency_window_ms": struct.unpack_from("<I", body, 46)[0],
         "max_frame_body_to_server": MAX_FRAME,
         "max_value_to_server": MAX_VALUE, "node_id": None,
         "server_version": None}
    if h["max_key"] <= 0 or h["max_value"] <= 0 or h["max_frame_body"] <= 0:
        raise _proto("HELLO reply has non-positive limits")
    if body[36] not in (0, 1):
        raise _proto("HELLO auth_required byte must be 0 or 1")
    if h["default_durability"] > 3 or h["max_durability"] > 3:
        raise _proto("HELLO durability levels must be 0..3")
    p = 50
    while p < len(body):
        if p + 3 > len(body):
            raise _proto("truncated HELLO TLV")
        typ, ln = body[p], struct.unpack_from("<H", body, p + 1)[0]
        p += 3
        if p + ln > len(body):
            raise _proto("HELLO TLV overruns body")
        v = bytes(body[p:p + ln])
        p += ln
        if typ == 0x41:
            h["node_id"] = _utf8(v, "HELLO node_id")
        elif typ == 0x42:
            h["server_version"] = _utf8(v, "HELLO server_version")
        elif typ == 0x43 and ln == 4:
            h["max_frame_body_to_server"] = struct.unpack("<I", v)[0]
            if h["max_frame_body_to_server"] <= 0:
                raise _proto("HELLO max_frame_body_to_server must be > 0")
        elif typ == 0x44 and ln == 4:
            h["max_value_to_server"] = struct.unpack("<I", v)[0]
            if h["max_value_to_server"] <= 0:
                raise _proto("HELLO max_value_to_server must be > 0")
    return h


# ------------------------------------------------------------ op encoding
def _i64(v, what):
    if not isinstance(v, int) or isinstance(v, bool):
        raise _local(f"{what} must be an i64 integer")
    if not -(2 ** 63) <= v <= 2 ** 63 - 1:
        raise _local(f"{what} outside i64 range", 15)
    return struct.pack("<q", v)


def _u16len(b, what):
    if len(b) > 0xFFFF:
        raise _local(f"{what} too long ({len(b)} > 65535)", 10)
    return struct.pack("<H", len(b)) + b


def encode_op(d, lim):
    """Encode one op descriptor against negotiated limits; validates before sending."""
    if not isinstance(d, dict) or "name" not in d:
        raise _local("op descriptor must be a dict with a 'name'")
    name, opts = d["name"], d.get("opts") or {}
    if not isinstance(name, str):
        raise _local(f"op name must be a string, got {type(name).__name__}", 2)
    name = name.lower()
    if not isinstance(opts, dict):
        raise _local("op opts must be a dict")
    _check_opts(opts)
    if name.upper() not in OP:
        raise _local(f"unknown op {name}", 2)
    if opts.get("quiet") and name not in _QUIET_OK:
        raise _local(f"QUIET not legal on {name} (spec 5)")
    if opts.get("idempotency_key") is not None and name not in _IDEM_OK:
        raise _local(f"idempotency_key not legal on {name} (spec 18)")

    def key_of(v, what="key", allow_empty=False):
        b = to_bytes(v, what)
        if not allow_empty and not b:
            raise _local(f"{what} must not be empty")
        if len(b) > lim["max_key"]:
            raise _local(f"{what} {len(b)} > max_key {lim['max_key']}", 10)
        return b

    def value_of(v, what="value"):
        b = to_bytes(v, what)
        if len(b) > lim["max_value_to_server"]:
            raise _local(f"{what} {len(b)} > max_value "
                         f"{lim['max_value_to_server']}", 10)
        return b

    def ttl_of():
        t = d.get("ttl_ms")
        if isinstance(t, bool) or not isinstance(t, int) \
                or not 1 <= t <= 2147483647:
            raise _local("ttl_ms must be 1..2147483647 (spec 23)")
        return _i64(t, "ttl_ms")

    def page_of():
        count = d.get("count", 1000)
        cursor = d.get("cursor", 0)
        if isinstance(count, bool) or not isinstance(count, int) \
                or not 1 <= count <= 10000:
            raise _local("count must be 1..10000")
        if isinstance(cursor, bool) or not isinstance(cursor, int) \
                or not 0 <= cursor <= 0xFFFFFFFFFFFFFFFF:
            raise _local("cursor must be an int in [0, 2^64)")
        return struct.pack("<QI", cursor, count)

    _required = {"get": ("key",), "del": ("key",), "incr": ("key",),
                 "card": ("key",), "ttl": ("key",), "hgetall": ("key",),
                 "hlen": ("key",), "set": ("key", "value"),
                 "incrby": ("key",), "decrby": ("key",),
                 "setctr": ("key",), "addset": ("key", "member"),
                 "delset": ("key", "member"), "hasset": ("key", "member"),
                 "members": ("key",), "expire": ("key",),
                 "setex": ("key", "value"),
                 "addsetex": ("key", "member"),
                 "publish": ("channel", "message"),
                 "subscribe": ("channel",), "psubscribe": ("pattern",),
                 "auth": ("token",), "hset": ("key", "field", "value"),
                 "hget": ("key", "field"), "hdel": ("key", "field"),
                 "hincrby": ("key", "field", "delta")}
    for _f in _required.get(name, ()):
        if d.get(_f) is None:
            raise _local(f"{name} requires '{_f}'")
    key, args = None, None
    if name == "ping":
        args = to_bytes(d["payload"], "payload") if d.get("payload") is not None else None
    elif name in ("get", "del", "incr", "card", "ttl", "hgetall", "hlen"):
        key = key_of(d["key"])
    elif name == "set":
        key, args = key_of(d["key"]), value_of(d["value"])
    elif name in ("incrby", "decrby", "setctr"):
        key = key_of(d["key"])
        args = _i64(d.get("delta", d.get("value")), "delta")
    elif name in ("addset", "delset", "hasset"):
        key = key_of(d["key"])
        args = _u16len(to_bytes(d["member"], "member"), "member")
    elif name == "members":
        key, args = key_of(d["key"]), page_of()
    elif name == "scan":
        key, args = key_of(d.get("key") or "", "prefix", True), page_of()
    elif name == "expire":
        key, args = key_of(d["key"]), ttl_of()
    elif name == "setex":
        key = key_of(d["key"])
        args = ttl_of() + value_of(d["value"])
    elif name == "addsetex":
        key = key_of(d["key"])
        args = ttl_of() + _u16len(to_bytes(d["member"], "member"), "member")
    elif name == "publish":
        key = key_of(d["channel"], "channel")
        m = to_bytes(d["message"], "message")
        if len(m) > lim["max_push_payload"]:
            raise _local(f"publish payload {len(m)} > max_push_payload "
                         f"{lim['max_push_payload']}", 10)
        args = m
    elif name == "subscribe":
        key = key_of(d["channel"], "channel")
    elif name == "psubscribe":
        key = key_of(d["pattern"], "pattern")
    elif name == "unsubscribe":
        key = key_of(d["channel"], "channel") if d.get("channel") else None
    elif name == "channels":
        key = key_of(d["pattern"], "pattern") if d.get("pattern") else None
    elif name in ("stats", "quit"):
        pass
    elif name == "auth":
        t = to_bytes(d["token"], "token")
        if len(t) > 4096:
            raise _local("auth token > 4096 bytes", 10)
        args = t
    elif name == "cancel":
        tid = d.get("target_id") or 0
        if isinstance(tid, bool) or not isinstance(tid, int) \
                or not 0 <= tid <= 0xFFFFFFFF:
            raise _local("target_id must be an int in [0, 2^32)")
        args = struct.pack("<I", tid)
    elif name == "hset":
        key = key_of(d["key"])
        args = _u16len(to_bytes(d["field"], "field"), "field") + value_of(d["value"])
    elif name in ("hget", "hdel"):
        key = key_of(d["key"])
        args = _u16len(to_bytes(d["field"], "field"), "field")
    elif name == "hincrby":
        key = key_of(d["key"])
        args = _u16len(to_bytes(d["field"], "field"), "field") + _i64(d["delta"], "delta")
    elif name == "mget":
        keys = d.get("keys") or []
        if isinstance(keys, (str, bytes, bytearray)):
            raise _local("mget keys must be a sequence of keys, not a string")
        keys = list(keys)
        if not 1 <= len(keys) <= 10000:
            raise _local("mget count must be 1..10000")
        args = struct.pack("<I", len(keys)) + b"".join(
            _u16len(key_of(k), "key") for k in keys)
    elif name == "mset":
        pairs = d.get("pairs") or []
        if isinstance(pairs, dict):
            pairs = list(pairs.items())
        elif isinstance(pairs, (str, bytes, bytearray)):
            raise _local("mset pairs must be a sequence of (key, value)")
        else:
            pairs = list(pairs)
        if not 1 <= len(pairs) <= 10000:
            raise _local("mset count must be 1..10000")
        parts = [struct.pack("<I", len(pairs))]
        for pair in pairs:
            if not isinstance(pair, (tuple, list)) or len(pair) != 2:
                raise _local("mset pairs must be (key, value) pairs")
            k, v = pair
            vb = value_of(v)
            parts.append(_u16len(key_of(k), "key") +
                         struct.pack("<I", len(vb)) + vb)
        args = b"".join(parts)
    else:
        raise _local(f"unknown op {name}", 2)
    ext = build_ext(opts.get("durability"), opts.get("deadline_ms"),
                    opts.get("idempotency_key"), opts.get("trace_id"))
    frame = encode_frame(OP[name.upper()], key, args,
                         quiet=bool(opts.get("quiet")),
                         corr_id=opts.get("id"), ext=ext)
    if len(frame) - 8 - (4 if opts.get("id") is not None else 0) > \
            lim["max_frame_body_to_server"]:
        raise _local("frame body exceeds max_frame_body_to_server", 10)
    return frame


def feature_gate(d, features):
    """Raise before sending when an op needs a feature HELLO did not grant."""
    if not isinstance(d, dict) or not isinstance(d.get("name"), str):
        raise _local("op descriptor must be a dict with a string 'name'")
    if isinstance(d.get("name"), str):
        d = {**d, "name": d["name"].lower()}
    opts = d.get("opts") or {}
    need = []
    if opts.get("quiet"):
        need.append(FEATURE["QUIET"])
    if opts.get("id") is not None:
        need.append(FEATURE["HAS_ID"])
    if opts.get("deadline_ms") is not None:
        need.append(FEATURE["DEADLINE"])
    if opts.get("idempotency_key") is not None:
        need.append(FEATURE["IDEMPOTENCY"])
    if opts.get("durability") is not None:
        need.append(FEATURE["DURABILITY_LEVELS"])
    if d["name"] in ("hset", "hget", "hdel", "hgetall", "hlen", "hincrby"):
        need.append(FEATURE["HASH_OPS"])
    if d["name"] in ("mget", "mset"):
        need.append(FEATURE["MGET_MSET"])
    if d["name"] == "auth":
        need.append(FEATURE["AUTH"])
    for f in need:
        if not features & f:
            raise BeatV2Error("server", "beat v2: FEATURE not negotiated", 5,
                              "NOT_EXECUTED", False, {"missing_features": f})


def convert(expect, frame, decode):
    """Convert a reply frame to the op's Python result; ERROR frames raise."""
    typ, body = frame.type, frame.body
    if expect == "ok":
        if typ != REPLY["OK"]:
            raise _proto(f"expected OK, got type {typ}")
        return None
    if expect == "value":
        if typ == REPLY["NULL"]:
            return None
        if typ != REPLY["VALUE"]:
            raise _proto(f"expected VALUE/NULL, got type {typ}")
        return _utf8(body) if decode else body
    if expect == "int":
        if typ != REPLY["INT"] or len(body) != 8:
            raise _proto(f"expected INT(8), got type {typ} len {len(body)}")
        return struct.unpack("<q", body)[0]
    if expect == "bool":
        if typ != REPLY["BOOL"] or len(body) != 1 or body[0] > 1:
            raise _proto("expected BOOL(1)")
        return body[0] == 1
    if expect == "array":
        if typ != REPLY["ARRAY"]:
            raise _proto(f"expected ARRAY, got type {typ}")
        return parse_array_body(body, decode)
    if expect == "map":
        if typ != REPLY["MAP"]:
            raise _proto(f"expected MAP, got type {typ}")
        return parse_map_body(body, decode)
    if expect in ("members", "scan"):
        if typ != REPLY["ARRAY"] or len(body) < 8:
            raise _proto("expected ARRAY with cursor prefix")
        return {"items": parse_array_body(body, decode, 8),
                "next_cursor": struct.unpack_from("<Q", body, 0)[0]}
    if typ == REPLY["OK"]:
        return None
    if typ == REPLY["VALUE"]:
        return _utf8(body) if decode else body
    if typ == REPLY["NULL"]:
        return None
    if typ == REPLY["INT"]:
        if len(body) != 8:
            raise _proto(f"INT body len {len(body)} != 8")
        return struct.unpack("<q", body)[0]
    if typ == REPLY["BOOL"]:
        if len(body) != 1 or body[0] > 1:
            raise _proto("BOOL body must be one byte 0/1")
        return body[0] == 1
    if typ == REPLY["ARRAY"]:
        return parse_array_body(body, decode)
    if typ == REPLY["MAP"]:
        return parse_map_body(body, decode)
    raise _proto(f"unexpected reply type {typ}")


_EXP = {"any": 0, "ok": 1, "value": 2, "int": 3, "bool": 4, "array": 5,
        "map": 6, "members": 7, "scan": 7}
_u32_at = struct.Struct("<I").unpack_from
_i64_at = struct.Struct("<q").unpack_from
_u64_at = struct.Struct("<Q").unpack_from
_HDR = struct.Struct("<BBHI")          # opcode, flags, key_len, body_len
_HDR_PACK_INTO = _HDR.pack_into
_HDR_PACK = _HDR.pack
_U16 = struct.Struct("<H")
_U32 = struct.Struct("<I")
_I64 = struct.Struct("<q")
_QQ = struct.Struct("<QQ")             # PUSH seq, epoch
_LARGE = 8192  # args at/above this ride sendmsg as borrowed parts
_PING_FRAME = None  # filled after _HDR_PACK (barrier ack frame)
_U16_PRE = [struct.pack("<H", i) for i in range(256)]
_U32_PRE = [struct.pack("<I", i) for i in range(256)]


_PING_FRAME = _HDR_PACK(OP["PING"], 0, 0, 0)


def _tb(v, what="key"):
    """to_bytes fast lane: bytes pass through, str encodes, else general."""
    t = type(v)
    if t is bytes:
        return v
    if t is str:
        return v.encode()
    return to_bytes(v, what)


def _fast_frame(opcode, key, args=b"", quiet=False):
    """One prepared frame. pack+concat is C memcpy end to end and
    measured ~3x the pack_into-into-bytearray shape (which pays a
    zero-fill, two slice assigns, and a bytes() copy)."""
    if type(args) is bytes:
        return _HDR_PACK(opcode, 1 if quiet else 0, len(key),
                         len(key) + len(args)) + key + args
    buf = bytearray(8 + len(key) + len(args))
    _HDR_PACK_INTO(buf, 0, opcode, 1 if quiet else 0, len(key),
                   len(key) + len(args))
    buf[8:8 + len(key)] = key
    if args:
        buf[8 + len(key):] = args
    return bytes(buf)


def _parse_array_at(buf, off, length, decode):
    """Flattened ARRAY parse in place (no body copy, no per-element call)."""
    end = off + length
    if length < 4:
        raise _proto("truncated ARRAY")
    count = _u32_at(buf, off)[0]
    if count > 40000:
        raise _proto(f"ARRAY count {count} over cap")
    out = [None] * count
    p = off + 4
    u32_at, i64_at = _u32_at, _i64_at
    try:
        return _parse_array_loop(buf, p, end, count, out, decode,
                                 u32_at, i64_at)
    except UnicodeDecodeError:
        raise _proto("element is not valid UTF-8") from None


def _parse_array_loop(buf, p, end, count, out, decode, u32_at, i64_at):
    for i in range(count):
        if p + 5 > end:
            raise _proto("truncated collection element")
        tag = buf[p]
        ln = u32_at(buf, p + 1)[0]
        p += 5
        q = p + ln
        if q > end:
            raise _proto("collection element overruns body")
        if tag == 1:
            v = buf[p:q]
            out[i] = v.decode() if decode else bytes(v)
        elif tag == 0:
            if ln:
                raise _proto("NULL element with len != 0")
        elif tag == 2:
            if ln != 8:
                raise _proto("INT element len != 8")
            out[i] = i64_at(buf, p)[0]
        elif tag == 3:
            if ln != 1 or buf[p] > 1:
                raise _proto("bad BOOL element")
            out[i] = buf[p] == 1
        else:
            raise _proto(f"unknown element tag {tag}")
        p = q
    if p != end:
        raise _proto("ARRAY body does not tile")
    return out


def _convert_at(code, typ, buf, off, length, decode):
    """Convert a plain reply body at buf[off:off+length] per expect code."""
    if code == 1:
        if typ != 0:
            raise _proto(f"expected OK, got type {typ}")
        return None
    if code == 2:
        if typ == 4:
            return None
        if typ != 1:
            raise _proto(f"expected VALUE/NULL, got type {typ}")
        body = buf[off:off + length]
        return _utf8(body) if decode else bytes(body)
    if code == 3:
        if typ != 2 or length != 8:
            raise _proto(f"expected INT(8), got type {typ} len {length}")
        return _i64_at(buf, off)[0]
    if code == 4:
        if typ != 3 or length != 1 or buf[off] > 1:
            raise _proto("expected BOOL(1)")
        return buf[off] == 1
    if code == 5:
        if typ != 5:
            raise _proto(f"expected ARRAY, got type {typ}")
        return _parse_array_at(buf, off, length, decode)
    if code == 6:
        if typ != 6:
            raise _proto(f"expected MAP, got type {typ}")
        return parse_map_body(bytes(buf[off:off + length]), decode)
    if code == 7:
        if typ != 5 or length < 8:
            raise _proto("expected ARRAY with cursor prefix")
        body = bytes(buf[off:off + length])
        return {"items": parse_array_body(body, decode, 8),
                "next_cursor": struct.unpack_from("<Q", body, 0)[0]}
    if typ == 0:
        return None
    if typ == 1:
        body = buf[off:off + length]
        return _utf8(body) if decode else bytes(body)
    if typ == 4:
        return None
    if typ == 2:
        if length != 8:
            raise _proto(f"INT body len {length} != 8")
        return _i64_at(buf, off)[0]
    if typ == 3:
        if length != 1 or buf[off] > 1:
            raise _proto("BOOL body must be one byte 0/1")
        return buf[off] == 1
    if typ == 5:
        return parse_array_body(bytes(buf[off:off + length]), decode)
    if typ == 6:
        return parse_map_body(bytes(buf[off:off + length]), decode)
    raise _proto(f"unexpected reply type {typ}")


class LazyResults(list):
    """Pipeline/batch results: a list whose (ok, value) entries
    materialize on first access. Reply bytes are borrowed (chunk
    references + offsets), so completing a pipeline allocates no per-op
    tuples and decodes nothing until read. Entries cache after first
    read; assigning r[i] replaces the entry. Type/expect mismatch
    surfaces as (False, error) on access, like a server error entry.
    """

    __slots__ = ("_expect", "_quiet", "_decode", "_slots", "_offlen",
                 "_types", "_errs", "_assigned")

    def __init__(self, n, expect_codes, quiet_mask, decode, borrow=True):
        super().__init__([None] * n)
        self._expect = expect_codes      # bytes of _EXP codes
        self._quiet = quiet_mask         # bytes 0/1 or None
        self._decode = decode
        # borrow=False (all-QUIET + barrier: no reply slots ever
        # land) skips the two per-op lists entirely; entries resolve
        # from the quiet mask / error list alone.
        self._slots = [None] * n if borrow else None
        # array('q'), not list[int]: 8 bytes/entry instead of a
        # pointer plus a boxed int per offset/length.
        self._offlen = array("q", bytes(16 * n)) if borrow else None
        self._types = bytearray(b"\xff" * n)
        self._errs = None
        self._assigned = False

    def _put(self, i, buf, off, length, typ):
        self._slots[i] = buf
        self._offlen[2 * i] = off
        self._offlen[2 * i + 1] = length
        self._types[i] = typ

    def _fail_all(self, err, include_quiet=False):
        # include_quiet: a barrier ack never arrived, so QUIET writes
        # are unproven and must not report (True, None).
        if self._errs is None:
            self._errs = [None] * len(self)
        quiet = self._quiet
        for i in range(len(self)):
            if self._types[i] == 0xFF \
                    and (include_quiet or not (quiet and quiet[i])) \
                    and self._errs[i] is None:
                self._errs[i] = err

    def _materialize(self, i):
        if self._types[i] == 0xFE:  # user-assigned entry
            return list.__getitem__(self, i)
        slot = self._slots[i] if self._slots is not None else None
        if type(slot) is tuple:
            return slot
        if self._errs and self._errs[i] is not None:
            r = (False, self._errs[i])
        elif self._quiet and self._quiet[i]:
            r = (True, None)
        elif self._types[i] == 0xFF:
            r = (False, _proto("result slot never filled"))
        else:
            try:
                r = (True, _convert_at(self._expect[i], self._types[i], slot,
                                       self._offlen[2 * i],
                                       self._offlen[2 * i + 1], self._decode))
            except BeatV2Error as e:
                r = (False, e)
        if self._slots is not None:
            self._slots[i] = r
        list.__setitem__(self, i, r)
        return r

    def __getitem__(self, i):
        if type(i) is slice:
            return [self._materialize(j)
                    for j in range(*i.indices(len(self)))]
        n = len(self)
        j = i + n if i < 0 else i
        if not 0 <= j < n:
            raise IndexError("LazyResults index out of range")
        return self._materialize(j)

    def __setitem__(self, i, v):
        if type(i) is slice:
            entries = [self._materialize(j) for j in range(len(self))]
            entries[i] = v
            self._replace_all(entries)
            return
        n = len(self)
        j = i + n if i < 0 else i
        if not 0 <= j < n:
            raise IndexError("LazyResults assignment index out of range")
        self._types[j] = 0xFE
        self._assigned = True
        list.__setitem__(self, j, v)

    def _replace_all(self, entries):
        list.__setitem__(self, slice(None), entries)
        n = len(entries)
        self._slots = list(entries)
        self._offlen = array("q", bytes(16 * n))
        self._types = bytearray(b"\xfe" * n)
        self._expect = bytes(n)
        self._quiet = None
        self._errs = None
        self._assigned = True

    def _materialize_all(self):
        return [self._materialize(i) for i in range(len(self))]

    # List mutators materialize first so the lazy side tables can
    # never desync from the list contents.
    def append(self, v):
        self._replace_all(self._materialize_all() + [v])

    def extend(self, vs):
        self._replace_all(self._materialize_all() + list(vs))

    def insert(self, i, v):
        entries = self._materialize_all()
        entries.insert(i, v)
        self._replace_all(entries)

    def pop(self, i=-1):
        entries = self._materialize_all()
        v = entries.pop(i)
        self._replace_all(entries)
        return v

    def remove(self, v):
        entries = self._materialize_all()
        entries.remove(v)
        self._replace_all(entries)

    def clear(self):
        self._replace_all([])

    def reverse(self):
        entries = self._materialize_all()
        entries.reverse()
        self._replace_all(entries)

    def sort(self, **kw):
        entries = self._materialize_all()
        entries.sort(**kw)
        self._replace_all(entries)

    def __iadd__(self, vs):
        self.extend(vs)
        return self

    def __imul__(self, n):
        self._replace_all(self._materialize_all() * n)
        return self

    def values(self):
        """All values as a plain list; raises the first error entry.
        Bulk-materializes in one flattened pass (no per-op tuple)."""
        n = len(self)
        quiet0 = self._quiet
        if quiet0 and not self._errs and not self._assigned \
                and quiet0.count(1) == n:
            return [None] * n  # all-QUIET proven by barrier ack
        out = [None] * n
        quiet, errs, types = self._quiet, self._errs, self._types
        slots, offlen, expect, decode = (self._slots, self._offlen,
                                         self._expect, self._decode)
        if slots is not None and not quiet and not errs \
                and not self._assigned:
            # Uniform shape (pipeline of one op kind, one borrowed
            # buffer): C-speed shape checks, then a tight loop with
            # no per-op type/expect/slot dispatch. Measured ~40%
            # cheaper than the general fast loop at 100 values.
            if n and type(slots[0]) in (bytes, bytearray) \
                    and slots.count(slots[0]) == n:
                code = expect[0]
                if expect.count(code) == n:
                    try:
                        if code == 2 and types.count(1) == n:
                            buf = slots[0]
                            out = []
                            append = out.append
                            it = iter(offlen)
                            if decode:
                                for o, ln in zip(it, it):
                                    append(buf[o:o + ln].decode())
                            elif type(buf) is bytearray:
                                mv = memoryview(buf)
                                for o, ln in zip(it, it):
                                    append(bytes(mv[o:o + ln]))
                            else:
                                for o, ln in zip(it, it):
                                    append(buf[o:o + ln])
                            return out
                        if code == 3 and types.count(2) == n \
                                and offlen[1] == 8:
                            buf = slots[0]
                            out = []
                            append = out.append
                            it = iter(offlen)
                            for o, ln in zip(it, it):
                                if ln != 8:
                                    raise _proto(
                                        "expected INT(8) in pipeline")
                                append(_i64_at(buf, o)[0])
                            return out
                        if code == 1 and types.count(0) == n:
                            return [None] * n
                    except UnicodeDecodeError:
                        raise _proto("value is not valid UTF-8") from None
            # Common case: inline the hot conversions, no per-op
            # quiet/error/assigned checks or _convert_at call.
            try:
                return self._values_fast(out, n, slots, offlen, types,
                                         expect, decode)
            except UnicodeDecodeError:
                raise _proto("value is not valid UTF-8") from None
        return self._values_general(out, n, quiet, errs, types, slots,
                                    offlen, expect, decode)

    def _values_fast(self, out, n, slots, offlen, types, expect, decode):
        for i in range(n):
            slot = slots[i]
            if type(slot) is tuple:
                if not slot[0]:
                    raise slot[1]
                out[i] = slot[1]
                continue
            typ = types[i]
            if typ == 0xFF:
                raise _proto("result slot never filled")
            code = expect[i]
            off, length = offlen[2 * i], offlen[2 * i + 1]
            if code == 2 and typ == 1:
                if decode:
                    out[i] = slot[off:off + length].decode()
                elif length >= 256 and type(slot) is bytearray:
                    # bytes(bytearray_slice) copies twice; a
                    # memoryview slice copies once (worth it large).
                    out[i] = bytes(memoryview(slot)[off:off + length])
                else:
                    out[i] = bytes(slot[off:off + length])
            elif code == 1 and typ == 0:
                pass
            elif code == 3 and typ == 2 and length == 8:
                out[i] = _i64_at(slot, off)[0]
            elif code == 2 and typ == 4:
                pass
            else:
                out[i] = _convert_at(code, typ, slot, off, length,
                                     decode)
        return out

    def _values_general(self, out, n, quiet, errs, types, slots,
                        offlen, expect, decode):
        for i in range(n):
            if types[i] == 0xFE:
                entry = list.__getitem__(self, i)
                if type(entry) is tuple:
                    if not entry[0]:
                        raise entry[1]
                    out[i] = entry[1]
                else:
                    out[i] = entry
                continue
            slot = slots[i] if slots is not None else None
            if type(slot) is tuple:
                if not slot[0]:
                    raise slot[1]
                out[i] = slot[1]
            elif errs and errs[i] is not None:
                raise errs[i]
            elif quiet and quiet[i]:
                pass
            elif types[i] == 0xFF:
                raise _proto("result slot never filled")
            else:
                out[i] = _convert_at(expect[i], types[i], slot,
                                     offlen[2 * i], offlen[2 * i + 1],
                                     decode)
        return out

    def __iter__(self):
        for i in range(len(self)):
            yield self._materialize(i)

    def __contains__(self, v):
        return any(self._materialize(i) == v for i in range(len(self)))

    def __eq__(self, other):
        if isinstance(other, list) and len(other) == len(self):
            return all(self._materialize(i) == other[i]
                       for i in range(len(self)))
        return NotImplemented

    def __repr__(self):
        return repr([self._materialize(i) for i in range(len(self))])


# Shared {"name": ...} op records for BatchV2.ops: the dicts carry no
# per-op state (frames are pre-encoded), so one instance per name is
# enough. NOTE: treat batch.ops entries as read-only; _plan reads
# d["name"] for the BATCH legality check.
_SHARED_OPS = {name: {"name": name} for name in (
    "ping", "get", "set", "del", "incr", "incrby", "decrby", "addset",
    "delset", "hasset", "card", "ttl", "publish")}


class BatchV2:
    """Reusable batch/pipeline builder. BATCH is not a transaction (9A).

    Frames are encoded as ops are added: Struct.pack_into writes each
    header straight into one preallocated TX bytearray (capacity kept
    across reset(), so a reused builder neither reallocates nor
    zero-fills per op; no per-op dict walk at send time, no join of
    per-op frames). Args >= 8KiB are kept as borrowed sendmsg parts
    instead of being copied into the buffer (borrowed: do not mutate
    a bytearray value between add and send). Ops with extension
    options (durability/idempotency/deadline/meta/id) encode through
    the general path into the same buffer; negotiated limits are
    re-checked at send time from tracked maxima.
    """

    __slots__ = ("ops", "version", "_cache", "_batch_cache", "_buf",
                 "_len", "_parts", "_expect", "_quiet", "_mutation",
                 "_need", "_max_key", "_max_val", "_max_pub",
                 "_max_frame", "_frozen", "_any_quiet")

    def __init__(self):
        self.ops = []
        self.version = 0
        self._cache = None
        self._batch_cache = None
        self._buf = bytearray()  # TX capacity; valid bytes are [:_len]
        self._len = 0
        self._parts = None      # list once a large arg forces parts mode
        self._expect = bytearray()
        self._quiet = bytearray()
        self._mutation = False
        self._need = 0          # FEATURE bits required by encoded ops
        self._max_key = 0
        self._max_val = 0
        self._max_pub = 0
        self._max_frame = 0
        self._frozen = None     # bytes snapshot of _buf (copy-on-write)
        self._any_quiet = False

    def __len__(self):
        return len(self.ops)

    def reset(self):
        """Drop all ops, keeping TX capacity for the next build."""
        self.ops.clear()
        self.version += 1
        self._len = 0
        if len(self._buf) > 262144:
            self._buf = bytearray()  # do not pin a huge buffer forever
        self._parts = None
        del self._expect[:]
        del self._quiet[:]
        self._mutation = False
        self._need = 0
        self._max_key = self._max_val = self._max_pub = self._max_frame = 0
        self._frozen = None
        self._any_quiet = False
        return self

    def _thaw(self):
        # _frozen is a bytes copy; _buf[:_len] still holds the same
        # frames, so appending needs no copy-back, only invalidation.
        self._frozen = None

    def _ensure(self, total):
        """Grow TX capacity to hold total bytes (doubling, min 1KiB)."""
        cap = len(self._buf)
        if total > cap:
            new = bytearray(max(total, cap * 2, 1024))
            new[:self._len] = self._buf[:self._len]
            self._buf = new

    def _emit(self, opcode, key, args, name, quiet=False):
        """Append one frame. key/args are bytes (args may be borrowed)."""
        if quiet and name not in _QUIET_OK:
            raise _local(f"QUIET not legal on {name} (spec 5)")
        klen, alen = len(key), len(args)
        if klen > 0xFFFF:
            raise _local(f"key {klen} > 65535 (u16 key_len)", 10)
        if klen > self._max_key:
            self._max_key = klen
        body = klen + alen
        if body > self._max_frame:
            self._max_frame = body
        if self._parts is not None:
            head = bytearray(8 + klen)
            _HDR_PACK_INTO(head, 0, opcode, 1 if quiet else 0, klen, body)
            head[8:] = key
            self._parts.append(bytes(head))
            if alen:
                self._parts.append(args)
        elif alen >= _LARGE:
            # Switch to parts mode: freeze what we have, borrow the arg.
            self._parts = [bytes(memoryview(self._buf)[:self._len])] \
                if self._len else []
            self._len = 0
            self._frozen = None
            head = bytearray(8 + klen)
            _HDR_PACK_INTO(head, 0, opcode, 1 if quiet else 0, klen, body)
            head[8:] = key
            self._parts.append(bytes(head))
            self._parts.append(args)
        else:
            self._thaw()
            off = self._len
            self._ensure(off + 8 + body)
            buf = self._buf
            _HDR_PACK_INTO(buf, off, opcode, 1 if quiet else 0, klen, body)
            buf[off + 8:off + 8 + klen] = key
            if alen:
                buf[off + 8 + klen:off + 8 + body] = args
            self._len = off + 8 + body
        self._expect.append(_EXP[_EXPECT.get(name, "any")])
        self._quiet.append(1 if quiet else 0)
        if quiet:
            self._any_quiet = True
            self._need |= FEATURE["QUIET"]
        if name in _WRITE or name == "publish":
            self._mutation = True

    def add(self, d):
        """General op dict (extension options etc.): encode now, append."""
        if not isinstance(d, dict) or not isinstance(d.get("name"), str):
            raise _local("op descriptor must be a dict with a string "
                         "'name'")
        name = d["name"].lower()
        opts = d.get("opts") or {}
        _check_opts(opts)
        lim = {"max_key": 1024, "max_value_to_server": MAX_VALUE,
               "max_frame_body_to_server": MAX_FRAME,
               "max_push_payload": MAX_PUSH}
        frame = encode_op(d, lim)
        # Track maxima/feature needs for the send-time negotiated check.
        if opts.get("quiet"):
            self._need |= FEATURE["QUIET"]
        if opts.get("id") is not None:
            self._need |= FEATURE["HAS_ID"]
        if opts.get("deadline_ms") is not None:
            self._need |= FEATURE["DEADLINE"]
        if opts.get("idempotency_key") is not None:
            self._need |= FEATURE["IDEMPOTENCY"]
        if opts.get("durability") is not None:
            self._need |= FEATURE["DURABILITY_LEVELS"]
        if name in ("hset", "hget", "hdel", "hgetall", "hlen", "hincrby"):
            self._need |= FEATURE["HASH_OPS"]
        if name in ("mget", "mset"):
            self._need |= FEATURE["MGET_MSET"]
        if name in ("set", "setex", "hset") and d.get("value") is not None:
            vlen = len(to_bytes(d["value"], "value"))
            if vlen > self._max_val:
                self._max_val = vlen
        if name == "publish" and d.get("message") is not None:
            plen = len(to_bytes(d["message"], "message"))
            if plen > self._max_pub:
                self._max_pub = plen
        klen = _U16.unpack_from(frame, 2)[0]
        if klen > self._max_key:
            self._max_key = klen
        # Body excludes header and the optional corr-id word.
        body_len = len(frame) - 8 - (4 if opts.get("id") is not None else 0)
        if body_len > self._max_frame:
            self._max_frame = body_len
        if self._parts is not None:
            self._parts.append(frame)
        else:
            self._thaw()
            off = self._len
            self._ensure(off + len(frame))
            self._buf[off:off + len(frame)] = frame
            self._len = off + len(frame)
        self._expect.append(_EXP[_EXPECT.get(name, "any")])
        q = 1 if opts.get("quiet") else 0
        self._quiet.append(q)
        if q:
            self._any_quiet = True
        if name in _WRITE or name == "publish":
            self._mutation = True
        # Copy with the normalized name: mutating the caller's dict
        # after add() must not rename an op past the BATCH legality
        # check, and "SET" must track mutation/expect like "set".
        self.ops.append({**d, "name": name, "opts": dict(opts)}
                        if opts else {**d, "name": name})
        self.version += 1
        return self

    def _simple(self, name, opcode, key, args=b"", opts=None, val_len=0,
                pub_len=0):
        if opts:
            if set(opts) == {"quiet"}:
                quiet = bool(opts["quiet"])
            else:
                return None  # caller falls back to add(dict)
        else:
            quiet = False
        kb = _tb(key)
        if not kb:
            raise _local("key must not be empty")
        if len(kb) > 0xFFFF:
            raise _local(f"key {len(kb)} > 65535 (u16 key_len)", 10)
        if val_len > self._max_val:
            self._max_val = val_len
        if pub_len > self._max_pub:
            self._max_pub = pub_len
        self._emit(opcode, kb, args, name, quiet)
        self.ops.append(_SHARED_OPS[name])
        self.version += 1
        return self

    def ping(self, payload=None):
        args = _tb(payload, "payload") if payload is not None else b""
        self._emit(OP["PING"], b"", args, "ping")
        self.ops.append(_SHARED_OPS["ping"])
        self.version += 1
        return self

    def get(self, key, **opts):
        if not opts and self._parts is None:
            kb = key.encode() if type(key) is str else key
            if type(kb) is bytes and kb:
                klen = len(kb)
                if klen > 0xFFFF:
                    raise _local(f"key {klen} > 65535 (u16 key_len)", 10)
                self._thaw()
                off = self._len
                self._ensure(off + 8 + klen)
                buf = self._buf
                _HDR_PACK_INTO(buf, off, 0x02, 0, klen, klen)
                buf[off + 8:off + 8 + klen] = kb
                self._len = off + 8 + klen
                if klen > self._max_key:
                    self._max_key = klen
                if klen > self._max_frame:
                    self._max_frame = klen
                self._expect.append(2)
                self._quiet.append(0)
                self.ops.append(_SHARED_OPS["get"])
                self.version += 1
                return self
        r = self._simple("get", OP["GET"], key, b"", opts)
        return r if r is not None else self.add(
            {"name": "get", "key": key, "opts": opts})

    def set(self, key, value, **opts):
        if (not opts or set(opts) == {"quiet"}) and self._parts is None \
                and type(value) in (str, bytes) and len(value) < _LARGE:
            kb = key.encode() if type(key) is str else key
            vb = value.encode() if type(value) is str else value
            if type(kb) is bytes and kb:
                quiet = bool(opts.get("quiet")) if opts else False
                klen, vlen = len(kb), len(vb)
                if klen > 0xFFFF:
                    raise _local(f"key {klen} > 65535 (u16 key_len)", 10)
                self._thaw()
                off = self._len
                self._ensure(off + 8 + klen + vlen)
                buf = self._buf
                _HDR_PACK_INTO(buf, off, 0x03, 1 if quiet else 0, klen,
                               klen + vlen)
                buf[off + 8:off + 8 + klen] = kb
                buf[off + 8 + klen:off + 8 + klen + vlen] = vb
                self._len = off + 8 + klen + vlen
                if klen > self._max_key:
                    self._max_key = klen
                if vlen > self._max_val:
                    self._max_val = vlen
                if klen + vlen > self._max_frame:
                    self._max_frame = klen + vlen
                self._expect.append(1)
                self._quiet.append(1 if quiet else 0)
                if quiet:
                    self._any_quiet = True
                    self._need |= FEATURE["QUIET"]
                self._mutation = True
                self.ops.append(_SHARED_OPS["set"])
                self.version += 1
                return self
        if not opts or set(opts) == {"quiet"}:
            vb = value if type(value) in (bytes, bytearray, memoryview) \
                else _tb(value, "value")
            r = self._simple("set", OP["SET"], key, vb, opts,
                             val_len=len(vb))
            if r is not None:
                return r
        return self.add({"name": "set", "key": key, "value": value,
                         "opts": opts})

    def delete(self, key, **opts):
        r = self._simple("del", OP["DEL"], key, b"", opts)
        return r if r is not None else self.add(
            {"name": "del", "key": key, "opts": opts})

    def incr(self, key, **opts):
        r = self._simple("incr", OP["INCR"], key, b"", opts)
        return r if r is not None else self.add(
            {"name": "incr", "key": key, "opts": opts})

    def incrby(self, key, delta, **opts):
        r = self._simple("incrby", OP["INCRBY"], key,
                         _I64.pack(delta) if type(delta) is int
                         and -(2 ** 63) <= delta <= 2 ** 63 - 1
                         else _i64(delta, "delta"), opts)
        return r if r is not None else self.add(
            {"name": "incrby", "key": key, "delta": delta, "opts": opts})

    def decrby(self, key, delta, **opts):
        r = self._simple("decrby", OP["DECRBY"], key,
                         _I64.pack(delta) if type(delta) is int
                         and -(2 ** 63) <= delta <= 2 ** 63 - 1
                         else _i64(delta, "delta"), opts)
        return r if r is not None else self.add(
            {"name": "decrby", "key": key, "delta": delta, "opts": opts})

    def addset(self, key, member, **opts):
        mb = _tb(member, "member")
        if len(mb) > 0xFFFF:
            raise _local(f"member {len(mb)} > 65535", 10)
        r = self._simple("addset", OP["ADDSET"], key,
                         _U16.pack(len(mb)) + mb, opts)
        return r if r is not None else self.add(
            {"name": "addset", "key": key, "member": member, "opts": opts})

    def delset(self, key, member, **opts):
        mb = _tb(member, "member")
        if len(mb) > 0xFFFF:
            raise _local(f"member {len(mb)} > 65535", 10)
        r = self._simple("delset", OP["DELSET"], key,
                         _U16.pack(len(mb)) + mb, opts)
        return r if r is not None else self.add(
            {"name": "delset", "key": key, "member": member, "opts": opts})

    def hasset(self, key, member, **opts):
        mb = _tb(member, "member")
        if len(mb) > 0xFFFF:
            raise _local(f"member {len(mb)} > 65535", 10)
        r = self._simple("hasset", OP["HASSET"], key,
                         _U16.pack(len(mb)) + mb, opts)
        return r if r is not None else self.add(
            {"name": "hasset", "key": key, "member": member, "opts": opts})

    def card(self, key, **opts):
        r = self._simple("card", OP["CARD"], key, b"", opts)
        return r if r is not None else self.add(
            {"name": "card", "key": key, "opts": opts})

    def members(self, key, cursor=0, count=1000, **opts):
        return self.add({"name": "members", "key": key, "cursor": cursor,
                         "count": count, "opts": opts})

    def expire(self, key, ttl_ms, **opts):
        return self.add({"name": "expire", "key": key, "ttl_ms": ttl_ms,
                         "opts": opts})

    def ttl(self, key, **opts):
        r = self._simple("ttl", OP["TTL"], key, b"", opts)
        return r if r is not None else self.add(
            {"name": "ttl", "key": key, "opts": opts})

    def setex(self, key, ttl_ms, value, **opts):
        return self.add({"name": "setex", "key": key, "ttl_ms": ttl_ms,
                         "value": value, "opts": opts})

    def publish(self, channel, message, **opts):
        if not opts or set(opts) == {"quiet"}:
            mb = message if type(message) in (bytes, bytearray, memoryview) \
                else _tb(message, "message")
            r = self._simple("publish", OP["PUBLISH"], channel, mb, opts,
                             pub_len=len(mb))
            if r is not None:
                return r
        return self.add({"name": "publish", "channel": channel,
                         "message": message, "opts": opts})

    def hset(self, key, field, value, **opts):
        return self.add({"name": "hset", "key": key, "field": field,
                         "value": value, "opts": opts})

    def hget(self, key, field, **opts):
        return self.add({"name": "hget", "key": key, "field": field,
                         "opts": opts})

    def mget(self, keys, **opts):
        return self.add({"name": "mget", "keys": keys, "opts": opts})

    def mset(self, pairs, **opts):
        return self.add({"name": "mset", "pairs": pairs, "opts": opts})

    def setctr(self, key, value, **opts):
        return self.add({"name": "setctr", "key": key, "value": value,
                         "opts": opts})

    def addsetex(self, key, ttl_ms, member, **opts):
        return self.add({"name": "addsetex", "key": key, "ttl_ms": ttl_ms,
                         "member": member, "opts": opts})

    def hdel(self, key, field, **opts):
        return self.add({"name": "hdel", "key": key, "field": field,
                         "opts": opts})

    def hgetall(self, key, **opts):
        return self.add({"name": "hgetall", "key": key, "opts": opts})

    def hlen(self, key, **opts):
        return self.add({"name": "hlen", "key": key, "opts": opts})

    def hincrby(self, key, field, delta, **opts):
        return self.add({"name": "hincrby", "key": key, "field": field,
                         "delta": delta, "opts": opts})

    def scan(self, prefix="", cursor=0, count=1000, **opts):
        return self.add({"name": "scan", "key": prefix, "cursor": cursor,
                         "count": count, "opts": opts})

    del_ = delete

    def gets(self, keys):
        """Append GET for every key in one flattened pass: TX capacity
        ensured once, headers pack_into at running offsets."""
        if isinstance(keys, (str, bytes, bytearray)):
            raise _local("gets keys must be a sequence of keys, not a string")
        keys = list(keys)
        # Validate everything before appending anything: a bad key
        # midway must not leave a partial batch behind.
        kbs = [k.encode() if type(k) is str else _tb(k) for k in keys]
        for kb in kbs:
            if not kb:
                raise _local("key must not be empty")
            if len(kb) > 0xFFFF:
                raise _local(f"key {len(kb)} > 65535 (u16 key_len)", 10)
        if self._parts is not None:
            for kb in kbs:
                self.get(kb)
            return self
        self._thaw()
        off = self._len
        total = 8 * len(kbs)
        for kb in kbs:
            total += len(kb)
        self._ensure(off + total)
        buf = self._buf
        pack = _HDR_PACK_INTO
        max_key = self._max_key
        for kb in kbs:
            klen = len(kb)
            pack(buf, off, 0x02, 0, klen, klen)
            buf[off + 8:off + 8 + klen] = kb
            off += 8 + klen
            if klen > max_key:
                max_key = klen
        self._len = off
        self._max_key = max_key
        if max_key > self._max_frame:
            self._max_frame = max_key
        n = len(kbs)
        self._expect.extend(b"\x02" * n)
        self._quiet.extend(b"\x00" * n)
        self.ops.extend([_SHARED_OPS["get"]] * n)
        self.version += 1
        return self

    def sets(self, pairs, quiet=False):
        """Append SET for every (key, value) pair in one pass."""
        if isinstance(pairs, dict):
            pairs = pairs.items()
        items = []
        append = items.append
        total = 0
        large = False
        for pair in pairs:
            if not isinstance(pair, (tuple, list)) or len(pair) != 2:
                raise _local("sets pairs must be (key, value) pairs")
            k, v = pair
            kb = k.encode() if type(k) is str else _tb(k)
            vb = v.encode() if type(v) is str else \
                v if type(v) in (bytes, bytearray, memoryview) \
                else _tb(v, "value")
            if len(vb) >= _LARGE:
                large = True
            if not kb:
                raise _local("key must not be empty")
            if len(kb) > 0xFFFF:
                raise _local(f"key {len(kb)} > 65535 (u16 key_len)", 10)
            append((kb, vb))
            total += 8 + len(kb) + len(vb)
        if self._parts is not None or large:
            for kb, vb in items:
                self.set(kb, vb, quiet=quiet)
            return self
        self._thaw()
        off = self._len
        self._ensure(off + total)
        buf = self._buf
        pack = _HDR_PACK_INTO
        flag = 1 if quiet else 0
        max_key, max_val, max_frame = (self._max_key, self._max_val,
                                       self._max_frame)
        for kb, vb in items:
            klen, vlen = len(kb), len(vb)
            pack(buf, off, 0x03, flag, klen, klen + vlen)
            buf[off + 8:off + 8 + klen] = kb
            buf[off + 8 + klen:off + 8 + klen + vlen] = vb
            off += 8 + klen + vlen
            if klen > max_key:
                max_key = klen
            if vlen > max_val:
                max_val = vlen
            if klen + vlen > max_frame:
                max_frame = klen + vlen
        self._len = off
        self._max_key, self._max_val, self._max_frame = (max_key, max_val,
                                                         max_frame)
        n = len(items)
        if not n:
            return self
        self._expect.extend(b"\x01" * n)
        self._quiet.extend((b"\x01" if quiet else b"\x00") * n)
        if quiet:
            self._any_quiet = True
            self._need |= FEATURE["QUIET"]
        self._mutation = True
        self.ops.extend([_SHARED_OPS["set"]] * n)
        self.version += 1
        return self

    def incrs(self, keys, quiet=False):
        """Append INCR for every key in one pass."""
        if isinstance(keys, (str, bytes, bytearray)):
            raise _local("incrs keys must be a sequence of keys, not a string")
        keys = list(keys)
        kbs = [k.encode() if type(k) is str else _tb(k) for k in keys]
        for kb in kbs:
            if not kb:
                raise _local("key must not be empty")
            if len(kb) > 0xFFFF:
                raise _local(f"key {len(kb)} > 65535 (u16 key_len)", 10)
        if self._parts is not None:
            for kb in kbs:
                self.incr(kb, quiet=quiet)
            return self
        self._thaw()
        off = self._len
        total = 8 * len(kbs)
        for kb in kbs:
            total += len(kb)
        self._ensure(off + total)
        buf = self._buf
        pack = _HDR_PACK_INTO
        flag = 1 if quiet else 0
        max_key = self._max_key
        for kb in kbs:
            klen = len(kb)
            pack(buf, off, 0x05, flag, klen, klen)
            buf[off + 8:off + 8 + klen] = kb
            off += 8 + klen
            if klen > max_key:
                max_key = klen
        self._len = off
        self._max_key = max_key
        if max_key > self._max_frame:
            self._max_frame = max_key
        n = len(kbs)
        if not n:
            return self
        self._expect.extend(b"\x03" * n)
        self._quiet.extend((b"\x01" if quiet else b"\x00") * n)
        if quiet:
            self._any_quiet = True
            self._need |= FEATURE["QUIET"]
        self._mutation = True
        self.ops.extend([_SHARED_OPS["incr"]] * n)
        self.version += 1
        return self

    # -- plan materialization (used by _Base._plan) --
    def _payload(self):
        """(payload_bytes_or_parts_tuple, total_len). Parts stay borrowed."""
        if self._parts is not None:
            parts = tuple(self._parts)
            return parts, sum(len(p) for p in parts)
        if self._frozen is None:
            # One copy out of the TX buffer: the payload must survive
            # the builder being reset/extended while a send is queued.
            self._frozen = bytes(memoryview(self._buf)[:self._len])
        return self._frozen, len(self._frozen)


def _ssl_context(tls_ca=None, tls_cert=None, tls_key=None, tls_servername=None,
                 tls_insecure=False):
    ctx = ssl.create_default_context(cafile=tls_ca)
    if tls_insecure:
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
    if tls_cert:
        ctx.load_cert_chain(tls_cert, tls_key)
    return ctx


class _Base:
    __slots__ = ("host", "port", "timeout", "hello_timeout", "decode",
                 "features_required", "client_id", "client_name",
                 "auth_token", "allow_insecure_auth",
                 "auto_reconnect", "on_push", "on_gap", "use_tls", "_tls",
                 "hello", "protocol_version", "last_meta", "_subs",
                 "_seq_seen", "_push_cache", "_next_id", "_hot_get",
                 "_hot_set", "_hot_incr", "_hot_del", "_hot_pub",
                 "_prep_get", "_prep_incr", "_prep_del", "_lim_cache",
                 "_plan_fp", "_hot_mget", "_hot_mset", "max_pending",
                 "max_write_buffer", "__weakref__")

    def __init__(self, host="127.0.0.1", port=5555, *, addr=None, timeout=None,
                 hello_timeout=1.0, decode="bytes", features_required=0,
                 client_id=None, client_name=None, auth_token=None,
                 allow_insecure_auth=False,
                 auto_reconnect=False, on_push=None, on_gap=None,
                 tls_ca=None, tls_cert=None, tls_key=None,
                 tls_servername=None, tls_insecure=False, use_tls=False,
                 max_pending=16384, max_write_buffer=64 * 1024 * 1024):
        if addr:
            a = str(addr)
            if a.startswith("["):  # [ipv6]:port
                end = a.find("]")
                if end < 0 or a[end + 1:end + 2] != ":":
                    raise _local(f"addr must be [host]:port, got {addr!r}")
                host, p = a[1:end], a[end + 2:]
            else:
                host, _, p = a.rpartition(":")
                if not host or not p:
                    raise _local(f"addr must be host:port, got {addr!r}")
            try:
                port = int(p)
            except ValueError:
                raise _local(f"addr port must be an int, got {addr!r}") from None
        if not isinstance(host, str) or not host:
            raise _local(f"host must be a non-empty string, got {host!r}")
        if isinstance(port, bool) or not isinstance(port, int) \
                or not 1 <= port <= 65535:
            raise _local(f"port must be an int in [1, 65535], got {port!r}")
        _check_timeout(timeout)
        _check_timeout(hello_timeout, "hello_timeout")
        if hello_timeout is None:
            raise _local("hello_timeout must be a finite number > 0")
        for what, cap in (("max_pending", max_pending),
                          ("max_write_buffer", max_write_buffer)):
            if cap is not None and (isinstance(cap, bool)
                                    or not isinstance(cap, int)
                                    or cap < 1):
                raise _local(f"{what} must be None or an int >= 1")
        # Async backpressure caps, bounded by default like the JS
        # SDK (None = explicit unbounded opt-out): max_pending
        # bounds queued+inflight async op slots (pipeline/batch
        # sub-ops each count one), max_write_buffer bounds unsent
        # bytes under a stalled peer.
        self.max_pending = max_pending
        self.max_write_buffer = max_write_buffer
        if decode not in ("bytes", "utf8"):
            raise _local(f"decode must be 'bytes' or 'utf8', got {decode!r}")
        self.host, self.port = host, port
        self.timeout = timeout
        self.hello_timeout = hello_timeout
        self.decode = decode == "utf8"
        self.features_required = features_required
        self.client_id, self.client_name = client_id, client_name
        self.auth_token = auth_token
        self.allow_insecure_auth = allow_insecure_auth
        self.auto_reconnect = auto_reconnect
        self.on_push, self.on_gap = on_push, on_gap
        self.use_tls = use_tls or bool(tls_ca or tls_cert)
        self._tls = dict(tls_ca=tls_ca, tls_cert=tls_cert, tls_key=tls_key,
                         tls_servername=tls_servername,
                         tls_insecure=tls_insecure)
        self.hello = None
        self.protocol_version = 2
        self.last_meta = None
        self._subs = {}      # channel or "p:"+pattern -> set of handlers
        self._seq_seen = {}
        self._push_cache = None  # [chan_bytes, epoch, seq, chan, handlers]
        # Mutable list: seq updates in place per push, no tuple rebuild.
        # Invalidated (None) on every subscribe/unsubscribe change.
        self._next_id = 1
        # Prepared-frame cache: last key/value per hot op.
        self._hot_get = (None, None)
        self._hot_set = (None, None, None)
        self._hot_incr = (None, None)
        self._hot_del = (None, None)
        self._hot_pub = (None, None, None)
        # Prepared-frame caches for varying keys (bounded; cleared whole
        # at the cap rather than LRU bookkeeping on the hot path).
        self._prep_get = {}
        self._prep_incr = {}
        self._prep_del = {}
        self._lim_cache = None
        self._plan_fp = None
        self._hot_mget = None  # (keys snapshot tuple, frame bytes)
        self._hot_mset = None  # (pairs snapshot tuple, frame bytes)

    @property
    def _lim(self):
        # Cached: limits change only at HELLO, and hot paths read
        # them per op -- rebuilding the dict each time was pure alloc.
        lim = self._lim_cache
        if lim is None:
            h = self.hello
            if h:
                lim = {"max_key": h["max_key"],
                       "max_value_to_server": h["max_value_to_server"],
                       "max_frame_body_to_server":
                           h["max_frame_body_to_server"],
                       "max_push_payload": h["max_push_payload"]}
            else:
                lim = {"max_key": 1024,
                       "max_value_to_server": MAX_VALUE,
                       "max_frame_body_to_server": MAX_FRAME,
                       "max_push_payload": MAX_PUSH}
            self._lim_cache = lim
        return lim

    def _hello_frame(self):
        return encode_hello_request(
            features_required=self.features_required,
            client_id=self.client_id, client_name=self.client_name)

    def _check_hello(self, frame):
        if frame.type == REPLY["ERROR"]:
            raise parse_error_body(frame.body, frame.ext)
        if frame.type != REPLY["OK"]:
            raise _proto(f"HELLO reply type {frame.type}")
        self.hello = decode_hello_reply(frame.body)
        self._lim_cache = None
        self._plan_fp = None
        # Negotiated limits may have tightened on reconnect: a
        # prepared frame built under the old limits must not ride
        # past the new max_key/max_value checks.
        self._hot_get = self._hot_incr = self._hot_del = (None, None)
        self._hot_set = self._hot_pub = (None, None, None)
        self._prep_get.clear()
        self._prep_incr.clear()
        self._prep_del.clear()
        self._hot_mget = self._hot_mset = None
        self._push_cache = None
        if self.hello["proto"] != 2:
            raise BeatV2Error("version",
                              f"beat v2: server selected proto "
                              f"{self.hello['proto']}", 4)

    def _route_push(self, frame):
        return self._route_push_at(frame.body, 0, len(frame.body))

    def _route_push_body(self, body):
        return self._route_push_at(body, 0, len(body))

    def _route_push_at(self, buf, off, end):
        """Route one PUSH body at buf[off:end] without copying it first.

        Fast lane: same channel, no pattern, same epoch as the last
        push -- channel/seq/epoch are read in place and only the
        payload is copied out (the receive buffer is reused). Any
        other shape falls back to parse_push_body. Handlers and
        on_push/on_gap run synchronously on the caller's thread/loop;
        a handler exception propagates to the reader.
        """
        cache = self._push_cache
        if cache is not None and end - off >= 4:
            clen = buf[off] | (buf[off + 1] << 8)
            pat = off + 2 + clen
            # Pattern length must be zero (direct subscription).
            if pat + 18 <= end and buf[pat] == 0 and buf[pat + 1] == 0 \
                    and buf[off + 2:pat] == cache[0]:
                seq, epoch = _QQ.unpack_from(buf, pat + 2)
                if epoch == cache[1]:
                    # One copy out of the reused RX buffer, not two:
                    # slice-then-bytes() copied the payload twice.
                    raw = buf[pat + 18:end]
                    if self.decode:
                        try:
                            message = raw.decode()
                        except (UnicodeDecodeError, AttributeError):
                            message = _utf8(raw, "PUSH message")
                    else:
                        message = raw if type(raw) is bytes else bytes(raw)
                    # Server GAP push (slow-consumer overflow):
                    # marker payload, on_gap only, never handlers.
                    gap_frame = raw[:10] == b"\x00beat-gap\x00"
                    gap = gap_frame or seq != cache[2] + 1
                    cache[2] = seq
                    msg = {"channel": cache[3], "pattern": None,
                           "seq": seq, "epoch": epoch,
                           "message": message, "gap": gap}
                    if gap and self.on_gap:
                        self.on_gap(msg)
                    if gap_frame:
                        return msg
                    handlers = cache[4]
                    if handlers:
                        for h in handlers:
                            h(msg)
                    elif self.on_push:
                        self.on_push(msg)
                    return msg
        body = buf[off:end]
        msg = parse_push_body(body, self.decode)
        # The server sends one PUSH per matching subscription: a
        # pattern push belongs to pattern handlers only, a direct
        # push to direct handlers only. Delivering both copies to
        # both (the old shape) duplicated every message when a
        # direct and a pattern subscription shared a connection,
        # and the shared seq tracking flagged a false gap.
        seen_key = (msg["epoch"], msg["channel"], msg["pattern"])
        if len(self._seq_seen) > 4096:
            self._seq_seen.clear()  # bound growth across channels/epochs
        prev = self._seq_seen.get(seen_key)
        raw_msg = msg["message"]
        gap_frame = (raw_msg[:10] == b"\x00beat-gap\x00" if isinstance(raw_msg, (bytes, bytearray))
                     else raw_msg[:10] == "\x00beat-gap\x00")
        msg["gap"] = gap_frame or (prev is not None and msg["seq"] != prev + 1)
        self._seq_seen[seen_key] = msg["seq"]
        if msg["gap"] and self.on_gap:
            self.on_gap(msg)
        if gap_frame:
            return msg
        delivered = False
        if msg["pattern"]:
            handlers = self._subs.get("p:" + msg["pattern"], ())
            for h in list(handlers):
                h(msg)
                delivered = True
        else:
            handlers = self._subs.get(msg["channel"], ())
            for h in list(handlers):
                h(msg)
                delivered = True
            if cache is not None:
                self._seq_seen[(cache[1], cache[3], None)] = cache[2]
            self._push_cache = [msg["channel"].encode(), msg["epoch"],
                                msg["seq"], msg["channel"],
                                tuple(handlers)]
        if not delivered and self.on_push:
            self.on_push(msg)
        return msg

    def _remove_sub_handler(self, key, handler):
        """Drop one handler; return what to tell the server:
        None (other handlers remain, or a pattern sub -- the wire
        has no selective pattern unsubscribe and an empty-key
        UNSUBSCRIBE would kill direct subs too), ("channel", name)
        for the last direct handler, or ("all", None) when nothing
        remains at all."""
        self._push_cache = None
        handlers = self._subs.get(key)
        if handlers is not None:
            handlers.discard(handler)
            if handlers:
                return None
            del self._subs[key]
        if key.startswith("p:"):
            return ("all", None) if not self._subs else None
        return ("channel", key)

    def next_correlation_id(self):
        self._next_id = (self._next_id + 1) & 0xFFFFFFFF or 1
        return self._next_id

    @staticmethod
    def _hot_hit(cached_key, key, cached_val=None, value=None,
                 check_val=False):
        """Hot-frame cache hit test. Equality alone is not enough:
        set(1, "x") then set(True, "x") would reuse the key=b"1"
        frame, and a mutated bytearray value would reuse the frame
        built from its old contents."""
        if cached_key is not key:
            if type(cached_key) is not type(key) or cached_key != key:
                return False
        if type(key) in (bytearray, memoryview):
            return False
        if check_val:
            if cached_val is not value and \
                    (type(cached_val) is not type(value)
                     or cached_val != value):
                return False
            if type(value) in (bytearray, memoryview):
                return False
        return True

    def _prepared(self, cache, opcode, key):
        """Prepared frame for a key-only op, cached by key bytes."""
        kb = key if type(key) is bytes else _tb(key)
        frame = cache.get(kb)
        if frame is None:
            if not kb:
                raise _local("key must not be empty")
            if len(kb) > self._lim["max_key"]:
                raise _local(f"key {len(kb)} > max_key "
                             f"{self._lim['max_key']}", 10)
            frame = _fast_frame(opcode, kb)
            if len(cache) >= 2048:
                cache.clear()
            cache[kb] = frame
        return frame

    def _check_set(self, kb, vb):
        lim = self._lim
        if not kb:
            raise _local("key must not be empty")
        if len(kb) > lim["max_key"]:
            raise _local(f"key {len(kb)} > max_key {lim['max_key']}", 10)
        if len(vb) > lim["max_value_to_server"]:
            raise _local(f"value {len(vb)} > max_value "
                         f"{lim['max_value_to_server']}", 10)
        if len(kb) + len(vb) > lim["max_frame_body_to_server"]:
            raise _local("frame body exceeds max_frame_body_to_server", 10)

    def _check_pub(self, cb, mb):
        lim = self._lim
        if not cb:
            raise _local("channel must not be empty")
        if len(cb) > lim["max_key"]:
            raise _local(f"channel {len(cb)} > max_key {lim['max_key']}",
                         10)
        if len(mb) > lim["max_push_payload"]:
            raise _local(f"publish payload {len(mb)} > max_push_payload "
                         f"{lim['max_push_payload']}", 10)
        if len(cb) + len(mb) > lim["max_frame_body_to_server"]:
            raise _local("frame body exceeds max_frame_body_to_server", 10)

    def _hot_set_frame(self, key, value, quiet=False):
        """SET frame without the encode_op dict walk (same validation).

        Values >= 8KiB return (head, value) sendmsg parts so the value
        is borrowed, not copied into a joined frame. The returned
        frame/parts are owned by the caller; a borrowed bytearray
        value must not be mutated until the send completes.
        """
        kb = key if type(key) is bytes else _tb(key)
        vb = value if type(value) in (bytes, bytearray, memoryview) \
            else _tb(value, "value")
        self._check_set(kb, vb)
        if len(vb) >= _LARGE:
            head = bytearray(8 + len(kb))
            _HDR_PACK_INTO(head, 0, OP["SET"], 1 if quiet else 0,
                           len(kb), len(kb) + len(vb))
            head[8:] = kb
            return (bytes(head), vb)
        return _fast_frame(OP["SET"], kb, vb, quiet)

    def _hot_pub_frame(self, channel, message, quiet=False):
        """PUBLISH frame, inline twin of _hot_set_frame validation."""
        cb = channel if type(channel) is bytes else _tb(channel, "channel")
        mb = message if type(message) in (bytes, bytearray, memoryview) \
            else _tb(message, "message")
        self._check_pub(cb, mb)
        if len(mb) >= _LARGE:
            head = bytearray(8 + len(cb))
            _HDR_PACK_INTO(head, 0, OP["PUBLISH"], 1 if quiet else 0,
                           len(cb), len(cb) + len(mb))
            head[8:] = cb
            return (bytes(head), mb)
        return _fast_frame(OP["PUBLISH"], cb, mb, quiet)

    def _mget_frame(self, keys):
        """MGET frame: interleaved length-prefix/key parts joined in
        one C memcpy (no per-key concat allocation; measured ~28%
        cheaper than prefix+key pieces at 100 keys). A single-entry
        prepared cache covers the repeated-same-key-set shape: the
        snapshot tuple compare is a C loop, and equality at call
        time means the cached frame encodes exactly these keys
        (a mutated bytearray that no longer equals the snapshot
        misses). Cleared whenever HELLO renegotiates limits."""
        if not self.hello["features"] & FEATURE["MGET_MSET"]:
            raise BeatV2Error("server", "beat v2: MGET not negotiated", 5)
        if isinstance(keys, (str, bytes, bytearray)):
            raise _local("mget keys must be a sequence of keys, not a string")
        if type(keys) not in (list, tuple):
            keys = list(keys)
        if not 1 <= len(keys) <= 10000:
            raise _local("mget count must be 1..10000")
        hot = self._hot_mget
        if hot is not None and tuple(keys) == hot[0]:
            return hot[1]
        max_key = self._lim["max_key"]
        parts = [None]          # count placeholder, filled after loop
        append = parts.append
        body = 4
        n = 0
        cacheable = True
        for k in keys:
            kb = k.encode() if type(k) is str else \
                k if type(k) is bytes else _tb(k)
            if type(k) not in (str, bytes):
                cacheable = False
            klen = len(kb)
            if not klen or klen > max_key:
                raise _local("key empty or over max_key", 10)
            append(_U16_PRE[klen] if klen < 256 else _U16.pack(klen))
            append(kb)
            body += 2 + klen
            n += 1
        if body > self._lim["max_frame_body_to_server"]:
            raise _local("frame body exceeds max_frame_body_to_server", 10)
        parts[0] = _U32_PRE[n] if n < 256 else _U32.pack(n)
        frame = _HDR_PACK(OP["MGET"], 0, 0, body) + b"".join(parts)
        if cacheable:
            self._hot_mget = (tuple(keys), frame)
        return frame

    def _mset_frame(self, pairs):
        """MSET frame: parts join for small values (measured ~3x the
        per-byte bytearray build at 100 pairs); sendmsg parts with
        values borrowed when any value is >= 8KiB."""
        if not self.hello["features"] & FEATURE["MGET_MSET"]:
            raise BeatV2Error("server", "beat v2: MSET not negotiated", 5)
        if isinstance(pairs, dict):
            pairs = list(pairs.items())
        elif isinstance(pairs, (str, bytes, bytearray)):
            raise _local("mset pairs must be a sequence of (key, value)")
        elif type(pairs) not in (list, tuple):
            pairs = list(pairs)
        if not 1 <= len(pairs) <= 10000:
            raise _local("mset count must be 1..10000")
        hot = self._hot_mset
        if hot is not None and tuple(pairs) == hot[0]:
            return hot[1]
        lim = self._lim
        max_key, max_val = lim["max_key"], lim["max_value_to_server"]
        parts = [None]          # count placeholder, filled after loop
        append = parts.append
        body = 4
        n = 0
        large = False
        cacheable = True
        for pair in pairs:
            if not isinstance(pair, (tuple, list)) or len(pair) != 2:
                raise _local("mset pairs must be (key, value) pairs")
            k, v = pair
            kb = k.encode() if type(k) is str else \
                k if type(k) is bytes else _tb(k)
            vb = v.encode() if type(v) is str else \
                v if type(v) in (bytes, bytearray, memoryview) \
                else _tb(v, "value")
            if type(k) not in (str, bytes) or type(v) not in (str, bytes):
                cacheable = False
            klen, vlen = len(kb), len(vb)
            if not klen or klen > max_key:
                raise _local("key empty or over max_key", 10)
            if vlen > max_val:
                raise _local("value exceeds max_value_to_server", 10)
            if vlen >= _LARGE:
                large = True
            # Interleaved parts, joined once below (large values are
            # re-split into borrowed parts after the join decision).
            append(_U16_PRE[klen] if klen < 256 else _U16.pack(klen))
            append(kb)
            append(_U32_PRE[vlen] if vlen < 256 else _U32.pack(vlen))
            append(vb)
            body += 2 + klen + 4 + vlen
            n += 1
        if body > lim["max_frame_body_to_server"]:
            raise _local("frame body exceeds max_frame_body_to_server", 10)
        parts[0] = _U32_PRE[n] if n < 256 else _U32.pack(n)
        head = _HDR_PACK(OP["MSET"], 0, 0, body)
        if not large:
            frame = head + b"".join(parts)
            if cacheable:
                self._hot_mset = (tuple(pairs), frame)
            return frame
        # Borrow large values: coalesce the small pieces around each
        # one so sendmsg sees O(large values) iovecs, not O(pairs).
        out = [head]
        small = []
        for part in parts:
            if len(part) >= _LARGE:
                if small:
                    out.append(b"".join(small))
                    small = []
                out.append(part)
            else:
                small.append(part)
        if small:
            out.append(b"".join(small))
        return tuple(out)

    def _plan(self, ops, batch_opts=None, borrow=False):
        """Prepared pipeline/batch plan, cached on BatchV2 by version:
        (payload, slot_indices, expect_codes, quiet_mask, mutation, n).
        payload is bytes, or a tuple of sendmsg parts when a large arg
        is borrowed zero-copy. BatchV2 ops arrive pre-encoded in one
        buffer, so planning is O(1) checks, not a re-encode walk."""
        is_batch = isinstance(ops, BatchV2)
        cache_attr = "_batch_cache" if batch_opts is not None else "_cache"
        if is_batch:
            # The cached plan was validated against one connection's
            # negotiated features/limits; reusing the batch on a
            # connection with tighter limits must revalidate.
            fingerprint = self._plan_fp
            if fingerprint is None:
                hello0, lim0 = self.hello, self._lim
                fingerprint = (hello0["features"], lim0["max_key"],
                               lim0["max_value_to_server"],
                               lim0["max_push_payload"],
                               lim0["max_frame_body_to_server"])
                self._plan_fp = fingerprint
            cached = getattr(ops, cache_attr)
            if cached and cached[0] == ops.version \
                    and cached[1] == fingerprint:
                if not borrow:
                    plan = cached[2]
                    payload = plan[0]
                    # A borrow-populated cache holds a memoryview
                    # into the builder buffer; a queued (async) send
                    # needs the frozen payload instead.
                    if type(payload) is memoryview:
                        frozen, _t = ops._payload()
                        return (frozen,) + plan[1:]
                    if type(payload) is tuple and len(payload) == 2 \
                            and type(payload[1]) is memoryview:
                        frozen, _t = ops._payload()
                        return ((payload[0], frozen),) + plan[1:]
                    return plan
                # Borrowed payload cannot be cached (view into the
                # builder buffer), but slots/expect/quiet/mutation
                # and the limit validation behind them can: only
                # the payload view (and BATCH head) is rebuilt.
                if batch_opts is None:
                    if ops._parts is None:
                        payload = memoryview(ops._buf)[:ops._len]
                    else:
                        payload, _total = ops._payload()
                    _p, slots, expect, quiet, mutation, n = cached[2]
                    return (payload, slots, expect, quiet, mutation, n)
                if not batch_opts or not any(batch_opts.get(k) for k in
                           ("id", "durability", "deadline_ms",
                            "idempotency_key", "trace_id")):
                    if ops._parts is None:
                        payload = memoryview(ops._buf)[:ops._len]
                        total = ops._len
                    else:
                        payload, total = ops._payload()
                    if total + 0 > self._lim["max_frame_body_to_server"]:
                        raise _local("BATCH envelope body exceeds "
                                     "max_frame_body_to_server", 10)
                    head = bytearray(8)
                    _HDR_PACK_INTO(head, 0, OP["BATCH"], FLAG["BATCH"],
                                   0, total)
                    _p, slots, expect, quiet, mutation, n = cached[2]
                    return ((bytes(head), payload), slots, expect,
                            quiet, mutation, n)
            # borrow=True (sync pipeline/batch only): the caller
            # sends before returning, so the payload may view the
            # builder TX buffer directly -- no frozen copy. Such a
            # plan is never cached: the view dies on reset/extend.
            hello, lim = self.hello, self._lim
            missing = ops._need & ~hello["features"]
            if missing:
                raise BeatV2Error("server",
                                  "beat v2: FEATURE not negotiated", 5,
                                  "NOT_EXECUTED", False,
                                  {"missing_features": missing})
            if ops._max_key > lim["max_key"]:
                raise _local(f"key {ops._max_key} > max_key "
                             f"{lim['max_key']}", 10)
            if ops._max_val > lim["max_value_to_server"]:
                raise _local("value exceeds max_value_to_server", 10)
            if ops._max_pub > lim["max_push_payload"]:
                raise _local("publish payload exceeds max_push_payload", 10)
            if ops._max_frame > lim["max_frame_body_to_server"]:
                raise _local("frame body exceeds "
                             "max_frame_body_to_server", 10)
            if batch_opts is not None:
                for d in ops.ops:
                    if d["name"].lower() in ("hello", "quit", "subscribe",
                                             "psubscribe", "unsubscribe",
                                             "auth", "batch"):
                        raise _local(f"{d['name']} illegal inside BATCH "
                                     "(spec 9A)")
            if borrow and ops._parts is None:
                payload = memoryview(ops._buf)[:ops._len]
                total = ops._len
            else:
                payload, total = ops._payload()
            n = len(ops.ops)
            quiet_b = bytes(ops._quiet)
            slots = tuple(i for i in range(n) if not quiet_b[i])
            plan_payload = payload
            if batch_opts is not None:
                ext = build_ext(batch_opts.get("durability"),
                                batch_opts.get("deadline_ms"),
                                batch_opts.get("idempotency_key"),
                                batch_opts.get("trace_id"))
                flags = FLAG["BATCH"] | (FLAG["HAS_EXT"] if ext else 0) | \
                    (FLAG["HAS_ID"] if batch_opts.get("id") is not None
                     else 0)
                head = bytearray(8 + (4 if flags & FLAG["HAS_ID"] else 0)
                                 + len(ext or b""))
                _HDR_PACK_INTO(head, 0, OP["BATCH"], flags, 0,
                               len(ext or b"") + total)
                pos = 8
                if flags & FLAG["HAS_ID"]:
                    _U32.pack_into(head, pos, batch_opts["id"] & 0xFFFFFFFF)
                    pos += 4
                if ext:
                    head[pos:] = ext
                if len(ext or b"") + total > \
                        lim["max_frame_body_to_server"]:
                    raise _local("BATCH envelope body exceeds "
                                 "max_frame_body_to_server", 10)
                plan_payload = (bytes(head),) + \
                    (payload if type(payload) is tuple else (payload,))
            plan = (plan_payload, slots, bytes(ops._expect),
                    quiet_b if ops._any_quiet else None,
                    ops._mutation, n)
            if batch_opts is None or not batch_opts or not any(
                    batch_opts.get(k) for k in ("id", "durability",
                                                "deadline_ms",
                                                "idempotency_key",
                                                "trace_id")):
                # Cached even for borrow plans: reuse rebuilds the
                # payload view, never the cached payload itself.
                setattr(ops, cache_attr,
                        (ops.version, fingerprint, plan))
            return plan
        if isinstance(ops, (str, bytes, bytearray, dict)):
            raise _local("pipeline ops must be a BatchV2 or a sequence "
                         "of op dicts")
        lst = list(ops)
        frames = []
        for d in lst:
            feature_gate(d, self.hello["features"])
            if batch_opts is not None and isinstance(d.get("name"), str) \
                    and d["name"].lower() in (
                    "hello", "quit", "subscribe", "psubscribe",
                    "unsubscribe", "auth", "batch"):
                raise _local(f"{d['name']} illegal inside BATCH (spec 9A)")
            frames.append(encode_op(d, self._lim))
        if batch_opts is not None:
            ext = build_ext(batch_opts.get("durability"),
                            batch_opts.get("deadline_ms"),
                            batch_opts.get("idempotency_key"),
                            batch_opts.get("trace_id"))
            inner = b"".join(frames)
            if len(ext or b"") + len(inner) > \
                    self._lim["max_frame_body_to_server"]:
                raise _local("BATCH envelope body exceeds "
                             "max_frame_body_to_server", 10)
            payload = encode_frame(OP["BATCH"], None, inner,
                                   corr_id=batch_opts.get("id"), ext=ext,
                                   batch=True)
        else:
            payload = b"".join(frames)
        n = len(lst)
        expect = bytearray(n)
        quiet = bytearray(n)
        slots = []
        mutation = False
        any_quiet = False
        for i, d in enumerate(lst):
            _name = d["name"].lower() if isinstance(d.get("name"), str) \
                else d.get("name")
            expect[i] = _EXP[_EXPECT.get(_name, "any")]
            if _name in _WRITE or _name == "publish":
                mutation = True
            if (d.get("opts") or {}).get("quiet"):
                quiet[i] = 1
                any_quiet = True
            else:
                slots.append(i)
        return (payload, tuple(slots), bytes(expect),
                bytes(quiet) if any_quiet else None, mutation, n)

    def _collect_batch_lazy(self, body, off, end, slots, results,
                            next_idx):
        """Scan BATCH_REPLY sub-frames at body[off:end] into lazy
        results (borrowed by offset; body must outlive results)."""
        max_body = self.hello["max_frame_body"]
        slots_buf, offlen, types = (results._slots, results._offlen,
                                    results._types)
        u32_at = _u32_at
        n_slots = len(slots)
        while off < end:
            if end - off < 8:
                raise _proto("BATCH_REPLY sub-frames do not tile body")
            typ, flags = body[off], body[off + 1]
            if flags == 0 and typ <= 6 \
                    and not (body[off + 2] | body[off + 3]):
                # Plain sub-reply fast lane (the overwhelming shape).
                body_len = u32_at(body, off + 4)[0]
                if body_len > max_body:
                    raise _proto("reply body_len exceeds negotiated cap")
                total = 8 + body_len
                if off + total > end:
                    raise _proto("BATCH_REPLY sub-frames do not tile body")
                if next_idx >= n_slots:
                    raise _proto("more batch reply slots than sub-ops")
                i = slots[next_idx]
                next_idx += 1
                slots_buf[i] = body
                offlen[2 * i] = off + 8
                offlen[2 * i + 1] = body_len
                types[i] = typ
                off += total
                continue
            if typ in (9, 8) or typ > 9:
                raise _proto("nested BATCH_REPLY/PUSH inside batch")
            if flags & ~0x16 or flags & FLAG["MORE"]:
                raise _proto(f"reserved reply flag bits set (0x{flags:02x})")
            if body[off + 2] | body[off + 3]:
                raise _proto("reply key_len must be 0")
            body_len = u32_at(body, off + 4)[0]
            if body_len > max_body:
                raise _proto("reply body_len exceeds negotiated cap")
            total = 8 + (4 if flags & 2 else 0) + body_len
            if off + total > end:
                raise _proto("BATCH_REPLY sub-frames do not tile body")
            if next_idx >= len(slots):
                raise _proto("more batch reply slots than sub-ops")
            i = slots[next_idx]
            next_idx += 1
            p = off + 8 + (4 if flags & 2 else 0)
            ext = None
            if flags & 0x10:
                if body_len < 2:
                    raise _proto("HAS_EXT with body_len < 2")
                ext_len = body[p] | (body[p + 1] << 8)
                if ext_len < 2 or ext_len > body_len:
                    raise _proto("ext_len out of range")
                ext = parse_ext(body, p, ext_len)
                p += ext_len
            if typ == 7:
                if results._errs is None:
                    results._errs = [None] * len(results)
                results._errs[i] = parse_error_body(body[p:off + total], ext)
                types[i] = 7
            else:
                # LazyResults._put inlined: borrow body by offset.
                slots_buf[i] = body
                offlen[2 * i] = p
                offlen[2 * i + 1] = off + total - p
                types[i] = typ
            off += total
        return next_idx


# ------------------------------------------------------------- sync client
class Subscription:
    """Sync subscription: poll() / poll_many() / iterate.

    Messages are dicts (channel/pattern/seq/epoch/message/gap) in
    arrival order. poll_many is the bulk lane: one receive drains
    every complete push already buffered, with no per-message wakeup.
    Not thread-safe; poll from one thread (the client's thread).
    """

    __slots__ = ("_client", "channel", "pattern", "_queue", "closed",
                 "_handler", "dropped", "_max_queue")

    def __init__(self, client, channel, pattern, queue, max_queue=None):
        self._client, self.channel, self.pattern = client, channel, pattern
        self._queue = queue
        self.closed = False
        self.dropped = 0  # pushes dropped by the max_queue cap
        self._max_queue = max_queue

    def poll(self, timeout=None):
        """Next push message dict, or None on timeout."""
        _check_timeout(timeout, allow_zero=True)
        deadline = None if timeout is None else time.monotonic() + timeout
        while not self._queue:
            if self.closed:
                return None
            remain = None if deadline is None else deadline - time.monotonic()
            if remain is not None and remain <= 0:
                return None
            self._client._pump_guarded(remain)
        return self._queue.popleft()

    def poll_many(self, max_n=100, timeout=None):
        """Up to max_n pushes in one call: one pump drains every frame
        already in the recv buffer instead of a call per message.
        Returns fewer on timeout (possibly empty)."""
        _check_max_n(max_n)
        _check_timeout(timeout, allow_zero=True)
        if max_n < 1:
            return []
        deadline = None if timeout is None else time.monotonic() + timeout
        q = self._queue
        while len(q) < max_n and not self.closed:
            remain = None if deadline is None else deadline - time.monotonic()
            if remain is not None and remain <= 0:
                break
            before = len(q)
            # With messages already queued and no deadline, one
            # non-blocking drain is enough: waiting to fill max_n
            # would hang on an idle channel despite ready messages.
            self._client._pump_guarded(0 if remain is None and q else remain)
            if len(q) == before and (remain is not None or q):
                break
        if len(q) <= max_n:
            out = list(q)  # C drain, no per-message popleft
            q.clear()
            return out
        return [q.popleft() for _ in range(max_n)]

    def __iter__(self):
        while not self.closed:
            msg = self.poll()
            if msg is None:
                break
            yield msg

    def close(self):
        if self.closed:
            return
        self.closed = True
        self._client._unsubscribe_local(self.channel, self.pattern,
                                        self._handler)


class ClientV2(_Base):
    """Sync v2 client. One connection; not thread-safe (use PoolV2)."""

    __slots__ = ("_sock", "_buf", "_buf_off", "_closed", "_ever",
                 "_rbuf", "_rmv", "_rx", "_rx_mv", "_rx_start", "_rx_end",
                 "_tx", "_tx_mv", "_stash")

    def __init__(self, *a, **kw):
        super().__init__(*a, **kw)
        self._sock = None
        self._buf = bytearray()
        self._buf_off = 0
        self._closed = True
        self._ever = False
        self._stash = []  # non-push frames seen by _pump, in order
        # Pinned per-connection buffers stay small: at 10k pooled
        # connections every 64KiB here is 640MiB. _rbuf grows on
        # demand for a large single reply (see _fast_op) and shrinks
        # back; _rx grows only when a push frame splits.
        # 16KiB RX scratch + 16KiB pump buffer + 1KiB TX = 33KiB.
        self._rbuf = bytearray(16384)    # reused recv_into scratch (seq ops)
        self._rmv = memoryview(self._rbuf)
        # Cursor RX buffer for _pump (pubsub drain): recv_into at _rx_end,
        # parse from _rx_start, compact/grow only when a frame splits.
        self._rx = bytearray(16384)
        self._rx_mv = memoryview(self._rx)
        self._rx_start = 0
        self._rx_end = 0
        # Reused TX scratch for quiet frames (sent synchronously, so
        # borrowing it across calls cannot corrupt a queued send).
        self._tx = bytearray(1024)
        self._tx_mv = memoryview(self._tx)

    @property
    def closed(self):
        return self._closed

    @classmethod
    def connect(cls, *a, **kw):
        c = cls(*a, **kw)
        c._dial()
        return c

    def _dial(self):
        raw = socket.create_connection((self.host, self.port),
                                       timeout=self.timeout)
        raw.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        if self.use_tls:
            ctx = _ssl_context(**self._tls)
            raw = ctx.wrap_socket(raw, server_hostname=
                                  self._tls["tls_servername"] or self.host)
        self._sock = raw
        self._buf = bytearray()
        self._buf_off = 0
        self._rx_start = self._rx_end = 0
        self._stash = []
        try:
            self._hello_sync()
            self._closed = False
            self._ever = True
            if self.auth_token and self.hello["auth_required"]:
                self._auth()
            for key in list(self._subs):
                if key.startswith("p:"):
                    self._op({"name": "psubscribe", "pattern": key[2:]})
                else:
                    self._op({"name": "subscribe", "channel": key})
        except BaseException:
            self._closed = True
            try:
                raw.close()
            except OSError:
                pass
            self._sock = None
            raise

    def _hello_sync(self):
        self._sock.settimeout(self.hello_timeout)
        try:
            self._sock.sendall(self._hello_frame())
            while True:
                frame = decode_frame(self._buf, 0, MAX_FRAME) \
                    if len(self._buf) >= 8 else None
                if frame:
                    del self._buf[:frame.consumed]
                    break
                if self._buf and self._buf[0] in (0x2D, 0x2B):
                    raise BeatV2Error("version",
                                      "beat v2: server answered v1 text "
                                      "to HELLO", 4)
                chunk = self._sock.recv(65536)
                if not chunk:
                    raise BeatV2Error("version",
                                      "beat v2: connection closed during "
                                      "HELLO (server may be v1-only)", 4)
                self._buf += chunk
        except socket.timeout:
            raise BeatV2Error("timeout",
                              "beat v2: HELLO timeout (server may be "
                              "v1-only)", 4)
        finally:
            self._sock.settimeout(self.timeout)
        self._check_hello(frame)

    def _auth(self):
        if not self.use_tls and not self.allow_insecure_auth:
            raise BeatV2Error("forbidden",
                              "beat v2: refusing AUTH over plaintext "
                              "(spec 23)", 9)
        self._op({"name": "auth", "token": self.auth_token})

    def reconnect(self):
        subs = self._subs
        self._teardown()
        self._subs = subs
        self._dial()
        return self

    def _teardown(self):
        self._closed = True
        if self._sock:
            try:
                self._sock.close()
            except OSError:
                pass
            self._sock = None

    def close(self):
        if self._closed:
            return
        try:
            # Bounded: close() must not hang forever on a peer that
            # never answers QUIT when timeout=None.
            self._op({"name": "quit",
                      "opts": {"timeout": self.timeout or 1.0}})
        except BeatV2Error:
            pass
        finally:
            self._teardown()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    def _ensure(self):
        if not self._closed:
            return
        if self.auto_reconnect and self._ever:
            self.reconnect()
            return
        raise BeatV2Error("closed", "beat v2: client is closed")

    def _send(self, payload, mutation):
        """payload: bytes, or tuple of parts. Small parts are joined
        (one C memcpy + sendall beats building a sendmsg iovec array
        in Python, measured); large parts go gather-style via sendmsg
        so borrowed values are never copied."""
        try:
            if type(payload) is tuple:
                sock = self._sock
                # Few parts: sendmsg, no join copy (write_pipeline
                # payload+barrier, batch head+payload, head+large
                # value). Many small parts: join -- building an
                # iovec array in Python measured ~3x a C join+send
                # at 256 parts. TLS has no sendmsg.
                if self.use_tls or not hasattr(sock, "sendmsg") or \
                        len(payload) > 16:
                    sock.sendall(b"".join(payload))
                else:
                    # Drop empty parts first: sendmsg of a trailing
                    # empty part returns 0 forever, and the loop
                    # below would spin at 100% CPU (empty BATCH hit
                    # exactly this).
                    parts = [part for part in payload if len(part)]
                    while parts:
                        sent = sock.sendmsg(parts)
                        if sent == 0:
                            raise OSError("sendmsg made no progress")
                        while sent:
                            head = parts[0]
                            if sent >= len(head):
                                sent -= len(head)
                                parts.pop(0)
                            else:
                                parts[0] = memoryview(head)[sent:]
                                sent = 0
            else:
                self._sock.sendall(payload)
        except OSError as e:
            self._teardown()
            raise BeatV2Error(
                "io", f"beat v2: write failed: {e}",
                execution_state="MAYBE_COMMITTED" if mutation
                else "NOT_EXECUTED") from e

    def _send_tx(self, opcode, key, args, quiet=True):
        """Pack one frame into the reused TX buffer and send it now.

        Synchronous send, so the buffer may be overwritten by the next
        call; args must already be validated by the caller. Large
        args are the caller's sendmsg-parts case, not this lane.
        """
        total = 8 + len(key) + len(args)
        if total > len(self._tx):
            self._tx = bytearray(total)
            self._tx_mv = memoryview(self._tx)
        tx = self._tx
        _HDR_PACK_INTO(tx, 0, opcode, 1 if quiet else 0, len(key),
                       len(key) + len(args))
        tx[8:8 + len(key)] = key
        if args:
            tx[8 + len(key):total] = args
        self._send(self._tx_mv[:total], True)

    def _read_frame(self, mutation, deadline=None):
        if self._stash:
            raw = self._stash.pop(0)
            return decode_frame(raw, 0, self.hello["max_frame_body"])
        while True:
            if len(self._buf) - self._buf_off >= 8:
                try:
                    frame = decode_frame(self._buf, self._buf_off,
                                         self.hello["max_frame_body"])
                except BeatV2Error:
                    # Protocol desync: the stream cannot be trusted.
                    self._teardown()
                    raise
                if frame:
                    self._buf_off += frame.consumed
                    if self._buf_off == len(self._buf):
                        self._buf = bytearray()
                        self._buf_off = 0
                    elif self._buf_off > 65536:
                        del self._buf[:self._buf_off]
                        self._buf_off = 0
                    return frame
            if deadline is not None:
                remain = deadline - time.monotonic()
                if remain <= 0:
                    self._teardown()
                    raise BeatV2Error(
                        "timeout", "beat v2: operation timed out",
                        execution_state="MAYBE_COMMITTED" if mutation
                        else "NOT_EXECUTED")
                self._sock.settimeout(remain)
            try:
                n = self._sock.recv_into(self._rmv)
            except socket.timeout:
                self._teardown()
                raise BeatV2Error(
                    "timeout", "beat v2: operation timed out",
                    execution_state="MAYBE_COMMITTED" if mutation
                    else "NOT_EXECUTED")
            except OSError as e:
                self._teardown()
                raise BeatV2Error(
                    "io", f"beat v2: {e}",
                    execution_state="MAYBE_COMMITTED" if mutation
                    else "NOT_EXECUTED") from e
            finally:
                if deadline is not None and self._sock:
                    self._sock.settimeout(self.timeout)
            if not n:
                self._teardown()
                raise BeatV2Error(
                    "closed", "beat v2: connection closed",
                    execution_state="MAYBE_COMMITTED" if mutation
                    else "NOT_EXECUTED")
            if self._buf_off:
                del self._buf[:self._buf_off]
                self._buf_off = 0
            # recv_into + bytearray extend: no per-chunk bytes alloc
            # and no O(n^2) concat on a fragmented large frame.
            self._buf += self._rmv[:n]

    def _pump_guarded(self, timeout):
        try:
            self._pump(timeout)
        except UnicodeDecodeError:
            self._teardown()
            raise _proto("PUSH message is not valid UTF-8") from None
        except BaseException:
            # A handler raised mid-burst: frames already routed stay
            # routed (cursor advanced per frame in _pump), and the
            # unrouted remainder goes back to _buf so the stream
            # stays aligned for the next poll/op instead of being
            # re-delivered or lost.
            if not self._closed and self._rx_start < self._rx_end:
                self._buf = bytearray(
                    self._rx_mv[self._rx_start:self._rx_end])
                self._buf_off = 0
            self._rx_start = self._rx_end = 0
            raise

    def _pump(self, timeout):
        """Drain available pushes for up to timeout seconds.

        Cursor RX buffer: recv_into at _rx_end, frames parsed in place
        from _rx_start, compaction/growth only when a frame splits
        across receives. One receive per call; every complete push in
        it is routed before returning (batch drain, no per-message
        wakeup). A split frame stays buffered and the next call
        receives its remainder -- including when >= 8 bytes of it are
        already buffered. Leftover partial bytes are handed back to
        _buf so the general op path demultiplexes them in order.
        """
        if self._buf:
            leftover = self._buf[self._buf_off:]
            self._buf, self._buf_off = bytearray(), 0
            self._rx_compact(len(leftover))
            self._rx[self._rx_end:self._rx_end + len(leftover)] = leftover
            self._rx_end += len(leftover)
        max_body = self.hello["max_frame_body"] if self.hello else MAX_FRAME
        cache = self._push_cache
        decode = self.decode
        for attempt in (0, 1):
            buf, off, end = self._rx, self._rx_start, self._rx_end
            routed = False
            while end - off >= 8:
                flags = buf[off + 1]
                body_len = _u32_at(buf, off + 4)[0]
                if body_len > max_body:
                    self._teardown()
                    raise _proto("reply body_len exceeds negotiated cap")
                total = 8 + (4 if flags & 2 else 0) + body_len
                if end - off < total:
                    break
                typ = buf[off]
                p = off + 8 + (4 if flags & 2 else 0)
                if flags & ~0x16 or typ > 9 \
                        or (buf[off + 2] | buf[off + 3]):
                    self._teardown()
                    raise _proto("reserved reply flag bits / bad "
                                 "type / key_len set")
                if flags & 0x10:
                    if body_len < 2:
                        self._teardown()
                        raise _proto("HAS_EXT with body_len < 2")
                    ext_len = buf[p] | (buf[p + 1] << 8)
                    if ext_len < 2 or ext_len > body_len:
                        self._teardown()
                        raise _proto("ext_len out of range")
                    p += ext_len
                frame_end = off + total
                frame_start = off
                off = frame_end
                self._rx_start = off  # consumed even if a handler raises
                routed = True
                if typ != 8:
                    # A reply frame interleaved with pushes belongs
                    # to the op path: stash it in order instead of
                    # dropping it (dropping hangs that op forever).
                    if len(self._stash) >= 1024:
                        self._teardown()
                        raise _proto("unsolicited reply flood")
                    self._stash.append(bytes(buf[frame_start:frame_end]))
                    continue
                # PUSH fast lane inlined (same channel/epoch, no
                # pattern): NOTE keep in sync with _route_push_at,
                # which handles every other shape. Cache is refreshed
                # after handlers run: a handler may (un)subscribe.
                if cache is not None and frame_end - p >= 4:
                    clen = buf[p] | (buf[p + 1] << 8)
                    pat = p + 2 + clen
                    if pat + 18 <= frame_end and buf[pat] == 0 \
                            and buf[pat + 1] == 0 \
                            and buf[p + 2:pat] == cache[0]:
                        seq, epoch = _QQ.unpack_from(buf, pat + 2)
                        if epoch == cache[1]:
                            gap_frame = buf.startswith(
                                b"\x00beat-gap\x00", pat + 18)
                            gap = gap_frame or seq != cache[2] + 1
                            cache[2] = seq
                            msg = {"channel": cache[3], "pattern": None,
                                   "seq": seq, "epoch": epoch,
                                   "message": buf[pat + 18:frame_end]
                                   .decode() if decode else
                                   bytes(buf[pat + 18:frame_end]),
                                   "gap": gap}
                            if gap and self.on_gap:
                                self.on_gap(msg)
                            if not gap_frame:
                                handlers = cache[4]
                                if handlers:
                                    for h in handlers:
                                        h(msg)
                                elif self.on_push:
                                    self.on_push(msg)
                            cache = self._push_cache
                            continue
                self._route_push_at(buf, p, frame_end)
                cache = self._push_cache
            self._rx_start = off
            if routed or attempt:
                break
            # TLS: decrypted bytes may already sit in the SSL buffer
            # while select() on the raw fd reports nothing, and a
            # readable fd does not guarantee a full record -- bound
            # the recv by the poll timeout either way.
            pending_tls = self.use_tls and hasattr(self._sock, "pending") \
                and self._sock.pending() > 0
            if not pending_tls:
                r, _, _ = select.select([self._sock], [], [], timeout)
                if not r:
                    break
            self._rx_compact(16384)
            try:
                self._sock.settimeout(timeout)
                n = self._sock.recv_into(self._rx_mv[self._rx_end:])
            except socket.timeout:
                break
            except OSError as e:
                self._teardown()
                raise BeatV2Error("io", f"beat v2: {e}") from e
            finally:
                if self._sock:
                    self._sock.settimeout(self.timeout)
            if not n:
                self._teardown()
                raise BeatV2Error("closed", "beat v2: connection closed")
            self._rx_end += n
        if self._rx_start < self._rx_end:
            self._buf = bytearray(self._rx_mv[self._rx_start:self._rx_end])
            self._buf_off = 0
        self._rx_start = self._rx_end = 0
        if len(self._rx) > 262144:
            self._rx = bytearray(16384)
            self._rx_mv = memoryview(self._rx)

    def _rx_compact(self, need):
        """Make room for need more RX bytes: compact, else grow."""
        if self._rx_end + need <= len(self._rx):
            return
        start, end = self._rx_start, self._rx_end
        if end - start + need <= len(self._rx):
            self._rx[:end - start] = self._rx[start:end]
            self._rx_start, self._rx_end = 0, end - start
            return
        cap = max(len(self._rx) * 2, end - start + need)
        new = bytearray(cap)
        new[:end - start] = self._rx[start:end]
        self._rx, self._rx_mv = new, memoryview(new)
        self._rx_start, self._rx_end = 0, end - start

    def _op(self, d):
        self._ensure()
        opts = d.get("opts") or {}
        _check_opts(opts)
        feature_gate(d, self.hello["features"])
        frame = encode_op(d, self._lim)
        _name = d["name"].lower() if isinstance(d.get("name"), str) \
            else d.get("name")
        mutation = _name in _WRITE or _name == "publish"
        self._send(frame, mutation)
        if opts.get("quiet"):
            return None
        deadline = None
        t = opts.get("timeout", self.timeout)
        if t:
            deadline = time.monotonic() + t
        while True:
            reply = self._read_frame(mutation, deadline)
            if reply.type == 8:  # PUSH
                self._route_push(reply)
                continue
            break
        self.last_meta = reply.ext
        if reply.type == 7:  # ERROR
            raise parse_error_body(reply.body, reply.ext)
        try:
            value = _convert_at(
                _EXP[_EXPECT.get(d["name"].lower(), "any")], reply.type,
                reply.body, 0, len(reply.body), self.decode)
        except BeatV2Error:
            self._teardown()
            raise
        if opts.get("meta"):
            return {"value": value, "ext": reply.ext, "id": reply.id}
        return value

    def _fast_op(self, frame, expect_code, mutation):
        """Hot sync op: prepared frame, recv_into a reused buffer,
        flattened inline reply parse. Push/partial/ext/error replies
        fall back to the general frame reader."""
        sock = self._sock
        if type(frame) is tuple:
            self._send(frame, mutation)
        else:
            try:
                # One send() for the common whole-frame case; sendall
                # only for the (rare, backpressured) remainder.
                sent = sock.send(frame)
                if sent < len(frame):
                    sock.sendall(memoryview(frame)[sent:])
            except OSError as e:
                self._teardown()
                raise BeatV2Error(
                    "io", f"beat v2: write failed: {e}",
                    execution_state="MAYBE_COMMITTED" if mutation
                    else "NOT_EXECUTED") from e
        if not self._buf and not self._stash:
            # Zero-alloc lane: one recv_into, parse in place.
            try:
                n = sock.recv_into(self._rmv)
            except socket.timeout:
                self._teardown()
                raise BeatV2Error(
                    "timeout", "beat v2: operation timed out",
                    execution_state="MAYBE_COMMITTED" if mutation
                    else "NOT_EXECUTED")
            except OSError as e:
                self._teardown()
                raise BeatV2Error(
                    "io", f"beat v2: {e}",
                    execution_state="MAYBE_COMMITTED" if mutation
                    else "NOT_EXECUTED") from e
            if not n:
                self._teardown()
                raise BeatV2Error(
                    "closed", "beat v2: connection closed",
                    execution_state="MAYBE_COMMITTED" if mutation
                    else "NOT_EXECUTED")
            buf = self._rbuf
            if n >= 8:
                typ, flags = buf[0], buf[1]
                body_len = _u32_at(buf, 4)[0]
                total = 8 + body_len
                if flags & ~0x10 == 0 and typ <= 6 \
                        and not (buf[2] | buf[3]) and n < total \
                        and body_len <= self.hello["max_frame_body"]:
                    # Large single reply (big value / wide MGET):
                    # grow the scratch to fit and recv the remainder
                    # in place instead of copying through _buf +
                    # _read_frame. recv is sized to the frame, so no
                    # pipelined bytes are swallowed.
                    if total > len(buf):
                        new = bytearray(total)
                        new[:n] = buf[:n]
                        buf = self._rbuf = new
                        self._rmv = memoryview(new)
                    mv = self._rmv
                    while n < total:
                        try:
                            got = sock.recv_into(mv[n:total])
                        except socket.timeout:
                            self._teardown()
                            raise BeatV2Error(
                                "timeout",
                                "beat v2: operation timed out",
                                execution_state="MAYBE_COMMITTED"
                                if mutation else "NOT_EXECUTED")
                        except OSError as e:
                            self._teardown()
                            raise BeatV2Error(
                                "io", f"beat v2: {e}",
                                execution_state="MAYBE_COMMITTED"
                                if mutation else "NOT_EXECUTED") from e
                        if not got:
                            self._teardown()
                            raise BeatV2Error(
                                "closed",
                                "beat v2: connection closed",
                                execution_state="MAYBE_COMMITTED"
                                if mutation else "NOT_EXECUTED")
                        n += got
                if flags & ~0x10 == 0 and typ <= 6 \
                        and not (buf[2] | buf[3]) and n >= total:
                    # HAS_EXT (durability-achieved on writes) skipped
                    # inline; ext itself is in last_meta only via the
                    # general path / meta=True ops.
                    body_off = 8
                    if flags & 0x10:
                        if body_len < 2:
                            self._teardown()
                            raise _proto("HAS_EXT with body_len < 2")
                        ext_len = buf[8] | (buf[9] << 8)
                        if ext_len < 2 or ext_len > body_len:
                            self._teardown()
                            raise _proto("ext_len out of range")
                        body_off += ext_len
                        body_len -= ext_len
                    if n > total:
                        self._buf = bytearray(buf[total:n])
                        self._buf_off = 0
                    self.last_meta = None
                    if expect_code == 1:
                        if typ != 0:
                            self._teardown()
                            raise _proto(f"expected OK, got type {typ}")
                        result = None
                    elif expect_code == 2:
                        if typ == 4:
                            result = None
                        elif typ != 1:
                            self._teardown()
                            raise _proto(
                                f"expected VALUE/NULL, got type {typ}")
                        else:
                            body = buf[body_off:total]
                            if self.decode:
                                try:
                                    result = body.decode()
                                except UnicodeDecodeError:
                                    self._teardown()
                                    raise _proto(
                                        "value is not valid UTF-8") \
                                        from None
                            else:
                                result = bytes(body)
                    elif expect_code == 3:
                        if typ != 2 or body_len != 8:
                            self._teardown()
                            raise _proto(
                                f"expected INT(8), got type {typ} "
                                f"len {body_len}")
                        result = _i64_at(buf, body_off)[0]
                    else:
                        try:
                            result = _convert_at(expect_code, typ, buf,
                                                 body_off, body_len,
                                                 self.decode)
                        except BeatV2Error:
                            self._teardown()
                            raise
                    if len(buf) > 262144:
                        # Do not pin a huge scratch after one big
                        # reply; the value is already copied out.
                        self._rbuf = bytearray(16384)
                        self._rmv = memoryview(self._rbuf)
                    return result
            self._buf = bytearray(buf[:n])
            self._buf_off = 0
        while True:
            reply = self._read_frame(mutation)
            if reply.type == 8:
                self._route_push(reply)
                continue
            break
        self.last_meta = reply.ext
        if reply.type == 7:
            raise parse_error_body(reply.body, reply.ext)
        try:
            return _convert_at(expect_code, reply.type, reply.body, 0,
                               len(reply.body), self.decode)
        except BeatV2Error:
            self._teardown()
            raise

    def _barrier_wait(self, timeout, mutation):
        """Wait for the barrier PING ack. Pushes route in place;
        a split/leftover frame falls back to the general reader
        with its bytes preserved in _buf (stream stays aligned)."""
        deadline = time.monotonic() + timeout \
            if timeout is not None else None
        max_body = self.hello["max_frame_body"]
        while True:
            if deadline is not None:
                remain = deadline - time.monotonic()
                if remain <= 0:
                    self._teardown()
                    raise BeatV2Error(
                        "timeout", "beat v2: operation timed out",
                        execution_state="MAYBE_COMMITTED" if mutation
                        else "NOT_EXECUTED")
                self._sock.settimeout(remain)
            try:
                n = self._sock.recv_into(self._rmv)
            except socket.timeout:
                self._teardown()
                raise BeatV2Error(
                    "timeout", "beat v2: operation timed out",
                    execution_state="MAYBE_COMMITTED" if mutation
                    else "NOT_EXECUTED")
            except OSError as e:
                self._teardown()
                raise BeatV2Error(
                    "io", f"beat v2: {e}",
                    execution_state="MAYBE_COMMITTED" if mutation
                    else "NOT_EXECUTED") from e
            finally:
                if deadline is not None and self._sock:
                    self._sock.settimeout(self.timeout)
            if not n:
                self._teardown()
                raise BeatV2Error(
                    "closed", "beat v2: connection closed",
                    execution_state="MAYBE_COMMITTED" if mutation
                    else "NOT_EXECUTED")
            buf, off = self._rbuf, 0
            while n - off >= 8:
                typ, flags = buf[off], buf[off + 1]
                body_len = _u32_at(buf, off + 4)[0]
                if body_len > max_body or typ > 9 \
                        or (buf[off + 2] | buf[off + 3]):
                    self._teardown()
                    raise _proto("bad barrier reply frame")
                total = 8 + (4 if flags & 2 else 0) + body_len
                if n - off < total:
                    break
                p = off + 8 + (4 if flags & 2 else 0)
                ext = None
                if flags & 0x10:
                    if body_len < 2:
                        self._teardown()
                        raise _proto("HAS_EXT with body_len < 2")
                    ext_len = buf[p] | (buf[p + 1] << 8)
                    if ext_len < 2 or ext_len > body_len:
                        self._teardown()
                        raise _proto("ext_len out of range")
                    ext = parse_ext(buf, p, ext_len)
                    p += ext_len
                frame_end = off + total
                off = frame_end
                if typ == 8:  # PUSH interleaved
                    self._route_push_at(buf, p, frame_end)
                    continue
                if off < n:
                    self._buf = bytearray(buf[off:n])
                    self._buf_off = 0
                if typ == 7:
                    raise parse_error_body(buf[p:frame_end], ext)
                return  # barrier ack
            if off < n:
                # Split frame tail: hand to the general reader.
                self._buf = bytearray(buf[off:n])
                self._buf_off = 0
                while True:
                    reply = self._read_frame(mutation, deadline)
                    if reply.type == 8:
                        self._route_push(reply)
                        continue
                    if reply.type == 7:
                        raise parse_error_body(reply.body, reply.ext)
                    return

    def pipeline(self, ops, timeout=None, barrier=False):
        """N frames, one gather-write, lazy per-op (ok, value|error)
        results. Replies land via recv_into one growing bytearray and
        are scanned by offset; lazy entries borrow it (no per-op copy).
        barrier=True appends a PING in the same write and waits its ack:
        with all-QUIET writes that ack proves every prior write was
        applied (or silently failed, per QUIET semantics) -- one RTT
        for the whole write batch instead of one per write."""
        self._ensure()
        _check_timeout(timeout)
        payload, slots, expect, quiet, mutation, n = \
            self._plan(ops, borrow=True)
        results = LazyResults(n, expect, quiet, self.decode,
                              borrow=bool(slots))
        if barrier:
            payload = (payload + (_PING_FRAME,)) \
                if type(payload) is tuple else (payload, _PING_FRAME)
        elif not slots:
            self._send(payload, mutation)
            return results
        self._send(payload, mutation)
        if barrier and not slots and not self._buf and not self._stash:
            # Barrier-only wait: one ack frame (plus any interleaved
            # pushes) scanned in the reused RX scratch -- no reply
            # buffer allocation for a single 8-byte frame.
            try:
                self._barrier_wait(timeout, mutation)
            except BeatV2Error as e:
                results._fail_all(e, include_quiet=True)
                raise
            return results
        deadline = time.monotonic() + timeout if timeout is not None \
            else None
        # Sized to the reply count: bytearray(n) zero-fills, and lazy
        # results borrow this buffer, so it cannot be reused across
        # pipelines -- allocate close to need, grow by doubling.
        buf = bytearray(min(65536, max(512, len(slots) * 32)))
        end = 0
        if self._buf:
            leftover = self._buf[self._buf_off:]
            if len(leftover) > len(buf):
                buf = bytearray(len(leftover) * 2)
            buf[:len(leftover)] = leftover
            end = len(leftover)
            self._buf, self._buf_off = bytearray(), 0
        off = 0
        next_idx = 0
        need = len(slots) + (1 if barrier else 0)
        got = 0
        max_body = self.hello["max_frame_body"]
        n_slots = len(slots)
        r_slots, r_offlen, r_types = (results._slots, results._offlen,
                                      results._types)
        try:
            u32_at = _u32_at
            while got < need:
                while end - off >= 8:
                    typ, flags = buf[off], buf[off + 1]
                    if flags == 0 and typ <= 6 \
                            and not (buf[off + 2] | buf[off + 3]) \
                            and next_idx < n_slots:
                        body_len = u32_at(buf, off + 4)[0]
                        if body_len > max_body:
                            raise _proto(
                                "reply body_len exceeds negotiated cap")
                        total = 8 + body_len
                        if end - off < total:
                            break
                        i = slots[next_idx]
                        next_idx += 1
                        r_slots[i] = buf
                        r_offlen[2 * i] = off + 8
                        r_offlen[2 * i + 1] = body_len
                        r_types[i] = typ
                        off += total
                        got += 1
                        if got >= need:
                            break
                        continue
                    body_len = u32_at(buf, off + 4)[0]
                    if body_len > max_body:
                        raise _proto("reply body_len exceeds negotiated cap")
                    total = 8 + (4 if flags & 2 else 0) + body_len
                    if end - off < total:
                        break
                    p = off + 8 + (4 if flags & 2 else 0)
                    ext = None
                    if flags & 0x10:
                        if body_len < 2:
                            raise _proto("HAS_EXT with body_len < 2")
                        ext_len = buf[p] | (buf[p + 1] << 8)
                        if ext_len < 2 or ext_len > body_len:
                            raise _proto("ext_len out of range")
                        ext = parse_ext(buf, p, ext_len)
                        p += ext_len
                    off += total
                    if typ == 8:  # PUSH interleaved, routed in place
                        self._route_push_at(buf, p, off)
                        continue
                    if flags & ~0x16 or typ > 9 \
                            or (buf[off - total + 2]
                                | buf[off - total + 3]):
                        raise _proto("reserved reply flag bits set")
                    got += 1
                    if next_idx < n_slots:
                        i = slots[next_idx]
                        next_idx += 1
                        if typ == 7:  # ERROR
                            if results._errs is None:
                                results._errs = [None] * n
                            results._errs[i] = parse_error_body(
                                buf[p:off], ext)
                            r_types[i] = 7
                        else:
                            # LazyResults._put inlined (borrow by offset).
                            r_slots[i] = buf
                            r_offlen[2 * i] = p
                            r_offlen[2 * i + 1] = off - p
                            r_types[i] = typ
                    elif typ == 7:
                        raise parse_error_body(buf[p:off], ext)
                    if got >= need:
                        break
                if got >= need:
                    break
                if end == len(buf):
                    buf.extend(b"\x00" * len(buf))
                if deadline is not None:
                    remain = deadline - time.monotonic()
                    if remain <= 0:
                        self._teardown()
                        raise BeatV2Error(
                            "timeout", "beat v2: operation timed out",
                            execution_state="MAYBE_COMMITTED" if mutation
                            else "NOT_EXECUTED")
                    self._sock.settimeout(remain)
                try:
                    nread = self._sock.recv_into(
                        memoryview(buf)[end:])
                except socket.timeout:
                    self._teardown()
                    raise BeatV2Error(
                        "timeout", "beat v2: operation timed out",
                        execution_state="MAYBE_COMMITTED" if mutation
                        else "NOT_EXECUTED")
                except OSError as e:
                    self._teardown()
                    raise BeatV2Error(
                        "io", f"beat v2: {e}",
                        execution_state="MAYBE_COMMITTED" if mutation
                        else "NOT_EXECUTED") from e
                finally:
                    if deadline is not None and self._sock:
                        self._sock.settimeout(self.timeout)
                if not nread:
                    self._teardown()
                    raise BeatV2Error(
                        "closed", "beat v2: connection closed",
                        execution_state="MAYBE_COMMITTED" if mutation
                        else "NOT_EXECUTED")
                end += nread
        except BeatV2Error as e:
            if e.kind == "protocol":
                # Desynced stream: do not hand the connection back
                # for the next op to misread.
                self._teardown()
            elif off < end:
                self._buf = bytearray(buf[off:end])
                self._buf_off = 0
            if barrier and got < need:
                # The barrier ack never arrived: QUIET writes are
                # unproven, so fail them and raise instead of
                # returning results that claim success.
                results._fail_all(e, include_quiet=True)
                raise
            results._fail_all(e)
            return results
        except BaseException:
            # Handler raised: keep the unprocessed remainder aligned.
            if not self._closed and off < end:
                self._buf = bytearray(buf[off:end])
                self._buf_off = 0
            raise
        if off < end:
            self._buf = bytearray(buf[off:end])
            self._buf_off = 0
        return results

    def write_pipeline(self, ops, timeout=None):
        """QUIET write batch + barrier ack in one write / one RTT.
        Build ops with quiet=True; the barrier PING ack proves the
        server applied (or silently rejected) every write before it."""
        return self.pipeline(ops, timeout=timeout, barrier=True)

    def batch(self, ops, timeout=None, **opts):
        """BATCH envelope (9A): one frame, one WAL barrier, NOT atomic."""
        self._ensure()
        _check_timeout(timeout)
        _check_opts(opts)
        if not self.hello["features"] & FEATURE["BATCH"]:
            raise BeatV2Error("server", "beat v2: BATCH not negotiated", 5)
        lst = ops.ops if isinstance(ops, BatchV2) else list(ops)
        if len(lst) > (self.hello["max_batch_ops"] or 10000):
            raise _local(f"batch {len(lst)} > max_batch_ops", 10)
        if opts.get("idempotency_key") is not None:
            raise _local("idempotency_key on outer BATCH invalid "
                         "(per-sub-op only, spec 14)")
        payload, slots, expect, quiet, mutation, n = \
            self._plan(ops, opts, borrow=True)
        results = LazyResults(n, expect, quiet, self.decode,
                              borrow=bool(slots))
        self._send(payload, mutation)
        # Cursor recv_into buffer (lazy results borrow it by offset):
        # no decode_frame body copy per BATCH_REPLY chunk.
        buf = bytearray(min(65536, max(512, len(slots) * 32)))
        end = 0
        if self._buf:
            leftover = self._buf[self._buf_off:]
            if len(leftover) > len(buf):
                buf = bytearray(len(leftover) * 2)
            buf[:len(leftover)] = leftover
            end = len(leftover)
            self._buf, self._buf_off = bytearray(), 0
        off = 0
        next_idx = 0
        max_body = self.hello["max_frame_body"]
        done = False
        deadline = time.monotonic() + timeout if timeout is not None \
            else None
        try:
            while not done:
                while end - off >= 8:
                    typ, flags = buf[off], buf[off + 1]
                    body_len = _u32_at(buf, off + 4)[0]
                    if body_len > max_body:
                        raise _proto("reply body_len exceeds negotiated cap")
                    total = 8 + (4 if flags & 2 else 0) + body_len
                    if end - off < total:
                        break
                    p = off + 8 + (4 if flags & 2 else 0)
                    ext = None
                    if flags & 0x10:
                        if body_len < 2:
                            raise _proto("HAS_EXT with body_len < 2")
                        ext_len = buf[p] | (buf[p + 1] << 8)
                        if ext_len < 2 or ext_len > body_len:
                            raise _proto("ext_len out of range")
                        ext = parse_ext(buf, p, ext_len)
                        p += ext_len
                    frame_end = off + total
                    off = frame_end
                    if typ == 8:  # PUSH interleaved
                        self._route_push_at(buf, p, frame_end)
                        continue
                    if flags & ~0x16 or typ > 9 \
                            or (buf[frame_end - total + 2]
                                | buf[frame_end - total + 3]):
                        raise _proto("reserved reply flag bits set")
                    if typ == 7:
                        raise parse_error_body(buf[p:frame_end], ext)
                    if typ != 9:  # BATCH_REPLY
                        raise _proto(f"expected BATCH_REPLY, got type {typ}")
                    self.last_meta = ext
                    next_idx = self._collect_batch_lazy(
                        buf, p, frame_end, slots, results, next_idx)
                    if not flags & FLAG["MORE"]:
                        done = True
                        break
                if done:
                    break
                if end == len(buf):
                    buf.extend(b"\x00" * len(buf))
                if deadline is not None:
                    remain = deadline - time.monotonic()
                    if remain <= 0:
                        self._teardown()
                        raise BeatV2Error(
                            "timeout", "beat v2: operation timed out",
                            execution_state="MAYBE_COMMITTED" if mutation
                            else "NOT_EXECUTED")
                    self._sock.settimeout(remain)
                try:
                    nread = self._sock.recv_into(memoryview(buf)[end:])
                except socket.timeout:
                    self._teardown()
                    raise BeatV2Error(
                        "timeout", "beat v2: operation timed out",
                        execution_state="MAYBE_COMMITTED" if mutation
                        else "NOT_EXECUTED")
                except OSError as e:
                    self._teardown()
                    raise BeatV2Error(
                        "io", f"beat v2: {e}",
                        execution_state="MAYBE_COMMITTED" if mutation
                        else "NOT_EXECUTED") from e
                finally:
                    if deadline is not None and self._sock:
                        self._sock.settimeout(self.timeout)
                if not nread:
                    self._teardown()
                    raise BeatV2Error(
                        "closed", "beat v2: connection closed",
                        execution_state="MAYBE_COMMITTED" if mutation
                        else "NOT_EXECUTED")
                end += nread
        except BaseException as e:
            if isinstance(e, BeatV2Error) and e.kind == "protocol":
                self._teardown()
            elif off < end:
                self._buf = bytearray(buf[off:end])
                self._buf_off = 0
            raise
        if off < end:
            self._buf = bytearray(buf[off:end])
            self._buf_off = 0
        if next_idx != len(slots):
            raise _proto(f"batch reply slots {next_idx} != sub-ops "
                         f"{len(slots)}")
        if opts.get("meta"):
            return {"value": results, "ext": self.last_meta}
        return results

    # public ops ---------------------------------------------------------
    def ping(self, payload=None, **opts):
        return self._op({"name": "ping", "payload": payload, "opts": opts})

    def get(self, key, **opts):
        if not opts and not self._closed:
            k, frame = self._hot_get
            if frame is not None and ((k is key
                                       and type(key) in (str, bytes))
                                      or self._hot_hit(k, key)):
                return self._fast_op(frame, 2, False)
            frame = self._prepared(self._prep_get, OP["GET"], key)
            self._hot_get = (key, frame)
            return self._fast_op(frame, 2, False)
        return self._op({"name": "get", "key": key, "opts": opts})

    def get_string(self, key, **opts):
        v = self.get(key, **opts)
        if v is None or isinstance(v, str):
            return v
        return _utf8(v)

    def set(self, key, value, **opts):
        if not opts and not self._closed:
            k, v, frame = self._hot_set
            if frame is not None and ((k is key and v is value
                                       and type(key) in (str, bytes)
                                       and type(value) in (str, bytes))
                                      or self._hot_hit(k, key, v, value,
                                                       True)):
                return self._fast_op(frame, 1, True)
            frame = self._hot_set_frame(key, value)
            self._hot_set = (key, value, frame)
            return self._fast_op(frame, 1, True)
        return self._op({"name": "set", "key": key, "value": value, "opts": opts})

    def delete(self, key, **opts):
        if not opts and not self._closed:
            k, frame = self._hot_del
            if frame is not None and self._hot_hit(k, key):
                return self._fast_op(frame, 3, True)
            frame = self._prepared(self._prep_del, OP["DEL"], key)
            self._hot_del = (key, frame)
            return self._fast_op(frame, 3, True)
        return self._op({"name": "del", "key": key, "opts": opts})

    del_ = delete

    def incr(self, key, **opts):
        if not opts and not self._closed:
            k, frame = self._hot_incr
            if frame is not None and self._hot_hit(k, key):
                return self._fast_op(frame, 3, True)
            frame = self._prepared(self._prep_incr, OP["INCR"], key)
            self._hot_incr = (key, frame)
            return self._fast_op(frame, 3, True)
        return self._op({"name": "incr", "key": key, "opts": opts})

    def incrby(self, key, delta, **opts):
        return self._op({"name": "incrby", "key": key, "delta": delta, "opts": opts})

    def decrby(self, key, delta, **opts):
        return self._op({"name": "decrby", "key": key, "delta": delta, "opts": opts})

    def setctr(self, key, value, **opts):
        return self._op({"name": "setctr", "key": key, "value": value, "opts": opts})

    def addset(self, key, member, **opts):
        return self._op({"name": "addset", "key": key, "member": member, "opts": opts})

    def delset(self, key, member, **opts):
        return self._op({"name": "delset", "key": key, "member": member, "opts": opts})

    def hasset(self, key, member, **opts):
        return self._op({"name": "hasset", "key": key, "member": member, "opts": opts})

    def card(self, key, **opts):
        return self._op({"name": "card", "key": key, "opts": opts})

    def members_page(self, key, cursor=0, count=1000, **opts):
        return self._op({"name": "members", "key": key, "cursor": cursor,
                         "count": count, "opts": opts})

    def members(self, key, **opts):
        if opts.get("meta") or opts.get("quiet"):
            raise _local("members() does not support meta/quiet opts; "
                         "use members_page()")
        out, cursor, seen = [], 0, set()
        while True:
            page = self.members_page(key, cursor, 1000, **opts)
            out.extend(page["items"])
            cursor = page["next_cursor"]
            if not cursor:
                return out
            if cursor in seen:
                raise _proto("MEMBERS cursor cycle from server")
            seen.add(cursor)

    def scan(self, prefix="", **opts):
        """All keys matching prefix, following SCAN cursors."""
        if opts.get("meta") or opts.get("quiet"):
            raise _local("scan() does not support meta/quiet opts; "
                         "use scan_page()")
        out, cursor, seen = [], 0, set()
        while True:
            page = self.scan_page(prefix, cursor, 1000, **opts)
            out.extend(page["items"])
            cursor = page["next_cursor"]
            if not cursor:
                return out
            if cursor in seen:
                raise _proto("SCAN cursor cycle from server")
            seen.add(cursor)

    def expire(self, key, ttl_ms, **opts):
        return self._op({"name": "expire", "key": key, "ttl_ms": ttl_ms, "opts": opts})

    def ttl(self, key, **opts):
        return self._op({"name": "ttl", "key": key, "opts": opts})

    def setex(self, key, ttl_ms, value, **opts):
        return self._op({"name": "setex", "key": key, "ttl_ms": ttl_ms,
                         "value": value, "opts": opts})

    def addsetex(self, key, ttl_ms, member, **opts):
        return self._op({"name": "addsetex", "key": key, "ttl_ms": ttl_ms,
                         "member": member, "opts": opts})

    def publish(self, channel, message, **opts):
        if not opts and not self._closed:
            ch, msg, frame = self._hot_pub
            if frame is not None and self._hot_hit(ch, channel, msg,
                                                   message, True):
                return self._fast_op(frame, 3, True)
            frame = self._hot_pub_frame(channel, message)
            self._hot_pub = (channel, message, frame)
            return self._fast_op(frame, 3, True)
        return self._op({"name": "publish", "channel": channel,
                         "message": message, "opts": opts})

    def channels(self, pattern=None, **opts):
        return self._op({"name": "channels", "pattern": pattern, "opts": opts})

    def stats(self, **opts):
        return self._op({"name": "stats", "opts": opts})

    def auth(self, token, **opts):
        if not self.use_tls and not self.allow_insecure_auth:
            raise BeatV2Error("forbidden",
                              "beat v2: refusing AUTH over plaintext "
                              "(spec 23)", 9)
        return self._op({"name": "auth", "token": token, "opts": opts})

    def cancel(self, target_id, **opts):
        return self._op({"name": "cancel", "target_id": target_id, "opts": opts})

    def hset(self, key, field, value, **opts):
        return self._op({"name": "hset", "key": key, "field": field,
                         "value": value, "opts": opts})

    def hget(self, key, field, **opts):
        return self._op({"name": "hget", "key": key, "field": field, "opts": opts})

    def hdel(self, key, field, **opts):
        return self._op({"name": "hdel", "key": key, "field": field, "opts": opts})

    def hgetall(self, key, **opts):
        return self._op({"name": "hgetall", "key": key, "opts": opts})

    def hlen(self, key, **opts):
        return self._op({"name": "hlen", "key": key, "opts": opts})

    def hincrby(self, key, field, delta, **opts):
        return self._op({"name": "hincrby", "key": key, "field": field,
                         "delta": delta, "opts": opts})

    def scan_page(self, prefix="", cursor=0, count=1000, **opts):
        return self._op({"name": "scan", "key": prefix, "cursor": cursor,
                         "count": count, "opts": opts})

    def mget(self, keys, **opts):
        if opts or self._closed:
            return self._op({"name": "mget", "keys": keys, "opts": opts})
        return self._fast_op(self._mget_frame(keys), 5, False)

    def get_many(self, keys):
        """Fetch many keys in ONE MGET frame / one RTT (chunked at
        10000 keys). Returns list aligned with keys, None = missing."""
        self._ensure()
        if isinstance(keys, (str, bytes, bytearray)):
            raise _local("get_many keys must be a sequence of keys, "
                         "not a string")
        if type(keys) not in (list, tuple):
            keys = list(keys)
        if not keys:
            return []
        if len(keys) <= 10000:
            return self._fast_op(self._mget_frame(keys), 5, False)
        out = []
        for i in range(0, len(keys), 10000):
            out.extend(self._fast_op(
                self._mget_frame(keys[i:i + 10000]), 5, False))
        return out

    def mset(self, pairs, **opts):
        if opts or self._closed:
            return self._op({"name": "mset", "pairs": pairs, "opts": opts})
        return self._fast_op(self._mset_frame(pairs), 3, True)

    def set_many(self, pairs):
        """Write many pairs in ONE MSET frame (sendmsg parts, values
        borrowed) / one RTT. Returns applied count."""
        self._ensure()
        if isinstance(pairs, dict):
            pairs = list(pairs.items())
        elif type(pairs) not in (list, tuple):
            pairs = list(pairs)
        if not pairs:
            return 0
        if len(pairs) <= 10000:
            return self._fast_op(self._mset_frame(pairs), 3, True)
        total = 0
        for i in range(0, len(pairs), 10000):
            total += self._fast_op(
                self._mset_frame(pairs[i:i + 10000]), 3, True)
        return total

    def set_quiet(self, key, value):
        """Fire-and-forget SET (QUIET): no reply, no RTT wait. Failure
        is silent by spec; use write_pipeline(barrier) or ping() after
        a run of quiet writes to prove they landed."""
        self._ensure()
        if not self.hello["features"] & FEATURE["QUIET"]:
            raise BeatV2Error("server", "beat v2: QUIET not negotiated", 5)
        kb = key if type(key) is bytes else _tb(key)
        vb = value if type(value) in (
            bytes, bytearray, memoryview) else _tb(value, "value")
        self._check_set(kb, vb)
        if len(vb) >= _LARGE:
            self._send(self._hot_set_frame(kb, vb, quiet=True), True)
        else:
            self._send_tx(OP["SET"], kb, vb)

    def publish_quiet(self, channel, message):
        """Fire-and-forget PUBLISH (QUIET): no receiver-count reply."""
        self._ensure()
        if not self.hello["features"] & FEATURE["QUIET"]:
            raise BeatV2Error("server", "beat v2: QUIET not negotiated", 5)
        cb = channel if type(channel) is bytes else _tb(channel, "channel")
        mb = message if type(message) in (bytes, bytearray, memoryview) \
            else _tb(message, "message")
        self._check_pub(cb, mb)
        if len(mb) >= _LARGE:
            self._send(self._hot_pub_frame(cb, mb, quiet=True), True)
        else:
            self._send_tx(OP["PUBLISH"], cb, mb)

    def subscribe(self, channel, on_message=None, pattern=False,
                  max_queue=1024):
        """Subscribe; returns a Subscription (poll/poll_many/iterate).

        on_message, when given, is also called synchronously per push
        during poll/pump. Messages queue in arrival order either way.
        max_queue bounds the queue (oldest dropped, counted on
        sub.dropped); default 1024, None is unbounded. Channel may be
        str or UTF-8 bytes. A handler exception propagates to the
        poll/op caller; the stream stays aligned.
        """
        self._ensure()
        _check_max_queue(max_queue)
        channel = _chan_name(channel, "pattern" if pattern else "channel")
        queue = deque()
        sub_ref = []
        if on_message is None and max_queue is None:
            # Bound C append as the handler: no Python closure call
            # per push on the common queue-only path.
            handler = queue.append
        else:
            def handler(msg):
                if max_queue is not None and len(queue) >= max_queue:
                    queue.popleft()
                    if sub_ref:
                        sub_ref[0].dropped += 1
                queue.append(msg)
                if on_message is not None:
                    on_message(msg)

        key = "p:" + channel if pattern else channel
        self._push_cache = None
        self._subs.setdefault(key, set()).add(handler)
        try:
            if pattern:
                self._op({"name": "psubscribe", "pattern": channel})
            else:
                self._op({"name": "subscribe", "channel": channel})
        except BaseException:
            self._subs[key].discard(handler)
            raise
        sub = Subscription(self, channel, pattern, queue, max_queue)
        sub._handler = handler
        sub_ref.append(sub)
        return sub

    def psubscribe(self, pattern, on_message=None, max_queue=1024):
        return self.subscribe(pattern, on_message, pattern=True,
                              max_queue=max_queue)

    def _unsubscribe_local(self, channel, pattern, handler):
        key = "p:" + channel if pattern else channel
        action = self._remove_sub_handler(key, handler)
        if action is not None and not self._closed:
            try:
                self._op({"name": "unsubscribe",
                          "channel": action[1]})
            except BeatV2Error:
                pass

    def unsubscribe(self, channel=None):
        if channel:
            if not (isinstance(channel, str)
                    and channel.startswith("p:")):
                channel = _chan_name(channel)
            self._push_cache = None
            self._subs.pop(channel, None)
            if channel.startswith("p:"):
                # No selective pattern unsubscribe on the wire; an
                # empty-key UNSUBSCRIBE would kill direct subs.
                if self._subs:
                    return None
                channel = None
        else:
            self._push_cache = None
            self._subs.clear()
        return self._op({"name": "unsubscribe", "channel": channel})


class PoolV2:
    """Thread-safe sync pool; direct ops borrow a connection.

    At most size connections exist (idle + borrowed). acquire()
    blocks up to timeout when all are borrowed, then raises
    BeatV2Error(kind="pool_exhausted"); timeout=None blocks forever,
    timeout=0 never blocks. Borrowed connections are exclusive --
    return them with release() (do() and the direct ops do this for
    you). close() closes idle connections only; borrowed ones are
    closed on release, and the pool can create fresh ones after.
    """

    __slots__ = ("size", "_kw", "_idle", "_cond", "_created",
                 "_waiters", "_borrowed", "__weakref__")

    def __init__(self, size=8, **kw):
        if isinstance(size, bool) or not isinstance(size, int) or size < 1:
            raise _local("pool size must be an int >= 1")
        self.size = size
        self._kw = kw
        self._idle = []  # stack: list pop/append beats deque here
        self._borrowed = set()
        self._waiters = 0
        # One condition (plain Lock, not RLock: no re-entry) guards
        # idle + created count; the fast path is one lock + list pop.
        self._cond = threading.Condition(threading.Lock())
        self._created = 0

    @classmethod
    def create(cls, size=8, prewarm=True, **kw):
        p = cls(size, **kw)
        if prewarm:
            try:
                for _ in range(size):
                    p._idle.append(ClientV2.connect(**kw))
                    p._created += 1
            except BaseException:
                p.close()
                raise
        return p

    def acquire(self, timeout=None):
        _check_timeout(timeout, allow_zero=True)
        return self._acquire(timeout, track=True)

    def _acquire(self, timeout, track):
        deadline = None if timeout is None \
            else time.monotonic() + timeout
        with self._cond:
            while True:
                while self._idle:
                    c = self._idle.pop()
                    if not c.closed:
                        if track:
                            self._borrowed.add(id(c))
                        return c
                    # Died while idle: discard and replace below.
                    self._created -= 1
                if self._created < self.size:
                    # Reserve the slot, connect outside the lock so a
                    # slow dial does not block other borrowers.
                    self._created += 1
                    break
                remain = None if deadline is None \
                    else deadline - time.monotonic()
                if remain is not None and remain <= 0:
                    raise BeatV2Error("pool_exhausted",
                                      "beat v2: pool exhausted")
                self._waiters += 1
                try:
                    self._cond.wait(remain)
                finally:
                    self._waiters -= 1
        try:
            c = ClientV2.connect(**self._kw)
        except BaseException:
            with self._cond:
                self._created -= 1
                if self._waiters:
                    self._cond.notify()
            raise
        if track:
            with self._cond:
                self._borrowed.add(id(c))
        return c

    def release(self, c):
        with self._cond:
            if id(c) not in self._borrowed:
                raise _local(
                    "release of a client not borrowed from this pool "
                    "(double release?)")
            self._borrowed.discard(id(c))
        self._release(c)

    def _release(self, c):
        # Internal borrow/release pair for direct ops: no borrowed
        # set bookkeeping (the pair never exposes the client).
        with self._cond:
            if not c.closed and len(self._idle) < self.size:
                self._idle.append(c)
                c = None
            else:
                self._created -= 1
            if self._waiters:
                self._cond.notify()
        if c is not None:
            c.close()

    def do(self, fn):
        c = self.acquire()
        try:
            return fn(c)
        finally:
            self.release(c)

    def close(self):
        with self._cond:
            idle = list(self._idle)
            self._idle.clear()
            self._created -= len(idle)
            self._cond.notify_all()
        for c in idle:
            c.close()

    # Hot ops borrow inline: no lambda/getattr dispatch per call.
    # Direct ops borrow internally (no borrowed-set tracking).
    def get(self, key, **kw):
        c = self._acquire(None, False)
        try:
            return c.get(key, **kw)
        finally:
            self._release(c)

    def set(self, key, value, **kw):
        c = self._acquire(None, False)
        try:
            return c.set(key, value, **kw)
        finally:
            self._release(c)

    def delete(self, key, **kw):
        c = self._acquire(None, False)
        try:
            return c.delete(key, **kw)
        finally:
            self._release(c)

    def incr(self, key, **kw):
        c = self._acquire(None, False)
        try:
            return c.incr(key, **kw)
        finally:
            self._release(c)

    def publish(self, channel, message, **kw):
        c = self._acquire(None, False)
        try:
            return c.publish(channel, message, **kw)
        finally:
            self._release(c)

    def pipeline(self, ops, **kw):
        c = self._acquire(None, False)
        try:
            return c.pipeline(ops, **kw)
        finally:
            self._release(c)

    def write_pipeline(self, ops, **kw):
        c = self._acquire(None, False)
        try:
            return c.write_pipeline(ops, **kw)
        finally:
            self._release(c)

    def batch(self, ops, **kw):
        c = self._acquire(None, False)
        try:
            return c.batch(ops, **kw)
        finally:
            self._release(c)

    def get_many(self, keys):
        c = self._acquire(None, False)
        try:
            return c.get_many(keys)
        finally:
            self._release(c)

    def set_many(self, pairs):
        c = self._acquire(None, False)
        try:
            return c.set_many(pairs)
        finally:
            self._release(c)


for _m in ("ping", "get_string", "incrby",
           "decrby", "setctr", "addset", "delset", "hasset", "card",
           "members", "scan", "expire", "ttl", "setex", "addsetex",
           "channels", "stats", "hset", "hget", "hdel",
           "hgetall", "hlen", "hincrby", "mget", "mset"):
    setattr(PoolV2, _m,
            (lambda name: lambda self, *a, **k:
             self.do(lambda c: getattr(c, name)(*a, **k)))(_m))


# ------------------------------------------------------------ async client
class _Entry:
    __slots__ = ("frame", "fut", "expect", "mutation", "quiet", "lazy",
                 "slots", "next", "batch", "meta", "timer", "written",
                 "deadline", "barrier", "held")

    def __init__(self, frame, fut, expect, mutation, quiet=False, lazy=None,
                 slots=None, batch=False, meta=False):
        self.frame, self.fut, self.expect = frame, fut, expect
        self.mutation, self.quiet = mutation, quiet
        self.lazy, self.slots, self.next = lazy, slots, 0
        self.batch, self.meta = batch, meta
        self.timer, self.written = None, False
        self.deadline = None
        self.barrier = 0  # 1=barrier after slots, 2=barrier is next
        self.held = 0  # max_pending slots admitted (0 until admitted)


async def _await_then(fut, value):
    await fut
    return value


class _AsyncSubscription:
    """Async subscription: async-iterate, or recv_many() bulk drain.

    Messages queue in a deque; a single waiter future is woken when
    the first message of a burst arrives, so draining N pushes costs
    one wakeup, not N (asyncio.Queue wakes/checks per put). recv_many
    raises asyncio.TimeoutError on timeout; after close(), iteration
    ends once queued messages are drained.
    """

    __slots__ = ("_client", "_key", "channel", "pattern", "_queue",
                 "_waiters", "_on_message", "closed", "dropped",
                 "_max_queue")

    def __init__(self, client, key, channel, pattern, on_message,
                 max_queue=None):
        self._client, self._key = client, key
        self.channel, self.pattern = channel, pattern
        self._queue = deque()
        self._waiters = deque()
        self._on_message = on_message
        self.closed = False
        self.dropped = 0
        self._max_queue = max_queue

    def _deliver(self, msg):
        q = self._queue
        if self._max_queue is not None and len(q) >= self._max_queue:
            q.popleft()  # drop oldest, counted
            self.dropped += 1
        q.append(msg)
        waiters = self._waiters
        if waiters:
            while waiters:
                fut = waiters.popleft()
                if not fut.done():
                    fut.set_result(None)
                    break
        if self._on_message is not None:
            self._on_message(msg)

    async def _wait(self, timeout):
        if self._queue or self.closed:
            return
        loop = asyncio.get_running_loop()
        fut = loop.create_future()
        self._waiters.append(fut)
        timer = None
        timed_out = []
        if timeout is not None:
            def expire():
                timed_out.append(True)
                fut.cancel()
            timer = loop.call_later(timeout, expire)
        try:
            await fut
        except asyncio.CancelledError:
            if timed_out and not self._queue and not self.closed:
                raise asyncio.TimeoutError() from None
            raise
        finally:
            if timer is not None:
                timer.cancel()
            # A cancelled/timed-out waiter must not linger in the
            # deque (unbounded growth if messages never arrive).
            try:
                self._waiters.remove(fut)
            except ValueError:
                pass

    def __aiter__(self):
        return self

    async def __anext__(self):
        while not self._queue:
            if self.closed:
                raise StopAsyncIteration
            await self._wait(None)
        return self._queue.popleft()

    async def recv_many(self, max_n=100, timeout=None):
        """Up to max_n pushes in one call: waits for the first, then
        drains everything already queued without further wakeups."""
        _check_max_n(max_n)
        _check_timeout(timeout, allow_zero=True)
        if max_n < 1:
            return []
        await self._wait(timeout)
        q = self._queue
        if len(q) <= max_n:
            out = list(q)
            q.clear()
            return out
        return [q.popleft() for _ in range(max_n)]

    async def close(self):
        if self.closed:
            return
        self.closed = True
        while self._waiters:
            fut = self._waiters.popleft()
            if not fut.done():
                fut.set_result(None)
        client = self._client
        action = client._remove_sub_handler(self._key, self._deliver)
        if action is not None and not client.closed:
            await client._op({"name": "unsubscribe",
                              "channel": action[1]})


class AsyncClientV2(_Base):
    """asyncio v2 client: FIFO futures, same-tick write coalescing.

    Plain TCP uses a raw nonblocking socket (add_reader + recv_into
    cursor buffer, joined-frame writes); TLS keeps asyncio streams.
    Write coalescing: an op issued while the connection is idle is
    written immediately (sequential latency unchanged); ops issued
    while others are in flight coalesce into one write on the next
    loop tick. Await the returned future/coroutine for the result;
    issuing many ops then gathering them is the fast shape.
    """

    __slots__ = ("_reader", "_writer", "_pending", "_head", "_outbox",
                 "_flush_queued", "_closed", "_ever", "_read_task",
                 "_buf", "_watchdog", "_sock", "_loop", "_wbuf",
                 "_wbuf_off", "_rx", "_rx_mv", "_rx_start", "_rx_end",
                 "_entry_free", "_dial_lock", "_outbox_quiet",
                 "_pending_slots")

    def __init__(self, *a, **kw):
        super().__init__(*a, **kw)
        self._reader = None
        self._writer = None
        self._pending = []
        self._head = 0
        self._outbox = []
        self._outbox_quiet = 0  # quiet entries in _outbox (flush lane)
        self._pending_slots = 0  # admitted slots vs max_pending
        self._flush_queued = False
        self._closed = True
        self._ever = False
        self._read_task = None
        self._buf = b""        # TLS/hello leftover bytes
        self._watchdog = None  # one timer for the FIFO head deadline
        self._sock = None      # plain-TCP raw socket (no StreamReader)
        self._loop = None
        self._wbuf = bytearray()  # unsent remainder under backpressure
        self._wbuf_off = 0
        # Cursor RX buffer: recv_into at _rx_end, parse from _rx_start.
        # Lazy pipeline results borrow it by offset, so a chunk that
        # fills lazy slots detaches the buffer (fresh one allocated)
        # instead of being overwritten by the next receive.
        # 8KiB pinned RX (grows when a burst fills it; see
        # _rx_compact): at 10k connections every 8KiB here is
        # 80MiB idle.
        self._rx = bytearray(8192)
        self._rx_mv = memoryview(self._rx)
        self._rx_start = 0
        self._rx_end = 0
        self._entry_free = []  # recycled fast-path _Entry objects
        self._dial_lock = asyncio.Lock()  # serializes dial/reconnect/close
        # No cached bound method for call_soon: self._flush_cb =
        # self._flush_soon would make every client a reference
        # cycle, deferring free to the cyclic GC at scale.

    @property
    def closed(self):
        return self._closed

    @property
    def pending_count(self):
        # Admitted op slots: pipeline/batch sub-ops each count one
        # (JS pendingCount parity), 0 when idle.
        return self._pending_slots

    @classmethod
    async def connect(cls, *a, **kw):
        c = cls(*a, **kw)
        await c._dial()
        return c

    async def _dial(self):
        self._loop = asyncio.get_running_loop()
        if self.use_tls:
            ctx = _ssl_context(**self._tls)
            self._reader, self._writer = await asyncio.wait_for(
                asyncio.open_connection(
                    self.host, self.port, ssl=ctx,
                    server_hostname=(self._tls["tls_servername"]
                                     or self.host)),
                self.timeout)
            sock = self._writer.get_extra_info("socket")
            if sock:
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            self._sock = None
        else:
            # Raw nonblocking socket + add_reader/sendmsg: no
            # StreamReader queue, flow-control, or per-read future
            # between the kernel and the frame parser.
            infos = await self._loop.getaddrinfo(
                self.host, self.port, type=socket.SOCK_STREAM)
            if not infos:
                raise BeatV2Error("io",
                                  f"beat v2: cannot resolve {self.host}")
            family, _, _, _, sockaddr = infos[0]
            sock = socket.socket(family, socket.SOCK_STREAM)
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            sock.setblocking(False)
            try:
                await asyncio.wait_for(
                    self._loop.sock_connect(sock, sockaddr), self.timeout)
            except BaseException:
                sock.close()
                raise
            self._sock = sock
            self._reader = self._writer = None
        self._buf = b""
        self._wbuf = bytearray()
        self._wbuf_off = 0
        self._rx_start = self._rx_end = 0
        self._flush_queued = False
        self._pending, self._head, self._outbox = [], 0, []
        self._outbox_quiet = 0
        self._pending_slots = 0
        try:
            await self._hello_async()
            self._closed = False
            self._ever = True
            if self._sock is not None:
                self._loop.add_reader(self._sock.fileno(),
                                      self._on_readable)
                if self._buf:
                    leftover, self._buf = self._buf, b""
                    if len(leftover) > len(self._rx):
                        self._rx = bytearray(len(leftover))
                        self._rx_mv = memoryview(self._rx)
                    self._rx[:len(leftover)] = leftover
                    self._rx_start, self._rx_end = 0, len(leftover)
                    self._loop.call_soon(self._drain_rx)
            else:
                self._read_task = asyncio.ensure_future(self._read_loop())
            if self.auth_token and self.hello["auth_required"]:
                await self._auth()
            for key in list(self._subs):
                if key.startswith("p:"):
                    await self._op({"name": "psubscribe",
                                    "pattern": key[2:]})
                else:
                    await self._op({"name": "subscribe", "channel": key})
        except BaseException:
            self._closed = True
            if self._read_task:
                self._read_task.cancel()
            if self._sock is not None:
                try:
                    self._loop.remove_reader(self._sock.fileno())
                except Exception:
                    pass
                self._sock.close()
                self._sock = None
            if self._writer:
                self._writer.close()
            raise

    def _rx_compact(self, need):
        """Make room for need more RX bytes: compact, else grow."""
        if self._rx_end + need <= len(self._rx):
            return
        start, end = self._rx_start, self._rx_end
        if end - start + need <= len(self._rx):
            self._rx[:end - start] = self._rx[start:end]
            self._rx_start, self._rx_end = 0, end - start
            return
        cap = max(len(self._rx) * 2, end - start + need)
        new = bytearray(cap)
        new[:end - start] = self._rx[start:end]
        self._rx, self._rx_mv = new, memoryview(new)
        self._rx_start, self._rx_end = 0, end - start

    def _on_readable(self):
        self._rx_compact(8192)
        try:
            n = self._sock.recv_into(self._rx_mv[self._rx_end:])
        except (BlockingIOError, InterruptedError):
            return
        except OSError as e:
            self._teardown(BeatV2Error("io", f"beat v2: {e}"))
            return
        if not n:
            self._teardown(BeatV2Error("closed",
                                       "beat v2: connection closed"))
            return
        self._rx_end += n
        self._drain_rx()

    def _drain_rx(self):
        try:
            off, detached = self._on_data(self._rx, self._rx_start,
                                          self._rx_end, detachable=True)
        except UnicodeDecodeError:
            self._teardown(_proto("reply is not valid UTF-8"))
            return
        except BeatV2Error as e:
            self._teardown(e)
            return
        except Exception as e:
            # on_message/on_gap handler raised on the loop: there is
            # no caller to propagate to, and leaving the cursor
            # unadvanced would re-deliver the same pushes forever.
            # Tear down with the handler error named.
            self._teardown(BeatV2Error(
                "handler", f"beat v2: push handler raised: {e!r}"))
            return
        end = self._rx_end
        if detached:
            # Lazy results borrow the old buffer by offset; it must
            # never be overwritten. Fresh buffer, partial leftover
            # (a split frame tail) copied across.
            old = self._rx
            cap = min(max(8192, len(old)), 65536)
            new = bytearray(cap)
            if off < end:
                if end - off > cap:
                    new = bytearray(end - off)
                new[:end - off] = old[off:end]
                self._rx_end = end - off
            else:
                self._rx_end = 0
            self._rx, self._rx_mv = new, memoryview(new)
            self._rx_start = 0
        elif off >= end:
            self._rx_start = self._rx_end = 0
            if len(self._rx) > 262144:
                # One huge reply must not pin a multi-MiB RX buffer
                # on this connection forever.
                self._rx = bytearray(8192)
                self._rx_mv = memoryview(self._rx)
        else:
            self._rx_start = off

    def _wbuf_append(self, data):
        if self._wbuf_off:
            del self._wbuf[:self._wbuf_off]
            self._wbuf_off = 0
        self._wbuf += data
        if self.max_write_buffer is not None \
                and len(self._wbuf) > self.max_write_buffer:
            self._teardown(BeatV2Error(
                "overloaded",
                "beat v2: write buffer exceeds max_write_buffer", 11))
            return
        self._loop.add_writer(self._sock.fileno(), self._on_writable)

    def _write_bytes(self, data):
        """One joined-frame write; remainder buffers under backpressure."""
        if len(self._wbuf) > self._wbuf_off:
            self._wbuf_append(data)
            return
        try:
            sent = self._sock.send(data)
        except (BlockingIOError, InterruptedError):
            sent = 0
        except OSError as e:
            self._teardown(BeatV2Error("io", f"beat v2: write failed: {e}"))
            return
        if sent < len(data):
            self._wbuf_append(memoryview(data)[sent:])

    def _write_raw(self, parts, total=None):
        """Gather-write for large/borrowed parts via sendmsg (parts
        passed straight to the C call; memoryviews are built only
        for a partial-send remainder). Small part sets are joined:
        one C memcpy beats an iovec array built in Python."""
        if len(self._wbuf) > self._wbuf_off:
            for part in parts:
                self._wbuf_append(part)
            return
        if total is None:
            total = sum(map(len, parts))
        if len(parts) > 512:
            # sendmsg iovec limit (IOV_MAX 1024): joining copies,
            # but a gather of thousands of frames must not die with
            # EMSGSIZE and tear the connection down.
            self._write_bytes(b"".join(parts))
            return
        if total < 65536 and not (len(parts) == 2
                                  and len(parts[1]) >= _LARGE):
            self._write_bytes(b"".join(parts))
            return
        try:
            sent = self._sock.sendmsg(parts)
        except (BlockingIOError, InterruptedError):
            sent = 0
        except OSError as e:
            self._teardown(BeatV2Error("io", f"beat v2: write failed: {e}"))
            return
        if sent < total:
            skip = sent
            for part in parts:
                if skip >= len(part):
                    skip -= len(part)
                elif skip:
                    self._wbuf_append(memoryview(part)[skip:])
                    skip = 0
                else:
                    self._wbuf_append(part)

    def _on_writable(self):
        if len(self._wbuf) <= self._wbuf_off:
            self._loop.remove_writer(self._sock.fileno())
            return
        try:
            sent = self._sock.send(
                memoryview(self._wbuf)[self._wbuf_off:])
        except (BlockingIOError, InterruptedError):
            return
        except OSError as e:
            self._teardown(BeatV2Error("io", f"beat v2: write failed: {e}"))
            return
        self._wbuf_off += sent
        if self._wbuf_off >= len(self._wbuf):
            # Release a huge stalled-peer buffer instead of pinning
            # its capacity on the idle connection (del keeps it).
            if len(self._wbuf) > 262144:
                self._wbuf = bytearray()
            else:
                del self._wbuf[:]
            self._wbuf_off = 0
            self._loop.remove_writer(self._sock.fileno())
        elif self._wbuf_off > 65536:
            del self._wbuf[:self._wbuf_off]
            self._wbuf_off = 0

    async def _hello_async(self):
        if self._sock is not None:
            await self._loop.sock_sendall(self._sock, self._hello_frame())
        else:
            self._writer.write(self._hello_frame())
            await self._writer.drain()
        deadline = time.monotonic() + self.hello_timeout
        while True:
            if len(self._buf) >= 8:
                frame = decode_frame(self._buf, 0, MAX_FRAME)
                if frame:
                    self._buf = self._buf[frame.consumed:]
                    break
            if self._buf and self._buf[0] in (0x2D, 0x2B):
                raise BeatV2Error("version",
                                  "beat v2: server answered v1 text to "
                                  "HELLO", 4)
            remain = deadline - time.monotonic()
            if remain <= 0:
                raise BeatV2Error("timeout",
                                  "beat v2: HELLO timeout (server may be "
                                  "v1-only)", 4)
            try:
                if self._sock is not None:
                    chunk = await asyncio.wait_for(
                        self._loop.sock_recv(self._sock, 65536), remain)
                else:
                    chunk = await asyncio.wait_for(
                        self._reader.read(65536), remain)
            except asyncio.TimeoutError:
                raise BeatV2Error("timeout",
                                  "beat v2: HELLO timeout (server may be "
                                  "v1-only)", 4)
            if not chunk:
                raise BeatV2Error("version",
                                  "beat v2: connection closed during HELLO "
                                  "(server may be v1-only)", 4)
            self._buf += chunk
        self._check_hello(frame)

    async def _auth(self):
        if not self.use_tls and not self.allow_insecure_auth:
            raise BeatV2Error("forbidden",
                              "beat v2: refusing AUTH over plaintext "
                              "(spec 23)", 9)
        await self._op({"name": "auth", "token": self.auth_token})

    async def reconnect(self):
        async with self._dial_lock:
            subs = self._subs
            self._teardown(BeatV2Error("closed", "beat v2: reconnecting"))
            self._subs = subs
            await self._dial()
        return self

    async def close(self):
        async with self._dial_lock:
            if self._closed:
                return
            try:
                await asyncio.wait_for(self._op({"name": "quit"}),
                                       self.timeout or 1.0)
            except (BeatV2Error, asyncio.TimeoutError):
                pass
            finally:
                self._teardown(BeatV2Error("closed",
                                           "beat v2: client closed"))

    def _teardown(self, err):
        if self._closed and not self._pending:
            return
        self._closed = True
        if self._watchdog is not None:
            self._watchdog.cancel()
            self._watchdog = None
        for en in self._pending[self._head:]:
            self._fail(en, err, written=True)
        for en in self._outbox:
            self._fail(en, err, written=False)
        self._pending, self._head, self._outbox = [], 0, []
        self._outbox_quiet = 0
        self._pending_slots = 0
        if self._read_task and self._read_task is not asyncio.current_task():
            self._read_task.cancel()
        if self._sock is not None:
            if self._loop is not None:
                try:
                    self._loop.remove_reader(self._sock.fileno())
                    self._loop.remove_writer(self._sock.fileno())
                except Exception:
                    pass
            try:
                self._sock.close()
            except OSError:
                pass
            self._sock = None
        if self._writer:
            self._writer.close()

    def _fail(self, en, err, written=None):
        if en.held:
            self._pending_slots -= en.held
            en.held = 0
        if en.timer:
            en.timer.cancel()
        if en.fut.done():
            return
        w = en.written if written is None else written
        state = "MAYBE_COMMITTED" if w and en.mutation else "NOT_EXECUTED"
        e = BeatV2Error(err.kind, str(err), err.code, state, err.retryable,
                        err.details)
        if en.lazy is not None and en.barrier:
            # Barrier ack never arrived: QUIET writes unproven.
            en.lazy._fail_all(e, include_quiet=True)
            en.fut.set_exception(e)
        elif en.lazy is not None:
            en.lazy._fail_all(e)
            en.fut.set_result({"value": en.lazy, "ext": None}
                              if en.meta else en.lazy)
        else:
            en.fut.set_exception(e)

    async def _read_loop(self):
        # TLS lane: streams deliver bytes chunks; leftover partial
        # frames are carried in _buf between reads.
        try:
            if self._buf:  # HELLO leftover: deliver before first read
                buf, self._buf = self._buf, b""
                off, _ = self._on_data(buf, 0, len(buf))
                if off < len(buf):
                    self._buf = buf[off:]
            while True:
                chunk = await self._reader.read(65536)
                if not chunk:
                    raise BeatV2Error("closed",
                                      "beat v2: connection closed")
                buf = self._buf + chunk if self._buf else chunk
                self._buf = b""
                off, _ = self._on_data(buf, 0, len(buf))
                if off < len(buf):
                    self._buf = buf[off:]
        except asyncio.CancelledError:
            pass
        except UnicodeDecodeError:
            self._teardown(_proto("reply is not valid UTF-8"))
        except BeatV2Error as e:
            self._teardown(e)
        except (ConnectionError, OSError) as e:
            self._teardown(BeatV2Error("io", f"beat v2: {e}"))
        except Exception as e:
            self._teardown(BeatV2Error(
                "handler", f"beat v2: push handler raised: {e!r}"))

    def _on_data(self, buf, off, end, detachable=False):
        """Parse complete frames at buf[off:end]; return (off, detached).

        detached=True means a lazy result borrowed buf by offset, so
        the caller must not reuse buf for receives (see _drain_rx).
        Plain replies and pushes parse in place; meta/batch/error
        frames take the general decode_frame path.
        """
        decode = self.decode
        max_body = self.hello["max_frame_body"]
        pending, head = self._pending, self._head
        free = self._entry_free
        detached = False
        push_cache = self._push_cache
        try:
            while end - off >= 8:
                typ, flags = buf[off], buf[off + 1]
                body_len = _u32_at(buf, off + 4)[0]
                if body_len > max_body:
                    raise _proto("reply body_len exceeds negotiated cap")
                total = 8 + (4 if flags & 2 else 0) + body_len
                if end - off < total:
                    break
                if flags & ~0x10 == 0 and typ <= 8 and typ != 7 \
                        and not (buf[off + 2] | buf[off + 3]):
                    # Plain frame fast lane (HAS_EXT skipped inline).
                    body_off = off + 8
                    if flags & 0x10:
                        if body_len < 2:
                            raise _proto("HAS_EXT with body_len < 2")
                        ext_len = buf[body_off] | (buf[body_off + 1] << 8)
                        if ext_len < 2 or ext_len > body_len:
                            raise _proto("ext_len out of range")
                        body_off += ext_len
                        body_len -= ext_len
                    off += total
                    if typ == 8:  # PUSH, routed in place, no copy
                        # Fast lane inlined; NOTE keep in sync with
                        # _route_push_at (all other shapes) and the
                        # _pump copy. Cache refreshed after handlers:
                        # a handler may (un)subscribe mid-burst.
                        cache = push_cache
                        routed = False
                        if cache is not None and off - body_off >= 4:
                            clen = buf[body_off] | (buf[body_off + 1] << 8)
                            pat = body_off + 2 + clen
                            if pat + 18 <= off and buf[pat] == 0 \
                                    and buf[pat + 1] == 0 \
                                    and buf[body_off + 2:pat] == cache[0]:
                                seq, epoch = _QQ.unpack_from(buf, pat + 2)
                                if epoch == cache[1]:
                                    # Server GAP push (slow-consumer
                                    # overflow): marker payload,
                                    # on_gap only, never handlers --
                                    # same rule as _route_push_at/_pump.
                                    gap_frame = buf.startswith(
                                        b"\x00beat-gap\x00", pat + 18)
                                    gap = gap_frame or seq != cache[2] + 1
                                    cache[2] = seq
                                    msg = {"channel": cache[3],
                                           "pattern": None, "seq": seq,
                                           "epoch": epoch,
                                           "message": buf[pat + 18:off]
                                           .decode() if decode else
                                           bytes(buf[pat + 18:off]),
                                           "gap": gap}
                                    if gap and self.on_gap:
                                        self.on_gap(msg)
                                    if not gap_frame:
                                        handlers = cache[4]
                                        if handlers:
                                            for h in handlers:
                                                h(msg)
                                        elif self.on_push:
                                            self.on_push(msg)
                                    routed = True
                        if not routed:
                            self._route_push_at(buf, body_off, off)
                        push_cache = self._push_cache
                        continue
                    if head >= len(pending):
                        raise _proto("reply with no pending request")
                    en = pending[head]
                    if en.lazy is not None and not en.batch:
                        if en.barrier == 2:
                            head += 1
                            if en.timer:
                                en.timer.cancel()
                            if not en.fut.done():
                                en.fut.set_result(en.lazy)
                            continue
                        lazy = en.lazy
                        i = en.slots[en.next]
                        lazy._slots[i] = buf
                        lazy._offlen[2 * i] = body_off
                        lazy._offlen[2 * i + 1] = body_len
                        lazy._types[i] = typ
                        if detachable:
                            detached = True
                        en.next += 1
                        if en.next == len(en.slots):
                            if en.barrier == 1:
                                en.barrier = 2
                            else:
                                head += 1
                                if en.timer:
                                    en.timer.cancel()
                                if not en.fut.done():
                                    en.fut.set_result(lazy)
                        continue
                    if en.lazy is None and not en.meta:
                        head += 1
                        if en.timer:
                            en.timer.cancel()
                        self.last_meta = None
                        fut = en.fut
                        code = en.expect
                        try:
                            if code == 2 and typ == 1:
                                body = buf[body_off:body_off + body_len]
                                fut.set_result(
                                    body.decode() if decode else
                                    body if type(body) is bytes
                                    else bytes(body))
                            elif code == 1 and typ == 0:
                                fut.set_result(None)
                            elif code == 3 and typ == 2 \
                                    and body_len == 8:
                                fut.set_result(
                                    _i64_at(buf, body_off)[0])
                            else:
                                fut.set_result(_convert_at(
                                    code, typ, buf, body_off, body_len,
                                    decode))
                        except asyncio.InvalidStateError:
                            pass  # caller cancelled; FIFO stays aligned
                        except BeatV2Error as e:
                            try:
                                fut.set_exception(e)
                            except asyncio.InvalidStateError:
                                pass
                            raise
                        if en.timer is None and len(free) < 1024:
                            # Recycle invariant: only single-op entries
                            # with no timer reach here, and _enqueue_fast
                            # rewrites frame/fut/expect/mutation/deadline;
                            # quiet/batch/meta/lazy/slots/next/barrier
                            # are already at their defaults. Cap 1024
                            # covers a full gather-1024 burst (144B per
                            # entry, ~147KiB pinned worst case per conn
                            # after such a burst; 64 before meant ~960
                            # fresh entries allocated per gather-1024).
                            en.frame = en.fut = None
                            free.append(en)
                        continue
                    off -= total  # meta/batch entry: general path below
                frame = decode_frame(buf, off, max_body)
                if frame is None:
                    break
                off += frame.consumed
                if frame.type == 8:  # PUSH
                    self._route_push(frame)
                    continue
                if head >= len(pending):
                    raise _proto("reply with no pending request")
                en = pending[head]
                if en.batch:
                    if frame.type != 9:  # BATCH_REPLY
                        if frame.type == 7:
                            head += 1
                            self._fail(en, parse_error_body(frame.body,
                                                            frame.ext),
                                       written=True)
                            continue
                        raise _proto("expected BATCH_REPLY")
                    en.next = self._collect_batch_lazy(
                        frame.body, 0, len(frame.body), en.slots, en.lazy,
                        en.next)
                    self.last_meta = frame.ext
                    if not frame.flags & FLAG["MORE"]:
                        head += 1
                        if en.timer:
                            en.timer.cancel()
                        if not en.fut.done():
                            if en.next != len(en.slots):
                                en.fut.set_exception(_proto(
                                    "batch reply slots != sub-ops"))
                            else:
                                en.fut.set_result(
                                    {"value": en.lazy, "ext": frame.ext}
                                    if en.meta else en.lazy)
                    continue
                if en.lazy is not None:
                    if en.barrier == 2:
                        head += 1
                        if en.timer:
                            en.timer.cancel()
                        if not en.fut.done():
                            if frame.type == 7:
                                en.fut.set_exception(parse_error_body(
                                    frame.body, frame.ext))
                            else:
                                en.fut.set_result(en.lazy)
                        continue
                    if en.next >= len(en.slots):
                        raise _proto("more pipeline replies than requests")
                    i = en.slots[en.next]
                    en.next += 1
                    if frame.type == 7:
                        if en.lazy._errs is None:
                            en.lazy._errs = [None] * len(en.lazy)
                        en.lazy._errs[i] = parse_error_body(frame.body,
                                                            frame.ext)
                        en.lazy._types[i] = 7
                    else:
                        en.lazy._put(i, frame.body, 0, len(frame.body),
                                     frame.type)
                    if en.next == len(en.slots):
                        if en.barrier == 1:
                            en.barrier = 2
                        else:
                            head += 1
                            if en.timer:
                                en.timer.cancel()
                            if not en.fut.done():
                                en.fut.set_result(en.lazy)
                    continue
                head += 1
                if en.timer:
                    en.timer.cancel()
                self.last_meta = frame.ext
                if en.fut.done():
                    continue
                if frame.type == 7:
                    en.fut.set_exception(parse_error_body(frame.body,
                                                          frame.ext))
                else:
                    try:
                        v = _convert_at(en.expect, frame.type, frame.body,
                                        0, len(frame.body), decode)
                        en.fut.set_result(
                            {"value": v, "ext": frame.ext, "id": frame.id}
                            if en.meta else v)
                    except BeatV2Error as e:
                        en.fut.set_exception(e)
                        raise
        finally:
            # Pending cleanup: consumed entries drop their frame/
            # future refs now (not at compaction) and release
            # their admitted slots exactly once (held zeroed, so
            # a teardown _fail over the same entry cannot
            # double-release and silently raise the cap).
            start = self._head
            if head > start:
                slots = 0
                for i in range(start, head):
                    en = pending[i]
                    if en is not None:
                        slots += en.held
                        en.held = 0
                        pending[i] = None
                self._pending_slots -= slots
            self._head = head
        if head >= len(pending):
            # Drained: release burst capacity instead of pinning a
            # 16k-slot list per idle connection.
            if len(pending) > 1024:
                self._pending = []
            elif head:
                del pending[:head]
            self._head = 0
        elif head >= 512 and head * 2 >= len(pending):
            self._pending = pending[head:]
            self._head = 0
        if self._watchdog is not None and \
                self._head >= len(self._pending) and not self._outbox:
            self._watchdog.cancel()
            self._watchdog = None
        return off, detached

    def _push_out(self, en, n=1):
        # Admission is the backpressure gate: reserve n slots
        # (pipeline/batch sub-ops each count one) or reject before
        # anything is queued or written. A rejected entry holds
        # 0 slots, so _fail releases nothing for it.
        if self.max_pending is not None and not self._closed \
                and self._pending_slots + n > self.max_pending:
            self._fail(en, BeatV2Error(
                "overloaded", "beat v2: max_pending reached", 11),
                written=False)
            return
        if self._closed:
            self._fail(en, BeatV2Error("closed", "beat v2: client is closed"),
                       written=False)
            return
        en.held = n
        self._pending_slots += n
        idle = not self._outbox and self._head == len(self._pending)
        self._outbox.append(en)
        if en.quiet:
            self._outbox_quiet += 1
        # Idle connection: write now, sequential latency unchanged.
        # Otherwise coalesce into one write next tick: under gather()
        # concurrency this turns N writes into ~2 per connection,
        # and the flush still runs before any reply can be read.
        if idle:
            self._flush()
        elif not self._flush_queued:
            self._flush_queued = True
            self._loop.call_soon(self._flush_soon)

    def _flush_soon(self):
        self._flush_queued = False
        self._flush()

    def _write_frames(self, frames):
        # Bounded batching: one joined write up to 1MiB, then
        # 256KiB chunks -- a 16k-op burst of large values must not
        # allocate one giant join copy (or one giant write-buffer
        # append under a stalled peer). Tuple (parts) frames keep
        # the gather-write path.
        if self._sock is None:
            for i in range(0, len(frames), 1024):
                self._writer.write(b"".join(
                    b"".join(f) if type(f) is tuple else f
                    for f in frames[i:i + 1024]))
            return
        if len(frames) == 1:
            f = frames[0]
            if type(f) is tuple:
                self._write_raw(f)
            else:
                self._write_bytes(f)
            return
        total = 0
        for f in frames:
            if type(f) is tuple:
                parts = []
                for g in frames:
                    if type(g) is tuple:
                        parts.extend(g)
                    else:
                        parts.append(g)
                self._write_raw(parts)
                return
            total += len(f)
        if total <= 1048576:
            self._write_bytes(b"".join(frames))
            return
        chunk, size = [], 0
        for f in frames:
            chunk.append(f)
            size += len(f)
            if size >= 262144:
                self._write_bytes(b"".join(chunk))
                chunk, size = [], 0
                if self._closed:
                    return
        if chunk:
            self._write_bytes(b"".join(chunk))

    def _flush(self):
        if not self._outbox or self._closed:
            return
        entries, self._outbox = self._outbox, []
        quiet_n, self._outbox_quiet = self._outbox_quiet, 0
        pending = self._pending
        if not quiet_n:
            # Fast lane (gather of plain ops): every entry waits a
            # reply, so pending is a C extend and frames a listcomp;
            # the per-entry Python loop measured ~2.4x this at 1024.
            # Entries are in pending before the write, and _fail
            # callers pass written=True for pending entries, so no
            # per-entry written flag needs setting here.
            pending.extend(entries)
            frames = [e.frame for e in entries]
            # Joined frames: b"".join is one C memcpy; sendmsg
            # with hundreds of iovecs measured ~3.4x slower at
            # 256 frames and dies past IOV_MAX. _write_frames
            # chunks the join past 1MiB (bounded batching).
            self._write_frames(frames)
            return
        frames = []
        for e in entries:
            if not e.quiet:
                pending.append(e)
            frames.append(e.frame)
        self._write_frames(frames)
        for e in entries:
            if e.quiet:
                if e.held:
                    # Teardown during the write already zeroed the
                    # counter; releasing again would go negative.
                    if not self._closed:
                        self._pending_slots -= e.held
                    e.held = 0
            if e.quiet and not e.fut.done():
                if self._closed:
                    # The write failed and tore the connection down:
                    # a quiet op must not report success for bytes
                    # that never left.
                    e.fut.set_exception(BeatV2Error(
                        "io", "beat v2: write failed",
                        execution_state="MAYBE_COMMITTED"
                        if e.mutation else "NOT_EXECUTED"))
                else:
                    e.fut.set_result(None)

    async def _ensure(self):
        if not self._closed:
            return
        if self.auto_reconnect and self._ever:
            # Serialize: concurrent ops on a dead connection must
            # share one redial, not race two dials over each other.
            async with self._dial_lock:
                if not self._closed:
                    return
                subs = self._subs
                self._teardown(BeatV2Error("closed",
                                           "beat v2: reconnecting"))
                self._subs = subs
                await self._dial()
            return
        raise BeatV2Error("closed", "beat v2: client is closed")

    def _enqueue_fast(self, frame, expect_code, mutation):
        loop = self._loop
        fut = loop.create_future()
        if self._entry_free:
            en = self._entry_free.pop()
            en.frame, en.fut = frame, fut
            en.expect, en.mutation = expect_code, mutation
            en.deadline = None
        else:
            en = _Entry(frame, fut, expect_code, mutation)
        if self.timeout:
            # One watchdog for the FIFO head instead of a call_later
            # per op: replies are in order and fast ops share the
            # client timeout, so the head deadline is the earliest.
            en.deadline = loop.time() + self.timeout
            if self._watchdog is None:
                self._watchdog = loop.call_later(self.timeout,
                                                 self._watchdog_fire)
        if not self._closed and not self._outbox \
                and self._head == len(self._pending):
            en.held = 1
            self._pending_slots += 1
            self._pending.append(en)
            if self._sock is not None:
                if type(frame) is tuple:
                    self._write_raw(frame)
                else:
                    self._write_bytes(frame)
            else:
                self._writer.write(b"".join(frame)
                                   if type(frame) is tuple else frame)
            return fut
        if not self._closed and (self.max_pending is None
                                 or self._pending_slots < self.max_pending):
            # _push_out inlined: fast ops are never quiet, and the
            # idle case already returned above, so this is admit +
            # append + one coalesced flush next tick.
            en.held = 1
            self._pending_slots += 1
            self._outbox.append(en)
            if not self._flush_queued:
                self._flush_queued = True
                self._loop.call_soon(self._flush_soon)
            return fut
        self._push_out(en)
        return fut

    def _enqueue(self, d):
        opts = d.get("opts") or {}
        _check_opts(opts)
        if opts or d["name"] in ("hset", "hget", "hdel", "hgetall", "hlen",
                                 "hincrby", "mget", "mset", "auth"):
            feature_gate(d, self.hello["features"])
        frame = encode_op(d, self._lim)
        loop = asyncio.get_running_loop()
        fut = loop.create_future()
        en = _Entry(frame, fut, _EXP[_EXPECT.get(d["name"], "any")],
                    d["name"] in _WRITE or d["name"] == "publish",
                    quiet=bool(opts.get("quiet")), meta=bool(opts.get("meta")))
        t = opts.get("timeout", self.timeout)
        if t and not en.quiet:
            en.timer = loop.call_later(t, self._on_timeout, en, t)
        self._push_out(en)
        return fut

    def _on_timeout(self, en, t):
        e = BeatV2Error("timeout", f"beat v2: operation timed out after {t}s")
        self._fail(en, e, written=True)
        self._teardown(e)

    def _watchdog_fire(self):
        self._watchdog = None
        if self._closed or self._head >= len(self._pending):
            return
        en = self._pending[self._head]
        loop = asyncio.get_running_loop()
        if en.deadline is not None and en.deadline > loop.time():
            # Head moved on; rearm for the new head's deadline.
            self._watchdog = loop.call_later(en.deadline - loop.time(),
                                             self._watchdog_fire)
            return
        self._on_timeout(en, self.timeout)

    async def _op(self, d):
        if self._closed:
            await self._ensure()
        return await self._enqueue(d)

    def pipeline(self, ops, timeout=None, barrier=False):
        _check_timeout(timeout)
        if self._closed:
            return self._pipeline_slow(ops, timeout, barrier)
        payload, slots, expect, quiet, mutation, n = self._plan(ops)
        results = LazyResults(n, expect, quiet, self.decode,
                              borrow=bool(slots))
        fut = asyncio.get_running_loop().create_future()
        if barrier:
            payload = (payload + (_PING_FRAME,)) \
                if type(payload) is tuple else (payload, _PING_FRAME)
            en = _Entry(payload, fut, 0, mutation, lazy=results,
                        slots=slots)
            en.barrier = 2 if not slots else 1
        elif not slots:
            en = _Entry(payload, fut, 1, True, quiet=True)
            self._push_out(en, n)
            return _await_then(fut, results)
        else:
            en = _Entry(payload, fut, 0, mutation, lazy=results,
                        slots=slots)
        t = timeout if timeout is not None else self.timeout
        if t:
            en.timer = asyncio.get_running_loop().call_later(
                t, self._on_timeout, en, t)
        self._push_out(en, n)
        return fut

    async def _pipeline_slow(self, ops, timeout, barrier=False):
        await self._ensure()
        return await self.pipeline(ops, timeout, barrier)

    def write_pipeline(self, ops, timeout=None):
        """QUIET write batch + barrier ack: one write, one RTT for the
        whole batch (see ClientV2.write_pipeline)."""
        return self.pipeline(ops, timeout=timeout, barrier=True)

    def batch(self, ops, **opts):
        _check_opts(opts)
        if self._closed:
            return self._batch_slow(ops, opts)
        if not self.hello["features"] & FEATURE["BATCH"]:
            raise BeatV2Error("server", "beat v2: BATCH not negotiated", 5)
        lst = ops.ops if isinstance(ops, BatchV2) else list(ops)
        if len(lst) > (self.hello["max_batch_ops"] or 10000):
            raise _local(f"batch {len(lst)} > max_batch_ops", 10)
        if opts.get("idempotency_key") is not None:
            raise _local("idempotency_key on outer BATCH invalid "
                         "(per-sub-op only, spec 14)")
        payload, slots, expect, quiet, mutation, n = self._plan(ops, opts)
        results = LazyResults(n, expect, quiet, self.decode,
                              borrow=bool(slots))
        fut = asyncio.get_running_loop().create_future()
        en = _Entry(payload, fut, 0, mutation, lazy=results, slots=slots,
                    batch=True, meta=bool(opts.get("meta")))
        t = opts.get("timeout", self.timeout)
        if t:
            en.timer = asyncio.get_running_loop().call_later(
                t, self._on_timeout, en, t)
        self._push_out(en, n)
        return fut

    async def _batch_slow(self, ops, opts):
        await self._ensure()
        return await self.batch(ops, **opts)

    # public ops (async twins of sync) ----------------------------------
    async def ping(self, payload=None, **opts):
        return await self._op({"name": "ping", "payload": payload, "opts": opts})

    def get(self, key, **opts):
        if opts or self._closed:
            return self._op({"name": "get", "key": key, "opts": opts})
        k, frame = self._hot_get
        if frame is None or not ((k is key
                                  and type(key) in (str, bytes))
                                 or self._hot_hit(k, key)):
            frame = self._prepared(self._prep_get, OP["GET"], key)
            self._hot_get = (key, frame)
        return self._enqueue_fast(frame, 2, False)

    async def get_string(self, key, **opts):
        v = await self.get(key, **opts)
        if v is None or isinstance(v, str):
            return v
        return _utf8(v)

    def set(self, key, value, **opts):
        if opts or self._closed:
            return self._op({"name": "set", "key": key, "value": value, "opts": opts})
        k, v, frame = self._hot_set
        if frame is None or not ((k is key and v is value
                                  and type(key) in (str, bytes)
                                  and type(value) in (str, bytes))
                                 or self._hot_hit(k, key, v, value, True)):
            frame = self._hot_set_frame(key, value)
            self._hot_set = (key, value, frame)
        return self._enqueue_fast(frame, 1, True)

    def delete(self, key, **opts):
        if opts or self._closed:
            return self._op({"name": "del", "key": key, "opts": opts})
        k, frame = self._hot_del
        if frame is None or not self._hot_hit(k, key):
            frame = self._prepared(self._prep_del, OP["DEL"], key)
            self._hot_del = (key, frame)
        return self._enqueue_fast(frame, 3, True)

    def incr(self, key, **opts):
        if opts or self._closed:
            return self._op({"name": "incr", "key": key, "opts": opts})
        k, frame = self._hot_incr
        if frame is None or not self._hot_hit(k, key):
            frame = self._prepared(self._prep_incr, OP["INCR"], key)
            self._hot_incr = (key, frame)
        return self._enqueue_fast(frame, 3, True)

    del_ = delete

    async def incrby(self, key, delta, **opts):
        return await self._op({"name": "incrby", "key": key, "delta": delta, "opts": opts})

    async def decrby(self, key, delta, **opts):
        return await self._op({"name": "decrby", "key": key, "delta": delta, "opts": opts})

    async def addset(self, key, member, **opts):
        return await self._op({"name": "addset", "key": key, "member": member, "opts": opts})

    async def delset(self, key, member, **opts):
        return await self._op({"name": "delset", "key": key, "member": member, "opts": opts})

    async def hasset(self, key, member, **opts):
        return await self._op({"name": "hasset", "key": key, "member": member, "opts": opts})

    async def card(self, key, **opts):
        return await self._op({"name": "card", "key": key, "opts": opts})

    async def members_page(self, key, cursor=0, count=1000, **opts):
        return await self._op({"name": "members", "key": key, "cursor": cursor,
                               "count": count, "opts": opts})

    async def members(self, key, **opts):
        if opts.get("meta") or opts.get("quiet"):
            raise _local("members() does not support meta/quiet opts; "
                         "use members_page()")
        out, cursor, seen = [], 0, set()
        while True:
            page = await self.members_page(key, cursor, 1000, **opts)
            out.extend(page["items"])
            cursor = page["next_cursor"]
            if not cursor:
                return out
            if cursor in seen:
                raise _proto("MEMBERS cursor cycle from server")
            seen.add(cursor)

    async def scan_page(self, prefix="", cursor=0, count=1000, **opts):
        return await self._op({"name": "scan", "key": prefix,
                               "cursor": cursor, "count": count,
                               "opts": opts})

    async def scan(self, prefix="", **opts):
        """All keys matching prefix, following SCAN cursors."""
        if opts.get("meta") or opts.get("quiet"):
            raise _local("scan() does not support meta/quiet opts; "
                         "use scan_page()")
        out, cursor, seen = [], 0, set()
        while True:
            page = await self.scan_page(prefix, cursor, 1000, **opts)
            out.extend(page["items"])
            cursor = page["next_cursor"]
            if not cursor:
                return out
            if cursor in seen:
                raise _proto("SCAN cursor cycle from server")
            seen.add(cursor)

    async def expire(self, key, ttl_ms, **opts):
        return await self._op({"name": "expire", "key": key, "ttl_ms": ttl_ms, "opts": opts})

    async def ttl(self, key, **opts):
        return await self._op({"name": "ttl", "key": key, "opts": opts})

    async def setex(self, key, ttl_ms, value, **opts):
        return await self._op({"name": "setex", "key": key, "ttl_ms": ttl_ms,
                               "value": value, "opts": opts})

    def publish(self, channel, message, **opts):
        if opts or self._closed:
            return self._op({"name": "publish", "channel": channel,
                             "message": message, "opts": opts})
        ch, msg, frame = self._hot_pub
        if frame is None or not self._hot_hit(ch, channel, msg, message,
                                              True):
            frame = self._hot_pub_frame(channel, message)
            self._hot_pub = (channel, message, frame)
        return self._enqueue_fast(frame, 3, True)

    async def channels(self, pattern=None, **opts):
        return await self._op({"name": "channels", "pattern": pattern, "opts": opts})

    async def stats(self, **opts):
        return await self._op({"name": "stats", "opts": opts})

    async def hset(self, key, field, value, **opts):
        return await self._op({"name": "hset", "key": key, "field": field,
                               "value": value, "opts": opts})

    async def hget(self, key, field, **opts):
        return await self._op({"name": "hget", "key": key, "field": field, "opts": opts})

    async def hdel(self, key, field, **opts):
        return await self._op({"name": "hdel", "key": key, "field": field, "opts": opts})

    async def hgetall(self, key, **opts):
        return await self._op({"name": "hgetall", "key": key, "opts": opts})

    async def hlen(self, key, **opts):
        return await self._op({"name": "hlen", "key": key, "opts": opts})

    async def hincrby(self, key, field, delta, **opts):
        return await self._op({"name": "hincrby", "key": key, "field": field,
                               "delta": delta, "opts": opts})

    def mget(self, keys, **opts):
        if opts or self._closed:
            return self._op({"name": "mget", "keys": keys, "opts": opts})
        return self._enqueue_fast(self._mget_frame(keys), 5, False)

    def get_many(self, keys):
        """Many keys, ONE MGET frame / one RTT (chunked at 10000)."""
        if isinstance(keys, (str, bytes, bytearray)):
            raise _local("get_many keys must be a sequence of keys, "
                         "not a string")
        if type(keys) not in (list, tuple):
            keys = list(keys)
        if not keys:
            async def _empty():
                return []
            return _empty()
        if len(keys) <= 10000:
            return self.mget(keys)

        async def run():
            out = []
            for i in range(0, len(keys), 10000):
                out.extend(await self.mget(keys[i:i + 10000]))
            return out
        return run()

    def mset(self, pairs, **opts):
        if opts or self._closed:
            return self._op({"name": "mset", "pairs": pairs, "opts": opts})
        return self._enqueue_fast(self._mset_frame(pairs), 3, True)

    def set_many(self, pairs):
        """Many pairs, ONE MSET frame (sendmsg parts) / one RTT."""
        if isinstance(pairs, dict):
            pairs = list(pairs.items())
        elif type(pairs) not in (list, tuple):
            pairs = list(pairs)
        if not pairs:
            async def _zero():
                return 0
            return _zero()
        if len(pairs) <= 10000:
            return self.mset(pairs)

        async def run():
            total = 0
            for i in range(0, len(pairs), 10000):
                total += await self.mset(pairs[i:i + 10000])
            return total
        return run()

    def set_quiet(self, key, value):
        """Fire-and-forget SET (QUIET); resolves once flushed to the
        socket, not on server ack. See ClientV2.set_quiet."""
        if self._closed:
            return self._op({"name": "set", "key": key, "value": value,
                             "opts": {"quiet": True}})
        if not self.hello["features"] & FEATURE["QUIET"]:
            raise BeatV2Error("server", "beat v2: QUIET not negotiated", 5)
        fut = self._loop.create_future()
        # Owned frame/parts: the entry may sit in the outbox until
        # the next tick, so a borrowed TX buffer would corrupt it.
        en = _Entry(self._hot_set_frame(key, value, quiet=True), fut, 1,
                    True, quiet=True)
        self._push_out(en)
        return fut

    def publish_quiet(self, channel, message):
        """Fire-and-forget PUBLISH (QUIET); resolves on flush."""
        if self._closed:
            return self._op({"name": "publish", "channel": channel,
                             "message": message, "opts": {"quiet": True}})
        if not self.hello["features"] & FEATURE["QUIET"]:
            raise BeatV2Error("server", "beat v2: QUIET not negotiated", 5)
        fut = self._loop.create_future()
        en = _Entry(self._hot_pub_frame(channel, message, quiet=True),
                    fut, 3, True, quiet=True)
        self._push_out(en)
        return fut

    async def subscribe(self, channel, on_message=None, pattern=False,
                        max_queue=1024):
        """Subscribe; returns an async-iterable subscription with
        recv_many() bulk drain. on_message, when given, is also
        called synchronously per push on the event loop; a handler
        exception tears the connection down (named in the error).
        max_queue bounds the queue (oldest dropped, sub.dropped);
        default 1024, None is unbounded."""
        if self._closed:
            await self._ensure()
        _check_max_queue(max_queue)
        channel = _chan_name(channel, "pattern" if pattern else "channel")
        key = "p:" + channel if pattern else channel
        sub = _AsyncSubscription(self, key, channel, pattern, on_message,
                                 max_queue)
        self._push_cache = None
        self._subs.setdefault(key, set()).add(sub._deliver)
        try:
            if pattern:
                await self._op({"name": "psubscribe", "pattern": channel})
            else:
                await self._op({"name": "subscribe", "channel": channel})
        except BaseException:
            self._subs[key].discard(sub._deliver)
            raise
        return sub

    async def unsubscribe(self, channel=None):
        if channel:
            if not (isinstance(channel, str)
                    and channel.startswith("p:")):
                channel = _chan_name(channel)
            self._push_cache = None
            self._subs.pop(channel, None)
            if channel.startswith("p:"):
                if self._subs:
                    return None
                channel = None
        else:
            self._push_cache = None
            self._subs.clear()
        return await self._op({"name": "unsubscribe", "channel": channel})


class AsyncPoolV2:
    """Asyncio pool of AsyncClientV2 connections, multiplexed.

    There is no exclusive checkout and no per-op queue: each client
    multiplexes FIFO futures on its connection, and hot ops are
    dispatched round-robin straight to a client (no least-loaded
    scan, no checkout wakeup). do(fn) picks the least-loaded client
    (creating one up to size) for multi-op work. Create with
    AsyncPoolV2.create(); hot ops on an empty pool create a client
    on first use via do().
    """

    __slots__ = ("size", "_kw", "_clients", "_n", "_rr", "_closed",
                 "_least_lock", "__weakref__")

    def __init__(self, size=8, **kw):
        if isinstance(size, bool) or not isinstance(size, int) or size < 1:
            raise _local("pool size must be an int >= 1")
        self.size, self._kw = size, kw
        self._clients = []
        self._n = 0
        self._rr = 0
        self._closed = False
        self._least_lock = asyncio.Lock()

    @classmethod
    async def create(cls, size=8, **kw):
        p = cls(size, **kw)
        results = await asyncio.gather(
            *[AsyncClientV2.connect(**kw) for _ in range(size)],
            return_exceptions=True)
        clients = [c for c in results if not isinstance(c, BaseException)]
        errors = [c for c in results if isinstance(c, BaseException)]
        if errors:
            await asyncio.gather(*[c.close() for c in clients],
                                 return_exceptions=True)
            raise errors[0]
        p._clients = clients
        p._n = len(clients)
        return p

    async def _least(self):
        # Serialized: concurrent do() on an empty/dead pool must not
        # each create a client and grow past size. Hot ops never
        # take this lock (round-robin _pick only).
        async with self._least_lock:
            return await self._least_locked()

    async def _least_locked(self):
        if self._closed:
            raise BeatV2Error("closed", "beat v2: pool is closed")
        # Prune dead clients in place: replacing, never growing
        # past size no matter how often connections die.
        alive = [c for c in self._clients if not c.closed]
        if len(alive) != len(self._clients):
            self._clients = alive
            self._n = len(alive)
            self._rr = 0
        best, best_n = None, 0
        for c in self._clients:
            n = c._pending_slots
            if best is None or n < best_n:
                best, best_n = c, n
        if best is None or (best_n > 0 and len(self._clients) < self.size):
            c = await AsyncClientV2.connect(**self._kw)
            if self._closed:
                await c.close()
                raise BeatV2Error("closed", "beat v2: pool is closed")
            self._clients.append(c)
            self._n = len(self._clients)
            return c
        return best

    async def do(self, fn):
        """Run fn(client) on the least-loaded client; await its result."""
        c = await self._least()
        return await fn(c)

    def _pick(self):
        cs, n = self._clients, self._n
        for _ in range(n):
            i = self._rr
            self._rr = i + 1 if i + 1 < n else 0
            c = cs[i]
            if not c.closed:
                return c
        return None

    # Hot ops round-robin inline (no scan, no modulo): the dispatch
    # is a list index and a counter wrap. Closed/empty falls back to
    # _pick/do, which can create a replacement client.
    def get(self, key, **kw):
        cs = self._clients
        if cs:
            i = self._rr
            self._rr = i + 1 if i + 1 < self._n else 0
            c = cs[i]
            if c.closed:
                c = self._pick()
            if c is not None:
                if kw:
                    return c.get(key, **kw)
                # Inline AsyncClientV2.get: one call layer less on
                # the pool hot path (same module, same contract).
                k, frame = c._hot_get
                if frame is None or not ((k is key
                                          and type(key) in (str, bytes))
                                         or c._hot_hit(k, key)):
                    frame = c._prepared(c._prep_get, OP["GET"], key)
                    c._hot_get = (key, frame)
                return c._enqueue_fast(frame, 2, False)
        return self.do(lambda c: c.get(key, **kw))

    def set(self, key, value, **kw):
        cs = self._clients
        if cs:
            i = self._rr
            self._rr = i + 1 if i + 1 < self._n else 0
            c = cs[i]
            if c.closed:
                c = self._pick()
            if c is not None:
                if kw:
                    return c.set(key, value, **kw)
                k, v, frame = c._hot_set
                if frame is None or not ((k is key and v is value
                                          and type(key) in (str, bytes)
                                          and type(value)
                                          in (str, bytes))
                                         or c._hot_hit(k, key, v, value,
                                                       True)):
                    frame = c._hot_set_frame(key, value)
                    c._hot_set = (key, value, frame)
                return c._enqueue_fast(frame, 1, True)
        return self.do(lambda c: c.set(key, value, **kw))

    def delete(self, key, **kw):
        cs = self._clients
        if cs:
            i = self._rr
            self._rr = i + 1 if i + 1 < self._n else 0
            c = cs[i]
            if c.closed:
                c = self._pick()
            if c is not None:
                if kw:
                    return c.delete(key, **kw)
                k, frame = c._hot_del
                if frame is None or not ((k is key
                                          and type(key) in (str, bytes))
                                         or c._hot_hit(k, key)):
                    frame = c._prepared(c._prep_del, OP["DEL"], key)
                    c._hot_del = (key, frame)
                return c._enqueue_fast(frame, 3, True)
        return self.do(lambda c: c.delete(key, **kw))

    def incr(self, key, **kw):
        cs = self._clients
        if cs:
            i = self._rr
            self._rr = i + 1 if i + 1 < self._n else 0
            c = cs[i]
            if c.closed:
                c = self._pick()
            if c is not None:
                if kw:
                    return c.incr(key, **kw)
                k, frame = c._hot_incr
                if frame is None or not ((k is key
                                          and type(key) in (str, bytes))
                                         or c._hot_hit(k, key)):
                    frame = c._prepared(c._prep_incr, OP["INCR"], key)
                    c._hot_incr = (key, frame)
                return c._enqueue_fast(frame, 3, True)
        return self.do(lambda c: c.incr(key, **kw))

    def publish(self, channel, message, **kw):
        cs = self._clients
        if cs:
            i = self._rr
            self._rr = i + 1 if i + 1 < self._n else 0
            c = cs[i]
            if c.closed:
                c = self._pick()
            if c is not None:
                if kw:
                    return c.publish(channel, message, **kw)
                ch, msg, frame = c._hot_pub
                if frame is None or not ((ch is channel
                                          and msg is message
                                          and type(channel)
                                          in (str, bytes)
                                          and type(message)
                                          in (str, bytes))
                                         or c._hot_hit(ch, channel, msg,
                                                       message, True)):
                    frame = c._hot_pub_frame(channel, message)
                    c._hot_pub = (channel, message, frame)
                return c._enqueue_fast(frame, 3, True)
        return self.do(lambda c: c.publish(channel, message, **kw))

    def pipeline(self, ops, **kw):
        c = self._pick()
        if c is None:
            return self.do(lambda c: c.pipeline(ops, **kw))
        return c.pipeline(ops, **kw)

    def write_pipeline(self, ops, **kw):
        c = self._pick()
        if c is None:
            return self.do(lambda c: c.write_pipeline(ops, **kw))
        return c.write_pipeline(ops, **kw)

    def get_many(self, keys):
        c = self._pick()
        if c is None:
            return self.do(lambda c: c.get_many(keys))
        return c.get_many(keys)

    def set_many(self, pairs):
        c = self._pick()
        if c is None:
            return self.do(lambda c: c.set_many(pairs))
        return c.set_many(pairs)

    def batch(self, ops, **kw):
        c = self._pick()
        if c is None:
            return self.do(lambda c: c.batch(ops, **kw))
        return c.batch(ops, **kw)

    async def close(self):
        self._closed = True
        await asyncio.gather(*[c.close() for c in self._clients],
                             return_exceptions=True)
        self._clients = []
        self._n = 0
        self._rr = 0


for _m in ("ping", "get_string", "incrby", "decrby",
           "addset", "delset", "hasset", "card", "members", "scan",
           "expire", "ttl",
           "setex", "channels", "stats", "hset", "hget", "hdel",
           "hgetall", "hlen", "hincrby", "mget", "mset"):
    setattr(AsyncPoolV2, _m,
            (lambda name: lambda self, *a, **k:
             getattr(self._pick(), name)(*a, **k)
             if self._clients else
             self.do(lambda c: getattr(c, name)(*a, **k)))(_m))


def connect_v2(*a, **kw):
    """Dial + HELLO one sync ClientV2."""
    return ClientV2.connect(*a, **kw)


def connect_auto(*a, **kw):
    """Alias of connect_v2 (kept name; no v1 fallback)."""
    return ClientV2.connect(*a, **kw)
