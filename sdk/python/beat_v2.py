"""BEAT Protocol v2.2.1 client for Python >= 3.9. Stdlib only.

Spec: beat-protocol-design.md v2.2.1 (8-byte header, HELLO negotiation,
BATCH/QUIET/PUSH, extension TLVs, durability L0-L3, structured errors).
v1 stays in beat.py untouched; connect_auto() falls back to it only when
the caller allows (never silently with auth/binary requirements).

Safety contract (spec 9E/22): mutations are NEVER auto-retried. IO failure
or timeout after the frame was flushed surfaces
execution_state="MAYBE_COMMITTED" (maybe_committed=True); before flush it
is "NOT_EXECUTED". Reconnect redials + HELLO + resubscribes only.
BATCH is an envelope, not a transaction (9A).
"""
import asyncio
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
    if isinstance(v, int):
        return str(v).encode()
    raise _local(f"{what} must be str or bytes")


def idempotency_key():
    """Fresh 128-bit idempotency key for safe mutation retry (spec 18)."""
    return os.urandom(16)


# ------------------------------------------------------------------- codec
def build_ext(durability=None, deadline_ms=None, idempotency_key=None,
              trace_id=None):
    """Encode extension TLVs (durability/deadline/idempotency/trace); None when empty."""
    parts = []
    if durability is not None:
        if not isinstance(durability, int) or not 0 <= durability <= 3:
            raise _local("durability must be 0..3 (L0..L3)")
        parts.append(bytes([0x01, 1, 0, durability]))
    if deadline_ms is not None:
        if not isinstance(deadline_ms, int) or not 0 <= deadline_ms <= 600000:
            raise _local("deadline_ms must be 0..600000")
        parts.append(struct.pack("<BHI", 0x02, 4, deadline_ms))
    for typ, v, what in ((0x03, idempotency_key, "idempotency_key"),
                         (0x04, trace_id, "trace_id")):
        if v is None:
            continue
        b = to_bytes(v, what)
        if len(b) != 16:
            raise _local(f"{what} must be exactly 16 bytes")
        parts.append(struct.pack("<BH", typ, 16) + b)
    if not parts:
        return None
    body = b"".join(parts)
    return struct.pack("<H", len(body) + 2) + body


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
    key = key or b""
    args = args or b""
    ext = ext or b""
    flags = ((FLAG["QUIET"] if quiet else 0) |
             (FLAG["HAS_ID"] if corr_id is not None else 0) |
             (FLAG["BATCH"] if batch else 0) |
             (FLAG["HAS_EXT"] if ext else 0))
    body_len = len(ext) + len(key) + len(args)
    head = struct.pack("<BBHI", opcode, flags, len(key), body_len)
    if corr_id is not None:
        head += struct.pack("<I", corr_id & 0xFFFFFFFF)
    return head + ext + key + args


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
        value = v.decode() if decode else v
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
        k = bytes(body[p:p + klen]).decode()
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
            details["limit_name"] = v.decode()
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
        s = bytes(body[p:p + n]).decode()
        p += n
        return s

    channel, pattern = read_str(), read_str()
    if p + 16 > len(body):
        raise _proto("truncated PUSH seq/epoch")
    seq, epoch = struct.unpack_from("<QQ", body, p)
    p += 16
    payload = bytes(body[p:])
    return {"channel": channel, "pattern": pattern or None, "seq": seq,
            "epoch": epoch, "message": payload.decode() if decode else payload,
            "gap": False}


# ------------------------------------------------------------------- HELLO
def encode_hello_request(features_supported=ALL_FEATURES, features_required=0,
                         max_frame_body_recv=MAX_FRAME,
                         max_value_recv=MAX_VALUE,
                         max_push_payload_recv=MAX_PUSH, client_id=None,
                         client_name=None, sdk_name="beat-py",
                         sdk_version="0.2.0"):
    """Encode the HELLO negotiation request frame."""
    tlvs = []
    for typ, v, mx in ((0x01, client_name, 64), (0x02, sdk_name, 64),
                       (0x03, sdk_version, 32)):
        if v:
            b = str(v).encode()[:mx]
            tlvs.append(struct.pack("<BH", typ, len(b)) + b)
    fixed = struct.pack("<HHIIIII", 2, 2, features_supported,
                        features_required, max_frame_body_recv,
                        max_value_recv, max_push_payload_recv)
    cid = to_bytes(client_id, "client_id")[:16] if client_id else b""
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
            h["node_id"] = v.decode()
        elif typ == 0x42:
            h["server_version"] = v.decode()
        elif typ == 0x43 and ln == 4:
            h["max_frame_body_to_server"] = struct.unpack("<I", v)[0]
        elif typ == 0x44 and ln == 4:
            h["max_value_to_server"] = struct.unpack("<I", v)[0]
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
    name, opts = d["name"], d.get("opts") or {}
    if name not in OP and name.upper() not in OP:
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
        if not isinstance(t, int) or not 1 <= t <= 2147483647:
            raise _local("ttl_ms must be 1..2147483647 (spec 23)")
        return _i64(t, "ttl_ms")

    def page_of():
        count = d.get("count", 1000)
        if not isinstance(count, int) or not 1 <= count <= 10000:
            raise _local("count must be 1..10000")
        return struct.pack("<QI", d.get("cursor", 0), count)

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
        args = struct.pack("<I", (d.get("target_id") or 0) & 0xFFFFFFFF)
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
        if not 1 <= len(keys) <= 10000:
            raise _local("mget count must be 1..10000")
        args = struct.pack("<I", len(keys)) + b"".join(
            _u16len(key_of(k), "key") for k in keys)
    elif name == "mset":
        pairs = d.get("pairs") or []
        if not 1 <= len(pairs) <= 10000:
            raise _local("mset count must be 1..10000")
        parts = [struct.pack("<I", len(pairs))]
        for k, v in pairs:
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
        return body.decode() if decode else body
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
        return body.decode() if decode else body
    if typ == REPLY["NULL"]:
        return None
    if typ == REPLY["INT"]:
        return struct.unpack("<q", body)[0]
    if typ == REPLY["BOOL"]:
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
        return body.decode() if decode else bytes(body)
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
        return parse_array_body(bytes(buf[off:off + length]), decode)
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
        return body.decode() if decode else bytes(body)
    if typ == 4:
        return None
    if typ == 2:
        return _i64_at(buf, off)[0]
    if typ == 3:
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
                 "_types", "_errs")

    def __init__(self, n, expect_codes, quiet_mask, decode):
        super().__init__([None] * n)
        self._expect = expect_codes      # bytes of _EXP codes
        self._quiet = quiet_mask         # bytes 0/1 or None
        self._decode = decode
        self._slots = [None] * n         # chunk bytes -> materialized tuple
        self._offlen = [0] * (2 * n)
        self._types = bytearray(b"\xff" * n)
        self._errs = None

    def _put(self, i, buf, off, length, typ):
        self._slots[i] = buf
        self._offlen[2 * i] = off
        self._offlen[2 * i + 1] = length
        self._types[i] = typ

    def _fail_all(self, err):
        if self._errs is None:
            self._errs = [None] * len(self)
        quiet = self._quiet
        for i in range(len(self)):
            if self._types[i] == 0xFF and not (quiet and quiet[i]) \
                    and self._errs[i] is None:
                self._errs[i] = err

    def _materialize(self, i):
        slot = self._slots[i]
        if type(slot) is tuple:
            return slot
        if self._quiet and self._quiet[i]:
            r = (True, None)
        elif self._errs and self._errs[i] is not None:
            r = (False, self._errs[i])
        elif self._types[i] == 0xFF:
            r = (False, _proto("result slot never filled"))
        else:
            try:
                r = (True, _convert_at(self._expect[i], self._types[i], slot,
                                       self._offlen[2 * i],
                                       self._offlen[2 * i + 1], self._decode))
            except BeatV2Error as e:
                r = (False, e)
        self._slots[i] = r
        list.__setitem__(self, i, r)
        return r

    def __getitem__(self, i):
        if type(i) is slice:
            return [self._materialize(j)
                    for j in range(*i.indices(len(self)))]
        return self._materialize(i if i >= 0 else len(self) + i)

    def __setitem__(self, i, v):
        self._slots[i] = v
        list.__setitem__(self, i, v)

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


class BatchV2:
    """Reusable batch/pipeline builder. BATCH is not a transaction (9A)."""

    def __init__(self):
        self.ops = []
        self.version = 0
        self._cache = None
        self._batch_cache = None

    def add(self, d):
        self.ops.append(d)
        self.version += 1
        return self

    def __len__(self):
        return len(self.ops)

    def reset(self):
        self.ops.clear()
        self.version += 1
        return self

    def ping(self, payload=None):
        return self.add({"name": "ping", "payload": payload})

    def get(self, key, **opts):
        return self.add({"name": "get", "key": key, "opts": opts})

    def set(self, key, value, **opts):
        return self.add({"name": "set", "key": key, "value": value, "opts": opts})

    def delete(self, key, **opts):
        return self.add({"name": "del", "key": key, "opts": opts})

    def incr(self, key, **opts):
        return self.add({"name": "incr", "key": key, "opts": opts})

    def incrby(self, key, delta, **opts):
        return self.add({"name": "incrby", "key": key, "delta": delta, "opts": opts})

    def decrby(self, key, delta, **opts):
        return self.add({"name": "decrby", "key": key, "delta": delta, "opts": opts})

    def addset(self, key, member, **opts):
        return self.add({"name": "addset", "key": key, "member": member, "opts": opts})

    def delset(self, key, member, **opts):
        return self.add({"name": "delset", "key": key, "member": member, "opts": opts})

    def hasset(self, key, member, **opts):
        return self.add({"name": "hasset", "key": key, "member": member, "opts": opts})

    def card(self, key, **opts):
        return self.add({"name": "card", "key": key, "opts": opts})

    def members(self, key, cursor=0, count=1000, **opts):
        return self.add({"name": "members", "key": key, "cursor": cursor,
                         "count": count, "opts": opts})

    def expire(self, key, ttl_ms, **opts):
        return self.add({"name": "expire", "key": key, "ttl_ms": ttl_ms, "opts": opts})

    def ttl(self, key, **opts):
        return self.add({"name": "ttl", "key": key, "opts": opts})

    def setex(self, key, ttl_ms, value, **opts):
        return self.add({"name": "setex", "key": key, "ttl_ms": ttl_ms,
                         "value": value, "opts": opts})

    def publish(self, channel, message, **opts):
        return self.add({"name": "publish", "channel": channel,
                         "message": message, "opts": opts})

    def hset(self, key, field, value, **opts):
        return self.add({"name": "hset", "key": key, "field": field,
                         "value": value, "opts": opts})

    def hget(self, key, field, **opts):
        return self.add({"name": "hget", "key": key, "field": field, "opts": opts})

    def mget(self, keys, **opts):
        return self.add({"name": "mget", "keys": keys, "opts": opts})

    def mset(self, pairs, **opts):
        return self.add({"name": "mset", "pairs": pairs, "opts": opts})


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
    def __init__(self, host="127.0.0.1", port=5555, *, addr=None, timeout=None,
                 hello_timeout=1.0, decode="bytes", features_required=0,
                 client_id=None, client_name=None, auth_token=None,
                 allow_insecure_auth=False, allow_v1_fallback=False,
                 auto_reconnect=False, on_push=None, on_gap=None,
                 tls_ca=None, tls_cert=None, tls_key=None,
                 tls_servername=None, tls_insecure=False, use_tls=False):
        if addr:
            host, _, p = addr.rpartition(":")
            port = int(p)
        self.host, self.port = host, port
        self.timeout = timeout
        self.hello_timeout = hello_timeout
        self.decode = decode == "utf8"
        self.features_required = features_required
        self.client_id, self.client_name = client_id, client_name
        self.auth_token = auth_token
        self.allow_insecure_auth = allow_insecure_auth
        self.allow_v1_fallback = allow_v1_fallback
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
        self._push_cache = None  # (channel, epoch, seq, handlers tuple)
        self._next_id = 1
        # Prepared-frame cache: last key/value per hot op.
        self._hot_get = (None, None)
        self._hot_set = (None, None, None)
        self._hot_incr = (None, None)
        self._hot_del = (None, None)
        self._hot_pub = (None, None, None)

    @property
    def _lim(self):
        h = self.hello
        if h:
            return {"max_key": h["max_key"],
                    "max_value_to_server": h["max_value_to_server"],
                    "max_frame_body_to_server": h["max_frame_body_to_server"],
                    "max_push_payload": h["max_push_payload"]}
        return {"max_key": 1024, "max_value_to_server": MAX_VALUE,
                "max_frame_body_to_server": MAX_FRAME,
                "max_push_payload": MAX_PUSH}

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
        if self.hello["proto"] != 2:
            raise BeatV2Error("version",
                              f"beat v2: server selected proto "
                              f"{self.hello['proto']}", 4)

    def _route_push(self, frame):
        return self._route_push_body(frame.body)

    def _route_push_body(self, body):
        # Fast lane: same channel, no pattern, same epoch as last push.
        cache = self._push_cache
        if cache is not None and len(body) >= 2:
            clen = body[0] | (body[1] << 8)
            if 2 + clen + 2 <= len(body) and \
                    bytes(body[2:2 + clen]) == cache[0] and \
                    body[2 + clen:4 + clen] == b"\x00\x00":
                seq_off = 4 + clen
                if seq_off + 16 <= len(body):
                    seq = int.from_bytes(body[seq_off:seq_off + 8], "little")
                    epoch = int.from_bytes(body[seq_off + 8:seq_off + 16],
                                           "little")
                    if epoch == cache[1]:
                        payload = bytes(body[seq_off + 16:])
                        msg = {"channel": cache[3], "pattern": None,
                               "seq": seq, "epoch": epoch,
                               "message": payload.decode()
                               if self.decode else payload,
                               "gap": seq != cache[2] + 1}
                        self._push_cache = (cache[0], epoch, seq, cache[3],
                                            cache[4])
                        if msg["gap"] and self.on_gap:
                            self.on_gap(msg)
                        if cache[4]:
                            for h in cache[4]:
                                h(msg)
                        elif self.on_push:
                            self.on_push(msg)
                        return msg
        msg = parse_push_body(body, self.decode)
        seen_key = (msg["epoch"], msg["channel"])
        prev = self._seq_seen.get(seen_key)
        msg["gap"] = prev is not None and msg["seq"] != prev + 1
        self._seq_seen[seen_key] = msg["seq"]
        if msg["gap"] and self.on_gap:
            self.on_gap(msg)
        delivered = False
        handlers = self._subs.get(msg["channel"], ())
        for h in list(handlers):
            h(msg)
            delivered = True
        if msg["pattern"]:
            for h in list(self._subs.get("p:" + msg["pattern"], ())):
                h(msg)
                delivered = True
        else:
            if cache is not None:
                self._seq_seen[(cache[1], cache[3])] = cache[2]
            self._push_cache = (msg["channel"].encode(), msg["epoch"],
                                msg["seq"], msg["channel"],
                                tuple(handlers))
        if not delivered and self.on_push:
            self.on_push(msg)
        return msg

    def next_correlation_id(self):
        self._next_id = (self._next_id + 1) & 0xFFFFFFFF or 1
        return self._next_id

    def _plan(self, ops, batch_opts=None):
        """Prepared pipeline/batch plan, cached on BatchV2 by version:
        (payload, slot_indices, expect_codes, quiet_mask, mutation, n)."""
        is_batch = isinstance(ops, BatchV2)
        lst = ops.ops if is_batch else ops
        cache_attr = "_batch_cache" if batch_opts is not None else "_cache"
        if is_batch:
            cached = getattr(ops, cache_attr)
            if cached and cached[0] == ops.version:
                return cached[1]
        frames = []
        for d in lst:
            feature_gate(d, self.hello["features"])
            if batch_opts is not None and d["name"] in (
                    "hello", "quit", "subscribe", "psubscribe",
                    "unsubscribe", "auth", "batch"):
                raise _local(f"{d['name']} illegal inside BATCH (spec 9A)")
            frames.append(encode_op(d, self._lim))
        if batch_opts is not None:
            ext = build_ext(batch_opts.get("durability"),
                            batch_opts.get("deadline_ms"),
                            batch_opts.get("idempotency_key"),
                            batch_opts.get("trace_id"))
            payload = encode_frame(OP["BATCH"], None, b"".join(frames),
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
            expect[i] = _EXP[_EXPECT.get(d["name"], "any")]
            if d["name"] in _WRITE or d["name"] == "publish":
                mutation = True
            if (d.get("opts") or {}).get("quiet"):
                quiet[i] = 1
                any_quiet = True
            else:
                slots.append(i)
        plan = (payload, tuple(slots), bytes(expect),
                bytes(quiet) if any_quiet else None, mutation, n)
        if is_batch and (batch_opts is None or not any(
                batch_opts.get(k) for k in ("id", "durability",
                                            "deadline_ms",
                                            "idempotency_key", "trace_id"))):
            setattr(ops, cache_attr, (ops.version, plan))
        return plan

    def _collect_batch_lazy(self, body, slots, results, next_idx):
        """Scan BATCH_REPLY sub-frames by offset into lazy results."""
        off, end = 0, len(body)
        max_body = self.hello["max_frame_body"]
        while off < end:
            if end - off < 8:
                raise _proto("BATCH_REPLY sub-frames do not tile body")
            typ, flags = body[off], body[off + 1]
            if typ in (9, 8):
                raise _proto("nested BATCH_REPLY/PUSH inside batch")
            if flags & ~0x16:
                raise _proto(f"reserved reply flag bits set (0x{flags:02x})")
            body_len = _u32_at(body, off + 4)[0]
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
                results._types[i] = 7
            else:
                results._put(i, body, p, off + total - p, typ)
            off += total
        return next_idx


# ------------------------------------------------------------- sync client
class Subscription:
    """Sync subscription: poll() / iterate with timeout."""

    def __init__(self, client, channel, pattern, queue):
        self._client, self.channel, self.pattern = client, channel, pattern
        self._queue = queue
        self.closed = False

    def poll(self, timeout=None):
        """Next push message dict, or None on timeout."""
        deadline = None if timeout is None else time.monotonic() + timeout
        while not self._queue:
            if self.closed:
                return None
            remain = None if deadline is None else deadline - time.monotonic()
            if remain is not None and remain <= 0:
                return None
            self._client._pump(remain)
        return self._queue.pop(0)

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
        self._client._unsubscribe_local(self.channel, self.pattern)


class ClientV2(_Base):
    """Sync v2 client. One connection; not thread-safe (use PoolV2)."""

    def __init__(self, *a, **kw):
        super().__init__(*a, **kw)
        self._sock = None
        self._buf = b""
        self._buf_off = 0
        self._closed = True
        self._ever = False
        self._push_queue = []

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
        self._buf = b""
        self._buf_off = 0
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
                    self._buf = self._buf[frame.consumed:]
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
            self._op({"name": "quit"})
        except BeatV2Error:
            pass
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
        try:
            self._sock.sendall(payload)
        except OSError as e:
            self._teardown()
            raise BeatV2Error(
                "io", f"beat v2: write failed: {e}",
                execution_state="MAYBE_COMMITTED" if mutation
                else "NOT_EXECUTED") from e

    def _read_frame(self, mutation, deadline=None):
        while True:
            if len(self._buf) - self._buf_off >= 8:
                frame = decode_frame(self._buf, self._buf_off,
                                     self.hello["max_frame_body"])
                if frame:
                    self._buf_off += frame.consumed
                    if self._buf_off == len(self._buf):
                        self._buf = b""
                        self._buf_off = 0
                    elif self._buf_off > 65536:
                        self._buf = self._buf[self._buf_off:]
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
                chunk = self._sock.recv(65536)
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
            if not chunk:
                self._teardown()
                raise BeatV2Error(
                    "closed", "beat v2: connection closed",
                    execution_state="MAYBE_COMMITTED" if mutation
                    else "NOT_EXECUTED")
            if self._buf_off:
                self._buf = self._buf[self._buf_off:] + chunk
                self._buf_off = 0
            else:
                self._buf += chunk

    def _pump(self, timeout):
        """Read available pushes for up to timeout seconds (subscribe poll)."""
        buf, off = self._buf, self._buf_off
        if len(buf) - off < 8:
            r, _, _ = select.select([self._sock], [], [], timeout)
            if not r:
                return
            chunk = self._sock.recv(65536)
            if not chunk:
                self._teardown()
                raise BeatV2Error("closed", "beat v2: connection closed")
            buf = buf[off:] + chunk if off else buf + chunk
            off = 0
        mv = memoryview(buf)
        while len(buf) - off >= 8:
            body_len = _u32_at(buf, off + 4)[0]
            total = 8 + (4 if buf[off + 1] & 2 else 0) + body_len
            if len(buf) - off < total:
                break
            typ = buf[off]
            p = off + 8 + (4 if buf[off + 1] & 2 else 0)
            if buf[off + 1] & 0x10:
                p += buf[p] | (buf[p + 1] << 8)
            off += total
            if typ == 8:  # PUSH
                self._route_push_body(mv[p:off])
        self._buf = buf[off:] if off else buf
        self._buf_off = 0

    def _op(self, d):
        self._ensure()
        opts = d.get("opts") or {}
        feature_gate(d, self.hello["features"])
        frame = encode_op(d, self._lim)
        mutation = d["name"] in _WRITE or d["name"] == "publish"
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
        value = _convert_at(_EXP[_EXPECT.get(d["name"], "any")], reply.type,
                            reply.body, 0, len(reply.body), self.decode)
        if opts.get("meta"):
            return {"value": value, "ext": reply.ext, "id": reply.id}
        return value

    def _fast_op(self, frame, expect_code, mutation):
        """Hot sync op: prepared frame, inline reply scan. Falls back to
        the general frame reader on push/partial/ext/error replies."""
        sock = self._sock
        try:
            sock.sendall(frame)
        except OSError as e:
            self._teardown()
            raise BeatV2Error(
                "io", f"beat v2: write failed: {e}",
                execution_state="MAYBE_COMMITTED" if mutation
                else "NOT_EXECUTED") from e
        buf, off = self._buf, self._buf_off
        decode = self.decode
        while True:
            if len(buf) - off >= 8:
                typ, flags = buf[off], buf[off + 1]
                body_len = _u32_at(buf, off + 4)[0]
                total = 8 + (4 if flags & 2 else 0) + body_len
                if len(buf) - off >= total:
                    if flags == 0 and typ <= 6:
                        self._buf = buf[off + total:] if off + total < len(buf) else b""
                        self._buf_off = 0
                        self.last_meta = None
                        if expect_code == 1:
                            if typ != 0:
                                raise _proto(f"expected OK, got type {typ}")
                            return None
                        if expect_code == 2:
                            if typ == 4:
                                return None
                            if typ != 1:
                                raise _proto(
                                    f"expected VALUE/NULL, got type {typ}")
                            body = buf[off + 8:off + total]
                            return body.decode() if decode else body
                        if expect_code == 3:
                            if typ != 2 or body_len != 8:
                                raise _proto(
                                    f"expected INT(8), got type {typ} "
                                    f"len {body_len}")
                            return _i64_at(buf, off + 8)[0]
                        return _convert_at(expect_code, typ, buf, off + 8,
                                           body_len, self.decode)
                    break  # general path below
            try:
                chunk = sock.recv(65536)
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
            if not chunk:
                self._teardown()
                raise BeatV2Error(
                    "closed", "beat v2: connection closed",
                    execution_state="MAYBE_COMMITTED" if mutation
                    else "NOT_EXECUTED")
            buf = buf[off:] + chunk if off else buf + chunk
            off = 0
        self._buf, self._buf_off = buf, off
        while True:
            reply = self._read_frame(mutation)
            if reply.type == 8:
                self._route_push(reply)
                continue
            break
        self.last_meta = reply.ext
        if reply.type == 7:
            raise parse_error_body(reply.body, reply.ext)
        return _convert_at(expect_code, reply.type, reply.body, 0,
                           len(reply.body), self.decode)

    def pipeline(self, ops, timeout=None):
        """N frames, one write, lazy per-op (ok, value|error) results."""
        self._ensure()
        payload, slots, expect, quiet, mutation, n = self._plan(ops)
        results = LazyResults(n, expect, quiet, self.decode)
        if not slots:
            self._send(payload, mutation)
            return results
        self._send(payload, mutation)
        deadline = time.monotonic() + timeout if timeout else None
        buf, off = self._buf, self._buf_off
        next_idx = 0
        max_body = self.hello["max_frame_body"]
        try:
            while next_idx < len(slots):
                while len(buf) - off >= 8:
                    typ, flags = buf[off], buf[off + 1]
                    body_len = _u32_at(buf, off + 4)[0]
                    if body_len > max_body:
                        raise _proto("reply body_len exceeds negotiated cap")
                    total = 8 + (4 if flags & 2 else 0) + body_len
                    if len(buf) - off < total:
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
                    if typ == 8:  # PUSH interleaved
                        self._route_push(Frame(typ, flags, None, ext,
                                               bytes(buf[p:off]), total))
                        continue
                    if flags & ~0x16:
                        raise _proto("reserved reply flag bits set")
                    i = slots[next_idx]
                    next_idx += 1
                    if typ == 7:  # ERROR
                        if results._errs is None:
                            results._errs = [None] * n
                        results._errs[i] = parse_error_body(buf[p:off], ext)
                        results._types[i] = 7
                    else:
                        results._put(i, buf, p, off - p, typ)
                    if next_idx >= len(slots):
                        break
                if next_idx >= len(slots):
                    break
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
                    chunk = self._sock.recv(65536)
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
                if not chunk:
                    self._teardown()
                    raise BeatV2Error(
                        "closed", "beat v2: connection closed",
                        execution_state="MAYBE_COMMITTED" if mutation
                        else "NOT_EXECUTED")
                buf = buf[off:] + chunk if off else buf + chunk
                off = 0
        except BeatV2Error as e:
            self._buf = buf[off:] if off else buf
            self._buf_off = 0
            results._fail_all(e)
            return results
        self._buf = buf[off:] if off < len(buf) else b""
        self._buf_off = 0
        return results

    def batch(self, ops, **opts):
        """BATCH envelope (9A): one frame, one WAL barrier, NOT atomic."""
        self._ensure()
        if not self.hello["features"] & FEATURE["BATCH"]:
            raise BeatV2Error("server", "beat v2: BATCH not negotiated", 5)
        lst = ops.ops if isinstance(ops, BatchV2) else ops
        if len(lst) > (self.hello["max_batch_ops"] or 10000):
            raise _local(f"batch {len(lst)} > max_batch_ops", 10)
        if opts.get("idempotency_key") is not None:
            raise _local("idempotency_key on outer BATCH invalid "
                         "(per-sub-op only, spec 14)")
        payload, slots, expect, quiet, mutation, n = self._plan(ops, opts)
        results = LazyResults(n, expect, quiet, self.decode)
        self._send(payload, mutation)
        next_idx = 0
        while True:
            reply = self._read_frame(mutation)
            if reply.type == 8:
                self._route_push(reply)
                continue
            if reply.type == 7:
                raise parse_error_body(reply.body, reply.ext)
            if reply.type != 9:  # BATCH_REPLY
                raise _proto(f"expected BATCH_REPLY, got type {reply.type}")
            self.last_meta = reply.ext
            next_idx = self._collect_batch_lazy(reply.body, slots, results,
                                                next_idx)
            if not reply.flags & FLAG["MORE"]:
                break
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
            if frame is not None and k == key:
                return self._fast_op(frame, 2, False)
            frame = encode_op({"name": "get", "key": key}, self._lim)
            self._hot_get = (key, frame)
            return self._fast_op(frame, 2, False)
        return self._op({"name": "get", "key": key, "opts": opts})

    def get_string(self, key, **opts):
        v = self.get(key, **opts)
        return None if v is None else v.decode()

    def set(self, key, value, **opts):
        if not opts and not self._closed:
            k, v, frame = self._hot_set
            if frame is not None and k == key and v == value:
                return self._fast_op(frame, 1, True)
            frame = encode_op({"name": "set", "key": key, "value": value},
                              self._lim)
            self._hot_set = (key, value, frame)
            return self._fast_op(frame, 1, True)
        return self._op({"name": "set", "key": key, "value": value, "opts": opts})

    def delete(self, key, **opts):
        if not opts and not self._closed:
            k, frame = self._hot_del
            if frame is not None and k == key:
                return self._fast_op(frame, 3, True)
            frame = encode_op({"name": "del", "key": key}, self._lim)
            self._hot_del = (key, frame)
            return self._fast_op(frame, 3, True)
        return self._op({"name": "del", "key": key, "opts": opts})

    def incr(self, key, **opts):
        if not opts and not self._closed:
            k, frame = self._hot_incr
            if frame is not None and k == key:
                return self._fast_op(frame, 3, True)
            frame = encode_op({"name": "incr", "key": key}, self._lim)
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
        out, cursor = [], 0
        while True:
            page = self.members_page(key, cursor, 1000, **opts)
            out.extend(page["items"])
            cursor = page["next_cursor"]
            if not cursor:
                return out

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
            if frame is not None and ch == channel and msg == message:
                return self._fast_op(frame, 3, True)
            frame = encode_op({"name": "publish", "channel": channel,
                               "message": message}, self._lim)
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
        return self._op({"name": "mget", "keys": keys, "opts": opts})

    def mset(self, pairs, **opts):
        return self._op({"name": "mset", "pairs": pairs, "opts": opts})

    def subscribe(self, channel, on_message=None, pattern=False):
        self._ensure()
        queue = []

        def handler(msg):
            queue.append(msg)
            if on_message:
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
        sub = Subscription(self, channel, pattern, queue)
        sub._handler = handler
        return sub

    def psubscribe(self, pattern, on_message=None):
        return self.subscribe(pattern, on_message, pattern=True)

    def _unsubscribe_local(self, channel, pattern):
        key = "p:" + channel if pattern else channel
        self._push_cache = None
        self._subs.pop(key, None)
        if not self._closed:
            try:
                self._op({"name": "unsubscribe",
                          "channel": None if pattern else channel})
            except BeatV2Error:
                pass

    def unsubscribe(self, channel=None):
        if channel:
            self._push_cache = None
            self._subs.pop(channel, None)
        else:
            self._subs.clear()
        return self._op({"name": "unsubscribe", "channel": channel})


class PoolV2:
    """Thread-safe sync pool; direct ops borrow a connection."""

    def __init__(self, size=8, **kw):
        self.size = size
        self._kw = kw
        self._idle = []
        self._lock = threading.Lock()
        self._created = 0
        self._sem = threading.BoundedSemaphore(size)

    @classmethod
    def create(cls, size=8, prewarm=True, **kw):
        p = cls(size, **kw)
        if prewarm:
            p._idle = [ClientV2.connect(**kw) for _ in range(size)]
            p._created = size
        return p

    def acquire(self, timeout=None):
        if not self._sem.acquire(timeout=timeout):
            raise BeatV2Error("pool_exhausted", "beat v2: pool exhausted")
        with self._lock:
            if self._idle:
                return self._idle.pop()
        try:
            return ClientV2.connect(**self._kw)
        except BaseException:
            self._sem.release()
            raise

    def release(self, c):
        with self._lock:
            if not c.closed and len(self._idle) < self.size:
                self._idle.append(c)
                c = None
        if c is not None:
            c.close()
        self._sem.release()

    def do(self, fn):
        c = self.acquire()
        try:
            return fn(c)
        finally:
            self.release(c)

    def close(self):
        with self._lock:
            idle, self._idle = self._idle, []
        for c in idle:
            c.close()


for _m in ("ping", "get", "get_string", "set", "delete", "incr", "incrby",
           "decrby", "setctr", "addset", "delset", "hasset", "card",
           "members", "expire", "ttl", "setex", "addsetex", "publish",
           "channels", "stats", "hset", "hget", "hdel", "hgetall", "hlen",
           "hincrby", "mget", "mset", "pipeline", "batch"):
    setattr(PoolV2, _m,
            (lambda name: lambda self, *a, **k:
             self.do(lambda c: getattr(c, name)(*a, **k)))(_m))


# ------------------------------------------------------------ async client
class _Entry:
    __slots__ = ("frame", "fut", "expect", "mutation", "quiet", "lazy",
                 "slots", "next", "batch", "meta", "timer", "written",
                 "deadline")

    def __init__(self, frame, fut, expect, mutation, quiet=False, lazy=None,
                 slots=None, batch=False, meta=False):
        self.frame, self.fut, self.expect = frame, fut, expect
        self.mutation, self.quiet = mutation, quiet
        self.lazy, self.slots, self.next = lazy, slots, 0
        self.batch, self.meta = batch, meta
        self.timer, self.written = None, False
        self.deadline = None


async def _await_then(fut, value):
    await fut
    return value


class AsyncClientV2(_Base):
    """asyncio v2 client: FIFO futures, same-tick write coalescing."""

    def __init__(self, *a, **kw):
        super().__init__(*a, **kw)
        self._reader = None
        self._writer = None
        self._pending = []
        self._head = 0
        self._outbox = []
        self._flush_queued = False
        self._closed = True
        self._ever = False
        self._read_task = None
        self._buf = b""
        self._peak = 0
        self._watchdog = None  # one timer for the FIFO head deadline

    @property
    def closed(self):
        return self._closed

    @property
    def pending_count(self):
        return len(self._pending) - self._head + len(self._outbox)

    @classmethod
    async def connect(cls, *a, **kw):
        c = cls(*a, **kw)
        await c._dial()
        return c

    async def _dial(self):
        ctx = _ssl_context(**self._tls) if self.use_tls else None
        self._reader, self._writer = await asyncio.wait_for(
            asyncio.open_connection(
                self.host, self.port, ssl=ctx,
                server_hostname=(self._tls["tls_servername"] or self.host)
                if ctx else None),
            self.timeout)
        sock = self._writer.get_extra_info("socket")
        if sock:
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self._buf = b""
        self._pending, self._head, self._outbox = [], 0, []
        try:
            await self._hello_async()
            self._closed = False
            self._ever = True
            self._read_task = asyncio.ensure_future(self._read_loop())
            if self.auth_token and self.hello["auth_required"]:
                await self._auth()
            for key in list(self._subs):
                if key.startswith("p:"):
                    await self._op({"name": "psubscribe", "pattern": key[2:]})
                else:
                    await self._op({"name": "subscribe", "channel": key})
        except BaseException:
            self._closed = True
            if self._read_task:
                self._read_task.cancel()
            self._writer.close()
            raise

    async def _hello_async(self):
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
                chunk = await asyncio.wait_for(self._reader.read(65536),
                                               remain)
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
        subs = self._subs
        self._teardown(BeatV2Error("closed", "beat v2: reconnecting"))
        self._subs = subs
        await self._dial()
        return self

    async def close(self):
        if self._closed:
            return
        try:
            await self._op({"name": "quit"})
        except BeatV2Error:
            pass
        self._teardown(BeatV2Error("closed", "beat v2: client closed"))

    def _teardown(self, err):
        if self._closed and not self._pending:
            return
        self._closed = True
        if self._watchdog is not None:
            self._watchdog.cancel()
            self._watchdog = None
        for en in self._pending[self._head:]:
            self._fail(en, err)
        for en in self._outbox:
            self._fail(en, err, written=False)
        self._pending, self._head, self._outbox = [], 0, []
        if self._read_task and self._read_task is not asyncio.current_task():
            self._read_task.cancel()
        if self._writer:
            self._writer.close()

    def _fail(self, en, err, written=None):
        if en.timer:
            en.timer.cancel()
        if en.fut.done():
            return
        w = en.written if written is None else written
        state = "MAYBE_COMMITTED" if w and en.mutation else "NOT_EXECUTED"
        e = BeatV2Error(err.kind, str(err), err.code, state, err.retryable,
                        err.details)
        if en.lazy is not None:
            en.lazy._fail_all(e)
            en.fut.set_result({"value": en.lazy, "ext": None}
                              if en.meta else en.lazy)
        else:
            en.fut.set_exception(e)

    async def _read_loop(self):
        try:
            while True:
                if self._buf:
                    chunk = self._buf
                    self._buf = b""
                else:
                    chunk = await self._reader.read(65536)
                    if not chunk:
                        raise BeatV2Error("closed",
                                          "beat v2: connection closed")
                self._on_data(chunk)
        except asyncio.CancelledError:
            pass
        except BeatV2Error as e:
            self._teardown(e)
        except (ConnectionError, OSError) as e:
            self._teardown(BeatV2Error("io", f"beat v2: {e}"))

    def _on_data(self, chunk):
        buf = self._buf + chunk if self._buf else chunk
        self._buf = b""
        off, end = 0, len(buf)
        decode = self.decode
        max_body = self.hello["max_frame_body"]
        while end - off >= 8:
            typ, flags = buf[off], buf[off + 1]
            body_len = _u32_at(buf, off + 4)[0]
            if body_len > max_body:
                raise _proto("reply body_len exceeds negotiated cap")
            total = 8 + (4 if flags & 2 else 0) + body_len
            if end - off < total:
                break
            if flags == 0 and typ <= 6:
                # Plain reply fast lane.
                body_off = off + 8
                off += total
                if self._head >= len(self._pending):
                    raise _proto("reply with no pending request")
                en = self._pending[self._head]
                if en.lazy is not None and not en.batch:
                    en.lazy._put(en.slots[en.next], buf, body_off, body_len,
                                 typ)
                    en.next += 1
                    if en.next == len(en.slots):
                        self._head += 1
                        if en.timer:
                            en.timer.cancel()
                        if not en.fut.done():
                            en.fut.set_result(en.lazy)
                    continue
                if en.lazy is None and not en.meta:
                    self._head += 1
                    if en.timer:
                        en.timer.cancel()
                    self.last_meta = None
                    if not en.fut.done():
                        code = en.expect
                        try:
                            if code == 2 and typ == 1:
                                body = buf[body_off:body_off + body_len]
                                en.fut.set_result(
                                    body.decode() if decode else body)
                            elif code == 1 and typ == 0:
                                en.fut.set_result(None)
                            elif code == 3 and typ == 2 and body_len == 8:
                                en.fut.set_result(_i64_at(buf, body_off)[0])
                            else:
                                en.fut.set_result(_convert_at(
                                    code, typ, buf, body_off, body_len,
                                    decode))
                        except BeatV2Error as e:
                            en.fut.set_exception(e)
                            raise
                    continue
                off -= total  # meta/batch entry: general path below
            frame = decode_frame(buf, off, max_body)
            if frame is None:
                break
            off += frame.consumed
            if frame.type == 8:  # PUSH
                self._route_push(frame)
                continue
            if self._head >= len(self._pending):
                raise _proto("reply with no pending request")
            en = self._pending[self._head]
            if en.batch:
                if frame.type != 9:  # BATCH_REPLY
                    if frame.type == 7:
                        self._head += 1
                        self._fail(en, parse_error_body(frame.body,
                                                        frame.ext))
                        continue
                    raise _proto("expected BATCH_REPLY")
                en.next = self._collect_batch_lazy(frame.body, en.slots,
                                                   en.lazy, en.next)
                self.last_meta = frame.ext
                if not frame.flags & FLAG["MORE"]:
                    self._head += 1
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
                if en.next >= len(en.slots):
                    raise _proto("more pipeline replies than requests")
                i = en.slots[en.next]
                en.next += 1
                if frame.type == 7:
                    if en.lazy._errs is None:
                        en.lazy._errs = [None] * len(en.lazy)
                    en.lazy._errs[i] = parse_error_body(frame.body, frame.ext)
                    en.lazy._types[i] = 7
                else:
                    en.lazy._put(i, frame.body, 0, len(frame.body),
                                 frame.type)
                if en.next == len(en.slots):
                    self._head += 1
                    if en.timer:
                        en.timer.cancel()
                    if not en.fut.done():
                        en.fut.set_result(en.lazy)
                continue
            self._head += 1
            if en.timer:
                en.timer.cancel()
            self.last_meta = frame.ext
            if en.fut.done():
                continue
            if frame.type == 7:
                en.fut.set_exception(parse_error_body(frame.body, frame.ext))
            else:
                try:
                    v = _convert_at(en.expect, frame.type, frame.body, 0,
                                    len(frame.body), decode)
                    en.fut.set_result(
                        {"value": v, "ext": frame.ext, "id": frame.id}
                        if en.meta else v)
                except BeatV2Error as e:
                    en.fut.set_exception(e)
                    raise
        if off < end:
            self._buf = buf[off:]
        if self._head > 1024 and self._head * 2 >= len(self._pending):
            self._pending = self._pending[self._head:]
            self._head = 0
        if self._watchdog is not None and \
                self._head >= len(self._pending) and not self._outbox:
            self._watchdog.cancel()
            self._watchdog = None

    def _push_out(self, en):
        if self._closed:
            self._fail(en, BeatV2Error("closed", "beat v2: client is closed"),
                       written=False)
            return
        idle = not self._outbox and self._head == len(self._pending)
        self._outbox.append(en)
        total = len(self._pending) - self._head + len(self._outbox)
        if total > self._peak:
            self._peak = total
        # Coalesce same-tick writes only under real concurrency.
        if idle or self._peak < 16:
            self._flush()
        elif not self._flush_queued:
            self._flush_queued = True
            asyncio.get_running_loop().call_soon(self._flush_soon)

    def _flush_soon(self):
        self._flush_queued = False
        self._flush()

    def _flush(self):
        if not self._outbox or self._closed:
            return
        entries, self._outbox = self._outbox, []
        payload = entries[0].frame if len(entries) == 1 else \
            b"".join(e.frame for e in entries)
        for e in entries:
            e.written = True
            if not e.quiet:
                self._pending.append(e)
        self._writer.write(payload)
        for e in entries:
            if e.quiet and not e.fut.done():
                e.fut.set_result(None)
        inflight = len(self._pending) - self._head
        if inflight < 16:
            self._peak = inflight

    async def _ensure(self):
        if not self._closed:
            return
        if self.auto_reconnect and self._ever:
            await self.reconnect()
            return
        raise BeatV2Error("closed", "beat v2: client is closed")

    def _enqueue_fast(self, frame, expect_code, mutation):
        loop = asyncio.get_running_loop()
        fut = loop.create_future()
        en = _Entry(frame, fut, expect_code, mutation)
        if self.timeout:
            # One watchdog for the FIFO head instead of a call_later
            # per op: replies are in order and fast ops share the
            # client timeout, so the head deadline is the earliest.
            en.deadline = loop.time() + self.timeout
            if self._watchdog is None:
                self._watchdog = loop.call_later(self.timeout,
                                                 self._watchdog_fire)
        if not self._outbox and self._peak < 16 and not self._closed:
            en.written = True
            self._pending.append(en)
            total = len(self._pending) - self._head
            if total > self._peak:
                self._peak = total
            self._writer.write(frame)
            return fut
        self._push_out(en)
        return fut

    def _enqueue(self, d):
        opts = d.get("opts") or {}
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
        self._fail(en, e)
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

    def pipeline(self, ops, timeout=None):
        if self._closed:
            return self._pipeline_slow(ops, timeout)
        payload, slots, expect, quiet, mutation, n = self._plan(ops)
        results = LazyResults(n, expect, quiet, self.decode)
        fut = asyncio.get_running_loop().create_future()
        if not slots:
            en = _Entry(payload, fut, 1, True, quiet=True)
            self._push_out(en)
            return _await_then(fut, results)
        en = _Entry(payload, fut, 0, mutation, lazy=results, slots=slots)
        t = timeout if timeout is not None else self.timeout
        if t:
            en.timer = asyncio.get_running_loop().call_later(
                t, self._on_timeout, en, t)
        self._push_out(en)
        return fut

    async def _pipeline_slow(self, ops, timeout):
        await self._ensure()
        return await self.pipeline(ops, timeout)

    def batch(self, ops, **opts):
        if self._closed:
            return self._batch_slow(ops, opts)
        if not self.hello["features"] & FEATURE["BATCH"]:
            raise BeatV2Error("server", "beat v2: BATCH not negotiated", 5)
        lst = ops.ops if isinstance(ops, BatchV2) else ops
        if len(lst) > (self.hello["max_batch_ops"] or 10000):
            raise _local(f"batch {len(lst)} > max_batch_ops", 10)
        if opts.get("idempotency_key") is not None:
            raise _local("idempotency_key on outer BATCH invalid "
                         "(per-sub-op only, spec 14)")
        payload, slots, expect, quiet, mutation, n = self._plan(ops, opts)
        results = LazyResults(n, expect, quiet, self.decode)
        fut = asyncio.get_running_loop().create_future()
        en = _Entry(payload, fut, 0, mutation, lazy=results, slots=slots,
                    batch=True, meta=bool(opts.get("meta")))
        t = opts.get("timeout", self.timeout)
        if t:
            en.timer = asyncio.get_running_loop().call_later(
                t, self._on_timeout, en, t)
        self._push_out(en)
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
        if frame is None or k != key:
            frame = encode_op({"name": "get", "key": key}, self._lim)
            self._hot_get = (key, frame)
        return self._enqueue_fast(frame, 2, False)

    def set(self, key, value, **opts):
        if opts or self._closed:
            return self._op({"name": "set", "key": key, "value": value, "opts": opts})
        k, v, frame = self._hot_set
        if frame is None or k != key or v != value:
            frame = encode_op({"name": "set", "key": key, "value": value},
                              self._lim)
            self._hot_set = (key, value, frame)
        return self._enqueue_fast(frame, 1, True)

    def delete(self, key, **opts):
        if opts or self._closed:
            return self._op({"name": "del", "key": key, "opts": opts})
        k, frame = self._hot_del
        if frame is None or k != key:
            frame = encode_op({"name": "del", "key": key}, self._lim)
            self._hot_del = (key, frame)
        return self._enqueue_fast(frame, 3, True)

    def incr(self, key, **opts):
        if opts or self._closed:
            return self._op({"name": "incr", "key": key, "opts": opts})
        k, frame = self._hot_incr
        if frame is None or k != key:
            frame = encode_op({"name": "incr", "key": key}, self._lim)
            self._hot_incr = (key, frame)
        return self._enqueue_fast(frame, 3, True)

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
        out, cursor = [], 0
        while True:
            page = await self.members_page(key, cursor, 1000, **opts)
            out.extend(page["items"])
            cursor = page["next_cursor"]
            if not cursor:
                return out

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
        if frame is None or ch != channel or msg != message:
            frame = encode_op({"name": "publish", "channel": channel,
                               "message": message}, self._lim)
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

    async def mget(self, keys, **opts):
        return await self._op({"name": "mget", "keys": keys, "opts": opts})

    async def mset(self, pairs, **opts):
        return await self._op({"name": "mset", "pairs": pairs, "opts": opts})

    async def subscribe(self, channel, on_message=None, pattern=False):
        """Returns an async-iterable subscription queue."""
        if self._closed:
            await self._ensure()
        queue = asyncio.Queue()

        def handler(msg):
            queue.put_nowait(msg)
            if on_message:
                on_message(msg)

        key = "p:" + channel if pattern else channel
        self._push_cache = None
        self._subs.setdefault(key, set()).add(handler)
        try:
            if pattern:
                await self._op({"name": "psubscribe", "pattern": channel})
            else:
                await self._op({"name": "subscribe", "channel": channel})
        except BaseException:
            self._subs[key].discard(handler)
            raise
        client = self

        class _Sub:
            def __aiter__(self):
                return self

            async def __anext__(self):
                return await queue.get()

            async def close(self):
                client._push_cache = None
                client._subs.pop(key, None)
                if not client.closed:
                    await client._op({"name": "unsubscribe",
                                      "channel": None if pattern else channel})

        return _Sub()

    async def unsubscribe(self, channel=None):
        if channel:
            self._push_cache = None
            self._subs.pop(channel, None)
        else:
            self._subs.clear()
        return await self._op({"name": "unsubscribe", "channel": channel})


class AsyncPoolV2:
    """Asyncio bounded pool of AsyncClientV2, exclusive checkout; hot ops may round-robin."""
    def __init__(self, size=8, **kw):
        self.size, self._kw = size, kw
        self._clients = []
        self._rr = 0

    @classmethod
    async def create(cls, size=8, **kw):
        p = cls(size, **kw)
        p._clients = await asyncio.gather(
            *[AsyncClientV2.connect(**kw) for _ in range(size)])
        return p

    async def _least(self):
        best = None
        for c in self._clients:
            if not c.closed and (best is None or
                                 c.pending_count < best.pending_count):
                best = c
        if best is None or (best.pending_count > 0 and
                            len(self._clients) < self.size):
            c = await AsyncClientV2.connect(**self._kw)
            self._clients.append(c)
            return c
        return best

    async def do(self, fn):
        c = await self._least()
        return await fn(c)

    def _least_sync(self):
        best = None
        for c in self._clients:
            if not c.closed and (best is None or
                                 c.pending_count < best.pending_count):
                best = c
        return best

    def _pick(self):
        cs = self._clients
        for _ in range(len(cs)):
            c = cs[self._rr % len(cs)]
            self._rr += 1
            if not c.closed:
                return c
        return self._least_sync()

    # Hot ops round-robin straight to a client (no least-loaded scan).
    def get(self, key, **kw):
        cs = self._clients
        c = cs[self._rr % len(cs)]
        self._rr += 1
        if c.closed:
            c = self._pick()
        return c.get(key, **kw)

    def set(self, key, value, **kw):
        return self._pick().set(key, value, **kw)

    def delete(self, key, **kw):
        return self._pick().delete(key, **kw)

    def incr(self, key, **kw):
        return self._pick().incr(key, **kw)

    def publish(self, channel, message, **kw):
        return self._pick().publish(channel, message, **kw)

    def pipeline(self, ops, **kw):
        return self._pick().pipeline(ops, **kw)

    def batch(self, ops, **kw):
        return self._pick().batch(ops, **kw)

    async def close(self):
        await asyncio.gather(*[c.close() for c in self._clients],
                             return_exceptions=True)
        self._clients = []


for _m in ("ping", "incrby", "decrby",
           "addset", "delset", "hasset", "card", "members", "expire", "ttl",
           "setex", "channels", "stats", "hset", "hget", "hdel",
           "hgetall", "hlen", "hincrby", "mget", "mset"):
    setattr(AsyncPoolV2, _m,
            (lambda name: lambda self, *a, **k:
             getattr(self._least_sync(), name)(*a, **k))(_m))


def connect_v2(*a, **kw):
    """Dial + HELLO one sync ClientV2. No silent v1 downgrade (see connect_auto)."""
    return ClientV2.connect(*a, **kw)


def connect_auto(*a, **kw):
    """Try v2; fall back to v1 beat.Client only if allow_v1_fallback."""
    try:
        return ClientV2.connect(*a, **kw)
    except BeatV2Error as e:
        downgrade = e.code == 4 or e.kind == "version" or \
            (e.kind == "timeout" and "HELLO" in str(e))
        if not downgrade or not kw.get("allow_v1_fallback"):
            raise
        if kw.get("auth_token"):
            raise
        import beat as beat_v1
        host = kw.get("host", a[0] if a else "127.0.0.1")
        port = kw.get("port", a[1] if len(a) > 1 else 5555)
        if kw.get("addr"):
            host, _, p = kw["addr"].rpartition(":")
            port = int(p)
        c = beat_v1.connect(host, port, timeout=kw.get("timeout"))
        try:
            c.protocol_version = 1
        except AttributeError:
            pass  # v1 Client uses __slots__; isinstance check distinguishes
        return c
