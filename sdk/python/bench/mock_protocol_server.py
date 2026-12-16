"""Own-code mock of BEAT Protocol v2.2.1 for Python SDK tests/bench.
NOT the real server: bench numbers measure client overhead only.
Run: python3 mock_protocol_server.py [--mode v1]  -> prints PORT <n>
"""
import socket
import struct
import sys
import threading
import time

import os
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from beat_protocol import OP, REPLY, FLAG, FEATURE, ALL_FEATURES  # noqa: E402

W = {OP[n] for n in ("SET", "DEL", "INCR", "INCRBY", "DECRBY", "SETCTR",
                     "ADDSET", "DELSET", "EXPIRE", "SETEX", "ADDSETEX",
                     "HSET", "HDEL", "HINCRBY", "MSET")}
EPOCH = 42


class Mock:
    def __init__(self, features=ALL_FEATURES, auth_token=None,
                 max_frame_body=16 * 1024 * 1024):
        self.features = features
        self.auth_token = auth_token
        self.max_frame_body = max_frame_body
        self.kv, self.ctr, self.sets, self.hash, self.exp = {}, {}, {}, {}, {}
        self.subs, self.psubs, self.seqs, self.dedup = {}, {}, {}, {}
        self.lock = threading.Lock()

    def alive(self, k):
        e = self.exp.get(k)
        if e and time.time() > e:
            for d in (self.kv, self.ctr, self.sets, self.hash, self.exp):
                d.pop(k, None)
            return False
        return k in self.kv or k in self.ctr or k in self.sets or k in self.hash

    @staticmethod
    def reply(typ, body=b"", cid=None, ext=None, more=False):
        flags = (FLAG["HAS_ID"] if cid is not None else 0) | \
                (FLAG["MORE"] if more else 0) | \
                (FLAG["HAS_EXT"] if ext else 0)
        head = struct.pack("<BBHI", typ, flags, 0,
                           len(body) + (len(ext) if ext else 0))
        if cid is not None:
            head += struct.pack("<I", cid)
        return head + (ext or b"") + body

    @staticmethod
    def ext_block(tlvs):
        if not tlvs:
            return None
        body = b"".join(tlvs)
        return struct.pack("<H", len(body) + 2) + body

    def err(self, code, state, retryable, msg, cid=None, details=()):
        det = b"".join(details)
        body = struct.pack("<HBBH", code, state, 1 if retryable else 0,
                           len(det)) + det + msg.encode()
        return self.reply(REPLY["ERROR"], body, cid)

    def int_reply(self, n, cid):
        return self.reply(REPLY["INT"], struct.pack("<q", n), cid)

    def array_reply(self, items, cid, cursor=None):
        parts = []
        if cursor is not None:
            parts.append(struct.pack("<Q", cursor))
        parts.append(struct.pack("<I", len(items)))
        for it in items:
            if it is None:
                parts.append(b"\x00\x00\x00\x00\x00")
            else:
                b = it if isinstance(it, bytes) else str(it).encode()
                parts.append(struct.pack("<BI", 1, len(b)) + b)
        return self.reply(REPLY["ARRAY"], b"".join(parts), cid)

    def exec_frame(self, f, conn):
        op, flags, key, args, cid, ext = (f["op"], f["flags"], f["key"],
                                          f["args"], f["id"], f["ext"])
        quiet = bool(flags & FLAG["QUIET"])
        if quiet and op not in W and op != OP["PUBLISH"]:
            return self.err(1, 0, False, "QUIET illegal on this op", cid)
        if quiet and not conn["features"] & FEATURE["QUIET"]:
            return self.err(5, 0, False, "QUIET not negotiated", cid)
        if cid is not None and not conn["features"] & FEATURE["HAS_ID"]:
            return self.err(5, 0, False, "HAS_ID not negotiated", cid)
        if op in (OP["HSET"], OP["HGET"], OP["HDEL"], OP["HGETALL"],
                  OP["HLEN"], OP["HINCRBY"]) and \
                not conn["features"] & FEATURE["HASH_OPS"]:
            return self.err(5, 0, False, "HASH_OPS not negotiated", cid)
        if op in (OP["MGET"], OP["MSET"]) and \
                not conn["features"] & FEATURE["MGET_MSET"]:
            return self.err(5, 0, False, "MGET_MSET not negotiated", cid)
        if ext.get("durability") is not None and \
                not conn["features"] & FEATURE["DURABILITY_LEVELS"]:
            return self.err(5, 0, False, "DURABILITY_LEVELS not negotiated", cid)
        if self.auth_token and not conn["authed"] and op not in (
                OP["HELLO"], OP["AUTH"], OP["PING"], OP["QUIT"]):
            return self.err(8, 0, False, "unauthenticated", cid)
        dedup_key = None
        if ext.get("idempotency_key"):
            if op not in W or op == OP["MSET"]:
                return self.err(1, 0, False, "idempotency illegal here", cid)
            dedup_key = (conn["client_id"], key, ext["idempotency_key"])
            prev = self.dedup.get(dedup_key)
            if prev:
                if prev[0] != f["fp"]:
                    return self.err(16, 0, False, "idempotency conflict", cid)
                typ = prev[1][0]
                body = prev[1][8 + (4 if prev[1][1] & 2 else 0):]
                return self.reply(typ, body, cid,
                                  ext=self.ext_block([bytes([0x43, 1, 0, 1])]))
        k = key.decode(errors="replace") if key else None

        def member():
            n = struct.unpack_from("<H", args, 0)[0]
            return args[2:2 + n].decode()

        out = None
        if op == OP["PING"]:
            out = self.reply(REPLY["VALUE"], args, cid) if args else \
                self.reply(REPLY["OK"], b"", cid)
        elif op == OP["GET"]:
            out = self.reply(REPLY["VALUE"], self.kv[k], cid) \
                if self.alive(k) and k in self.kv else \
                self.reply(REPLY["NULL"], b"", cid)
        elif op == OP["SET"]:
            self.kv[k] = bytes(args)
            self.exp.pop(k, None)
            out = self.reply(REPLY["OK"], b"", cid)
        elif op == OP["DEL"]:
            had = self.alive(k)
            for d in (self.kv, self.ctr, self.sets, self.hash, self.exp):
                d.pop(k, None)
            out = self.int_reply(1 if had else 0, cid)
        elif op in (OP["INCR"], OP["INCRBY"], OP["DECRBY"]):
            delta = 1 if op == OP["INCR"] else \
                struct.unpack_from("<q", args, 0)[0] * \
                (-1 if op == OP["DECRBY"] else 1)
            n = self.ctr.get(k, 0) + delta
            if not -(2 ** 63) <= n <= 2 ** 63 - 1:
                out = self.err(15, 0, False, "overflow", cid)
            else:
                self.ctr[k] = n
                out = self.int_reply(n, cid)
        elif op == OP["SETCTR"]:
            self.ctr[k] = struct.unpack_from("<q", args, 0)[0]
            out = self.reply(REPLY["OK"], b"", cid)
        elif op == OP["ADDSET"]:
            s = self.sets.setdefault(k, set())
            m = member()
            out = self.int_reply(0 if m in s else 1, cid)
            s.add(m)
        elif op == OP["DELSET"]:
            s = self.sets.get(k, set())
            m = member()
            out = self.int_reply(1 if m in s else 0, cid)
            s.discard(m)
        elif op == OP["HASSET"]:
            out = self.reply(REPLY["BOOL"],
                             bytes([1 if member() in self.sets.get(k, set())
                                    else 0]), cid)
        elif op == OP["CARD"]:
            out = self.int_reply(len(self.sets.get(k, ())), cid)
        elif op == OP["MEMBERS"]:
            cursor, count = struct.unpack_from("<QI", args, 0)
            all_m = sorted(self.sets.get(k, ()))
            page = all_m[cursor:cursor + count]
            nxt = cursor + count if cursor + count < len(all_m) else 0
            out = self.array_reply(page, cid, nxt)
        elif op == OP["EXPIRE"]:
            ttl = struct.unpack_from("<q", args, 0)[0]
            if not 1 <= ttl <= 2147483647:
                out = self.err(1, 0, False, "bad ttl", cid)
            elif not self.alive(k):
                out = self.reply(REPLY["BOOL"], b"\x00", cid)
            else:
                self.exp[k] = time.time() + ttl / 1000
                out = self.reply(REPLY["BOOL"], b"\x01", cid)
        elif op == OP["TTL"]:
            if not self.alive(k):
                out = self.int_reply(-2, cid)
            elif k in self.exp:
                out = self.int_reply(
                    max(0, int((self.exp[k] - time.time()) * 1000)), cid)
            else:
                out = self.int_reply(-1, cid)
        elif op == OP["SETEX"]:
            ttl = struct.unpack_from("<q", args, 0)[0]
            self.kv[k] = bytes(args[8:])
            self.exp[k] = time.time() + ttl / 1000
            out = self.reply(REPLY["OK"], b"", cid)
        elif op == OP["ADDSETEX"]:
            ttl = struct.unpack_from("<q", args, 0)[0]
            n = struct.unpack_from("<H", args, 8)[0]
            s = self.sets.setdefault(k, set())
            added = 0 if args[10:10 + n].decode() in s else 1
            s.add(args[10:10 + n].decode())
            self.exp[k] = time.time() + ttl / 1000
            out = self.int_reply(added, cid)
        elif op == OP["PUBLISH"]:
            if len(args) > 256 * 1024:
                out = self.err(10, 0, False, "push payload too large", cid)
            else:
                seq = self.seqs.get(k, 0) + 1
                self.seqs[k] = seq
                delivered = 0

                def push(pattern):
                    ch, pat = k.encode(), (pattern or "").encode()
                    body = struct.pack("<H", len(ch)) + ch + \
                        struct.pack("<H", len(pat)) + pat + \
                        struct.pack("<QQ", seq, EPOCH) + bytes(args)
                    return self.reply(REPLY["PUSH"], body)

                for s in list(self.subs.get(k, ())):
                    try:
                        s.sendall(push(None))
                        delivered += 1
                    except OSError:
                        pass
                for pat, socks in list(self.psubs.items()):
                    prefix = pat[:-1] if pat.endswith("*") else pat
                    if k.startswith(prefix):
                        for s in list(socks):
                            try:
                                s.sendall(push(pat))
                                delivered += 1
                            except OSError:
                                pass
                out = self.int_reply(delivered, cid)
        elif op == OP["SUBSCRIBE"]:
            self.subs.setdefault(k, set()).add(conn["sock"])
            conn["chans"].add(k)
            out = self.reply(REPLY["OK"], b"", cid)
        elif op == OP["PSUBSCRIBE"]:
            self.psubs.setdefault(k, set()).add(conn["sock"])
            conn["pchans"].add(k)
            out = self.reply(REPLY["OK"], b"", cid)
        elif op == OP["UNSUBSCRIBE"]:
            if k:
                self.subs.get(k, set()).discard(conn["sock"])
                conn["chans"].discard(k)
            else:
                for c in conn["chans"]:
                    self.subs.get(c, set()).discard(conn["sock"])
                conn["chans"].clear()
            out = self.reply(REPLY["OK"], b"", cid)
        elif op == OP["CHANNELS"]:
            pat = k or ""
            prefix = pat[:-1] if pat.endswith("*") else pat
            out = self.array_reply(
                [c for c in self.subs if c.startswith(prefix) and self.subs[c]],
                cid)
        elif op == OP["STATS"]:
            entries = [("keys", len(self.kv)), ("connections", 1),
                       ("epoch", EPOCH)]
            parts = [struct.pack("<I", len(entries))]
            for name, v in entries:
                kb = name.encode()
                parts.append(struct.pack("<H", len(kb)) + kb +
                             struct.pack("<BI", 2, 8) + struct.pack("<q", v))
            out = self.reply(REPLY["MAP"], b"".join(parts), cid)
        elif op == OP["AUTH"]:
            if self.auth_token and args.decode(errors="replace") == self.auth_token:
                conn["authed"] = True
                out = self.reply(REPLY["OK"], b"", cid)
            else:
                out = self.err(8, 0, False, "unauthenticated", cid)
        elif op == OP["QUIT"]:
            out = self.reply(REPLY["OK"], b"", cid)
            conn["quit"] = True
        elif op == OP["CANCEL"]:
            out = self.int_reply(0, cid)
        elif op == OP["HSET"]:
            n = struct.unpack_from("<H", args, 0)[0]
            self.hash.setdefault(k, {})[args[2:2 + n].decode()] = \
                bytes(args[2 + n:])
            out = self.reply(REPLY["OK"], b"", cid)
        elif op == OP["HGET"]:
            n = struct.unpack_from("<H", args, 0)[0]
            v = self.hash.get(k, {}).get(args[2:2 + n].decode())
            out = self.reply(REPLY["VALUE"], v, cid) if v is not None else \
                self.reply(REPLY["NULL"], b"", cid)
        elif op == OP["HDEL"]:
            n = struct.unpack_from("<H", args, 0)[0]
            h = self.hash.get(k, {})
            f = args[2:2 + n].decode()
            out = self.int_reply(1 if f in h else 0, cid)
            h.pop(f, None)
        elif op == OP["HGETALL"]:
            m = self.hash.get(k, {})
            parts = [struct.pack("<I", len(m))]
            for f, v in m.items():
                kb = f.encode()
                parts.append(struct.pack("<H", len(kb)) + kb +
                             struct.pack("<BI", 1, len(v)) + v)
            out = self.reply(REPLY["MAP"], b"".join(parts), cid)
        elif op == OP["HLEN"]:
            out = self.int_reply(len(self.hash.get(k, {})), cid)
        elif op == OP["HINCRBY"]:
            n = struct.unpack_from("<H", args, 0)[0]
            f = args[2:2 + n].decode()
            delta = struct.unpack_from("<q", args, 2 + n)[0]
            h = self.hash.setdefault(k, {})
            v = (int(h[f].decode()) if f in h else 0) + delta
            h[f] = str(v).encode()
            out = self.int_reply(v, cid)
        elif op == OP["SCAN"]:
            cursor, count = struct.unpack_from("<QI", args, 0)
            all_k = sorted(x for x in self.kv if x.startswith(k or ""))
            page = all_k[cursor:cursor + count]
            nxt = cursor + count if cursor + count < len(all_k) else 0
            out = self.array_reply(page, cid, nxt)
        elif op == OP["MGET"]:
            count = struct.unpack_from("<I", args, 0)[0]
            p, items = 4, []
            for _ in range(count):
                n = struct.unpack_from("<H", args, p)[0]
                p += 2
                kk = args[p:p + n].decode()
                p += n
                items.append(self.kv.get(kk) if self.alive(kk) else None)
            out = self.array_reply(items, cid)
        elif op == OP["MSET"]:
            count = struct.unpack_from("<I", args, 0)[0]
            p = 4
            for _ in range(count):
                n = struct.unpack_from("<H", args, p)[0]
                p += 2
                kk = args[p:p + n].decode()
                p += n
                vl = struct.unpack_from("<I", args, p)[0]
                p += 4
                self.kv[kk] = bytes(args[p:p + vl])
                p += vl
            out = self.int_reply(count, cid)
        else:
            out = self.err(2, 0, False, "unknown opcode", cid)
        if dedup_key and out[0] != REPLY["ERROR"]:
            self.dedup[dedup_key] = (f["fp"], out)
        if quiet:
            return None
        if op in W and conn["features"] & FEATURE["DURABILITY_LEVELS"] and \
                out[0] != REPLY["ERROR"]:
            body = out[8 + (4 if out[1] & 2 else 0):]
            lvl = ext.get("durability", 1)
            out = self.reply(out[0], body, cid,
                             ext=self.ext_block([bytes([0x41, 1, 0, lvl])]))
        return out

    @staticmethod
    def parse_request(buf, off):
        if len(buf) - off < 8:
            return None
        op, flags = buf[off], buf[off + 1]
        key_len, body_len = struct.unpack_from("<HI", buf, off + 2)
        has_id = bool(flags & FLAG["HAS_ID"])
        total = 8 + (4 if has_id else 0) + body_len
        if len(buf) - off < total:
            return None
        p = off + 8
        cid = None
        if has_id:
            cid = struct.unpack_from("<I", buf, p)[0]
            p += 4
        ext_len, ext = 0, {}
        if flags & FLAG["HAS_EXT"]:
            ext_len = struct.unpack_from("<H", buf, p)[0]
            q, end = p + 2, p + ext_len
            while q < end:
                typ, ln = buf[q], struct.unpack_from("<H", buf, q + 1)[0]
                q += 3
                v = bytes(buf[q:q + ln])
                q += ln
                if typ == 0x01:
                    ext["durability"] = v[0]
                elif typ == 0x02:
                    ext["deadline_ms"] = struct.unpack("<I", v)[0]
                elif typ == 0x03:
                    ext["idempotency_key"] = v
                elif typ == 0x04:
                    ext["trace_id"] = v
        key = bytes(buf[p + ext_len:p + ext_len + key_len])
        args = bytes(buf[p + ext_len + key_len:off + total])
        fp = bytes([op]) + key + args if ext.get("idempotency_key") else None
        return {"op": op, "flags": flags, "key_len": key_len, "key": key,
                "args": args, "id": cid, "ext": ext, "fp": fp,
                "consumed": total, "raw_body": bytes(buf[p:off + total])}

    def handle_v1(self, line, conn):
        parts = line.split(" ")
        c = parts[0]
        a = parts[1] if len(parts) > 1 else None
        b = parts[2] if len(parts) > 2 else None
        if c == "PING":
            return "+PONG\n"
        if c == "QUIT":
            return "+OK\n"
        if c == "SET":
            self.kv[a] = b.encode()
            return "+OK\n"
        if c == "GET":
            return f"${self.kv[a].decode()}\n" if a in self.kv else "$-1\n"
        if c == "DEL":
            had = a in self.kv
            self.kv.pop(a, None)
            return f":{1 if had else 0}\n"
        if c == "INCR":
            self.ctr[a] = self.ctr.get(a, 0) + 1
            return f":{self.ctr[a]}\n"
        if c == "INCRBY":
            self.ctr[a] = self.ctr.get(a, 0) + int(b)
            return f":{self.ctr[a]}\n"
        if c == "DECR":
            self.ctr[a] = self.ctr.get(a, 0) - int(b or 1)
            return f":{self.ctr[a]}\n"
        if c == "ADDSET":
            self.sets.setdefault(a, set()).add(b)
            return "+OK\n"
        if c == "HASSET":
            return f":{1 if b in self.sets.get(a, set()) else 0}\n"
        if c == "DELSET":
            s = self.sets.get(a, set())
            had = b in s
            s.discard(b)
            return f":{1 if had else 0}\n"
        if c == "CARD":
            return f":{len(self.sets.get(a, ()))}" + "\n"
        if c == "MEMBERS":
            m = sorted(self.sets.get(a, ()))
            return f"*{len(m)}\n" + "".join(f"${x}\n" for x in m)
        if c == "EXPIRE":
            return ":1\n" if self.alive(a) else ":0\n"
        if c == "TTL":
            return ":-2\n" if not self.alive(a) else ":-1\n"
        if c == "PUBLISH":
            targets = list(self.subs.get(a, ()))
            for s in targets:
                try:
                    s.sendall(f"! {a} {b}\n".encode())
                except OSError:
                    pass
            return f":{len(targets)}\n"
        if c == "SUBSCRIBE":
            self.subs.setdefault(a, set()).add(conn["sock"])
            conn["chans"].add(a)
            return "+OK 1\n"
        if c == "UNSUBSCRIBE":
            self.subs.get(a, set()).discard(conn["sock"])
            return "+OK\n"
        return "-ERR unknown command\n"

    def serve_conn(self, sock, mode):
        conn = {"sock": sock, "features": 0, "negotiated": False,
                "chans": set(), "pchans": set(),
                "authed": not self.auth_token, "client_id": b"",
                "quit": False}
        buf = bytearray()
        try:
            while True:
                chunk = sock.recv(65536)
                if not chunk:
                    break
                if mode == "v1":
                    buf += chunk
                    out = []
                    while b"\n" in buf:
                        line, _, rest = buf.partition(b"\n")
                        buf = bytearray(rest)
                        text = line.rstrip(b"\r").decode(errors="replace")
                        with self.lock:
                            out.append(self.handle_v1(text, conn))
                        if text == "QUIT":
                            sock.sendall("".join(out).encode())
                            return
                    if out:
                        sock.sendall("".join(out).encode())
                    continue
                buf += chunk
                out = []
                off = 0
                while off < len(buf):
                    f = self.parse_request(buf, off)
                    if f is None:
                        break
                    off += f["consumed"]
                    with self.lock:
                        r = self.dispatch(f, conn)
                    if r == "close":
                        if out:
                            sock.sendall(b"".join(out))
                        return
                    if r:
                        out.append(r)
                    if conn["quit"]:
                        sock.sendall(b"".join(out))
                        return
                del buf[:off]
                if out:
                    sock.sendall(b"".join(out))
        except OSError:
            pass
        finally:
            with self.lock:
                for c in conn["chans"]:
                    self.subs.get(c, set()).discard(sock)
                for c in conn["pchans"]:
                    self.psubs.get(c, set()).discard(sock)
            try:
                sock.close()
            except OSError:
                pass

    def dispatch(self, f, conn):
        if not conn["negotiated"] and f["op"] != OP["HELLO"]:
            return self.err(6, 0, False, "not negotiated", f["id"]) + b""
        if f["op"] == OP["HELLO"]:
            if conn["negotiated"]:
                return self.err(7, 0, False, "already negotiated", f["id"])
            body = f["raw_body"]
            proto_min, proto_max = struct.unpack_from("<HH", body, 0)
            supported, required = struct.unpack_from("<II", body, 4)
            if proto_max < 2 or proto_min > 2:
                return self.err(4, 0, False, "version", f["id"])
            conn["features"] = supported & self.features
            if required & ~self.features:
                det = struct.pack("<BHI", 0x02, 4, required & ~self.features)
                return self.err(5, 0, False, "missing features", f["id"],
                                [det])
            conn["client_id"] = body[24:40]
            conn["negotiated"] = True
            fixed = struct.pack(
                "<HIIIIIIII", 2, conn["features"], 1024, 1024 * 1024,
                min(struct.unpack_from("<I", body, 12)[0],
                    self.max_frame_body),
                10000, 1024, 16 * 1024 * 1024,
                min(struct.unpack_from("<I", body, 20)[0], 256 * 1024))
            fixed += bytes([1, 3, 1 if self.auth_token else 0, 0])
            fixed += struct.pack("<QI", EPOCH, 86400000)
            assert len(fixed) == 50

            def tlv(typ, v):
                return struct.pack("<BH", typ, len(v)) + v

            def u32(typ, v):
                return struct.pack("<BHI", typ, 4, v)

            body_out = fixed + tlv(0x41, b"mock-node") + \
                tlv(0x42, b"mock-2.2.1") + u32(0x43, 16 * 1024 * 1024) + \
                u32(0x44, 1024 * 1024)
            return self.reply(REPLY["OK"], body_out, f["id"])
        if f["op"] == OP["BATCH"]:
            if f["flags"] & FLAG["QUIET"]:
                return self.err(1, 0, False, "QUIET on outer BATCH", f["id"])
            if not conn["features"] & FEATURE["BATCH"]:
                return self.err(5, 0, False, "BATCH not negotiated", f["id"])
            if f["key_len"] != 0:
                return "close"
            sub = f["raw_body"]
            if f["flags"] & FLAG["HAS_EXT"]:
                sub = sub[struct.unpack_from("<H", sub, 0)[0]:]
            subs, soff = [], 0
            while soff < len(sub):
                sf = self.parse_request(sub, soff)
                if sf is None:
                    return "close"
                soff += sf["consumed"]
                subs.append(sf)
            if soff != len(sub):
                return "close"
            slots = []
            for sf in subs:
                if sf["op"] in (OP["BATCH"], OP["HELLO"], OP["QUIT"],
                                OP["SUBSCRIBE"], OP["PSUBSCRIBE"]):
                    if not sf["flags"] & FLAG["QUIET"]:
                        slots.append(self.err(1, 0, False,
                                              "illegal in batch", sf["id"]))
                    continue
                r = self.exec_frame(sf, conn)
                if r:
                    slots.append(r)
            chunks, cur, cur_len = [], [], 0
            for s in slots:
                if cur_len + len(s) > self.max_frame_body and cur:
                    chunks.append(cur)
                    cur, cur_len = [], 0
                cur.append(s)
                cur_len += len(s)
            chunks.append(cur)
            return b"".join(
                self.reply(REPLY["BATCH_REPLY"], b"".join(c), f["id"],
                           more=i < len(chunks) - 1)
                for i, c in enumerate(chunks))
        return self.exec_frame(f, conn)


def start_mock(mode="v2", **kw):
    mock = Mock(**kw)
    srv = socket.socket()
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("127.0.0.1", 0))
    srv.listen(128)
    port = srv.getsockname()[1]

    def accept():
        while True:
            try:
                sock, _ = srv.accept()
            except OSError:
                return
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            threading.Thread(target=mock.serve_conn, args=(sock, mode),
                             daemon=True).start()

    threading.Thread(target=accept, daemon=True).start()
    return srv, port


if __name__ == "__main__":
    mode = "v1" if "--mode" in sys.argv and \
        sys.argv[sys.argv.index("--mode") + 1] == "v1" else "v2"
    _srv, _port = start_mock(mode)
    print(f"PORT {_port}", flush=True)
    threading.Event().wait()
