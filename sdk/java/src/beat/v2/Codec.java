package beat.v2;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * BEAT v2.2.1 wire codec (spec sections 3, 14, 15, 16, 21, 22).
 * 8-byte little-endian header, HAS_ID bit1, HAS_EXT bit4, QUIET/BATCH/
 * PUSH. No compression, no QUIC in v2.
 */
public final class Codec {
    private Codec() {}

    public static final int MAX_VALUE = 1_048_576;
    public static final int MAX_FRAME_BODY = 16_777_216;
    public static final int MAX_KEY = 1024;

    public static final class Op {
        public static final int HELLO = 0x00, PING = 0x01, GET = 0x02,
            SET = 0x03, DEL = 0x04, INCR = 0x05, INCRBY = 0x06,
            DECRBY = 0x07, SETCTR = 0x08, ADDSET = 0x09, DELSET = 0x0A,
            HASSET = 0x0B, CARD = 0x0C, MEMBERS = 0x0D, EXPIRE = 0x0E,
            TTL = 0x0F, SETEX = 0x10, ADDSETEX = 0x11, PUBLISH = 0x12,
            SUBSCRIBE = 0x13, PSUBSCRIBE = 0x14, UNSUBSCRIBE = 0x15,
            CHANNELS = 0x16, BATCH = 0x17, STATS = 0x18, AUTH = 0x19,
            QUIT = 0x1A, CANCEL = 0x1B, HSET = 0x20, HGET = 0x21,
            HDEL = 0x22, HGETALL = 0x23, HLEN = 0x24, HINCRBY = 0x25,
            SCAN = 0x26, MGET = 0x27, MSET = 0x28;
        private Op() {}
    }

    public static final class Feature {
        public static final int BATCH = 1, PUSH_SAME_CONN = 1 << 1,
            QUIET = 1 << 2, HAS_ID = 1 << 3, DEADLINE = 1 << 4,
            IDEMPOTENCY = 1 << 5, DURABILITY_LEVELS = 1 << 6,
            AUTH = 1 << 7, HASH_OPS = 1 << 8, MGET_MSET = 1 << 9;
        public static final int ALL = 0x3FF;
        private Feature() {}
    }

    /** Parsed frame; body excludes header, correlation id and ext block. */
    public record Frame(int type, int flags, int hint, Integer id,
                        Map<String, Object> ext, byte[] body) {}

    public record Push(byte[] channel, byte[] pattern, long seq, long epoch,
                       byte[] payload) {}

    public record Hello(int proto, int features, int maxKey, int maxValue,
                        int maxFrameBody, int maxBatchOps,
                        int maxInflightFrames, int maxInflightBytes,
                        int maxPushPayload, int defaultDurability,
                        int maxDurability, boolean authRequired,
                        long serverEpoch, int idempotencyWindowMs,
                        String nodeId, String serverVersion,
                        int maxFrameBodyToServer, int maxValueToServer) {
        public boolean feature(int bit) { return (features & bit) != 0; }
    }

    static ByteBuffer le(int cap) {
        return ByteBuffer.allocate(cap).order(ByteOrder.LITTLE_ENDIAN);
    }

    static byte[] tlv(int type, byte[] val) {
        ByteBuffer b = le(3 + val.length);
        b.put((byte) type).putShort((short) val.length).put(val);
        return b.array();
    }

    /** Extension block or null when no options set (spec 14). */
    public static byte[] extBlock(OpOptions o) {
        if (o == null) return null;
        List<byte[]> tlvs = new ArrayList<>(4);
        if (o.durability != null) tlvs.add(tlv(0x01, new byte[]{o.durability.byteValue()}));
        if (o.deadlineMs != null) {
            ByteBuffer v = le(4); v.putInt(o.deadlineMs);
            tlvs.add(tlv(0x02, v.array()));
        }
        if (o.idempotencyKey != null) tlvs.add(tlv(0x03, o.idempotencyKey));
        if (o.traceId != null) tlvs.add(tlv(0x04, o.traceId));
        if (tlvs.isEmpty()) return null;
        int len = 2;
        for (byte[] t : tlvs) len += t.length;
        ByteBuffer b = le(len);
        b.putShort((short) len);
        for (byte[] t : tlvs) b.put(t);
        return b.array();
    }

    public static byte[] frame(int op, byte[] key, byte[] args) {
        return frame(op, key, args, false, null, null);
    }

    public static byte[] frame(int op, byte[] key, byte[] args,
                               boolean quiet, byte[] ext, Integer id) {
        int extLen = ext == null ? 0 : ext.length;
        int bodyLen = extLen + key.length + args.length;
        int flags = (quiet ? 0x01 : 0) | (id != null ? 0x02 : 0)
            | (op == Op.BATCH ? 0x04 : 0) | (ext != null ? 0x10 : 0);
        ByteBuffer b = le(8 + (id != null ? 4 : 0) + bodyLen);
        b.put((byte) op).put((byte) flags)
         .putShort((short) key.length).putInt(bodyLen);
        if (id != null) b.putInt(id);
        if (ext != null) b.put(ext);
        b.put(key).put(args);
        return b.array();
    }

    public static byte[] helloBody(Options o) {
        ByteBuffer fixed = le(40);
        fixed.putShort((short) 2).putShort((short) 2)
             .putInt(Feature.ALL).putInt(o.featuresRequired)
             .putInt(MAX_FRAME_BODY).putInt(MAX_VALUE).putInt(262_144)
             .put(o.clientId != null ? o.clientId : new byte[16]);
        List<byte[]> tlvs = new ArrayList<>();
        if (o.clientName != null)
            tlvs.add(tlv(0x01, o.clientName.getBytes(StandardCharsets.UTF_8)));
        tlvs.add(tlv(0x02, "beat-java".getBytes(StandardCharsets.UTF_8)));
        tlvs.add(tlv(0x03, "2.2.1".getBytes(StandardCharsets.UTF_8)));
        int len = 40;
        for (byte[] t : tlvs) len += t.length;
        ByteBuffer b = le(len);
        b.put(fixed.array());
        for (byte[] t : tlvs) b.put(t);
        return b.array();
    }

    /**
     * Parse one frame from buf[off..off+len). Returns null when
     * incomplete; consumed bytes via {@code consumed[0]}. Header is
     * validated before body_len is trusted (spec 3.1).
     */
    public static Frame parseFrame(byte[] buf, int off, int len,
                                   int maxBody, int[] consumed) {
        if (len < 8) return null;
        ByteBuffer h = ByteBuffer.wrap(buf, off, 8).order(ByteOrder.LITTLE_ENDIAN);
        int type = h.get() & 0xFF;
        int flags = h.get() & 0xFF;
        int hint = h.getShort() & 0xFFFF;
        int bodyLen = h.getInt();
        if ((flags & 0xE8) != 0)
            throw new BeatException.Protocol("reserved flag bits set: " + flags);
        if (bodyLen < 0 || bodyLen > maxBody)
            throw new BeatException.Protocol("body_len " + bodyLen + " > cap " + maxBody);
        int idLen = (flags & 0x02) != 0 ? 4 : 0;
        int total = 8 + idLen + bodyLen;
        if (len < total) return null;
        consumed[0] = total;
        Integer id = idLen == 4
            ? ByteBuffer.wrap(buf, off + 8, 4).order(ByteOrder.LITTLE_ENDIAN).getInt()
            : null;
        int bodyOff = off + 8 + idLen;
        Map<String, Object> ext = null;
        if ((flags & 0x10) != 0) {
            if (bodyLen < 2) throw new BeatException.Protocol("ext truncated");
            int extLen = ByteBuffer.wrap(buf, bodyOff, 2)
                .order(ByteOrder.LITTLE_ENDIAN).getShort() & 0xFFFF;
            if (extLen < 2 || extLen > bodyLen)
                throw new BeatException.Protocol("ext_len invalid: " + extLen);
            ext = parseExt(buf, bodyOff + 2, extLen - 2);
            bodyOff += extLen;
            bodyLen -= extLen;
        }
        byte[] body = new byte[bodyLen];
        System.arraycopy(buf, bodyOff, body, 0, bodyLen);
        return new Frame(type, flags, hint, id, ext, body);
    }

    static Map<String, Object> parseExt(byte[] buf, int off, int len) {
        Map<String, Object> out = new HashMap<>();
        int end = off + len;
        while (off < end) {
            if (off + 3 > end) throw new BeatException.Protocol("ext TLV truncated");
            int type = buf[off] & 0xFF;
            int vlen = ByteBuffer.wrap(buf, off + 1, 2)
                .order(ByteOrder.LITTLE_ENDIAN).getShort() & 0xFFFF;
            off += 3;
            if (off + vlen > end) throw new BeatException.Protocol("ext TLV overrun");
            ByteBuffer v = ByteBuffer.wrap(buf, off, vlen).order(ByteOrder.LITTLE_ENDIAN);
            switch (type) {
                case 0x41 -> out.put("durability_achieved", v.get() & 0xFF);
                case 0x42 -> out.put("applied_count", v.getInt());
                case 0x43 -> out.put("deduped", v.get() == 1);
                case 0x44 -> out.put("server_epoch", v.getLong());
                case 0x45 -> {
                    byte[] bm = new byte[vlen];
                    System.arraycopy(buf, off, bm, 0, vlen);
                    out.put("outcome_bitmap", bm);
                }
                default -> {
                    if (type >= 0x80)
                        throw new BeatException.Protocol("critical unknown ext " + type);
                    // optional unknown: skip (spec 14)
                }
            }
            off += vlen;
        }
        return out;
    }

    public static Hello parseHelloReply(byte[] body) {
        if (body.length < 50) throw new BeatException.Protocol("HELLO reply < 50 bytes");
        ByteBuffer b = ByteBuffer.wrap(body).order(ByteOrder.LITTLE_ENDIAN);
        int proto = b.getShort() & 0xFFFF;
        int features = b.getInt(), maxKey = b.getInt(), maxValue = b.getInt();
        int maxFb = b.getInt(), maxBatch = b.getInt();
        int maxInflightF = b.getInt(), maxInflightB = b.getInt();
        int maxPush = b.getInt();
        int defDur = b.get() & 0xFF, maxDur = b.get() & 0xFF;
        boolean authReq = b.get() == 1;
        b.get(); // reserved
        long epoch = b.getLong();
        int idemWin = b.getInt();
        String nodeId = null, serverVersion = null;
        int maxFbToServer = MAX_FRAME_BODY, maxValToServer = MAX_VALUE;
        int off = 50;
        while (off < body.length) {
            if (off + 3 > body.length) throw new BeatException.Protocol("HELLO TLV truncated");
            int type = body[off] & 0xFF;
            int vlen = ByteBuffer.wrap(body, off + 1, 2)
                .order(ByteOrder.LITTLE_ENDIAN).getShort() & 0xFFFF;
            off += 3;
            if (off + vlen > body.length) throw new BeatException.Protocol("HELLO TLV overrun");
            ByteBuffer v = ByteBuffer.wrap(body, off, vlen).order(ByteOrder.LITTLE_ENDIAN);
            switch (type) {
                case 0x41 -> nodeId = new String(body, off, vlen, StandardCharsets.UTF_8);
                case 0x42 -> serverVersion = new String(body, off, vlen, StandardCharsets.UTF_8);
                case 0x43 -> maxFbToServer = v.getInt();
                case 0x44 -> maxValToServer = v.getInt();
                default -> { /* unknown: skip, forward compat (spec 15) */ }
            }
            off += vlen;
        }
        return new Hello(proto, features, maxKey, maxValue, maxFb, maxBatch,
                         maxInflightF, maxInflightB, maxPush, defDur, maxDur,
                         authReq, epoch, idemWin, nodeId, serverVersion,
                         maxFbToServer, maxValToServer);
    }

    /** Decode reply to value; ERROR throws Server unless raiseError false. */
    public static Object decodeReply(Frame fr, boolean cursor, boolean raiseError) {
        byte[] body = fr.body();
        switch (fr.type()) {
            case 0x00: return Boolean.TRUE;
            case 0x01: return body;
            case 0x02:
                if (body.length != 8) throw new BeatException.Protocol("INT body != 8");
                return ByteBuffer.wrap(body).order(ByteOrder.LITTLE_ENDIAN).getLong();
            case 0x03:
                if (body.length != 1 || body[0] > 1)
                    throw new BeatException.Protocol("BOOL body invalid");
                return body[0] == 1;
            case 0x04: return null;
            case 0x05:
                if (cursor) {
                    if (body.length < 12) throw new BeatException.Protocol("cursor reply truncated");
                    long cur = ByteBuffer.wrap(body, 0, 8)
                        .order(ByteOrder.LITTLE_ENDIAN).getLong();
                    byte[] arr = new byte[body.length - 8];
                    System.arraycopy(body, 8, arr, 0, arr.length);
                    return new CursorPage(cur, decodeArray(arr));
                }
                return decodeArray(body);
            case 0x06: return decodeMap(body);
            case 0x07: {
                BeatException.Server err = decodeError(fr);
                if (raiseError) throw err;
                return err;
            }
            case 0x08: return decodePush(body);
            default: throw new BeatException.Protocol("unknown reply type " + fr.type());
        }
    }

    public record CursorPage(long nextCursor, List<Object> items) {}

    static Object[] decodeElement(byte[] buf, int off) {
        if (off + 5 > buf.length) throw new BeatException.Protocol("element truncated");
        int tag = buf[off] & 0xFF;
        int len = ByteBuffer.wrap(buf, off + 1, 4)
            .order(ByteOrder.LITTLE_ENDIAN).getInt();
        off += 5;
        if (len < 0 || off + len > buf.length)
            throw new BeatException.Protocol("element overrun");
        ByteBuffer p = ByteBuffer.wrap(buf, off, len).order(ByteOrder.LITTLE_ENDIAN);
        Object val = switch (tag) {
            case 0 -> {
                if (len != 0) throw new BeatException.Protocol("NULL element len != 0");
                yield null;
            }
            case 1 -> {
                byte[] v = new byte[len];
                System.arraycopy(buf, off, v, 0, len);
                yield v;
            }
            case 2 -> {
                if (len != 8) throw new BeatException.Protocol("INT element len != 8");
                yield p.getLong();
            }
            case 3 -> {
                if (len != 1 || buf[off] > 1)
                    throw new BeatException.Protocol("BOOL element invalid");
                yield buf[off] == 1;
            }
            default -> throw new BeatException.Protocol("bad element tag " + tag);
        };
        return new Object[]{val, off + len};
    }

    public static List<Object> decodeArray(byte[] buf) {
        if (buf.length < 4) throw new BeatException.Protocol("ARRAY truncated");
        int count = ByteBuffer.wrap(buf, 0, 4).order(ByteOrder.LITTLE_ENDIAN).getInt();
        if (count < 0 || count > 40_000)
            throw new BeatException.Protocol("ARRAY count " + count);
        List<Object> out = new ArrayList<>(count);
        int off = 4;
        for (int i = 0; i < count; i++) {
            Object[] r = decodeElement(buf, off);
            out.add(r[0]);
            off = (Integer) r[1];
        }
        if (off != buf.length) throw new BeatException.Protocol("ARRAY tiling mismatch");
        return out;
    }

    public static Map<String, Object> decodeMap(byte[] buf) {
        if (buf.length < 4) throw new BeatException.Protocol("MAP truncated");
        int count = ByteBuffer.wrap(buf, 0, 4).order(ByteOrder.LITTLE_ENDIAN).getInt();
        if (count < 0 || count > 40_000)
            throw new BeatException.Protocol("MAP count " + count);
        Map<String, Object> out = new LinkedHashMap<>();
        int off = 4;
        for (int i = 0; i < count; i++) {
            if (off + 2 > buf.length) throw new BeatException.Protocol("MAP key truncated");
            int klen = ByteBuffer.wrap(buf, off, 2)
                .order(ByteOrder.LITTLE_ENDIAN).getShort() & 0xFFFF;
            off += 2;
            if (off + klen > buf.length) throw new BeatException.Protocol("MAP key overrun");
            String key = new String(buf, off, klen, StandardCharsets.UTF_8);
            off += klen;
            if (out.containsKey(key))
                throw new BeatException.Protocol("duplicate MAP key");
            Object[] r = decodeElement(buf, off);
            out.put(key, r[0]);
            off = (Integer) r[1];
        }
        if (off != buf.length) throw new BeatException.Protocol("MAP tiling mismatch");
        return out;
    }

    public static BeatException.Server decodeError(Frame fr) {
        byte[] body = fr.body();
        if (body.length < 6) throw new BeatException.Protocol("ERROR body truncated");
        ByteBuffer b = ByteBuffer.wrap(body).order(ByteOrder.LITTLE_ENDIAN);
        int code = b.getShort() & 0xFFFF;
        int state = b.get() & 0xFF;
        boolean retryable = b.get() == 1;
        int dlen = b.getShort() & 0xFFFF;
        if (6 + dlen > body.length) throw new BeatException.Protocol("ERROR detail overrun");
        Map<String, Object> details = new HashMap<>();
        int off = 6, end = 6 + dlen;
        while (off < end) {
            if (off + 3 > end) throw new BeatException.Protocol("ERROR detail truncated");
            int type = body[off] & 0xFF;
            int vlen = ByteBuffer.wrap(body, off + 1, 2)
                .order(ByteOrder.LITTLE_ENDIAN).getShort() & 0xFFFF;
            off += 3;
            if (off + vlen > end) throw new BeatException.Protocol("ERROR detail overrun");
            ByteBuffer v = ByteBuffer.wrap(body, off, vlen).order(ByteOrder.LITTLE_ENDIAN);
            switch (type) {
                case 0x01 -> details.put("applied_count", v.getInt());
                case 0x02 -> details.put("missing_features", v.getInt());
                case 0x03 -> details.put("limit_name",
                    new String(body, off, vlen, StandardCharsets.UTF_8));
                case 0x04 -> details.put("limit_value", v.getLong());
                case 0x05 -> details.put("target_id", v.getInt());
                case 0x06 -> {
                    byte[] bm = new byte[vlen];
                    System.arraycopy(body, off, bm, 0, vlen);
                    details.put("outcome_bitmap", bm);
                }
                case 0x07 -> {
                    byte[] tid = new byte[vlen];
                    System.arraycopy(body, off, tid, 0, vlen);
                    details.put("trace_id", tid);
                }
                default -> { /* unknown detail: skip (spec 22) */ }
            }
            off += vlen;
        }
        if (fr.ext() != null) {
            fr.ext().forEach(details::putIfAbsent);
        }
        String msg = new String(body, end, body.length - end, StandardCharsets.UTF_8);
        BeatException.ExecutionState st = switch (state) {
            case 0 -> BeatException.ExecutionState.NOT_EXECUTED;
            case 2 -> BeatException.ExecutionState.EXECUTED_PARTIAL;
            case 3 -> BeatException.ExecutionState.EXECUTED_FAILED;
            default -> BeatException.ExecutionState.MAYBE_COMMITTED;
        };
        return new BeatException.Server(code, st, retryable, msg, details);
    }

    public static Push decodePush(byte[] body) {
        if (body.length < 2) throw new BeatException.Protocol("PUSH truncated");
        int clen = ByteBuffer.wrap(body, 0, 2).order(ByteOrder.LITTLE_ENDIAN)
            .getShort() & 0xFFFF;
        int off = 2;
        if (off + clen + 2 > body.length) throw new BeatException.Protocol("PUSH channel overrun");
        byte[] channel = new byte[clen];
        System.arraycopy(body, off, channel, 0, clen);
        off += clen;
        int plen = ByteBuffer.wrap(body, off, 2).order(ByteOrder.LITTLE_ENDIAN)
            .getShort() & 0xFFFF;
        off += 2;
        if (off + plen + 16 > body.length) throw new BeatException.Protocol("PUSH pattern/seq overrun");
        byte[] pattern = null;
        if (plen > 0) {
            pattern = new byte[plen];
            System.arraycopy(body, off, pattern, 0, plen);
        }
        off += plen;
        ByteBuffer tail = ByteBuffer.wrap(body, off, 16).order(ByteOrder.LITTLE_ENDIAN);
        long seq = tail.getLong(), epoch = tail.getLong();
        off += 16;
        byte[] payload = new byte[body.length - off];
        System.arraycopy(body, off, payload, 0, payload.length);
        return new Push(channel, pattern, seq, epoch, payload);
    }

    /** Split BATCH_REPLY body into reply frames (spec 9A, 16). */
    public static List<Frame> decodeBatchReply(byte[] body) {
        List<Frame> frames = new ArrayList<>();
        int off = 0;
        int[] consumed = new int[1];
        while (off < body.length) {
            Frame fr = parseFrame(body, off, body.length - off,
                                  MAX_FRAME_BODY, consumed);
            if (fr == null) throw new BeatException.Protocol("BATCH_REPLY slot truncated");
            if (fr.type() == 0x09) throw new BeatException.Protocol("nested BATCH_REPLY");
            frames.add(fr);
            off += consumed[0];
        }
        return frames;
    }
}
