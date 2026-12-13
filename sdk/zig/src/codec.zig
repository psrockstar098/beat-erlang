//! BEAT Protocol v2.2.1 wire codec (spec: beat-protocol-design.md,
//! FINAL v2.2.1). Pure functions over byte slices: no allocation
//! except where an allocator is passed. Frame layout is frozen:
//! 8-byte header, HAS_ID flag bit1, HAS_EXT flag bit4, body_len
//! excludes header + correlation id and includes the ext block.

const std = @import("std");

pub const Op = enum(u8) {
    hello = 0x00,
    ping = 0x01,
    get = 0x02,
    set = 0x03,
    del = 0x04,
    incr = 0x05,
    incrby = 0x06,
    decrby = 0x07,
    setctr = 0x08,
    addset = 0x09,
    delset = 0x0A,
    hasset = 0x0B,
    card = 0x0C,
    members = 0x0D,
    expire = 0x0E,
    ttl = 0x0F,
    setex = 0x10,
    addsetex = 0x11,
    publish = 0x12,
    subscribe = 0x13,
    psubscribe = 0x14,
    unsubscribe = 0x15,
    channels = 0x16,
    batch = 0x17,
    stats = 0x18,
    auth = 0x19,
    quit = 0x1A,
    cancel = 0x1B,
    hset = 0x20,
    hget = 0x21,
    hdel = 0x22,
    hgetall = 0x23,
    hlen = 0x24,
    hincrby = 0x25,
    scan = 0x26,
    mget = 0x27,
    mset = 0x28,

    pub fn isWrite(self: Op) bool {
        return switch (self) {
            .set, .del, .incr, .incrby, .decrby, .setctr, .addset,
            .delset, .expire, .setex, .addsetex, .hset, .hdel,
            .hincrby, .mset => true,
            else => false,
        };
    }
};

pub const ReplyType = enum(u8) {
    ok = 0x00,
    value = 0x01,
    int = 0x02,
    boolean = 0x03,
    null = 0x04,
    array = 0x05,
    map = 0x06,
    err = 0x07,
    push = 0x08,
    batch_reply = 0x09,
    _,
};

pub const flag_quiet: u8 = 1 << 0;
pub const flag_has_id: u8 = 1 << 1;
pub const flag_batch: u8 = 1 << 2;
pub const flag_more: u8 = 1 << 2;
pub const flag_has_ext: u8 = 1 << 4;

pub const Feature = struct {
    pub const batch: u32 = 1 << 0;
    pub const push_same_conn: u32 = 1 << 1;
    pub const quiet: u32 = 1 << 2;
    pub const has_id: u32 = 1 << 3;
    pub const deadline: u32 = 1 << 4;
    pub const idempotency: u32 = 1 << 5;
    pub const durability_levels: u32 = 1 << 6;
    pub const auth: u32 = 1 << 7;
    pub const hash_ops: u32 = 1 << 8;
    pub const mget_mset: u32 = 1 << 9;
    pub const all: u32 = 0x3FF;
};

/// Durability levels (spec section 19): L0 APPLIED_MEMORY,
/// L1 WAL_BUFFERED, L2 WAL_WRITTEN, L3 WAL_FSYNCED.
pub const Durability = enum(i8) {
    server_default = -1,
    l0 = 0,
    l1 = 1,
    l2 = 2,
    l3 = 3,
};

/// Execution state: the retry contract (spec section 22).
/// not_executed is safe to retry; maybe_committed must never be
/// auto-retried for mutations.
pub const ExecutionState = enum(u8) {
    not_executed = 0,
    maybe_committed = 1,
    executed_partial = 2,
    executed_failed = 3,
    _,
};

pub const ErrorCode = enum(u16) {
    none = 0,
    malformed = 1,
    unknown_op = 2,
    unknown_extension = 3,
    version = 4,
    feature = 5,
    not_negotiated = 6,
    already_negotiated = 7,
    unauthenticated = 8,
    forbidden = 9,
    too_large = 10,
    overloaded = 11,
    deadline_exceeded = 12,
    cancelled = 13,
    type_error = 14,
    overflow = 15,
    idempotency_conflict = 16,
    in_progress = 17,
    durability_unsupported = 18,
    cursor_expired = 19,
    unavailable = 20,
    internal = 21,
    _,
};

/// Structured error detail carried alongside error.ServerError /
/// error.IoError etc. in Client.last_error.
pub const ErrorInfo = struct {
    code: ErrorCode = .none,
    state: ExecutionState = .not_executed,
    retryable: bool = false,
    message_buf: [512]u8 = undefined,
    message_len: usize = 0,
    applied_count: ?u32 = null,
    bitmap_buf: [1250]u8 = undefined,
    bitmap_len: usize = 0,
    missing_features: u32 = 0,
    limit_name_buf: [64]u8 = undefined,
    limit_name_len: usize = 0,
    limit_value: u64 = 0,

    pub fn message(self: *const ErrorInfo) []const u8 {
        return self.message_buf[0..self.message_len];
    }
    pub fn bitmap(self: *const ErrorInfo) []const u8 {
        return self.bitmap_buf[0..self.bitmap_len];
    }
    pub fn limitName(self: *const ErrorInfo) []const u8 {
        return self.limit_name_buf[0..self.limit_name_len];
    }
    pub fn setMessage(self: *ErrorInfo, msg: []const u8) void {
        const n = @min(msg.len, self.message_buf.len);
        @memcpy(self.message_buf[0..n], msg[0..n]);
        self.message_len = n;
    }
    pub fn safeToRetry(self: *const ErrorInfo) bool {
        return self.state == .not_executed;
    }
};

pub const HelloInfo = struct {
    proto: u16 = 0,
    features: u32 = 0,
    max_key: u32 = 1024,
    max_value: u32 = 1024 * 1024, // replies
    max_value_to_server: u32 = 1024 * 1024,
    max_frame_body: u32 = 16 * 1024 * 1024, // server -> client
    max_frame_body_to_server: u32 = 16 * 1024 * 1024,
    max_batch_ops: u32 = 10000,
    max_inflight_frames: u32 = 1024,
    max_inflight_bytes: u32 = 16 * 1024 * 1024,
    max_push_payload: u32 = 256 * 1024,
    default_durability: u8 = 0,
    max_durability: u8 = 0,
    auth_required: bool = false,
    server_epoch: u64 = 0,
    idempotency_window_ms: u32 = 0,
    node_id_buf: [64]u8 = undefined,
    node_id_len: usize = 0,
    server_version_buf: [32]u8 = undefined,
    server_version_len: usize = 0,

    pub fn hasFeature(self: *const HelloInfo, f: u32) bool {
        return self.features & f != 0;
    }
    pub fn nodeId(self: *const HelloInfo) []const u8 {
        return self.node_id_buf[0..self.node_id_len];
    }
    pub fn serverVersion(self: *const HelloInfo) []const u8 {
        return self.server_version_buf[0..self.server_version_len];
    }
};

pub const Push = struct {
    channel: []const u8,
    pattern: []const u8,
    seq: u64,
    epoch: u64,
    payload: []const u8,
};

pub const Value = union(enum) {
    null,
    bytes: []u8, // owned
    int: i64,
    boolean: bool,

    pub fn deinit(self: *Value, allocator: std.mem.Allocator) void {
        switch (self.*) {
            .bytes => |b| allocator.free(b),
            else => {},
        }
    }
};

pub const MapEntry = struct {
    key: []u8, // owned
    value: Value,

    pub fn deinit(self: *MapEntry, allocator: std.mem.Allocator) void {
        allocator.free(self.key);
        self.value.deinit(allocator);
    }
};

pub const Ext = struct { typ: u8, val: []const u8 };

pub fn extBlockLen(exts: []const Ext) usize {
    if (exts.len == 0) return 0;
    var total: usize = 2;
    for (exts) |e| total += 3 + e.val.len;
    return total;
}

pub fn appendExt(list: *std.ArrayList(u8), allocator: std.mem.Allocator, exts: []const Ext) !void {
    if (exts.len == 0) return;
    try list.appendSlice(allocator, &std.mem.toBytes(@as(u16, @intCast(extBlockLen(exts)))));
    // toBytes is native endian; protocol is LE. Fix up on BE hosts.
    if (@import("builtin").cpu.arch.endian() == .big) {
        const items = list.items;
        std.mem.swap(u8, &items[items.len - 2], &items[items.len - 1]);
    }
    for (exts) |e| {
        try list.append(allocator, e.typ);
        var lenb: [2]u8 = undefined;
        std.mem.writeInt(u16, &lenb, @intCast(e.val.len), .little);
        try list.appendSlice(allocator, &lenb);
        try list.appendSlice(allocator, e.val);
    }
}

/// Append one request frame. body = [ext][key][args].
pub fn appendFrame(
    list: *std.ArrayList(u8),
    allocator: std.mem.Allocator,
    op: Op,
    flags_in: u8,
    key: []const u8,
    args: []const u8,
    id: ?u32,
    exts: []const Ext,
) !void {
    var flags = flags_in;
    if (exts.len > 0) flags |= flag_has_ext;
    if (id != null) flags |= flag_has_id;
    const body_len = extBlockLen(exts) + key.len + args.len;
    var hdr: [8]u8 = undefined;
    hdr[0] = @intFromEnum(op);
    hdr[1] = flags;
    std.mem.writeInt(u16, hdr[2..4], @intCast(key.len), .little);
    std.mem.writeInt(u32, hdr[4..8], @intCast(body_len), .little);
    try list.appendSlice(allocator, &hdr);
    if (id) |i| {
        var idb: [4]u8 = undefined;
        std.mem.writeInt(u32, &idb, i, .little);
        try list.appendSlice(allocator, &idb);
    }
    try appendExt(list, allocator, exts);
    try list.appendSlice(allocator, key);
    try list.appendSlice(allocator, args);
}

pub const Frame = struct {
    typ: ReplyType,
    flags: u8,
    id: ?u32,
    ext: [8]Ext = undefined,
    ext_len: usize = 0,
    body: []const u8, // after ext block; aliases input

    pub fn extVal(self: *const Frame, typ: u8) ?[]const u8 {
        for (self.ext[0..self.ext_len]) |e| {
            if (e.typ == typ) return e.val;
        }
        return null;
    }
};

pub const CodecError = error{ProtocolError};

/// Validate header invariants; return total frame length, 0 when more
/// bytes are needed, ProtocolError on reserved bits / over-cap body.
pub fn frameTotal(buf: []const u8, cap_body: u32) CodecError!usize {
    if (buf.len < 8) return 0;
    if (buf[1] & 0xE8 != 0) return error.ProtocolError;
    const body_len = std.mem.readInt(u32, buf[4..8], .little);
    if (body_len > cap_body) return error.ProtocolError;
    var total: usize = 8 + body_len;
    if (buf[1] & flag_has_id != 0) total += 4;
    if (buf.len < total) return 0;
    return total;
}

pub fn decodeFrame(buf: []const u8) CodecError!Frame {
    var f = Frame{
        .typ = @enumFromInt(buf[0]),
        .flags = buf[1],
        .id = null,
        .body = undefined,
    };
    if (f.flags & flag_quiet != 0) return error.ProtocolError;
    const body_len = std.mem.readInt(u32, buf[4..8], .little);
    var off: usize = 8;
    if (f.flags & flag_has_id != 0) {
        f.id = std.mem.readInt(u32, buf[off..][0..4], .little);
        off += 4;
    }
    var body = buf[off .. off + body_len];
    if (f.flags & flag_has_ext != 0) {
        if (body.len < 2) return error.ProtocolError;
        const ext_len = std.mem.readInt(u16, body[0..2], .little);
        if (ext_len < 2 or ext_len > body.len) return error.ProtocolError;
        var p: usize = 2;
        while (p < ext_len) {
            if (p + 3 > ext_len) return error.ProtocolError;
            const l = std.mem.readInt(u16, body[p + 1 ..][0..2], .little);
            if (p + 3 + l > ext_len) return error.ProtocolError;
            if (f.ext_len < f.ext.len) {
                f.ext[f.ext_len] = .{ .typ = body[p], .val = body[p + 3 .. p + 3 + l] };
                f.ext_len += 1;
            }
            p += 3 + l;
        }
        body = body[ext_len..];
    }
    f.body = body;
    return f;
}

pub fn decodeError(f: Frame, out: *ErrorInfo) void {
    out.* = .{};
    const b = f.body;
    if (b.len < 6) {
        out.code = .internal;
        out.state = .maybe_committed;
        out.setMessage("malformed ERROR frame");
        return;
    }
    out.code = @enumFromInt(std.mem.readInt(u16, b[0..2], .little));
    out.state = @enumFromInt(b[2]);
    out.retryable = b[3] != 0;
    const detail_len = std.mem.readInt(u16, b[4..6], .little);
    var p: usize = 6;
    const end = @min(p + detail_len, b.len);
    while (p + 3 <= end) {
        const typ = b[p];
        const l = std.mem.readInt(u16, b[p + 1 ..][0..2], .little);
        if (p + 3 + l > end) break;
        const v = b[p + 3 .. p + 3 + l];
        switch (typ) {
            0x01 => if (l == 4) {
                out.applied_count = std.mem.readInt(u32, v[0..4], .little);
            },
            0x02 => if (l == 4) {
                out.missing_features = std.mem.readInt(u32, v[0..4], .little);
            },
            0x03 => {
                const n = @min(v.len, out.limit_name_buf.len);
                @memcpy(out.limit_name_buf[0..n], v[0..n]);
                out.limit_name_len = n;
            },
            0x04 => if (l == 8) {
                out.limit_value = std.mem.readInt(u64, v[0..8], .little);
            },
            0x06 => {
                const n = @min(v.len, out.bitmap_buf.len);
                @memcpy(out.bitmap_buf[0..n], v[0..n]);
                out.bitmap_len = n;
            },
            else => {},
        }
        p += 3 + l;
    }
    if (end < b.len) out.setMessage(b[end..]);
    if (f.extVal(0x42)) |v| {
        if (v.len == 4) out.applied_count = std.mem.readInt(u32, v[0..4], .little);
    }
    if (f.extVal(0x45)) |v| {
        if (out.bitmap_len == 0) {
            const n = @min(v.len, out.bitmap_buf.len);
            @memcpy(out.bitmap_buf[0..n], v[0..n]);
            out.bitmap_len = n;
        }
    }
}

pub fn decodePush(f: Frame) CodecError!Push {
    const b = f.body;
    if (b.len < 2) return error.ProtocolError;
    const cl = std.mem.readInt(u16, b[0..2], .little);
    var p: usize = 2;
    if (p + cl + 2 > b.len) return error.ProtocolError;
    const channel = b[p .. p + cl];
    p += cl;
    const pl = std.mem.readInt(u16, b[p..][0..2], .little);
    p += 2;
    if (p + pl + 16 > b.len) return error.ProtocolError;
    const pattern = b[p .. p + pl];
    p += pl;
    const seq = std.mem.readInt(u64, b[p..][0..8], .little);
    const epoch = std.mem.readInt(u64, b[p + 8 ..][0..8], .little);
    p += 16;
    return .{ .channel = channel, .pattern = pattern, .seq = seq, .epoch = epoch, .payload = b[p..] };
}

fn decodeElement(allocator: std.mem.Allocator, b: []const u8) (CodecError || error{OutOfMemory})!struct { v: Value, n: usize } {
    if (b.len < 5) return error.ProtocolError;
    const tag = b[0];
    const l = std.mem.readInt(u32, b[1..5], .little);
    if (5 + l > b.len) return error.ProtocolError;
    const payload = b[5 .. 5 + l];
    switch (tag) {
        0 => {
            if (l != 0) return error.ProtocolError;
            return .{ .v = .null, .n = 5 };
        },
        1 => return .{ .v = .{ .bytes = try allocator.dupe(u8, payload) }, .n = 5 + l },
        2 => {
            if (l != 8) return error.ProtocolError;
            return .{ .v = .{ .int = std.mem.readInt(i64, payload[0..8], .little) }, .n = 5 + l };
        },
        3 => {
            if (l != 1 or payload[0] > 1) return error.ProtocolError;
            return .{ .v = .{ .boolean = payload[0] == 1 }, .n = 5 + l };
        },
        else => return error.ProtocolError,
    }
}

pub fn decodeArray(allocator: std.mem.Allocator, b: []const u8) ![]Value {
    if (b.len < 4) return error.ProtocolError;
    const count = std.mem.readInt(u32, b[0..4], .little);
    if (count > 40000) return error.ProtocolError;
    var out = try allocator.alloc(Value, count);
    errdefer {
        for (out) |*v| v.deinit(allocator);
        allocator.free(out);
    }
    var p: usize = 4;
    for (0..count) |i| {
        const r = try decodeElement(allocator, b[p..]);
        out[i] = r.v;
        p += r.n;
    }
    if (p != b.len) return error.ProtocolError;
    return out;
}

pub fn decodeMap(allocator: std.mem.Allocator, b: []const u8) ![]MapEntry {
    if (b.len < 4) return error.ProtocolError;
    const count = std.mem.readInt(u32, b[0..4], .little);
    if (count > 40000) return error.ProtocolError;
    var out = try allocator.alloc(MapEntry, count);
    var filled: usize = 0;
    errdefer {
        for (out[0..filled]) |*e| e.deinit(allocator);
        allocator.free(out);
    }
    var p: usize = 4;
    for (0..count) |i| {
        if (p + 2 > b.len) return error.ProtocolError;
        const kl = std.mem.readInt(u16, b[p..][0..2], .little);
        p += 2;
        if (p + kl > b.len) return error.ProtocolError;
        const key = b[p .. p + kl];
        p += kl;
        for (out[0..filled]) |e| {
            if (std.mem.eql(u8, e.key, key)) return error.ProtocolError;
        }
        const r = try decodeElement(allocator, b[p..]);
        p += r.n;
        out[i] = .{ .key = try allocator.dupe(u8, key), .value = r.v };
        filled += 1;
    }
    if (p != b.len) return error.ProtocolError;
    return out;
}

pub const default_max_frame_body: u32 = 16 * 1024 * 1024;
pub const default_max_value: u32 = 1024 * 1024;
pub const default_max_push: u32 = 256 * 1024;
pub const sdk_version = "2.0.0";

pub fn buildHelloRequest(
    list: *std.ArrayList(u8),
    allocator: std.mem.Allocator,
    features_required: u32,
    max_frame_recv: u32,
    max_value_recv: u32,
    max_push_recv: u32,
    client_id: [16]u8,
    client_name: ?[]const u8,
) !void {
    var body: std.ArrayList(u8) = .empty;
    defer body.deinit(allocator);
    const w16 = struct {
        fn f(l: *std.ArrayList(u8), a: std.mem.Allocator, v: u16) !void {
            var b: [2]u8 = undefined;
            std.mem.writeInt(u16, &b, v, .little);
            try l.appendSlice(a, &b);
        }
    }.f;
    const w32 = struct {
        fn f(l: *std.ArrayList(u8), a: std.mem.Allocator, v: u32) !void {
            var b: [4]u8 = undefined;
            std.mem.writeInt(u32, &b, v, .little);
            try l.appendSlice(a, &b);
        }
    }.f;
    try w16(&body, allocator, 2);
    try w16(&body, allocator, 2);
    try w32(&body, allocator, Feature.all);
    try w32(&body, allocator, features_required);
    try w32(&body, allocator, max_frame_recv);
    try w32(&body, allocator, max_value_recv);
    try w32(&body, allocator, max_push_recv);
    try body.appendSlice(allocator, &client_id);
    const tlv = struct {
        fn f(l: *std.ArrayList(u8), a: std.mem.Allocator, typ: u8, val: []const u8) !void {
            try l.append(a, typ);
            var b: [2]u8 = undefined;
            std.mem.writeInt(u16, &b, @intCast(val.len), .little);
            try l.appendSlice(a, &b);
            try l.appendSlice(a, val);
        }
    }.f;
    try tlv(&body, allocator, 0x02, "beat-zig");
    try tlv(&body, allocator, 0x03, sdk_version);
    if (client_name) |name| {
        try tlv(&body, allocator, 0x01, name[0..@min(name.len, 64)]);
    }
    var hdr: [8]u8 = .{ 0, 0, 0, 0, 0, 0, 0, 0 };
    std.mem.writeInt(u32, hdr[4..8], @intCast(body.items.len), .little);
    try list.appendSlice(allocator, &hdr);
    try list.appendSlice(allocator, body.items);
}

pub fn parseHelloReply(f: Frame) CodecError!HelloInfo {
    const b = f.body;
    if (b.len < 50) return error.ProtocolError;
    var h = HelloInfo{
        .proto = std.mem.readInt(u16, b[0..2], .little),
        .features = std.mem.readInt(u32, b[2..6], .little),
        .max_key = std.mem.readInt(u32, b[6..10], .little),
        .max_value = std.mem.readInt(u32, b[10..14], .little),
        .max_frame_body = std.mem.readInt(u32, b[14..18], .little),
        .max_batch_ops = std.mem.readInt(u32, b[18..22], .little),
        .max_inflight_frames = std.mem.readInt(u32, b[22..26], .little),
        .max_inflight_bytes = std.mem.readInt(u32, b[26..30], .little),
        .max_push_payload = std.mem.readInt(u32, b[30..34], .little),
        .default_durability = b[34],
        .max_durability = b[35],
        .auth_required = b[36] != 0,
        .server_epoch = std.mem.readInt(u64, b[38..46], .little),
        .idempotency_window_ms = std.mem.readInt(u32, b[46..50], .little),
    };
    h.max_frame_body_to_server = h.max_frame_body;
    h.max_value_to_server = h.max_value;
    var p: usize = 50;
    while (p + 3 <= b.len) {
        const typ = b[p];
        const l = std.mem.readInt(u16, b[p + 1 ..][0..2], .little);
        if (p + 3 + l > b.len) return error.ProtocolError;
        const v = b[p + 3 .. p + 3 + l];
        switch (typ) {
            0x41 => {
                const n = @min(v.len, h.node_id_buf.len);
                @memcpy(h.node_id_buf[0..n], v[0..n]);
                h.node_id_len = n;
            },
            0x42 => {
                const n = @min(v.len, h.server_version_buf.len);
                @memcpy(h.server_version_buf[0..n], v[0..n]);
                h.server_version_len = n;
            },
            0x43 => if (l == 4) {
                h.max_frame_body_to_server = std.mem.readInt(u32, v[0..4], .little);
            },
            0x44 => if (l == 4) {
                h.max_value_to_server = std.mem.readInt(u32, v[0..4], .little);
            },
            else => {},
        }
        p += 3 + l;
    }
    if (p != b.len) return error.ProtocolError;
    return h;
}

// ---- golden-vector tests (derived independently from the spec) ----

const testing = std.testing;

fn hexBytes(comptime s: []const u8) [s.len / 2]u8 {
    var out: [s.len / 2]u8 = undefined;
    _ = std.fmt.hexToBytes(&out, s) catch unreachable;
    return out;
}

test "golden encode" {
    const a = testing.allocator;
    var list: std.ArrayList(u8) = .empty;
    defer list.deinit(a);

    try appendFrame(&list, a, .get, 0, "k", "", null, &.{});
    try testing.expectEqualSlices(u8, &hexBytes("02000100010000006b"), list.items);

    list.clearRetainingCapacity();
    try appendFrame(&list, a, .get, 0, "key", "", 7, &.{});
    try testing.expectEqualSlices(u8, &hexBytes("0202030003000000070000006b6579"), list.items);

    list.clearRetainingCapacity();
    try appendFrame(&list, a, .set, 0, "k", "\x00\xff\nv", null, &.{});
    try testing.expectEqualSlices(u8, &hexBytes("03000100050000006b00ff0a76"), list.items);

    list.clearRetainingCapacity();
    var delta: [8]u8 = undefined;
    std.mem.writeInt(i64, &delta, -5, .little);
    try appendFrame(&list, a, .incrby, 0, "n", &delta, null, &.{});
    try testing.expectEqualSlices(u8, &hexBytes("06000100090000006efbffffffffffffff"), list.items);

    list.clearRetainingCapacity();
    const idem = [_]u8{ 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15 };
    const exts = [_]Ext{
        .{ .typ = 0x01, .val = &[_]u8{3} },
        .{ .typ = 0x03, .val = &idem },
    };
    try appendFrame(&list, a, .set, 0, "k", "v", null, &exts);
    try testing.expectEqualSlices(u8, &hexBytes("031001001b000000190001010003031000000102030405060708090a0b0c0d0e0f6b76"), list.items);

    list.clearRetainingCapacity();
    try appendFrame(&list, a, .publish, flag_quiet, "ch", "hi", null, &.{});
    try testing.expectEqualSlices(u8, &hexBytes("120102000400000063686869"), list.items);
}

test "golden hello" {
    const a = testing.allocator;
    var list: std.ArrayList(u8) = .empty;
    defer list.deinit(a);
    var cid: [16]u8 = undefined;
    for (0..16) |i| cid[i] = @intCast(i + 1);
    // sdk_name differs per language; build with beat-go expectation
    // replaced: here we check structure/lengths instead of exact name.
    try buildHelloRequest(&list, a, 0, default_max_frame_body, default_max_value, default_max_push, cid, null);
    try testing.expectEqual(@as(usize, 8 + 40 + 3 + 8 + 3 + 5), list.items.len);
    try testing.expectEqual(@as(u8, 0), list.items[0]);
    const body_len = std.mem.readInt(u32, list.items[4..8], .little);
    try testing.expectEqual(@as(usize, body_len), list.items.len - 8);

    const reply = hexBytes("00000000400000000200ff03000000040000000010000000000110270000000400000000000100000400010300008877665544332211005c26054304000000000144040000001000");
    const total = try frameTotal(&reply, default_max_frame_body);
    try testing.expectEqual(reply.len, total);
    const f = try decodeFrame(&reply);
    const h = try parseHelloReply(f);
    try testing.expectEqual(@as(u16, 2), h.proto);
    try testing.expectEqual(@as(u32, 0x3FF), h.features);
    try testing.expectEqual(@as(u32, 1024), h.max_key);
    try testing.expectEqual(@as(u64, 0x1122334455667788), h.server_epoch);
    try testing.expectEqual(@as(u32, 1048576), h.max_value_to_server);
}

test "golden decode" {
    const a = testing.allocator;
    const val = hexBytes("01020000050000000700000068656c6c6f");
    const f = try decodeFrame(&val);
    try testing.expectEqual(@as(?u32, 7), f.id);
    try testing.expectEqualSlices(u8, "hello", f.body);

    const arr = hexBytes("050000001c0000000300000001010000006100000000000208000000fdffffffffffffff");
    const af = try decodeFrame(&arr);
    const elems = try decodeArray(a, af.body);
    defer {
        for (elems) |*e| e.deinit(a);
        a.free(elems);
    }
    try testing.expectEqual(@as(usize, 3), elems.len);
    try testing.expectEqualSlices(u8, "a", elems[0].bytes);
    try testing.expect(elems[1] == .null);
    try testing.expectEqual(@as(i64, -3), elems[2].int);

    const errf = hexBytes("07000000140000000a0002000700010400020000007061727469616c");
    var info: ErrorInfo = .{};
    decodeError(try decodeFrame(&errf), &info);
    try testing.expectEqual(ErrorCode.too_large, info.code);
    try testing.expectEqual(ExecutionState.executed_partial, info.state);
    try testing.expectEqual(@as(?u32, 2), info.applied_count);

    const pushf = hexBytes("0800000018000000020063680000050000000000000063000000000000006869");
    const p = try decodePush(try decodeFrame(&pushf));
    try testing.expectEqualSlices(u8, "ch", p.channel);
    try testing.expectEqual(@as(u64, 5), p.seq);
    try testing.expectEqualSlices(u8, "hi", p.payload);

    // Reserved compression bit rejected from header.
    try testing.expectError(error.ProtocolError, frameTotal(&[_]u8{ 1, 8, 0, 0, 0, 0, 0, 0 }, default_max_frame_body));
}
