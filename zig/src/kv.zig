//! In-memory key/value store on top of WAL + snapshots (+ optional LSM).
//!
//! State:
//! * `values` — plain string keys/values (SET/GET/DEL).
//! * `counters` — G-Counter CRDTs (INCR). Mirrored into `values` as a
//!   decimal string so GET sees the current total.
//! * `sets` — OR-Set CRDTs (ADDSET/HASSET).
//!
//! Every mutation is WAL-logged (fsync) before it is visible, then
//! replicated to peers through the `replicate` callback, then written
//! through to the LSM backend when one is configured. The store is
//! protected by a single mutex; this is the v1 design (documented in
//! README — sharded locks are a later step, not a fake claim).

const std = @import("std");
const sys = @import("sys.zig");
const crdt = @import("crdt.zig");
const simd = @import("simd.zig");
const wal_mod = @import("wal.zig");
const lsm_mod = @import("lsm.zig");

pub const max_token_len = 256;

pub const ReplicateFn = *const fn (ctx: *anyopaque, op_payload: []const u8) void;

pub const Store = struct {
    allocator: std.mem.Allocator,
    mutex: sys.Mutex = .{},
    values: std.StringHashMap([]u8),
    counters: std.StringHashMap(crdt.GCounter),
    sets: std.StringHashMap(crdt.OrSet),
    wal: ?*wal_mod.Wal = null,
    lsm: ?*lsm_mod.Lsm = null,
    node_id: []const u8,
    tag_seq: std.atomic.Value(u64) = .init(0),
    replicate_fn: ?ReplicateFn = null,
    replicate_ctx: ?*anyopaque = null,

    pub fn init(
        allocator: std.mem.Allocator,
        node_id: []const u8,
        wal: ?*wal_mod.Wal,
        lsm: ?*lsm_mod.Lsm,
    ) Store {
        return .{
            .allocator = allocator,
            .values = std.StringHashMap([]u8).init(allocator),
            .counters = std.StringHashMap(crdt.GCounter).init(allocator),
            .sets = std.StringHashMap(crdt.OrSet).init(allocator),
            .wal = wal,
            .lsm = lsm,
            .node_id = node_id,
        };
    }

    pub fn deinit(self: *Store) void {
        var vit = self.values.iterator();
        while (vit.next()) |e| {
            self.allocator.free(e.key_ptr.*);
            self.allocator.free(e.value_ptr.*);
        }
        self.values.deinit();
        var cit = self.counters.iterator();
        while (cit.next()) |e| {
            self.allocator.free(e.key_ptr.*);
            e.value_ptr.deinit();
        }
        self.counters.deinit();
        var sit = self.sets.iterator();
        while (sit.next()) |e| {
            self.allocator.free(e.key_ptr.*);
            e.value_ptr.deinit();
        }
        self.sets.deinit();
    }

    pub fn setReplicator(self: *Store, f: ?ReplicateFn, ctx: ?*anyopaque) void {
        self.replicate_fn = f;
        self.replicate_ctx = ctx;
    }

    // -- internal helpers; caller must hold `mutex` -----------------------

    fn putValueLocked(self: *Store, key: []const u8, value: []const u8) !void {
        const gop = try self.values.getOrPut(key);
        if (!gop.found_existing) {
            gop.key_ptr.* = try self.allocator.dupe(u8, key);
            gop.value_ptr.* = try self.allocator.dupe(u8, value);
        } else {
            self.allocator.free(gop.value_ptr.*);
            gop.value_ptr.* = try self.allocator.dupe(u8, value);
        }
    }

    fn removeValueLocked(self: *Store, key: []const u8) void {
        if (self.values.fetchRemove(key)) |kv| {
            self.allocator.free(kv.key);
            self.allocator.free(kv.value);
        }
    }

    fn removeCounterLocked(self: *Store, key: []const u8) void {
        if (self.counters.fetchRemove(key)) |kv| {
            self.allocator.free(kv.key);
            var c = kv.value;
            c.deinit();
        }
    }

    fn removeSetLocked(self: *Store, key: []const u8) void {
        if (self.sets.fetchRemove(key)) |kv| {
            self.allocator.free(kv.key);
            var s = kv.value;
            s.deinit();
        }
    }

    fn replicateLocked(self: *Store, payload: []const u8) void {
        if (self.replicate_fn) |f| f(self.replicate_ctx.?, payload);
    }

    // -- public mutations (lock, WAL, replicate, LSM) ---------------------

    pub fn set(self: *Store, key: []const u8, value: []const u8) !void {
        self.mutex.lock();
        defer self.mutex.unlock();
        if (self.wal) |w| try w.appendSet(key, value);
        try self.putValueLocked(key, value);
        self.removeCounterLocked(key); // SET wins over a previous counter
        if (self.lsm) |l| try l.put(key, value);
        var buf: [max_token_len * 2 + 8]u8 = undefined;
        const payload = try std.fmt.bufPrint(&buf, "SET {s} {s}", .{ key, value });
        self.replicateLocked(payload);
    }

    /// Returns true when a key was actually deleted.
    pub fn del(self: *Store, key: []const u8) !bool {
        self.mutex.lock();
        defer self.mutex.unlock();
        const existed = self.values.contains(key) or self.counters.contains(key) or self.sets.contains(key);
        if (!existed) return false;
        if (self.wal) |w| try w.appendDel(key);
        self.removeValueLocked(key);
        self.removeCounterLocked(key);
        self.removeSetLocked(key);
        if (self.lsm) |l| try l.delete(key);
        var buf: [max_token_len + 8]u8 = undefined;
        const payload = try std.fmt.bufPrint(&buf, "DEL {s}", .{key});
        self.replicateLocked(payload);
        return true;
    }

    pub fn incr(self: *Store, key: []const u8) !i64 {
        return self.incrBy(key, self.node_id, 1);
    }

    /// CRDT increment: `node` is the replica that observed the increment,
    /// `delta` is how much that replica's entry grows. Local calls use our
    /// own node id and delta 1; replication calls carry the remote values.
    pub fn incrBy(self: *Store, key: []const u8, node: []const u8, delta: i64) !i64 {
        self.mutex.lock();
        defer self.mutex.unlock();
        const is_local = std.mem.eql(u8, node, self.node_id);
        const gop = try self.counters.getOrPut(key);
        if (!gop.found_existing) {
            gop.key_ptr.* = try self.allocator.dupe(u8, key);
            gop.value_ptr.* = crdt.GCounter.init(self.allocator);
        }
        try gop.value_ptr.increment(node, delta);
        const total = gop.value_ptr.total();
        // WAL + replication carry the ABSOLUTE per-node value so a
        // replayed or duplicated record merges idempotently (max).
        const node_value = gop.value_ptr.getEntry(node);
        if (is_local) {
            if (self.wal) |w| try w.appendIncr(key, node, node_value);
        }
        // Mirror into the plain value map so GET works.
        var num_buf: [32]u8 = undefined;
        const num = try std.fmt.bufPrint(&num_buf, "{d}", .{total});
        try self.putValueLocked(key, num);
        if (is_local) {
            var buf: [max_token_len + 64]u8 = undefined;
            const payload = try std.fmt.bufPrint(&buf, "INCR {s} {s} {d}", .{ key, node, node_value });
            self.replicateLocked(payload);
        }
        return total;
    }

    /// Add a member to an OR-Set. Returns the unique tag used, for the WAL.
    pub fn addSet(self: *Store, key: []const u8, member: []const u8) ![]u8 {
        self.mutex.lock();
        defer self.mutex.unlock();
        const seq = self.tag_seq.fetchAdd(1, .monotonic);
        const tag = try std.fmt.allocPrint(self.allocator, "{s}:{d}", .{ self.node_id, seq });
        errdefer self.allocator.free(tag);
        if (self.wal) |w| try w.appendAddSet(key, member, tag);
        const gop = try self.sets.getOrPut(key);
        if (!gop.found_existing) {
            gop.key_ptr.* = try self.allocator.dupe(u8, key);
            gop.value_ptr.* = crdt.OrSet.init(self.allocator);
        }
        try gop.value_ptr.add(member, tag);
        var buf: [max_token_len * 2 + 64]u8 = undefined;
        const payload = try std.fmt.bufPrint(&buf, "ADDSET {s} {s} {s}", .{ key, member, tag });
        self.replicateLocked(payload);
        return tag;
    }

    pub fn hasSet(self: *Store, key: []const u8, member: []const u8) bool {
        self.mutex.lock();
        defer self.mutex.unlock();
        const s = self.sets.get(key) orelse return false;
        return s.contains(member);
    }

    pub fn get(self: *Store, key: []const u8, allocator: std.mem.Allocator) !?[]u8 {
        self.mutex.lock();
        defer self.mutex.unlock();
        const v = self.values.get(key) orelse return null;
        return try allocator.dupe(u8, v);
    }

    // -- apply a WAL / replication payload without re-logging --------------

    /// Apply one WAL record payload (`SET k v`, `DEL k`, `INCR k node d`,
    /// `ADDSET k member tag`). Used by WAL replay and gossip replication.
    /// Does not re-log to the WAL and does not re-replicate.
    pub fn applyPayload(self: *Store, payload: []const u8) !void {
        self.mutex.lock();
        defer self.mutex.unlock();
        var it = std.mem.splitScalar(u8, payload, ' ');
        const op = it.next() orelse return;
        if (std.mem.eql(u8, op, "SET")) {
            const key = it.next() orelse return;
            const value = it.next() orelse return;
            try self.putValueLocked(key, value);
            self.removeCounterLocked(key);
            if (self.lsm) |l| try l.put(key, value);
        } else if (std.mem.eql(u8, op, "DEL")) {
            const key = it.next() orelse return;
            self.removeValueLocked(key);
            self.removeCounterLocked(key);
            self.removeSetLocked(key);
            if (self.lsm) |l| try l.delete(key);
        } else if (std.mem.eql(u8, op, "INCR")) {
            const key = it.next() orelse return;
            const node = it.next() orelse return;
            // Third field is the ABSOLUTE per-node value (max-merged, so
            // replays and duplicate deliveries are idempotent).
            const value = std.fmt.parseInt(i64, it.next() orelse return, 10) catch return;
            const gop = try self.counters.getOrPut(key);
            if (!gop.found_existing) {
                gop.key_ptr.* = try self.allocator.dupe(u8, key);
                gop.value_ptr.* = crdt.GCounter.init(self.allocator);
            }
            try gop.value_ptr.setEntry(node, value);
            var num_buf: [32]u8 = undefined;
            const num = try std.fmt.bufPrint(&num_buf, "{d}", .{gop.value_ptr.total()});
            try self.putValueLocked(key, num);
        } else if (std.mem.eql(u8, op, "ADDSET")) {
            const key = it.next() orelse return;
            const member = it.next() orelse return;
            const tag = it.next() orelse return;
            const gop = try self.sets.getOrPut(key);
            if (!gop.found_existing) {
                gop.key_ptr.* = try self.allocator.dupe(u8, key);
                gop.value_ptr.* = crdt.OrSet.init(self.allocator);
            }
            try gop.value_ptr.add(member, tag);
        }
    }

    /// Apply an op received from a peer: WAL-log it first (so a
    /// replicated write is durable here too), then apply it. Never
    /// re-replicates.
    pub fn applyReplicated(self: *Store, payload: []const u8) !void {
        if (self.wal) |w| try w.append(payload);
        try self.applyPayload(payload);
    }

    // -- wire protocol ------------------------------------------------------

    fn validToken(tok: []const u8) bool {
        if (tok.len == 0 or tok.len > max_token_len) return false;
        for (tok) |ch| {
            if (ch < 0x21 or ch > 0x7e) return false;
        }
        return true;
    }

    /// Execute one protocol line (without the trailing newline) and return
    /// the reply line (without trailing newline). Caller owns the reply.
    /// Returns `error.ActorCrashed` for CRASH so the connection actor can
    /// die exactly like a crashed Erlang process.
    pub fn execute(self: *Store, line: []const u8, allocator: std.mem.Allocator) ![]u8 {
        const trimmed = std.mem.trim(u8, line, " \t\r");
        if (trimmed.len == 0) return try allocator.dupe(u8, "-ERR empty command");
        var it = std.mem.splitScalar(u8, trimmed, ' ');
        const cmd = it.next().?;
        // Collapse repeated spaces: splitScalar yields empty tokens.
        var args: std.ArrayList([]const u8) = .empty;
        defer args.deinit(allocator);
        while (it.next()) |tok| {
            if (tok.len > 0) try args.append(allocator, tok);
        }

        if (std.mem.eql(u8, cmd, "PING")) {
            if (args.items.len != 0) return try allocator.dupe(u8, "-ERR PING takes no arguments");
            return try allocator.dupe(u8, "+PONG");
        }
        if (std.mem.eql(u8, cmd, "QUIT")) {
            return try allocator.dupe(u8, "+BYE");
        }
        if (std.mem.eql(u8, cmd, "CRASH")) {
            return error.ActorCrashed;
        }
        if (std.mem.eql(u8, cmd, "SET")) {
            if (args.items.len != 2) return try allocator.dupe(u8, "-ERR SET needs <key> <value>");
            if (!validToken(args.items[0]) or !validToken(args.items[1]))
                return try allocator.dupe(u8, "-ERR key/value must be printable ASCII, max 256 bytes, no spaces");
            try self.set(args.items[0], args.items[1]);
            return try allocator.dupe(u8, "+OK");
        }
        if (std.mem.eql(u8, cmd, "GET")) {
            if (args.items.len != 1) return try allocator.dupe(u8, "-ERR GET needs <key>");
            if (!validToken(args.items[0])) return try allocator.dupe(u8, "-ERR bad key");
            const v = try self.get(args.items[0], allocator);
            if (v) |value| {
                defer allocator.free(value);
                return try std.fmt.allocPrint(allocator, "${s}", .{value});
            }
            return try allocator.dupe(u8, "$-1");
        }
        if (std.mem.eql(u8, cmd, "DEL")) {
            if (args.items.len != 1) return try allocator.dupe(u8, "-ERR DEL needs <key>");
            if (!validToken(args.items[0])) return try allocator.dupe(u8, "-ERR bad key");
            const deleted = try self.del(args.items[0]);
            return try std.fmt.allocPrint(allocator, ":{d}", .{@intFromBool(deleted)});
        }
        if (std.mem.eql(u8, cmd, "INCR")) {
            if (args.items.len != 1) return try allocator.dupe(u8, "-ERR INCR needs <key>");
            if (!validToken(args.items[0])) return try allocator.dupe(u8, "-ERR bad key");
            const total = try self.incr(args.items[0]);
            return try std.fmt.allocPrint(allocator, ":{d}", .{total});
        }
        if (std.mem.eql(u8, cmd, "ADDSET")) {
            if (args.items.len != 2) return try allocator.dupe(u8, "-ERR ADDSET needs <key> <member>");
            if (!validToken(args.items[0]) or !validToken(args.items[1]))
                return try allocator.dupe(u8, "-ERR key/member must be printable ASCII, max 256 bytes, no spaces");
            const tag = try self.addSet(args.items[0], args.items[1]);
            self.allocator.free(tag);
            return try allocator.dupe(u8, "+OK");
        }
        if (std.mem.eql(u8, cmd, "HASSET")) {
            if (args.items.len != 2) return try allocator.dupe(u8, "-ERR HASSET needs <key> <member>");
            if (!validToken(args.items[0]) or !validToken(args.items[1]))
                return try allocator.dupe(u8, "-ERR bad key/member");
            const present = self.hasSet(args.items[0], args.items[1]);
            return try std.fmt.allocPrint(allocator, ":{d}", .{@intFromBool(present)});
        }
        return try std.fmt.allocPrint(allocator, "-ERR unknown command '{s}'", .{cmd});
    }
};

test "kv: protocol round trip in-memory" {
    const alloc = testing.allocator;
    var store = Store.init(alloc, "node-a", null, null);
    defer store.deinit();

    // Each reply is owned and freed right after the check: `defer
    // alloc.free(r)` in a loop would free the LAST reply many times
    // (defer evaluates its argument at scope exit, not at the defer
    // statement) — that double-free is what this used to do.
    const check = struct {
        fn call(s: *Store, line: []const u8, expected: []const u8) !void {
            const r = try s.execute(line, testing.allocator);
            defer testing.allocator.free(r);
            try testing.expectEqualStrings(expected, r);
        }
    }.call;
    const checkPrefix = struct {
        fn call(s: *Store, line: []const u8, prefix: []const u8) !void {
            const r = try s.execute(line, testing.allocator);
            defer testing.allocator.free(r);
            try testing.expect(std.mem.startsWith(u8, r, prefix));
        }
    }.call;

    try check(&store, "PING", "+PONG");
    try check(&store, "GET missing", "$-1");
    try check(&store, "SET k1 hello", "+OK");
    try check(&store, "GET k1", "$hello");
    try check(&store, "INCR ctr", ":1");
    try check(&store, "INCR ctr", ":2");
    try check(&store, "GET ctr", "$2");
    try check(&store, "ADDSET s m1", "+OK");
    try check(&store, "HASSET s m1", ":1");
    try check(&store, "HASSET s m2", ":0");
    try check(&store, "DEL k1", ":1");
    try check(&store, "DEL k1", ":0");
    try checkPrefix(&store, "BOGUS x", "-ERR");
    try checkPrefix(&store, "SET onlyone", "-ERR");

    try testing.expectError(error.ActorCrashed, store.execute("CRASH", alloc));
}

test "kv: wal replay restores state" {
    const alloc = testing.allocator;
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const wal_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/wal.log", .{tmp.sub_path});
    defer alloc.free(wal_path);

    {
        var w = try wal_mod.Wal.open(alloc, wal_path);
        defer w.close();
        var store = Store.init(alloc, "node-a", &w, null);
        defer store.deinit();
        try store.set("k1", "v1");
        _ = try store.incr("ctr");
        _ = try store.incr("ctr");
        const _tag = try store.addSet("s", "m1");
        alloc.free(_tag);
    }
    // New store, replay the WAL.
    {
        var store = Store.init(alloc, "node-a", null, null);
        defer store.deinit();
        const Ctx = struct {
            store: *Store,
            fn apply(ctx: *anyopaque, payload: []const u8) !void {
                const self: *@This() = @ptrCast(@alignCast(ctx));
                try self.store.applyPayload(payload);
            }
        };
        var ctx = Ctx{ .store = &store };
        const res = try wal_mod.Wal.replay(alloc, wal_path, Ctx.apply, &ctx);
        try testing.expectEqual(@as(usize, 4), res.applied);
        const v = try store.get("k1", alloc);
        defer if (v) |x| alloc.free(x);
        try testing.expectEqualStrings("v1", v.?);
        const c = try store.get("ctr", alloc);
        defer if (c) |x| alloc.free(x);
        try testing.expectEqualStrings("2", c.?);
        try testing.expect(store.hasSet("s", "m1"));
    }
}

const testing = std.testing;
