//! In-memory key/value store on top of WAL + snapshots (+ optional LSM).
//!
//! State:
//! * `values` — plain string keys/values (SET/GET/DEL).
//! * `counters` — G-Counter CRDTs (INCR). Mirrored into `values` as a
//!   decimal string so GET sees the current total.
//! * `sets` — OR-Set CRDTs (ADDSET/HASSET).
//!
//! Mutations are WAL-logged before they are visible, replicated to
//! peers through the `replicate` callback, and written through to the
//! LSM backend when configured. WAL durability is group-committed
//! (see wal.zig): the serving loop writes the WAL batch before
//! releasing replies and fdatasyncs at most every 2 ms. The store is
//! protected by a single mutex; the optimized serving path is a
//! single event loop, so request threads no longer contend on it.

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
    values: std.StringHashMap(std.ArrayList(u8)),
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
            .values = std.StringHashMap(std.ArrayList(u8)).init(allocator),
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
            e.value_ptr.deinit(self.allocator);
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
            gop.value_ptr.* = .empty;
        }
        // Reuse the existing value buffer's capacity. Repeated SET/INCR
        // on a hot key therefore does not allocate once it has warmed up.
        gop.value_ptr.clearRetainingCapacity();
        try gop.value_ptr.appendSlice(self.allocator, value);
    }

    fn removeValueLocked(self: *Store, key: []const u8) void {
        if (self.values.fetchRemove(key)) |kv| {
            self.allocator.free(kv.key);
            var value = kv.value;
            value.deinit(self.allocator);
        }
    }

    fn removeCounterLocked(self: *Store, key: []const u8) void {
        // Guard: most workloads have no counters; skip the hash
        // lookup on every SET/DEL when the map is empty.
        if (self.counters.count() == 0) return;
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
        // Formatting the replication payload when no peer is
        // configured is pure waste on every mutation.
        if (self.replicate_fn != null) {
            var buf: [max_token_len * 2 + 8]u8 = undefined;
            const payload = try std.fmt.bufPrint(&buf, "SET {s} {s}", .{ key, value });
            self.replicateLocked(payload);
        }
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
        if (self.replicate_fn != null) {
            var buf: [max_token_len + 8]u8 = undefined;
            const payload = try std.fmt.bufPrint(&buf, "DEL {s}", .{key});
            self.replicateLocked(payload);
        }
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
        const node_value = try gop.value_ptr.increment(node, delta);
        const total = gop.value_ptr.total();
        // WAL + replication carry the ABSOLUTE per-node value so a
        // replayed or duplicated record merges idempotently (max).
        if (is_local) {
            if (self.wal) |w| try w.appendIncr(key, node, node_value);
        }
        // Mirror into the plain value map so GET works.
        var num_buf: [32]u8 = undefined;
        const num = wal_mod.Wal.formatI64(&num_buf, total);
        try self.putValueLocked(key, num);
        if (is_local and self.replicate_fn != null) {
            var buf: [max_token_len + 64]u8 = undefined;
            const payload = try std.fmt.bufPrint(&buf, "INCR {s} {s} {d}", .{ key, node, node_value });
            self.replicateLocked(payload);
        }
        return total;
    }

    /// Add a member to an OR-Set. Returns the unique tag used, for the WAL.
    pub fn addSet(self: *Store, key: []const u8, member: []const u8) ![]u8 {
        var tag_buf: [128]u8 = undefined;
        const tag = try self.addSetFast(key, member, &tag_buf);
        return self.allocator.dupe(u8, tag);
    }

    /// Allocation-light ADDSET used by the wire path. The tag is
    /// formatted into caller-owned stack storage; OrSet duplicates it
    /// only because the tag itself is durable CRDT state.
    pub fn addSetFast(
        self: *Store,
        key: []const u8,
        member: []const u8,
        tag_buf: []u8,
    ) ![]const u8 {
        // Tag is "<node_id>:<seq>"; a long --node would overflow the
        // caller's stack buffer (panic in @memcpy / formatI64).
        if (self.node_id.len + 1 + 20 > tag_buf.len)
            return error.NodeIdTooLong;
        self.mutex.lock();
        defer self.mutex.unlock();
        const seq = self.tag_seq.fetchAdd(1, .monotonic);
        @memcpy(tag_buf[0..self.node_id.len], self.node_id);
        tag_buf[self.node_id.len] = ':';
        const seq_text = wal_mod.Wal.formatI64(
            tag_buf[self.node_id.len + 1 ..],
            @intCast(seq),
        );
        const tag = tag_buf[0 .. self.node_id.len + 1 + seq_text.len];
        if (self.wal) |w| try w.appendAddSet(key, member, tag);
        const gop = try self.sets.getOrPut(key);
        if (!gop.found_existing) {
            gop.key_ptr.* = try self.allocator.dupe(u8, key);
            gop.value_ptr.* = crdt.OrSet.init(self.allocator);
        }
        try gop.value_ptr.add(member, tag);
        if (self.replicate_fn != null) {
            var buf: [max_token_len * 2 + 64]u8 = undefined;
            const payload = try std.fmt.bufPrint(&buf, "ADDSET {s} {s} {s}", .{ key, member, tag });
            self.replicateLocked(payload);
        }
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
        return try allocator.dupe(u8, v.items);
    }

    /// Append `$value` or `$-1` directly to a reusable output buffer.
    pub fn getInto(
        self: *Store,
        key: []const u8,
        out: *std.ArrayList(u8),
    ) !void {
        self.mutex.lock();
        defer self.mutex.unlock();
        if (self.values.get(key)) |v| {
            try out.append(self.allocator, '$');
            try out.appendSlice(self.allocator, v.items);
        } else {
            try out.appendSlice(self.allocator, "$-1");
        }
    }

    pub fn flushWalForReplies(self: *Store) !void {
        if (self.wal) |w| try w.flushForReplies();
    }

    pub fn syncWalIfDue(self: *Store) !void {
        if (self.wal) |w| try w.syncIfDue();
    }

    pub fn walHasUnsynced(self: *Store) bool {
        return if (self.wal) |w| w.hasUnsynced() else false;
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
        if (self.wal) |w| {
            try w.append(payload);
            try w.flushForReplies();
        }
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

    pub const ExecuteResult = enum { replied, quit };

    /// Execute one protocol line and append the reply, including its
    /// trailing newline, to a reusable output buffer.
    ///
    /// This is the optimized wire path: tokenization uses a fixed stack
    /// array, fixed replies are copied from constants, GET copies the
    /// value directly under the store lock, and numeric replies are
    /// formatted into stack storage. The only allocations are durable
    /// state growth (new keys/members/tags) and output-buffer growth.
    ///
    /// Durability contract: a mutation may still be in the WAL group-
    /// commit buffer when this returns. The caller must call
    /// `flushWalForReplies` before sending the appended reply.
    pub fn executeInto(
        self: *Store,
        line: []const u8,
        out: *std.ArrayList(u8),
    ) !ExecuteResult {
        const allocator = self.allocator;
        var tokens: [4][]const u8 = undefined;
        var token_count: usize = 0;
        var it = std.mem.tokenizeAny(u8, line, " \t\r");
        while (it.next()) |tok| {
            if (token_count == tokens.len) {
                try out.appendSlice(allocator, "-ERR too many arguments\n");
                return .replied;
            }
            tokens[token_count] = tok;
            token_count += 1;
        }
        if (token_count == 0) {
            try out.appendSlice(allocator, "-ERR empty command\n");
            return .replied;
        }

        const cmd = tokens[0];
        const args = tokens[1..token_count];

        if (std.mem.eql(u8, cmd, "PING")) {
            if (args.len != 0) {
                try out.appendSlice(
                    allocator,
                    "-ERR PING takes no arguments\n",
                );
            } else {
                try out.appendSlice(allocator, "+PONG\n");
            }
            return .replied;
        }
        if (std.mem.eql(u8, cmd, "QUIT")) {
            try out.appendSlice(allocator, "+BYE\n");
            return .quit;
        }
        if (std.mem.eql(u8, cmd, "CRASH")) {
            return error.ActorCrashed;
        }
        if (std.mem.eql(u8, cmd, "SET")) {
            if (args.len != 2) {
                try out.appendSlice(allocator, "-ERR SET needs <key> <value>\n");
                return .replied;
            }
            if (!validToken(args[0]) or !validToken(args[1])) {
                try out.appendSlice(
                    allocator,
                    "-ERR key/value must be printable ASCII, max 256 bytes, no spaces\n",
                );
                return .replied;
            }
            try self.set(args[0], args[1]);
            try out.appendSlice(allocator, "+OK\n");
            return .replied;
        }
        if (std.mem.eql(u8, cmd, "GET")) {
            if (args.len != 1) {
                try out.appendSlice(allocator, "-ERR GET needs <key>\n");
                return .replied;
            }
            if (!validToken(args[0])) {
                try out.appendSlice(allocator, "-ERR bad key\n");
                return .replied;
            }
            try self.getInto(args[0], out);
            try out.append(allocator, '\n');
            return .replied;
        }
        if (std.mem.eql(u8, cmd, "DEL")) {
            if (args.len != 1) {
                try out.appendSlice(allocator, "-ERR DEL needs <key>\n");
                return .replied;
            }
            if (!validToken(args[0])) {
                try out.appendSlice(allocator, "-ERR bad key\n");
                return .replied;
            }
            const deleted = try self.del(args[0]);
            try out.appendSlice(allocator, if (deleted) ":1\n" else ":0\n");
            return .replied;
        }
        if (std.mem.eql(u8, cmd, "INCR")) {
            if (args.len != 1) {
                try out.appendSlice(allocator, "-ERR INCR needs <key>\n");
                return .replied;
            }
            if (!validToken(args[0])) {
                try out.appendSlice(allocator, "-ERR bad key\n");
                return .replied;
            }
            const total = try self.incr(args[0]);
            var buf: [32]u8 = undefined;
            buf[0] = ':';
            const num = wal_mod.Wal.formatI64(buf[1..], total);
            try out.appendSlice(allocator, buf[0 .. 1 + num.len]);
            try out.append(allocator, '\n');
            return .replied;
        }
        if (std.mem.eql(u8, cmd, "ADDSET")) {
            if (args.len != 2) {
                try out.appendSlice(
                    allocator,
                    "-ERR ADDSET needs <key> <member>\n",
                );
                return .replied;
            }
            if (!validToken(args[0]) or !validToken(args[1])) {
                try out.appendSlice(
                    allocator,
                    "-ERR key/member must be printable ASCII, max 256 bytes, no spaces\n",
                );
                return .replied;
            }
            var tag_buf: [128]u8 = undefined;
            _ = try self.addSetFast(args[0], args[1], &tag_buf);
            try out.appendSlice(allocator, "+OK\n");
            return .replied;
        }
        if (std.mem.eql(u8, cmd, "HASSET")) {
            if (args.len != 2) {
                try out.appendSlice(
                    allocator,
                    "-ERR HASSET needs <key> <member>\n",
                );
                return .replied;
            }
            if (!validToken(args[0]) or !validToken(args[1])) {
                try out.appendSlice(allocator, "-ERR bad key/member\n");
                return .replied;
            }
            const present = self.hasSet(args[0], args[1]);
            try out.appendSlice(allocator, if (present) ":1\n" else ":0\n");
            return .replied;
        }

        try out.appendSlice(allocator, "-ERR unknown command '");
        try out.appendSlice(allocator, cmd);
        try out.appendSlice(allocator, "'\n");
        return .replied;
    }

    /// Compatibility wrapper for threaded/TLS paths and tests. Unlike
    /// `executeInto`, it flushes the WAL group-commit buffer before
    /// returning the owned reply (without trailing newline).
    pub fn execute(self: *Store, line: []const u8, allocator: std.mem.Allocator) ![]u8 {
        var out: std.ArrayList(u8) = .empty;
        errdefer out.deinit(allocator);
        _ = try self.executeInto(line, &out);
        try self.flushWalForReplies();
        if (out.items.len > 0 and out.items[out.items.len - 1] == '\n') {
            out.shrinkRetainingCapacity(out.items.len - 1);
        }
        return out.toOwnedSlice(allocator);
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
