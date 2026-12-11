//! Snapshots (hand-built).
//!
//! Format (all tokens are single, space-free, so the format is line based):
//!   SNAP1
//!   SHA256 <hex of the body that follows>
//!   K <key> <value>            plain KV pair
//!   C <key> <node:count,...>   G-Counter state
//!   S <key> <member> <tag>     one OR-Set add tag
//!   R <key> <member> <tag>     one OR-Set remove tombstone
//!
//! Written to `<path>.tmp` then atomically renamed over `<path>`, so a
//! crash mid-snapshot never leaves a half-written snapshot behind. The
//! SHA-256 digest (OpenSSL EVP, assembly-backed) is verified on load; a
//! bad digest means the snapshot is ignored and recovery falls back to
//! WAL replay alone.

const std = @import("std");
const kv_mod = @import("kv.zig");
const simd = @import("simd.zig");
const sys = @import("sys.zig");

const Store = kv_mod.Store;

pub fn save(store: *Store, path: []const u8) !void {
    const allocator = store.allocator;
    var body_aw: std.Io.Writer.Allocating = .init(allocator);
    defer body_aw.deinit();
    const w = &body_aw.writer;

    store.mutex.lock();
    defer store.mutex.unlock();

    var vit = store.values.iterator();
    while (vit.next()) |e| {
        try w.print("K {s} {s}\n", .{ e.key_ptr.*, e.value_ptr.slice() });
    }
    var cit = store.counters.iterator();
    while (cit.next()) |e| {
        const text = try e.value_ptr.serialize(allocator);
        defer allocator.free(text);
        try w.print("C {s} {s}\n", .{ e.key_ptr.*, text });
    }
    var sit = store.sets.iterator();
    while (sit.next()) |e| {
        const key = e.key_ptr.*;
        var ait = e.value_ptr.adds.iterator();
        while (ait.next()) |member_entry| {
            var tit = member_entry.value_ptr.tags.keyIterator();
            while (tit.next()) |tag| {
                try w.print("S {s} {s} {s}\n", .{ key, member_entry.key_ptr.*, tag.* });
            }
        }
        var rit = e.value_ptr.removes.iterator();
        while (rit.next()) |member_entry| {
            var tit = member_entry.value_ptr.keyIterator();
            while (tit.next()) |tag| {
                try w.print("R {s} {s} {s}\n", .{ key, member_entry.key_ptr.*, tag.* });
            }
        }
    }

    // Digest over the body; write header + body to a temp file, then rename.
    const body = body_aw.written();
    const digest = try simd.sha256(body);
    var hex: [64]u8 = undefined;
    const hex_text = simd.hexEncode(&digest, &hex);

    const tmp_path = try std.fmt.allocPrint(allocator, "{s}.tmp", .{path});
    defer allocator.free(tmp_path);
    {
        const file = try sys.File.createTruncate(tmp_path);
        defer file.close();
        var header: [128]u8 = undefined;
        const header_text = try std.fmt.bufPrint(&header, "SNAP1\nSHA256 {s}\n", .{hex_text});
        try file.writeAll(header_text);
        try file.writeAll(body);
        try file.sync();
    }
    try sys.rename(allocator, tmp_path, path);
}

/// Load a snapshot into `store`. Applies state directly (no WAL re-log).
/// Returns the number of records applied. A missing file loads 0 records;
/// a bad digest or bad magic returns an error and applies nothing.
pub fn load(store: *Store, path: []const u8) !usize {
    const allocator = store.allocator;
    const file = sys.File.openRead(path) catch |err| switch (err) {
        error.FileNotFound => return 0,
        else => return err,
    };
    defer file.close();
    const data = try file.readAll(allocator, 64 * 1024 * 1024);
    defer allocator.free(data);

    var lines = std.mem.splitScalar(u8, data, '\n');
    const magic = lines.next() orelse return error.SnapshotEmpty;
    if (!std.mem.eql(u8, magic, "SNAP1")) return error.SnapshotBadMagic;
    const digest_line = lines.next() orelse return error.SnapshotBadDigest;
    if (!std.mem.startsWith(u8, digest_line, "SHA256 ")) return error.SnapshotBadDigest;
    const expected_hex = digest_line["SHA256 ".len..];

    // The body is everything after the two header lines.
    const body_start = magic.len + 1 + digest_line.len + 1;
    if (body_start > data.len) return error.SnapshotBadDigest;
    const body = data[body_start..];
    const digest = try simd.sha256(body);
    var hex: [64]u8 = undefined;
    if (!std.mem.eql(u8, simd.hexEncode(&digest, &hex), expected_hex)) {
        return error.SnapshotBadDigest;
    }

    var applied: usize = 0;
    var body_lines = std.mem.splitScalar(u8, body, '\n');
    while (body_lines.next()) |line| {
        if (line.len == 0) continue;
        var it = std.mem.splitScalar(u8, line, ' ');
        const kind = it.next() orelse continue;
        const key = it.next() orelse continue;
        if (std.mem.eql(u8, kind, "K")) {
            const value = it.next() orelse continue;
            var payload_buf: [kv_mod.max_token_len * 2 + 8]u8 = undefined;
            const payload = try std.fmt.bufPrint(&payload_buf, "SET {s} {s}", .{ key, value });
            try store.applyPayload(payload);
            applied += 1;
        } else if (std.mem.eql(u8, kind, "C")) {
            const text = it.next() orelse continue;
            var counter_src = try @import("crdt.zig").GCounter.deserialize(allocator, text);
            defer counter_src.deinit();
            store.mutex.lock();
            defer store.mutex.unlock();
            const counter = try kv_mod.getOrPutOwned(
                @import("crdt.zig").GCounter,
                &store.counters,
                allocator,
                key,
                @import("crdt.zig").GCounter.init(allocator),
            );
            try counter.merge(&counter_src);
            // Mirror the total into the plain value map so GET works.
            var num_buf: [32]u8 = undefined;
            const num = try std.fmt.bufPrint(&num_buf, "{d}", .{counter.total()});
            if (store.values.getPtr(key)) |existing| {
                try existing.set(allocator, num);
            } else {
                try store.values.ensureUnusedCapacity(1);
                const owned_key = try allocator.dupe(u8, key);
                errdefer allocator.free(owned_key);
                var owned_value = try kv_mod.SmallValue.init(allocator, num);
                errdefer owned_value.deinit(allocator);
                const vop = store.values.getOrPutAssumeCapacity(owned_key);
                std.debug.assert(!vop.found_existing);
                vop.key_ptr.* = owned_key;
                vop.value_ptr.* = owned_value;
            }
            applied += 1;
        } else if (std.mem.eql(u8, kind, "S") or std.mem.eql(u8, kind, "R")) {
            const member = it.next() orelse continue;
            const tag = it.next() orelse continue;
            var payload_buf: [kv_mod.max_token_len * 2 + 64]u8 = undefined;
            const payload = try std.fmt.bufPrint(&payload_buf, "ADDSET {s} {s} {s}", .{ key, member, tag });
            try store.applyPayload(payload);
            if (std.mem.eql(u8, kind, "R")) {
                // Rebuild the tombstone: remove the tag we just added.
                store.mutex.lock();
                if (store.sets.getPtr(key)) |s| {
                    const removed = try s.remove(member);
                    for (removed) |t| allocator.free(t);
                    allocator.free(removed);
                }
                store.mutex.unlock();
            }
            applied += 1;
        }
    }
    return applied;
}

test "snapshot: save, load, digest check" {
    const testing = std.testing;
    if (!@import("build_options").have_tls) return error.SkipZigTest;
    const alloc = testing.allocator;
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const snap_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/snap.txt", .{tmp.sub_path});
    defer alloc.free(snap_path);

    {
        var store = Store.init(alloc, "node-a", null, null);
        defer store.deinit();
        try store.set("k1", "v1");
        _ = try store.incr("ctr");
        _ = try store.incr("ctr");
        const _tag = try store.addSet("s", "m1");
        alloc.free(_tag);
        try save(&store, snap_path);
    }
    {
        var store = Store.init(alloc, "node-a", null, null);
        defer store.deinit();
        const n = try load(&store, snap_path);
        try testing.expect(n >= 4);
        const v = try store.get("k1", alloc);
        defer if (v) |x| alloc.free(x);
        try testing.expectEqualStrings("v1", v.?);
        const c = try store.get("ctr", alloc);
        defer if (c) |x| alloc.free(x);
        try testing.expectEqualStrings("2", c.?);
        try testing.expect(store.hasSet("s", "m1"));
    }
    // Corrupt one byte of the body: load must refuse the snapshot.
    // (Rewrite the file with a bad byte near the end.)
    {
        const f = try sys.File.openAppend(snap_path);
        defer f.close();
        try f.writeAll("X");
    }
    {
        var store = Store.init(alloc, "node-a", null, null);
        defer store.deinit();
        try testing.expectError(error.SnapshotBadDigest, load(&store, snap_path));
    }
}
