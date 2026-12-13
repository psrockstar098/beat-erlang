//! Snapshots (hand-built).
//!
//! Format (all tokens are single, space-free, so the format is line based):
//!   SNAP1
//!   SHA256 <hex of the body that follows>
//!   K <key> <value>            plain KV pair (value <=4096)
//!   C <key> <pos>;<neg>        PN-Counter state (each half
//!                              node:count,...; pre-PN snapshots
//!                              have no ';' and load pos-only)
//!   S <key> <member> <tag>     one OR-Set add tag
//!   R <key> <member> <tag>     one OR-Set remove tombstone
//!   E <key> <deadline_ms>      wall-clock expiry deadline
//!   B <hex OPB payload>        protocol v2 binary entry (binary/
//!                              large key/value/member, hash field,
//!                              idempotency dedup record); applied
//!                              via Store.applyPayload on load
//! Expired keys are skipped on save (deadline in the past):
//! recovery must not resurrect them. WAL replay after load
//! still applies the EXPIREAT record either way.
//!
//! Written to `<path>.tmp` then atomically renamed over `<path>`, so a
//! crash mid-snapshot never leaves a half-written snapshot behind. The
//! SHA-256 digest (OpenSSL EVP, assembly-backed) is verified on load; a
//! bad digest means the snapshot is ignored and recovery falls back to
//! WAL replay alone. Files over `max_snapshot_bytes` are refused on
//! save and rejected by name on load (see the constant).

const std = @import("std");
const kv_mod = @import("kv.zig");
const simd = @import("simd.zig");
const sys = @import("sys.zig");

const Store = kv_mod.Store;

/// Hard cap on snapshot file size, enforced on BOTH save and load.
/// Load reads the whole file into memory before verifying the
/// digest, so the cap bounds that allocation; 1 GiB is far above
/// any snapshot the in-memory store of a 200k-connection node
/// produces (the old 64 MiB cap was not: a few million small keys
/// exceed it). The old cap was load-only and silent in effect:
/// save happily wrote a >64 MiB snapshot — replacing the previous
/// loadable one — and every restart then rejected it and fell
/// back to full WAL replay. Now save refuses (loudly, keeping the
/// previous snapshot) rather than writing one load would reject,
/// and load reports error.SnapshotTooLarge by name. Recovery is
/// safe either way: snapshots never truncate the WAL, so WAL
/// replay alone always reconstructs the state.
pub const max_snapshot_bytes: usize = 1024 * 1024 * 1024;

fn writeBinLine(allocator: std.mem.Allocator, w: *std.Io.Writer, payload: []u8) !void {
    defer allocator.free(payload);
    const hex = try allocator.alloc(u8, payload.len * 2);
    defer allocator.free(hex);
    try w.print("B {s}\n", .{simd.hexEncode(payload, hex)});
}

fn saveShard(shard: *Store.Shard, allocator: std.mem.Allocator, w: *std.Io.Writer) !void {
    const now = sys.wallMilliNow();
    const expired = struct {
        fn call(sh: *Store.Shard, key: []const u8, now_ms: i64) bool {
            const deadline = Store.shardDeadline(sh, key) orelse return false;
            return deadline <= now_ms;
        }
    }.call;
    var vit = shard.values.iterator();
    while (vit.next()) |e| {
        if (expired(shard, e.key_ptr.slice(), now)) continue;
        const key = e.key_ptr.slice();
        const value = e.value_ptr.slice();
        if (Store.textSafe(key) and Store.textSafe(value)) {
            try w.print("K {s} {s}\n", .{ key, value });
        } else {
            const deadline = Store.shardDeadline(shard, key) orelse 0;
            try writeBinLine(allocator, w, try Store.binBuildSet(allocator, key, value, deadline));
        }
    }
    var cit = shard.counters.iterator();
    while (cit.next()) |e| {
        if (expired(shard, e.key_ptr.slice(), now)) continue;
        const key = e.key_ptr.slice();
        if (Store.textSafe(key)) {
            const text = try e.value_ptr.serialize(allocator);
            defer allocator.free(text);
            try w.print("C {s} {s}\n", .{ key, text });
        } else {
            // Absolute halves per node (max-merge on load).
            const halves = [_]?*const @import("crdt.zig").GCounter{
                &e.value_ptr.pos,
                if (e.value_ptr.neg) |neg| neg else null,
            };
            for (halves) |maybe_half| {
                const half = maybe_half orelse continue;
                var idx: usize = 0;
                while (half.entryAt(idx)) |entry| : (idx += 1) {
                    const pos = e.value_ptr.pos.getEntry(entry.node);
                    const neg = if (e.value_ptr.neg) |neg_half|
                        neg_half.getEntry(entry.node)
                    else
                        0;
                    try writeBinLine(allocator, w, try Store.binBuildIncrAbs(allocator, key, entry.node, pos, neg));
                }
            }
        }
    }
    var sit = shard.sets.iterator();
    while (sit.next()) |e| {
        const key = e.key_ptr.slice();
        if (expired(shard, key, now)) continue;
        for (e.value_ptr.adds.items) |*pair| {
            if (Store.textSafe(key) and Store.textSafe(pair.member.slice()) and
                Store.textSafe(pair.tag.slice()))
            {
                try w.print("S {s} {s} {s}\n", .{ key, pair.member.slice(), pair.tag.slice() });
            } else {
                try writeBinLine(allocator, w, try Store.binBuildAddSet(allocator, key, pair.member.slice(), pair.tag.slice(), -1));
            }
        }
        for (e.value_ptr.removesItems()) |*pair| {
            if (Store.textSafe(key) and Store.textSafe(pair.member.slice()) and
                Store.textSafe(pair.tag.slice()))
            {
                try w.print("R {s} {s} {s}\n", .{ key, pair.member.slice(), pair.tag.slice() });
            } else {
                try writeBinLine(allocator, w, try Store.binBuildRemSet(allocator, key, pair.member.slice(), pair.tag.slice()));
            }
        }
    }
    var eit = shard.expiry.iterator();
    while (eit.next()) |e| {
        if (e.value_ptr.* <= now) continue;
        // Orphan deadline (no namespace): nothing to expire.
        if (!Store.shardKeyExists(shard, e.key_ptr.slice())) continue;
        const key = e.key_ptr.slice();
        if (Store.textSafe(key)) {
            try w.print("E {s} {d}\n", .{ key, e.value_ptr.* });
        } else {
            try writeBinLine(allocator, w, try Store.binBuildExpireAt(allocator, key, e.value_ptr.*));
        }
    }
    // Hash namespace (protocol v2): always binary lines.
    var hit = shard.hashes.iterator();
    while (hit.next()) |e| {
        if (expired(shard, e.key_ptr.slice(), now)) continue;
        var fit = e.value_ptr.map.iterator();
        while (fit.next()) |field| {
            try writeBinLine(allocator, w, try Store.binBuildHashSet(allocator, e.key_ptr.slice(), field.key_ptr.*, field.value_ptr.*));
        }
    }
    // Idempotency dedup records (protocol v2), unexpired only.
    var iit = shard.idem.iterator();
    while (iit.next()) |e| {
        if (e.value_ptr.expires_ms <= now) continue;
        try writeBinLine(allocator, w, try Store.binBuildIdem(allocator, e.key_ptr.*, e.value_ptr.*));
    }
}

/// Write a checksummed snapshot; load() rejects a body whose
/// SHA256 does not match instead of partially restoring.
pub fn save(store: *Store, path: []const u8) !void {
    return saveWithCap(store, path, max_snapshot_bytes);
}

fn saveWithCap(store: *Store, path: []const u8, cap: usize) !void {
    // The digest needs OpenSSL. Fail before materializing the
    // whole body: without this, a no-TLS build serialized the
    // entire store every snapshot interval only to error at
    // sha256. (main.zig also skips the snapshot loop entirely
    // when TLS is unavailable; this guards direct callers.)
    if (!@import("build_options").have_tls) return error.Sha256Unavailable;
    const allocator = store.allocator;
    var body_aw: std.Io.Writer.Allocating = .init(allocator);
    defer body_aw.deinit();
    const w = &body_aw.writer;

    // One shard at a time under its own mutex. The snapshot is not
    // atomic across shards; that is safe because recovery replays
    // the full WAL (never truncated by snapshots) in original
    // per-key order over the snapshot, and every record form is
    // idempotent under that replay (SET/DEL last-wins in WAL
    // order, INCR absolute max-merge, ADDSET by tag).
    for (store.shards) |*shard| {
        shard.mutex.lock();
        defer shard.mutex.unlock();
        try saveShard(shard, allocator, w);
    }

    // Digest over the body; write header + body to a temp file, then rename.
    const body = body_aw.written();
    const digest = try simd.sha256(body);
    var hex: [64]u8 = undefined;
    const hex_text = simd.hexEncode(&digest, &hex);

    var header: [128]u8 = undefined;
    const header_text = try std.fmt.bufPrint(&header, "SNAP1\nSHA256 {s}\n", .{hex_text});
    if (header_text.len + body.len > cap) {
        // Refuse BEFORE touching the tmp/rename path: writing this
        // would replace the previous loadable snapshot with one
        // load() is guaranteed to reject.
        std.debug.print(
            "snapshot: refusing to save {d} bytes (cap {d}); previous snapshot kept, WAL replay covers recovery\n",
            .{ header_text.len + body.len, cap },
        );
        return error.SnapshotTooLarge;
    }
    const tmp_path = try std.fmt.allocPrint(allocator, "{s}.tmp", .{path});
    defer allocator.free(tmp_path);
    {
        const file = try sys.File.createTruncate(tmp_path);
        defer file.close();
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
    return loadWithCap(store, path, max_snapshot_bytes);
}

fn loadWithCap(store: *Store, path: []const u8, cap: usize) !usize {
    const allocator = store.allocator;
    const file = sys.File.openRead(path) catch |err| switch (err) {
        error.FileNotFound => return 0,
        else => return err,
    };
    defer file.close();
    const data = file.readAll(allocator, cap) catch |err| {
        if (err == error.FileTooLarge) {
            std.debug.print(
                "snapshot: {s} exceeds the {d}-byte cap; ignoring it, WAL replay covers recovery\n",
                .{ path, cap },
            );
            return error.SnapshotTooLarge;
        }
        return err;
    };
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
            // Direct apply, no re-serialized payload: a fixed
            // buffer here overflowed (NoSpaceLeft, aborting
            // startup) on max-size records — a valid ADDSET with
            // 256B key + 256B member + 85B tag needs 606B, the old
            // buffer held 576B.
            try store.putValueDirect(key, value);
            applied += 1;
        } else if (std.mem.eql(u8, kind, "C")) {
            const text = it.next() orelse continue;
            var counter_src = try @import("crdt.zig").PNCounter.deserialize(allocator, text);
            defer counter_src.deinit(allocator);
            try store.mergeCounter(key, &counter_src);
            applied += 1;
        } else if (std.mem.eql(u8, kind, "S") or std.mem.eql(u8, kind, "R")) {
            const member = it.next() orelse continue;
            const tag = it.next() orelse continue;
            if (std.mem.eql(u8, kind, "R")) {
                // Tombstone exactly this tag. Adding it first and
                // removing the member (the old path) wiped every
                // live tag the member had from S lines.
                try store.removeSetTag(key, member, tag);
            } else {
                try store.addSetDirect(key, member, tag);
            }
            applied += 1;
        } else if (std.mem.eql(u8, kind, "B")) {
            // Hex OPB payload (protocol v2 binary entry).
            if (key.len % 2 != 0) continue;
            const payload = allocator.alloc(u8, key.len / 2) catch continue;
            defer allocator.free(payload);
            _ = std.fmt.hexToBytes(payload, key) catch continue;
            if (!Store.validateBinPayload(payload)) continue;
            store.applyPayload(payload) catch continue;
            applied += 1;
        } else if (std.mem.eql(u8, kind, "E")) {
            const text = it.next() orelse continue;
            const deadline = std.fmt.parseInt(i64, text, 10) catch continue;
            try store.setExpiryDirect(key, deadline);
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
        // K k1 + C ctr + S s: counters no longer write a mirror
        // K line, so exactly 3 records.
        try testing.expectEqual(@as(usize, 3), n);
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

test "snapshot: OR-Set tombstone does not wipe live tags" {
    const testing = std.testing;
    const alloc = testing.allocator;
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const snap_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/snap.txt", .{tmp.sub_path});
    defer alloc.free(snap_path);

    {
        var store = Store.init(alloc, "node-a", null, null);
        defer store.deinit();
        const t1 = try store.addSet("s", "m1");
        alloc.free(t1);
        try store.removeSetMember("s", "m1"); // tombstones tag 1
        const t2 = try store.addSet("s", "m1"); // live tag 2
        alloc.free(t2);
        try testing.expect(store.hasSet("s", "m1"));
        try save(&store, snap_path);
    }
    {
        var store = Store.init(alloc, "node-a", null, null);
        defer store.deinit();
        _ = try load(&store, snap_path);
        // S line (live tag) + R line (tombstone) for the same
        // member: the member must still be present.
        try testing.expect(store.hasSet("s", "m1"));
    }
}

test "snapshot: max-size ADDSET and KV records round-trip" {
    // Regression: load re-serialized S lines into a 576B buffer;
    // a valid max-size record (256B key + 256B member + 85B tag
    // from a 64B node id) needs 606B as an ADDSET payload, so
    // load failed with NoSpaceLeft and aborted startup.
    const testing = std.testing;
    const alloc = testing.allocator;
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const snap_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/snap.txt", .{tmp.sub_path});
    defer alloc.free(snap_path);

    const node_id: [64]u8 = @splat('n');
    const key: [kv_mod.max_token_len]u8 = @splat('k');
    const member: [kv_mod.max_token_len]u8 = @splat('m');
    const value: [kv_mod.max_token_len]u8 = @splat('v');
    {
        var store = Store.init(alloc, &node_id, null, null);
        defer store.deinit();
        var tag_buf: [128]u8 = undefined;
        const tag = try store.addSetFast(&key, &member, &tag_buf);
        try testing.expectEqual(@as(usize, 64 + 1 + 1), tag.len);
        try store.set(&key, &value);
        try save(&store, snap_path);
    }
    {
        var store = Store.init(alloc, &node_id, null, null);
        defer store.deinit();
        const n = try load(&store, snap_path);
        try testing.expectEqual(@as(usize, 2), n);
        try testing.expect(store.hasSet(&key, &member));
        var out: [kv_mod.max_token_len]u8 = undefined;
        try testing.expectEqual(
            @as(usize, kv_mod.max_token_len),
            store.getIntoSlice(&key, &out).?,
        );
        try testing.expectEqualStrings(&value, &out);
    }
}

test "snapshot: size cap refuses save and rejects load by name" {
    // Regression: the 64 MiB cap was load-only — save wrote
    // snapshots load would always reject, replacing the previous
    // loadable one. Both sides now enforce max_snapshot_bytes and
    // report error.SnapshotTooLarge. Exercised with a tiny cap
    // via the WithCap helpers so the test stays small.
    const testing = std.testing;
    const alloc = testing.allocator;
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const snap_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/snap.txt", .{tmp.sub_path});
    defer alloc.free(snap_path);
    const refused_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/refused.txt", .{tmp.sub_path});
    defer alloc.free(refused_path);

    var store = Store.init(alloc, "node-a", null, null);
    defer store.deinit();
    try store.set("k1", "v1");

    // Save over the cap: refused, and no file is created (a
    // previous snapshot at that path would be kept untouched).
    try testing.expectError(error.SnapshotTooLarge, saveWithCap(&store, refused_path, 16));
    try testing.expectEqual(@as(usize, 0), try load(&store, refused_path));

    // Load over the cap: rejected by name, nothing applied.
    try save(&store, snap_path);
    var store2 = Store.init(alloc, "node-a", null, null);
    defer store2.deinit();
    try testing.expectError(error.SnapshotTooLarge, loadWithCap(&store2, snap_path, 16));
    const v = try store2.get("k1", alloc);
    try testing.expect(v == null);
    // Same file under the real cap loads fine.
    try testing.expectEqual(@as(usize, 1), try load(&store2, snap_path));
}

test "snapshot: binary value, hash and idempotency round-trip" {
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
        _ = try store.applyBin(
            .{ .set = .{ .key = "bin\x00key", .value = "v\x00\xff\n" } },
            null,
        );
        _ = try store.applyBin(
            .{ .hset = .{ .key = "h", .field = "f\x00", .value = "hv" } },
            null,
        );
        const idem_key: [16]u8 = @splat(0x11);
        const fingerprint: [16]u8 = @splat(0x22);
        const client_id: [16]u8 = @splat(0x33);
        _ = try store.applyBin(
            .{ .incrby = .{ .key = "ctr", .delta = 5 } },
            .{
                .principal = "auth",
                .client_id = client_id,
                .idem_key = idem_key,
                .fingerprint = fingerprint,
                .expires_ms = sys.wallMilliNow() + 60_000,
            },
        );
        try save(&store, snap_path);
    }
    {
        var store = Store.init(alloc, "node-a", null, null);
        defer store.deinit();
        _ = try load(&store, snap_path);
        var out: std.ArrayList(u8) = .empty;
        defer out.deinit(alloc);
        try testing.expect(try store.appendValueInto("bin\x00key", &out));
        try testing.expectEqualStrings("v\x00\xff\n", out.items);
        const hv = try store.hget("h", "f\x00", alloc);
        defer if (hv) |v| alloc.free(v);
        try testing.expectEqualStrings("hv", hv.?);
        // Dedup record restored: same idempotent op replays.
        const idem_key: [16]u8 = @splat(0x11);
        const fingerprint: [16]u8 = @splat(0x22);
        const client_id: [16]u8 = @splat(0x33);
        const result = try store.applyBin(
            .{ .incrby = .{ .key = "ctr", .delta = 5 } },
            .{
                .principal = "auth",
                .client_id = client_id,
                .idem_key = idem_key,
                .fingerprint = fingerprint,
                .expires_ms = sys.wallMilliNow() + 60_000,
            },
        );
        try testing.expect(result.deduped);
        try testing.expectEqual(@as(i64, 5), result.int);
    }
}
