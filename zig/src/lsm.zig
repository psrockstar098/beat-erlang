//! LSM-tree storage, C-LIBRARY-BACKED (not hand-built).
//!
//! Backend is chosen at configure time by build.zig, which probes for the
//! C headers in this order:
//!   1. RocksDB  (`rocksdb/c.h`, `librocksdb`) — preferred, matches the brief.
//!   2. LevelDB  (`leveldb/c.h`, `libleveldb`) — also a real LSM-tree
//!      (RocksDB's ancestor, same C API shape).
//!   3. none — the module compiles to an honest stub: `available == false`
//!      and `Lsm.open` returns `error.LsmUnavailable`. The KV store then
//!      runs on its in-memory map + WAL alone, and STATUS.md says so.
//!
//! Both C APIs share the same shape (`<prefix>_open`, `<prefix>_put`,
//! `<prefix>_get`, `<prefix>_delete`, iterators, `..._options_*`), so one
//! wrapper serves both via a comptime prefix.
//!
//! Compaction, memtable flush, SSTable layout and crash recovery are all
//! inside the C library — that is the point of using it.

const std = @import("std");
const build_options = @import("build_options");
const sys = @import("sys.zig");

pub const backend: []const u8 = build_options.lsm_backend;
pub const available: bool = !std.mem.eql(u8, backend, "none");

const is_rocksdb = std.mem.eql(u8, backend, "rocksdb");
const prefix = if (is_rocksdb) "rocksdb" else "leveldb";

const c = if (available)
    @import("c_lsm")
else
    struct {};

/// A live handle to the LSM database directory.
pub const Lsm = struct {
    db: *anyopaque,
    read_options: *anyopaque,
    write_options: *anyopaque,
    /// Block cache handle (bounded, see open); null when the
    /// backend has none configured.
    cache: ?*anyopaque = null,
    allocator: std.mem.Allocator,

    pub fn open(allocator: std.mem.Allocator, dir: []const u8) !Lsm {
        if (!available) return error.LsmUnavailable;
        try @import("sys.zig").makePath(allocator, dir);
        const dir_z = try sys.dupeZ(allocator, dir);
        defer allocator.free(dir_z);

        const options = @field(c, prefix ++ "_options_create")();
        defer @field(c, prefix ++ "_options_destroy")(options);
        @field(c, prefix ++ "_options_set_create_if_missing")(options, 1);
        // Bounded memory (TigerBeetle lesson: every subsystem gets
        // an explicit budget). RocksDB defaults are sized for a
        // dedicated database process — 64 MiB write buffer, 8 MiB
        // block cache, unbounded table cache — and showed up as
        // hundreds of MB of RSS next to 200k connections. The LSM
        // here is a write-through mirror of the in-memory map; the
        // WAL is durability. Small buffers cost some compaction
        // frequency and buy a hard memory ceiling.
        @field(c, prefix ++ "_options_set_write_buffer_size")(options, 4 << 20);
        var cache: ?*anyopaque = null;
        if (comptime is_rocksdb) {
            c.rocksdb_options_set_max_write_buffer_number(options, 2);
            c.rocksdb_options_set_arena_block_size(options, 512 << 10);
            c.rocksdb_options_set_max_background_jobs(options, 2);
            c.rocksdb_options_set_max_open_files(options, 64);
            const block_cache = c.rocksdb_cache_create_lru(1 << 20);
            if (block_cache != null) {
                const table_options = c.rocksdb_block_based_options_create();
                c.rocksdb_block_based_options_set_block_cache(table_options, block_cache);
                c.rocksdb_block_based_options_set_cache_index_and_filter_blocks(table_options, 1);
                c.rocksdb_options_set_block_based_table_factory(options, table_options);
                c.rocksdb_block_based_options_destroy(table_options);
                cache = @ptrCast(block_cache);
            }
        } else {
            // LevelDB: same budgets through its smaller C API.
            const leveldb_cache = c.leveldb_create_cache(1 << 20);
            if (leveldb_cache != null) {
                c.leveldb_options_set_cache(options, leveldb_cache);
                cache = @ptrCast(leveldb_cache);
            }
            c.leveldb_options_set_max_open_files(options, 64);
        }

        var err: [*c]u8 = null;
        const db = @field(c, prefix ++ "_open")(options, dir_z.ptr, &err);
        if (err != null) {
            const msg = std.mem.span(err);
            std.debug.print("lsm: open failed: {s}\n", .{msg});
            @field(c, prefix ++ "_free")(err);
            if (cache) |cache_handle| {
                if (comptime is_rocksdb) {
                    c.rocksdb_cache_destroy(@ptrCast(@alignCast(cache_handle)));
                } else {
                    c.leveldb_cache_destroy(@ptrCast(@alignCast(cache_handle)));
                }
            }
            return error.LsmOpenFailed;
        }
        const read_options = @field(c, prefix ++ "_readoptions_create")();
        const write_options = @field(c, prefix ++ "_writeoptions_create")();
        // The hand-built WAL is the durability barrier and group-commits
        // its fdatasync. Asking RocksDB to sync every write as well made
        // each SET pay two storage syncs; process-kill durability still
        // comes from the WAL write issued before the reply.
        @field(c, prefix ++ "_writeoptions_set_sync")(write_options, 0);
        if (comptime is_rocksdb) {
            // No second WAL: our WAL already made the mutation
            // durable before the reply; RocksDB's own WAL is pure
            // CPU + IO duplication on every put.
            c.rocksdb_writeoptions_disable_WAL(write_options, 1);
        }
        return .{
            .db = @ptrCast(db.?),
            .read_options = @ptrCast(read_options.?),
            .write_options = @ptrCast(write_options.?),
            .cache = cache,
            .allocator = allocator,
        };
    }

    pub fn close(self: *Lsm) void {
        if (!available) return;
        @field(c, prefix ++ "_close")(@ptrCast(@alignCast(self.db)));
        @field(c, prefix ++ "_readoptions_destroy")(@ptrCast(@alignCast(self.read_options)));
        @field(c, prefix ++ "_writeoptions_destroy")(@ptrCast(@alignCast(self.write_options)));
        if (self.cache) |cache| {
            if (comptime is_rocksdb) {
                c.rocksdb_cache_destroy(@ptrCast(@alignCast(cache)));
            } else {
                c.leveldb_cache_destroy(@ptrCast(@alignCast(cache)));
            }
            self.cache = null;
        }
    }

    pub fn put(self: *Lsm, key: []const u8, value: []const u8) !void {
        if (!available) return error.LsmUnavailable;
        var err: [*c]u8 = null;
        @field(c, prefix ++ "_put")(
            @ptrCast(@alignCast(self.db)),
            @ptrCast(@alignCast(self.write_options)),
            key.ptr,
            key.len,
            value.ptr,
            value.len,
            &err,
        );
        if (err != null) {
            @field(c, prefix ++ "_free")(err);
            return error.LsmPutFailed;
        }
    }

    pub fn get(self: *Lsm, key: []const u8, allocator: std.mem.Allocator) !?[]u8 {
        if (!available) return error.LsmUnavailable;
        var value_len: usize = 0;
        var err: [*c]u8 = null;
        const raw = @field(c, prefix ++ "_get")(
            @ptrCast(@alignCast(self.db)),
            @ptrCast(@alignCast(self.read_options)),
            key.ptr,
            key.len,
            &value_len,
            &err,
        );
        if (err != null) {
            @field(c, prefix ++ "_free")(err);
            return error.LsmGetFailed;
        }
        if (raw == null) return null;
        const owned = try allocator.dupe(u8, raw[0..value_len]);
        @field(c, prefix ++ "_free")(raw);
        return owned;
    }

    pub fn delete(self: *Lsm, key: []const u8) !void {
        if (!available) return error.LsmUnavailable;
        var err: [*c]u8 = null;
        @field(c, prefix ++ "_delete")(
            @ptrCast(@alignCast(self.db)),
            @ptrCast(@alignCast(self.write_options)),
            key.ptr,
            key.len,
            &err,
        );
        if (err != null) {
            @field(c, prefix ++ "_free")(err);
            return error.LsmDeleteFailed;
        }
    }

    /// Visit every key/value pair (used to warm the in-memory map at
    /// startup). Iteration order is the LSM's sorted key order.
    pub fn forEach(self: *Lsm, visit: *const fn (ctx: *anyopaque, key: []const u8, value: []const u8) anyerror!void, ctx: *anyopaque) !void {
        if (!available) return error.LsmUnavailable;
        const it = @field(c, prefix ++ "_create_iterator")(
            @ptrCast(@alignCast(self.db)),
            @ptrCast(@alignCast(self.read_options)),
        );
        defer @field(c, prefix ++ "_iter_destroy")(it);
        @field(c, prefix ++ "_iter_seek_to_first")(it);
        while (@field(c, prefix ++ "_iter_valid")(it) != 0) {
            var klen: usize = 0;
            var vlen: usize = 0;
            const k = @field(c, prefix ++ "_iter_key")(it, &klen);
            const v = @field(c, prefix ++ "_iter_value")(it, &vlen);
            try visit(ctx, k[0..klen], v[0..vlen]);
            @field(c, prefix ++ "_iter_next")(it);
        }
        var err: [*c]u8 = null;
        @field(c, prefix ++ "_iter_get_error")(it, &err);
        if (err != null) {
            @field(c, prefix ++ "_free")(err);
            return error.LsmIterFailed;
        }
    }
};

test "lsm: backend status is honest" {
    const testing = std.testing;
    // This test documents the build-time decision; it passes either way.
    std.debug.print("\nlsm backend: {s} (available={})\n", .{ backend, available });
    if (!available) return error.SkipZigTest;
    const alloc = testing.allocator;
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const db_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/lsm", .{tmp.sub_path});
    defer alloc.free(db_path);

    var db = try Lsm.open(alloc, db_path);
    defer db.close();
    try db.put("a", "1");
    try db.put("b", "2");
    try db.put("a", "3");
    const got = try db.get("a", alloc);
    defer if (got) |g| alloc.free(g);
    try testing.expectEqualStrings("3", got.?);
    try testing.expect(try db.get("missing", alloc) == null);
    try db.delete("b");
    try testing.expect(try db.get("b", alloc) == null);

    // Sorted iteration visits keys in order.
    const Ctx = struct {
        keys: std.ArrayList([]u8),
        fn visit(ctx: *anyopaque, key: []const u8, value: []const u8) !void {
            _ = value;
            const self: *@This() = @ptrCast(@alignCast(ctx));
            try self.keys.append(testing.allocator, try testing.allocator.dupe(u8, key));
        }
    };
    var ctx = Ctx{ .keys = .empty };
    defer {
        for (ctx.keys.items) |k| alloc.free(k);
        ctx.keys.deinit(alloc);
    }
    try db.forEach(Ctx.visit, &ctx);
    try testing.expectEqual(@as(usize, 1), ctx.keys.items.len);
    try testing.expectEqualStrings("a", ctx.keys.items[0]);
}
