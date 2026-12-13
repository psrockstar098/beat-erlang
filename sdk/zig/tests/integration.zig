//! Integration tests, env-gated:
//!   BEAT_MOCK_ADDR=127.0.0.1:16555  (bench/mockserver from sdk/go)
//!   BEAT_V2_ADDR=127.0.0.1:5555     (real v2 server)
//!   BEAT_ADDR=127.0.0.1:5555        (real v1 server, fallback test)
//! Without env vars every test skips.

const std = @import("std");
const beat = @import("beat");
const testing = std.testing;

fn addrFromEnv(name: []const u8) ?struct { host: []const u8, port: u16 } {
    const v_z = std.c.getenv(@ptrCast(name.ptr)) orelse return null;
    const v = std.mem.span(v_z);
    const i = std.mem.lastIndexOfScalar(u8, v, ':') orelse return null;
    const port = std.fmt.parseInt(u16, v[i + 1 ..], 10) catch return null;
    return .{ .host = v[0..i], .port = port };
}

test "v2 integration" {
    const a = testing.allocator;
    const addr = addrFromEnv("BEAT_MOCK_ADDR") orelse addrFromEnv("BEAT_V2_ADDR") orelse
        return error.SkipZigTest;
    var c = try beat.Client.connect(a, addr.host, addr.port, .{});
    defer c.deinit();
    try testing.expectEqual(@as(u8, 2), c.proto);
    try c.ping();
    const echo = try c.pingPayload("abc\x00\xff");
    defer a.free(echo);
    try testing.expectEqualSlices(u8, "abc\x00\xff", echo);

    const bin_val = "a b\n\x00\xff" ++ "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx";
    try c.set("zig-bin", bin_val);
    const v = (try c.get("zig-bin")).?;
    defer a.free(v);
    try testing.expectEqualSlices(u8, bin_val, v);
    var buf: [256]u8 = undefined;
    const into = (try c.getInto("zig-bin", &buf)).?;
    try testing.expectEqualSlices(u8, bin_val, into);
    try testing.expect((try c.get("zig-missing")) == null);

    try c.setCtr("zig-ctr", 0);
    try testing.expectEqual(@as(i64, 41), try c.incrBy("zig-ctr", 41));
    try testing.expectEqual(@as(i64, 40), try c.decrBy("zig-ctr", 1));

    _ = try c.del("zig-s");
    try c.addSet("zig-s", "a");
    try c.addSet("zig-s", "b");
    try c.addSet("zig-s", "c");
    try testing.expect(try c.hasSet("zig-s", "b"));
    try testing.expectEqual(@as(i64, 3), try c.card("zig-s"));
    var page = try c.members("zig-s", 0, 2);
    defer page.deinit(a);
    try testing.expectEqual(@as(usize, 2), page.array.?.len);
    try testing.expect(page.cursor != 0);
    var page2 = try c.members("zig-s", page.cursor, 2);
    defer page2.deinit(a);
    try testing.expectEqual(@as(usize, 1), page2.array.?.len);
    try testing.expectEqual(@as(u64, 0), page2.cursor);
    try testing.expect(try c.delSet("zig-s", "a"));

    try c.setEx("zig-ex", "v", 5000);
    const ttl = try c.ttl("zig-ex");
    try testing.expect(ttl > 0 and ttl <= 5000);
    try testing.expectEqual(@as(i64, -2), try c.ttl("zig-missing"));

    _ = try c.del("zig-h");
    try c.hset("zig-h", "f1", "v1");
    try testing.expectEqual(@as(i64, 7), try c.hincrBy("zig-h", "n", 7));
    var all = try c.hgetall("zig-h");
    defer all.deinit(a);
    try testing.expectEqual(@as(usize, 2), all.map.?.len);

    try testing.expectEqual(@as(i64, 2), try c.mset(&.{
        .{ .key = "zig-m1", .value = "a" },
        .{ .key = "zig-m2", .value = "b" },
    }));
    var mg = try c.mget(&.{ "zig-m1", "zig-missing", "zig-m2" });
    defer mg.deinit(a);
    try testing.expectEqual(@as(usize, 3), mg.array.?.len);
    try testing.expect(mg.array.?[1] == .null);

    // Pipeline + batch envelope + quiet.
    const cmds = [_]beat.Cmd{ beat.Cmd.set("zig-p1", "1"), beat.Cmd.incr("zig-pc"), beat.Cmd.get("zig-p1") };
    var results: [3]beat.Result = .{ .{}, .{}, .{} };
    _ = try c.pipeline(&cmds, &results);
    defer for (&results) |*r| r.deinit(a);
    try testing.expectEqualSlices(u8, "1", results[2].value.?);

    const bcmds = [_]beat.Cmd{ beat.Cmd.set("zig-b1", "x"), beat.Cmd.get("zig-b1") };
    var bres: [2]beat.Result = .{ .{}, .{} };
    _ = try c.batchEnvelope(&bcmds, &bres);
    defer for (&bres) |*r| r.deinit(a);
    try testing.expectEqualSlices(u8, "x", bres[1].value.?);

    try c.setQuiet("zig-q1", "qv");
    const qv = (try c.get("zig-q1")).?;
    defer a.free(qv);
    try testing.expectEqualSlices(u8, "qv", qv);

    // Idempotency: replay must not re-execute.
    _ = try c.del("zig-idem");
    const idem_cmd = beat.Cmd.incrBy("zig-idem", 5).withOptions(.{
        .durability = .l3,
        .deadline_ms = 5000,
        .idempotency_key = "0123456789abcdef".*,
    });
    var r1: [1]beat.Result = .{.{}};
    _ = try c.pipeline(&.{idem_cmd}, &r1);
    defer r1[0].deinit(a);
    try testing.expectEqual(@as(i64, 5), r1[0].total);
    try testing.expectEqual(@as(i8, 3), r1[0].durability_achieved);
    var r2: [1]beat.Result = .{.{}};
    _ = try c.pipeline(&.{idem_cmd}, &r2);
    defer r2[0].deinit(a);
    try testing.expectEqual(@as(i64, 5), r2[0].total);
    try testing.expect(r2[0].deduped);

    // Structured error state.
    try testing.expectError(error.ServerError, c.get("zig-s"));
    try testing.expectEqual(beat.ExecutionState.executed_failed, c.last_error.state);

    var st = try c.stats();
    defer st.deinit(a);
    try testing.expect(st.map.?.len > 0);
    c.close();
}

test "v2 pubsub" {
    const a = testing.allocator;
    const addr = addrFromEnv("BEAT_MOCK_ADDR") orelse addrFromEnv("BEAT_V2_ADDR") orelse
        return error.SkipZigTest;
    var sub = try beat.Client.connect(a, addr.host, addr.port, .{});
    defer sub.deinit();
    try sub.subscribe("zig-news");
    var pubc = try beat.Client.connect(a, addr.host, addr.port, .{});
    defer pubc.deinit();
    try testing.expect(try pubc.publish("zig-news", "hello") >= 1);
    try sub.ping(); // push demuxes during reply wait
    var push = (try sub.waitPush(3000)).?;
    defer push.deinit(a);
    try testing.expectEqualSlices(u8, "zig-news", push.channel);
    try testing.expectEqualSlices(u8, "hello", push.payload);
    try testing.expect(push.seq > 0);
    try sub.unsubscribe("zig-news");
    sub.close();
    pubc.close();
}

test "mux concurrent" {
    const a = std.heap.smp_allocator;
    const addr = addrFromEnv("BEAT_MOCK_ADDR") orelse addrFromEnv("BEAT_V2_ADDR") orelse
        return error.SkipZigTest;
    var mux = try beat.MuxClient.connect(a, addr.host, addr.port, .{});
    const Worker = struct {
        fn run(m: *beat.MuxClient, id: usize, failed: *std.atomic.Value(bool)) void {
            var key_buf: [32]u8 = undefined;
            const key = std.fmt.bufPrint(&key_buf, "zig-mux-{d}", .{id}) catch unreachable;
            for (0..50) |_| {
                m.set(key, "v") catch {
                    failed.store(true, .seq_cst);
                    return;
                };
                const v = m.get(key) catch {
                    failed.store(true, .seq_cst);
                    return;
                };
                if (v) |val| {
                    a.free(val);
                } else {
                    failed.store(true, .seq_cst);
                    return;
                }
                _ = m.incr("zig-mux-ctr") catch {
                    failed.store(true, .seq_cst);
                    return;
                };
            }
        }
    };
    var failed = std.atomic.Value(bool).init(false);
    var threads: [16]std.Thread = undefined;
    for (0..16) |i| {
        threads[i] = try std.Thread.spawn(.{}, Worker.run, .{ mux, i, &failed });
    }
    for (threads) |t| t.join();
    try testing.expect(!failed.load(.seq_cst));
    const total = (try mux.get("zig-mux-ctr")).?;
    defer a.free(total);
    // 16*50 = 800 increments, plus any from earlier runs on a shared
    // server: just require a positive parse.
    try testing.expect(try std.fmt.parseInt(i64, total, 10) >= 800);
    mux.close();
}

test "pool" {
    const a = testing.allocator;
    const addr = addrFromEnv("BEAT_MOCK_ADDR") orelse addrFromEnv("BEAT_V2_ADDR") orelse
        return error.SkipZigTest;
    var pool = try beat.Pool.init(a, addr.host, addr.port, 4, .{});
    defer pool.deinit();
    const c = try pool.acquire(1000);
    try c.set("zig-pool", "1");
    pool.release(c);
    const c2 = try pool.acquire(1000);
    const v = (try c2.get("zig-pool")).?;
    defer a.free(v);
    try testing.expectEqualSlices(u8, "1", v);
    pool.release(c2);
}

test "v1 fallback" {
    const a = testing.allocator;
    const addr = addrFromEnv("BEAT_ADDR") orelse addrFromEnv("BEAT_V1_ADDR") orelse
        return error.SkipZigTest;
    var c = try beat.Client.connect(a, addr.host, addr.port, .{});
    defer c.deinit();
    try testing.expectEqual(@as(u8, 1), c.proto);
    try c.set("zig-fb", "v");
    const v = (try c.get("zig-fb")).?;
    defer a.free(v);
    try testing.expectEqualSlices(u8, "v", v);
    try testing.expectError(error.Unsupported, c.hset("h", "f", "v"));
    c.close();
}
