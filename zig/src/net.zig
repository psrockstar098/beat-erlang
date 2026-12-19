//! TCP server on std.Io (Threaded) — the portable path.
//!
//! Listens with `std.Io.net`, accepts in a loop, and spawns one
//! connection actor per connection (see actor.zig), capped at
//! `max_threaded_connections` live actors with socket read/write
//! timeouts — thread-per-connection without either was a spawn
//! bomb / Slowloris hold (Helium audit). The actor's idle
//! function does the socket work: read one line, execute it against the
//! store, write the reply. `CRASH` kills only that actor (the handler
//! returns `error.ActorCrashed`); `QUIT` / peer hangup ends it normally.
//! The supervisor is told about every exit.

const std = @import("std");
const posix = std.posix;
const net = std.Io.net;
const kv_mod = @import("kv.zig");
const actor_mod = @import("actor.zig");
const supervisor_mod = @import("supervisor.zig");
const protocol = @import("protocol.zig");

/// Hard cap on live connection actors on this path. Each one is
/// an OS thread, so the cap is the resource bound; excess
/// connects are accepted and closed immediately (never queued
/// into unbounded thread spawns). The epoll path is the
/// high-connection path and has its own --max-connections knob.
pub const max_threaded_connections: usize = 1024;
/// Idle read timeout: a peer that sends nothing (or drips a
/// partial line) for this long is dropped, freeing its thread.
/// Long enough for idle pub/sub subscribers on this path.
pub const read_timeout_secs: i64 = 300;
/// Write timeout: a peer that stops reading cannot pin its
/// thread in a blocked write forever.
pub const write_timeout_secs: i64 = 30;

var live_connections = std.atomic.Value(usize).init(0);

const Store = kv_mod.Store;
const Actor = actor_mod.Actor;
const Supervisor = supervisor_mod.Supervisor;

/// Per-connection context for the portable std.Io path.
pub const ConnCtx = struct {
    stream: net.Stream,
    io: std.Io,
    store: *Store,
    allocator: std.mem.Allocator,
    reader: net.Stream.Reader,
    writer: net.Stream.Writer,
    read_buf: []u8,
    write_buf: []u8,
    session: ?*protocol.ThreadedSession = null,

    fn shutdownConn(ctx: *anyopaque) void {
        const self: *ConnCtx = @ptrCast(@alignCast(ctx));
        self.stream.shutdown(self.io, .both) catch {};
    }
    fn writeAll(ctx: *anyopaque, bytes: []const u8) bool {
        const self: *ConnCtx = @ptrCast(@alignCast(ctx));
        self.writer.interface.writeAll(bytes) catch return false;
        self.writer.interface.flush() catch return false;
        return true;
    }
};

fn connHandler(actor: *Actor, msg: actor_mod.Message) anyerror!void {
    switch (msg) {
        .text => |text| actor.allocator.free(text),
        else => {},
    }
}

/// Idle work for a connection actor: read one line, execute, reply.
/// Blocks in the read (Threaded Io gives this actor its own thread).
/// Returns `error.ConnectionClosed` on QUIT / EOF / write failure and
/// propagates `error.ActorCrashed` for CRASH.
fn connIdle(actor: *Actor) anyerror!void {
    const ctx: *ConnCtx = @ptrCast(@alignCast(actor.handler_ctx));
    if (ctx.session == null) {
        ctx.session = protocol.ThreadedSession.init(
            ctx.allocator,
            ctx.store,
            false,
            ctx,
            ConnCtx.writeAll,
        ) catch return error.ConnectionClosed;
        ctx.session.?.close_ctx = ctx;
        ctx.session.?.close_fn = ConnCtx.shutdownConn;
    }
    // Drain bytes the reader already buffered before blocking:
    // readVec over-reads into the reader buffer past the chunk,
    // and a later readVec with a non-full chunk blocks for MORE
    // input before returning the buffered remainder -- a frame
    // larger than the chunk deadlocked (server waiting for
    // input, client waiting for the reply) at >16 KiB values.
    const buffered = ctx.reader.interface.buffered();
    if (buffered.len > 0) {
        const ok = ctx.session.?.feedBytes(buffered);
        ctx.reader.interface.toss(buffered.len);
        if (!ok) {
            if (ctx.session.?.crashed) return error.ActorCrashed;
            return error.ConnectionClosed;
        }
        return;
    }
    var chunk: [16384]u8 = undefined;
    // readVec = one underlying read (readSliceShort would loop
    // until the chunk fills, stalling small requests).
    var vec = [_][]u8{&chunk};
    const n = ctx.reader.interface.readVec(&vec) catch
        return error.ConnectionClosed;
    if (n == 0) return error.ConnectionClosed;
    if (!ctx.session.?.feedBytes(chunk[0..n])) {
        if (ctx.session.?.crashed) return error.ActorCrashed;
        return error.ConnectionClosed;
    }
}

fn connCleanup(actor: *Actor) void {
    _ = live_connections.fetchSub(1, .acq_rel);
    const ctx: *ConnCtx = @ptrCast(@alignCast(actor.handler_ctx));
    if (ctx.session) |session| session.deinit();
    ctx.stream.close(ctx.io);
    ctx.allocator.free(ctx.read_buf);
    ctx.allocator.free(ctx.write_buf);
    ctx.allocator.destroy(ctx);
}

/// Accept loop. Prints `listening on 0.0.0.0:<port>` once the socket is
/// bound and runs forever (until the process dies).
pub fn serve(io: std.Io, store: *Store, sup: *Supervisor, port: u16, allocator: std.mem.Allocator) !void {
    const addr = net.IpAddress{ .ip4 = .unspecified(port) };
    var server = try net.IpAddress.listen(&addr, io, .{ .reuse_address = true });
    defer server.deinit(io);
    std.debug.print("listening on 0.0.0.0:{d}\n", .{port});

    var next_id = std.atomic.Value(u64).init(1);
    while (true) {
        // Reap exited connection actors (join+deinit). Without
        // this every connection leaked its actor struct, mailbox
        // and name for the life of the process.
        _ = sup.reapDead();
        const stream = server.accept(io) catch |err| {
            std.debug.print("net: accept failed: {}\n", .{err});
            continue;
        };
        if (live_connections.load(.acquire) >= max_threaded_connections) {
            stream.close(io);
            continue;
        }
        _ = live_connections.fetchAdd(1, .acq_rel);
        // TCP_NODELAY per connection (std.Io.net owns the listen
        // socket, so no inheritance here). No SO_RCVBUF/SO_SNDBUF
        // caps: autotuning stays on -- a 32 KiB effective sndbuf
        // paced large replies in ~40 ms delayed-ACK quanta (see
        // event_loop initOptions).
        posix.setsockopt(stream.socket.handle, posix.IPPROTO.TCP, posix.TCP.NODELAY, &std.mem.toBytes(@as(c_int, 1))) catch {};
        const rcv_timeout = posix.timeval{ .sec = read_timeout_secs, .usec = 0 };
        const snd_timeout = posix.timeval{ .sec = write_timeout_secs, .usec = 0 };
        posix.setsockopt(stream.socket.handle, posix.SOL.SOCKET, posix.SO.RCVTIMEO, std.mem.asBytes(&rcv_timeout)) catch {};
        posix.setsockopt(stream.socket.handle, posix.SOL.SOCKET, posix.SO.SNDTIMEO, std.mem.asBytes(&snd_timeout)) catch {};
        const id = next_id.fetchAdd(1, .monotonic);
        const ctx = allocator.create(ConnCtx) catch {
            _ = live_connections.fetchSub(1, .acq_rel);
            stream.close(io);
            continue;
        };
        ctx.* = .{
            .stream = stream,
            .io = io,
            .store = store,
            .allocator = allocator,
            .reader = undefined,
            .writer = undefined,
            .read_buf = allocator.alloc(u8, 8192) catch {
                _ = live_connections.fetchSub(1, .acq_rel);
                allocator.destroy(ctx);
                stream.close(io);
                continue;
            },
            .write_buf = allocator.alloc(u8, 8192) catch {
                _ = live_connections.fetchSub(1, .acq_rel);
                allocator.free(ctx.read_buf);
                allocator.destroy(ctx);
                stream.close(io);
                continue;
            },
        };
        ctx.reader = stream.reader(io, ctx.read_buf);
        ctx.writer = stream.writer(io, ctx.write_buf);
        const name = std.fmt.allocPrint(allocator, "conn-{d}", .{id}) catch {
            allocator.free(ctx.read_buf);
            allocator.free(ctx.write_buf);
            allocator.destroy(ctx);
            _ = live_connections.fetchSub(1, .acq_rel);
            stream.close(io);
            continue;
        };
        _ = Actor.spawn(allocator, sup, id, name, connHandler, ctx, .{
            .on_idle = connIdle,
            .cleanup = connCleanup,
            .reap_on_exit = true,
        }) catch {
            allocator.free(name);
            allocator.free(ctx.read_buf);
            allocator.free(ctx.write_buf);
            allocator.destroy(ctx);
            _ = live_connections.fetchSub(1, .acq_rel);
            stream.close(io);
            continue;
        };
    }
}
