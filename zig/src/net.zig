//! TCP server on std.Io (Threaded) — the portable path.
//!
//! Listens with `std.Io.net`, accepts in a loop, and spawns one
//! connection actor per connection (see actor.zig). The actor's idle
//! function does the socket work: read one line, execute it against the
//! store, write the reply. `CRASH` kills only that actor (the handler
//! returns `error.ActorCrashed`); `QUIT` / peer hangup ends it normally.
//! The supervisor is told about every exit.

const std = @import("std");
const net = std.Io.net;
const kv_mod = @import("kv.zig");
const actor_mod = @import("actor.zig");
const supervisor_mod = @import("supervisor.zig");

const Store = kv_mod.Store;
const Actor = actor_mod.Actor;
const Supervisor = supervisor_mod.Supervisor;

pub const ConnCtx = struct {
    stream: net.Stream,
    io: std.Io,
    store: *Store,
    allocator: std.mem.Allocator,
    reader: net.Stream.Reader,
    writer: net.Stream.Writer,
    read_buf: []u8,
    write_buf: []u8,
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
    // NOTE: `takeDelimiterExclusive` is NOT used here on purpose: in Zig
    // 0.17.1 it tosses only the content, leaving the '\n' in the stream,
    // so the next call returns "" forever (verified live 2026-12-11: the
    // server answered every command after the first with "-ERR empty
    // command" in a flood). `takeDelimiterInclusive` consumes the
    // delimiter correctly; the trailing '\n' (and a '\r' for CRLF
    // clients) is stripped by hand.
    const raw = ctx.reader.interface.takeDelimiterInclusive('\n') catch |err| switch (err) {
        error.EndOfStream => return error.ConnectionClosed,
        error.StreamTooLong => {
            // Drain the over-long line, reply with an error, keep going.
            var drain: [4096]u8 = undefined;
            _ = ctx.reader.interface.readSliceAll(&drain) catch {};
            const reply = "-ERR line too long\n";
            ctx.writer.interface.writeAll(reply) catch return error.ConnectionClosed;
            ctx.writer.interface.flush() catch return error.ConnectionClosed;
            return error.ConnectionClosed;
        },
        else => return error.ConnectionClosed,
    };
    var line = raw[0 .. raw.len - 1]; // strip '\n'
    if (line.len > 0 and line[line.len - 1] == '\r') line = line[0 .. line.len - 1];
    const reply = ctx.store.execute(line, ctx.allocator) catch |err| {
        if (err == error.ActorCrashed) return error.ActorCrashed;
        const err_reply = "-ERR internal error\n";
        ctx.writer.interface.writeAll(err_reply) catch return error.ConnectionClosed;
        ctx.writer.interface.flush() catch return error.ConnectionClosed;
        return;
    };
    defer ctx.allocator.free(reply);
    // QUIT: no reply (spec), just close. execute() returns an
    // empty reply for it; every other reply is one line.
    if (reply.len == 0) return error.ConnectionClosed;
    ctx.writer.interface.writeAll(reply) catch return error.ConnectionClosed;
    ctx.writer.interface.writeAll("\n") catch return error.ConnectionClosed;
    ctx.writer.interface.flush() catch return error.ConnectionClosed;
}

fn connCleanup(actor: *Actor) void {
    const ctx: *ConnCtx = @ptrCast(@alignCast(actor.handler_ctx));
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
        const stream = server.accept(io) catch |err| {
            std.debug.print("net: accept failed: {}\n", .{err});
            continue;
        };
        const id = next_id.fetchAdd(1, .monotonic);
        const ctx = allocator.create(ConnCtx) catch {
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
                allocator.destroy(ctx);
                stream.close(io);
                continue;
            },
            .write_buf = allocator.alloc(u8, 8192) catch {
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
            stream.close(io);
            continue;
        };
        _ = Actor.spawn(allocator, sup, id, name, connHandler, ctx, .{
            .on_idle = connIdle,
            .cleanup = connCleanup,
        }) catch {
            allocator.free(name);
            allocator.free(ctx.read_buf);
            allocator.free(ctx.write_buf);
            allocator.destroy(ctx);
            stream.close(io);
            continue;
        };
    }
}
