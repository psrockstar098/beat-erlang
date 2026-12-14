//! Example http.zig app using BEAT for response cache, sessions,
//! rate limiting and SSE/WebSocket pub/sub — the things every Zig
//! web app otherwise wires Redis for.
//!
//!   zig build run -- --backend beat  --store-port 5555 --port 8800
//!   zig build run -- --backend redis --store-port 6379 --port 8800
//!
//! --backend redis exists only so the benchmark can run the exact
//! same routes/middleware against Redis (store.zig speaks RESP for
//! that lane). The BEAT lane is the deliverable.
//!
//! Routes:
//!   GET  /health                  no store
//!   GET  /cached/:id              Cache middleware (TTL 30s);
//!                                 handler counts origin hits in store
//!   GET  /kv/:key  PUT /kv/:key   raw store get/set (bench route)
//!   GET  /counter/:id             INCR
//!   POST /session/:id  (body=user)  session hash + Set-Cookie
//!   GET  /session/:id             session lookup
//!   GET  /me                      session lookup via cookie
//!   GET  /limited/:id             RateLimit 50/60s (accuracy route)
//!   GET  /limited-perf/:id        RateLimit 10M/60s (perf route)
//!   POST /publish/:chan (body=msg)  PUBLISH, returns delivered count
//!   GET  /sse/:chan               SSE bridge over SUBSCRIBE
//!   GET  /ws/:chan                WebSocket bridge over PSUBSCRIBE;
//!                                 client messages are PUBLISHed back

const std = @import("std");
const httpz = @import("httpz");
const store = @import("store.zig");
const mw = @import("middleware.zig");

const websocket = httpz.websocket;

const App = struct {
    io: std.Io,
    allocator: std.mem.Allocator,
    pool: *store.Pool,
    sessions: mw.Session,

    // WebSocket registry: one PSUBSCRIBE connection (pub:*) fans
    // out to every registered client on the matching channel.
    ws_mutex: std.Io.Mutex = .init,
    ws_clients: std.ArrayList(*WsClient) = .empty,

    pub const WebsocketHandler = WsClient;

    fn wsRegister(self: *App, client: *WsClient) void {
        self.ws_mutex.lockUncancelable(self.io);
        defer self.ws_mutex.unlock(self.io);
        self.ws_clients.append(self.allocator, client) catch {};
    }

    fn wsUnregister(self: *App, client: *WsClient) void {
        self.ws_mutex.lockUncancelable(self.io);
        defer self.ws_mutex.unlock(self.io);
        for (self.ws_clients.items, 0..) |c, i| {
            if (c == client) {
                _ = self.ws_clients.swapRemove(i);
                return;
            }
        }
    }

    fn wsFanout(self: *App, channel: []const u8, msg: []const u8) void {
        // Snapshot matching conns under the lock, write outside it:
        // a slow client must not block register/unregister. Conn
        // writes are thread-safe (websocket.zig guarantee); a client
        // that closed between snapshot and write just errors here.
        var targets: std.ArrayList(*websocket.Conn) = .empty;
        defer targets.deinit(self.allocator);
        self.ws_mutex.lockUncancelable(self.io);
        for (self.ws_clients.items) |c| {
            if (std.mem.eql(u8, c.channel, channel)) {
                targets.append(self.allocator, c.conn) catch {};
            }
        }
        self.ws_mutex.unlock(self.io);
        for (targets.items) |conn| conn.write(msg) catch {};
    }

    /// The single PSUBSCRIBE bridge thread. Reconnects forever:
    /// store kill/restart shows up as a delivery gap, then recovery.
    fn wsBridge(self: *App) void {
        while (true) {
            var conn = self.pool.dedicated(30) catch {
                std.Io.sleep(self.io, .fromNanoseconds(500 * std.time.ns_per_ms), .awake) catch {};
                continue;
            };
            defer conn.deinit();
            conn.psubscribe("pub:*") catch continue;
            while (true) {
                var reply = conn.readReply() catch break;
                defer reply.deinit(self.allocator);
                switch (reply) {
                    .delivery => |d| self.wsFanout(d.channel, d.msg),
                    else => {},
                }
            }
        }
    }
};

const WsClient = struct {
    app: *App,
    conn: *websocket.Conn,
    channel: []u8, // "pub:<chan>", owned

    const Context = struct { app: *App, channel: []const u8 };

    pub fn init(conn: *websocket.Conn, ctx: *const Context) !WsClient {
        return .{
            .app = ctx.app,
            .conn = conn,
            .channel = try ctx.app.allocator.dupe(u8, ctx.channel),
        };
    }

    pub fn afterInit(self: *WsClient) !void {
        self.app.wsRegister(self);
        try self.conn.write("{\"type\":\"subscribed\"}");
    }

    pub fn clientMessage(self: *WsClient, data: []const u8) !void {
        // Publish through the store so SSE + other app instances
        // see it too; this client gets it back via the bridge.
        const conn = try self.app.pool.checkout();
        defer self.app.pool.checkin(conn);
        _ = try conn.publish(self.channel, data);
    }

    pub fn close(self: *WsClient) void {
        self.app.wsUnregister(self);
        self.app.allocator.free(self.channel);
    }
};

const SseContext = struct {
    app: *App,
    channel: []u8, // owned, freed by handle

    fn handle(ctx: SseContext, stream: std.Io.net.Stream) void {
        const app = ctx.app;
        defer app.allocator.free(ctx.channel);
        var w = stream.writer(app.io, &.{});
        var conn = app.pool.dedicated(10) catch {
            w.interface.writeAll("event: error\ndata: store unavailable\n\n") catch {};
            w.interface.flush() catch {};
            stream.close(app.io);
            return;
        };
        defer conn.deinit();
        conn.subscribe(ctx.channel) catch {
            stream.close(app.io);
            return;
        };
        w.interface.writeAll(": subscribed\n\n") catch {
            stream.close(app.io);
            return;
        };
        w.interface.flush() catch {
            stream.close(app.io);
            return;
        };
        while (true) {
            var reply = conn.readReply() catch |err| {
                if (err == error.WouldBlock) {
                    // 10s recv timeout = heartbeat tick; also the
                    // dead-client detector (write fails -> exit).
                    w.interface.writeAll(": hb\n\n") catch break;
                    w.interface.flush() catch break;
                    continue;
                }
                break;
            };
            defer reply.deinit(app.allocator);
            switch (reply) {
                .delivery => |d| {
                    w.interface.writeAll("data: ") catch break;
                    w.interface.writeAll(d.msg) catch break;
                    w.interface.writeAll("\n\n") catch break;
                    w.interface.flush() catch break;
                },
                else => {},
            }
        }
        stream.close(app.io);
    }
};

fn health(_: *App, _: *httpz.Request, res: *httpz.Response) !void {
    res.content_type = .JSON;
    res.body = "{\"ok\":true}";
}

fn cached(app: *App, req: *httpz.Request, res: *httpz.Response) !void {
    // Origin work stand-in: count every origin hit in the store so
    // cache behaviour is observable (and TTL expiry provable).
    const id = req.param("id").?;
    const key = try std.fmt.allocPrint(res.arena, "origin:{s}", .{id});
    var origin: i64 = -1;
    if (app.pool.checkout()) |conn| {
        origin = conn.incr(key) catch -1;
        app.pool.checkin(conn);
    } else |_| {}
    res.content_type = .JSON;
    res.body = try std.fmt.allocPrint(res.arena,
        "{{\"id\":\"{s}\",\"origin_hits\":{d},\"payload\":\"{s}\"}}",
        .{ id, origin, "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx" });
}

fn kvGet(app: *App, req: *httpz.Request, res: *httpz.Response) !void {
    const key = req.param("key").?;
    if (!store.validKey(key)) {
        res.status = 400;
        res.body = "{\"error\":\"bad key\"}";
        return;
    }
    const conn = app.pool.checkout() catch {
        res.status = 503;
        res.body = "{\"error\":\"store unavailable\"}";
        return;
    };
    defer app.pool.checkin(conn);
    const value = conn.get(key) catch {
        res.status = 503;
        res.body = "{\"error\":\"store unavailable\"}";
        return;
    };
    if (value) |v| {
        defer app.allocator.free(v);
        res.content_type = .JSON;
        res.body = try std.fmt.allocPrint(res.arena, "{{\"key\":\"{s}\",\"value\":\"{s}\"}}", .{ key, v });
    } else {
        res.status = 404;
        res.body = "{\"error\":\"not found\"}";
    }
}

fn kvPut(app: *App, req: *httpz.Request, res: *httpz.Response) !void {
    const key = req.param("key").?;
    const body = req.body() orelse "";
    if (!store.validKey(key) or body.len == 0 or body.len > 4096) {
        res.status = 400;
        res.body = "{\"error\":\"bad key or body\"}";
        return;
    }
    const conn = app.pool.checkout() catch {
        res.status = 503;
        res.body = "{\"error\":\"store unavailable\"}";
        return;
    };
    defer app.pool.checkin(conn);
    conn.setEx(key, body, 3600) catch {
        res.status = 503;
        res.body = "{\"error\":\"store unavailable\"}";
        return;
    };
    res.content_type = .JSON;
    res.body = "{\"ok\":true}";
}

fn counter(app: *App, req: *httpz.Request, res: *httpz.Response) !void {
    const key = try std.fmt.allocPrint(res.arena, "counter:{s}", .{req.param("id").?});
    const conn = app.pool.checkout() catch {
        res.status = 503;
        res.body = "{\"error\":\"store unavailable\"}";
        return;
    };
    defer app.pool.checkin(conn);
    const n = conn.incr(key) catch {
        res.status = 503;
        res.body = "{\"error\":\"store unavailable\"}";
        return;
    };
    res.content_type = .JSON;
    res.body = try std.fmt.allocPrint(res.arena, "{{\"count\":{d}}}", .{n});
}

fn sessionPost(app: *App, req: *httpz.Request, res: *httpz.Response) !void {
    const id = req.param("id").?;
    const user = req.body() orelse "";
    if (user.len == 0 or user.len > 256) {
        res.status = 400;
        res.body = "{\"error\":\"bad body\"}";
        return;
    }
    app.sessions.save(res.arena, id, "user", user) catch {
        res.status = 503;
        res.body = "{\"error\":\"store unavailable\"}";
        return;
    };
    res.header("Set-Cookie", try std.fmt.allocPrint(res.arena, "sid={s}; Path=/; HttpOnly", .{id}));
    res.content_type = .JSON;
    res.body = "{\"ok\":true}";
}

fn sessionGet(app: *App, req: *httpz.Request, res: *httpz.Response) !void {
    const id = req.param("id").?;
    if (app.sessions.load(res.arena, id, "user")) |user| {
        defer app.allocator.free(user);
        res.content_type = .JSON;
        res.body = try std.fmt.allocPrint(res.arena, "{{\"id\":\"{s}\",\"user\":\"{s}\"}}", .{ id, user });
    } else {
        res.status = 404;
        res.body = "{\"error\":\"no session\"}";
    }
}

fn me(app: *App, req: *httpz.Request, res: *httpz.Response) !void {
    const sid = req.cookies().get("sid") orelse {
        res.status = 401;
        res.body = "{\"error\":\"no cookie\"}";
        return;
    };
    if (app.sessions.load(res.arena, sid, "user")) |user| {
        defer app.allocator.free(user);
        res.content_type = .JSON;
        res.body = try std.fmt.allocPrint(res.arena, "{{\"user\":\"{s}\"}}", .{user});
    } else {
        res.status = 401;
        res.body = "{\"error\":\"no session\"}";
    }
}

fn limited(_: *App, _: *httpz.Request, res: *httpz.Response) !void {
    res.content_type = .JSON;
    res.body = "{\"ok\":true}";
}

fn publish(app: *App, req: *httpz.Request, res: *httpz.Response) !void {
    const chan = try std.fmt.allocPrint(res.arena, "pub:{s}", .{req.param("chan").?});
    if (!store.validKey(chan)) {
        res.status = 400;
        res.body = "{\"error\":\"bad channel\"}";
        return;
    }
    const msg = req.body() orelse "";
    const conn = app.pool.checkout() catch {
        res.status = 503;
        res.body = "{\"error\":\"store unavailable\"}";
        return;
    };
    defer app.pool.checkin(conn);
    const delivered = conn.publish(chan, msg) catch {
        res.status = 503;
        res.body = "{\"error\":\"store unavailable\"}";
        return;
    };
    res.content_type = .JSON;
    res.body = try std.fmt.allocPrint(res.arena, "{{\"delivered\":{d}}}", .{delivered});
}

fn sse(app: *App, req: *httpz.Request, res: *httpz.Response) !void {
    const chan = try std.fmt.allocPrint(app.allocator, "pub:{s}", .{req.param("chan").?});
    if (!store.validKey(chan)) {
        app.allocator.free(chan);
        res.status = 400;
        res.body = "{\"error\":\"bad channel\"}";
        return;
    }
    try res.startEventStream(SseContext{ .app = app, .channel = chan }, SseContext.handle);
}

fn ws(app: *App, req: *httpz.Request, res: *httpz.Response) !void {
    const chan = try std.fmt.allocPrint(res.arena, "pub:{s}", .{req.param("chan").?});
    if (!store.validKey(chan)) {
        res.status = 400;
        res.body = "{\"error\":\"bad channel\"}";
        return;
    }
    const ctx = WsClient.Context{ .app = app, .channel = chan };
    if (try httpz.upgradeWebsocket(WsClient, req, res, &ctx) == false) {
        res.status = 500;
        res.body = "invalid websocket";
    }
}

pub fn main(init: std.process.Init) !void {
    const allocator = init.gpa;
    var backend: store.Backend = .beat;
    var port: u16 = 8800;
    var store_port: u16 = 5555;
    var pool_size: usize = 32;
    var thread_pool: u16 = 32;

    var args = std.process.Args.Iterator.init(init.minimal.args);
    _ = args.next();
    while (args.next()) |arg| {
        if (std.mem.eql(u8, arg, "--backend")) {
            const v = args.next() orelse return error.MissingValue;
            backend = if (std.mem.eql(u8, v, "redis")) .redis else .beat;
        } else if (std.mem.eql(u8, arg, "--port")) {
            port = try std.fmt.parseInt(u16, args.next() orelse return error.MissingValue, 10);
        } else if (std.mem.eql(u8, arg, "--store-port")) {
            store_port = try std.fmt.parseInt(u16, args.next() orelse return error.MissingValue, 10);
        } else if (std.mem.eql(u8, arg, "--pool")) {
            pool_size = try std.fmt.parseInt(usize, args.next() orelse return error.MissingValue, 10);
        } else if (std.mem.eql(u8, arg, "--threads")) {
            thread_pool = try std.fmt.parseInt(u16, args.next() orelse return error.MissingValue, 10);
        } else {
            std.debug.print("unknown arg: {s}\n", .{arg});
            return error.UnknownArg;
        }
    }

    var pool = store.Pool.init(init.io, allocator, backend, store_port, pool_size);
    var app = App{
        .io = init.io,
        .allocator = allocator,
        .pool = &pool,
        .sessions = .{ .pool = &pool, .ttl_s = 3600 },
    };

    const bridge = try std.Thread.spawn(.{}, App.wsBridge, .{&app});
    bridge.detach();

    var server = try httpz.Server(*App).init(init.io, allocator, .{
        .address = .localhost(port),
        .thread_pool = .{ .count = thread_pool },
        .workers = .{ .count = 2, .max_conn = 20000 },
        .timeout = .{ .keepalive = 120 },
    }, &app);
    defer server.deinit();
    defer server.stop();

    const cache = try server.middleware(mw.Cache, .{ .pool = &pool, .ttl_s = 30 });
    const limit_small = try server.middleware(mw.RateLimit, .{ .pool = &pool, .limit = 50, .window_s = 60 });
    const limit_perf = try server.middleware(mw.RateLimit, .{ .pool = &pool, .limit = 10_000_000, .window_s = 60 });

    var router = try server.router(.{});
    router.get("/health", health, .{});
    router.get("/cached/:id", cached, .{ .middlewares = &.{cache} });
    router.get("/kv/:key", kvGet, .{});
    router.put("/kv/:key", kvPut, .{});
    router.get("/counter/:id", counter, .{});
    router.post("/session/:id", sessionPost, .{});
    router.get("/session/:id", sessionGet, .{});
    router.get("/me", me, .{});
    router.get("/limited/:id", limited, .{ .middlewares = &.{limit_small} });
    router.get("/limited-perf/:id", limited, .{ .middlewares = &.{limit_perf} });
    router.post("/publish/:chan", publish, .{});
    router.get("/sse/:chan", sse, .{});
    router.get("/ws/:chan", ws, .{});

    std.debug.print("listening http://127.0.0.1:{d}/ backend={s} store_port={d} pool={d} threads={d}\n", .{ port, @tagName(backend), store_port, pool_size, thread_pool });
    try server.listen();
}
