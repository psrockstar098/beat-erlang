//! mTLS (mutual TLS), C-LIBRARY-BACKED via OpenSSL 3.0 (@cImport).
//!
//! This is REAL TLS, not a stub: the server loads a certificate chain
//! + private key, requires and verifies a client certificate against a
//! CA (`SSL_VERIFY_PEER | SSL_VERIFY_FAIL_IF_NO_PEER_CERT`), and the
//! test client verifies the server certificate against the same CA.
//! A client without a valid certificate fails at `SSL_accept` and never
//! reaches the protocol.
//!
//! Status: IMPLEMENTED (OpenSSL dev headers + libssl are present on
//! this VM). Enabled with `--tls-cert/--tls-key/--tls-ca`; without
//! those flags the server is plaintext.

const std = @import("std");
const posix = std.posix;
const sys = @import("sys.zig");
const build_options = @import("build_options");
const kv_mod = @import("kv.zig");
const protocol_v2 = @import("protocol_v2.zig");

pub const available: bool = build_options.have_tls;

const c = if (available)
    @import("c_openssl")
else
    struct {};

/// Same per-line cap as the plaintext paths (event_loop/net/
/// uring): a line longer than this closes the connection. The
/// TLS path previously buffered lines without bound, so one
/// authenticated client could grow server memory indefinitely
/// by never sending a newline.
pub const max_line_len = 8192;
/// Thread-per-connection path, so socket timeouts are the cheap
/// bound on pinned threads: handshake must finish within
/// handshake_timeout_s, and a read idle longer than
/// recv_timeout_s closes the connection.
pub const handshake_timeout_s: i64 = 10;
pub const recv_timeout_s: i64 = 60;

fn setSocketTimeouts(fd: sys.fd_t, secs: i64) void {
    const tv = posix.timeval{ .sec = secs, .usec = 0 };
    _ = posix.setsockopt(fd, posix.SOL.SOCKET, posix.SO.RCVTIMEO, std.mem.asBytes(&tv)) catch {};
    _ = posix.setsockopt(fd, posix.SOL.SOCKET, posix.SO.SNDTIMEO, std.mem.asBytes(&tv)) catch {};
}

pub const TlsConfig = struct {
    cert_file: []const u8,
    key_file: []const u8,
    ca_file: []const u8,
};

fn sslErr(what: []const u8) void {
    if (!available) return;
    const err = c.ERR_get_error();
    if (err != 0) {
        var buf: [256]u8 = undefined;
        c.ERR_error_string_n(err, &buf, buf.len);
        std.debug.print("tls: {s}: {s}\n", .{ what, std.mem.sliceTo(&buf, 0) });
    } else {
        std.debug.print("tls: {s}: (no OpenSSL error queued)\n", .{what});
    }
}

/// mTLS listener (OpenSSL): client certificate required + verified.
pub const TlsServer = struct {
    ctx: *c.SSL_CTX,
    listen_fd: sys.fd_t,
    store: *kv_mod.Store,
    allocator: std.mem.Allocator,
    running: std.atomic.Value(bool) = .init(false),

    pub fn init(allocator: std.mem.Allocator, store: *kv_mod.Store, config: TlsConfig) !TlsServer {
        if (!available) return error.TlsUnavailable;
        const method = c.TLS_server_method();
        const ctx = c.SSL_CTX_new(method) orelse return error.TlsContextFailed;
        errdefer c.SSL_CTX_free(ctx);

        const cert_z = try sys.dupeZ(allocator, config.cert_file);
        defer allocator.free(cert_z);
        const key_z = try sys.dupeZ(allocator, config.key_file);
        defer allocator.free(key_z);
        const ca_z = try sys.dupeZ(allocator, config.ca_file);
        defer allocator.free(ca_z);

        if (c.SSL_CTX_use_certificate_chain_file(ctx, cert_z.ptr) != 1) {
            sslErr("load server certificate chain");
            return error.TlsBadCertificate;
        }
        if (c.SSL_CTX_use_PrivateKey_file(ctx, key_z.ptr, c.SSL_FILETYPE_PEM) != 1) {
            sslErr("load server private key");
            return error.TlsBadPrivateKey;
        }
        if (c.SSL_CTX_check_private_key(ctx) != 1) {
            sslErr("server key does not match certificate");
            return error.TlsKeyMismatch;
        }
        if (c.SSL_CTX_load_verify_locations(ctx, ca_z.ptr, null) != 1) {
            sslErr("load CA for client verification");
            return error.TlsBadCa;
        }
        // Mutual TLS: require a client certificate and verify it.
        c.SSL_CTX_set_verify(ctx, c.SSL_VERIFY_PEER | c.SSL_VERIFY_FAIL_IF_NO_PEER_CERT, null);
        return .{
            .ctx = ctx,
            .listen_fd = -1,
            .store = store,
            .allocator = allocator,
        };
    }

    pub fn deinit(self: *TlsServer) void {
        if (self.listen_fd >= 0) sys.close(self.listen_fd);
        c.SSL_CTX_free(self.ctx);
    }

    pub fn serve(self: *TlsServer, port: u16) !void {
        const fd = try sys.socket(posix.AF.INET, posix.SOCK.STREAM, 0);
        self.listen_fd = fd;
        errdefer sys.close(fd);
        try posix.setsockopt(fd, posix.SOL.SOCKET, posix.SO.REUSEADDR, &std.mem.toBytes(@as(c_int, 1)));
        // Inherited by accepted sockets on Linux; no snd/rcv buf
        // caps (autotuning on, see event_loop initOptions).
        sys.setTcpNoDelay(fd);
        const addr = sys.ipv4Any(port);
        try sys.bind(fd, @ptrCast(&addr), @sizeOf(sys.SockaddrIn));
        try sys.listen(fd, 128);
        self.running.store(true, .release);
        std.debug.print("listening on 0.0.0.0:{d}\n", .{port});
        std.debug.print("net: mTLS path active (client certificate required)\n", .{});

        while (self.running.load(.acquire)) {
            var peer: sys.SockaddrIn = undefined;
            var peer_len: posix.socklen_t = @sizeOf(sys.SockaddrIn);
            const conn_fd = sys.accept(fd, @ptrCast(&peer), &peer_len) catch |err| {
                if (!self.running.load(.acquire)) break;
                std.debug.print("tls: accept failed: {}\n", .{err});
                continue;
            };
            const Ctx = struct {
                server: *TlsServer,
                fd: sys.fd_t,
            };
            const ctx = self.allocator.create(Ctx) catch {
                sys.close(conn_fd);
                continue;
            };
            ctx.* = .{ .server = self, .fd = conn_fd };
            const thread = std.Thread.spawn(.{}, handleConn, .{ctx}) catch {
                self.allocator.destroy(ctx);
                sys.close(conn_fd);
                continue;
            };
            thread.detach();
        }
    }

    pub fn stop(self: *TlsServer) void {
        self.running.store(false, .release);
        if (self.listen_fd >= 0) {
            // Shutdown the listening socket to unblock accept().
            _ = sys.shutdown(self.listen_fd, .rdwr) catch {};
            sys.close(self.listen_fd);
            self.listen_fd = -1;
        }
    }

    fn handleConn(ctx: *anyopaque) void {
        const Ctx = struct { server: *TlsServer, fd: sys.fd_t };
        const c2: *Ctx = @ptrCast(@alignCast(ctx));
        const self = c2.server;
        const fd = c2.fd;
        defer self.allocator.destroy(c2);
        defer sys.close(fd);

        // Bound the handshake: a client that connects and stalls
        // must not pin this thread forever.
        setSocketTimeouts(fd, handshake_timeout_s);
        const ssl = c.SSL_new(self.ctx) orelse return;
        defer c.SSL_free(ssl);
        if (c.SSL_set_fd(ssl, fd) != 1) return;
        // Mutual TLS happens here: a client without a valid certificate
        // fails SSL_accept and never sees the protocol.
        if (c.SSL_accept(ssl) != 1) {
            sslErr("SSL_accept (client certificate rejected or handshake failed)");
            return;
        }
        setSocketTimeouts(fd, recv_timeout_s);
        // v1 line protocol and v2 binary protocol (incl.
        // `HELLO 2` upgrade and AUTH over TLS) share the
        // threaded session; writes loop on partial SSL_write.
        const WriteCtx = struct {
            ssl: *c.SSL,
            fn writeAll(raw_ctx: *anyopaque, bytes: []const u8) bool {
                const wctx: *@This() = @ptrCast(@alignCast(raw_ctx));
                var sent: usize = 0;
                while (sent < bytes.len) {
                    const n = c.SSL_write(
                        wctx.ssl,
                        bytes[sent..].ptr,
                        @intCast(bytes.len - sent),
                    );
                    if (n <= 0) return false;
                    sent += @intCast(n);
                }
                return true;
            }
        };
        var write_ctx = WriteCtx{ .ssl = ssl };
        const ShutdownCtx = struct {
            fd: sys.fd_t,
            fn shutdown(raw_ctx: *anyopaque) void {
                const sctx: *@This() = @ptrCast(@alignCast(raw_ctx));
                _ = sys.shutdown(sctx.fd, .rdwr) catch {};
            }
        };
        var shutdown_ctx = ShutdownCtx{ .fd = fd };
        const session = protocol_v2.ThreadedSession.init(
            self.allocator,
            self.store,
            true,
            &write_ctx,
            WriteCtx.writeAll,
        ) catch return;
        session.close_ctx = &shutdown_ctx;
        session.close_fn = ShutdownCtx.shutdown;
        defer session.deinit();
        var chunk: [16384]u8 = undefined;
        while (true) {
            const n = c.SSL_read(ssl, &chunk, @intCast(chunk.len));
            if (n <= 0) return;
            if (!session.feedBytes(chunk[0..@intCast(n)])) return;
        }
    }
};

/// Minimal TLS client used by the test: verifies the server cert against
/// the CA and presents a client cert (or none, to prove rejection).
pub const TlsClient = struct {
    ssl: *c.SSL,
    ctx: *c.SSL_CTX,
    fd: sys.fd_t,

    pub fn connect(
        allocator: std.mem.Allocator,
        host: []const u8,
        port: u16,
        ca_file: []const u8,
        client_cert: ?[]const u8,
        client_key: ?[]const u8,
    ) !TlsClient {
        if (!available) return error.TlsUnavailable;
        const method = c.TLS_client_method();
        const ctx = c.SSL_CTX_new(method) orelse return error.TlsContextFailed;
        errdefer c.SSL_CTX_free(ctx);
        const ca_z = try sys.dupeZ(allocator, ca_file);
        defer allocator.free(ca_z);
        if (c.SSL_CTX_load_verify_locations(ctx, ca_z.ptr, null) != 1) return error.TlsBadCa;
        c.SSL_CTX_set_verify(ctx, c.SSL_VERIFY_PEER, null);
        if (client_cert) |cert| {
            const cert_z = try sys.dupeZ(allocator, cert);
            defer allocator.free(cert_z);
            if (c.SSL_CTX_use_certificate_chain_file(ctx, cert_z.ptr) != 1) return error.TlsBadCertificate;
        }
        if (client_key) |key| {
            const key_z = try sys.dupeZ(allocator, key);
            defer allocator.free(key_z);
            if (c.SSL_CTX_use_PrivateKey_file(ctx, key_z.ptr, c.SSL_FILETYPE_PEM) != 1) return error.TlsBadPrivateKey;
        }
        // Plain TCP connect first (IPv4 loopback in the test; the server
        // address is passed as a dotted quad or "localhost").
        const fd = try sys.socket(posix.AF.INET, posix.SOCK.STREAM, 0);
        errdefer sys.close(fd);
        const ip = if (std.mem.eql(u8, host, "localhost"))
            std.mem.nativeToBig(u32, 0x7f000001)
        else blk: {
            var parts = std.mem.splitScalar(u8, host, '.');
            var octets: [4]u8 = undefined;
            var i: usize = 0;
            while (parts.next()) |part| {
                if (i >= 4) return error.TlsBadHost;
                octets[i] = std.fmt.parseInt(u8, part, 10) catch return error.TlsBadHost;
                i += 1;
            }
            if (i != 4) return error.TlsBadHost;
            break :blk std.mem.nativeToBig(u32, (@as(u32, octets[0]) << 24) | (@as(u32, octets[1]) << 16) | (@as(u32, octets[2]) << 8) | octets[3]);
        };
        const addr = sys.SockaddrIn{
            .family = posix.AF.INET,
            .port = std.mem.nativeToBig(u16, port),
            .addr = ip,
            .zero = .{ 0, 0, 0, 0, 0, 0, 0, 0 },
        };
        try sys.connect(fd, @ptrCast(&addr), @sizeOf(sys.SockaddrIn));
        const ssl = c.SSL_new(ctx) orelse return error.TlsContextFailed;
        errdefer c.SSL_free(ssl);
        if (c.SSL_set_fd(ssl, fd) != 1) return error.TlsFailed;
        if (c.SSL_connect(ssl) != 1) {
            sslErr("SSL_connect");
            return error.TlsHandshakeFailed;
        }
        return .{ .ssl = ssl, .ctx = ctx, .fd = fd };
    }

    pub fn close(self: *TlsClient) void {
        _ = c.SSL_shutdown(self.ssl);
        c.SSL_free(self.ssl);
        c.SSL_CTX_free(self.ctx);
        sys.close(self.fd);
    }

    pub fn roundTrip(self: *TlsClient, line: []const u8, out: []u8) ![]u8 {
        _ = c.SSL_write(self.ssl, line.ptr, @intCast(line.len));
        _ = c.SSL_write(self.ssl, "\n", 1);
        var total: usize = 0;
        while (total < out.len) {
            const n = c.SSL_read(self.ssl, out[total..].ptr, @intCast(out.len - total));
            if (n <= 0) return error.TlsReadFailed;
            total += @intCast(n);
            if (std.mem.indexOfScalar(u8, out[0..total], '\n') != null) break;
        }
        return out[0..total];
    }
};

test "tls: mTLS handshake, PING, and rejection without a client cert" {
    const testing = std.testing;
    if (!available) return error.SkipZigTest;
    const alloc = testing.allocator;

    // Generate a throwaway CA + server cert + client cert with openssl.
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    defer alloc.free(dir_path);

    const runOpenssl = struct {
        fn run(dir: []const u8, args: []const []const u8) !void {
            const result = try std.process.run(testing.allocator, std.testing.io, .{
                .argv = args,
                .cwd = .{ .path = dir },
            });
            defer testing.allocator.free(result.stdout);
            defer testing.allocator.free(result.stderr);
            switch (result.term) {
                .exited => |code| if (code != 0) return error.OpensslFailed,
                else => return error.OpensslFailed,
            }
        }
    }.run;

    try runOpenssl(dir_path, &.{ "openssl", "req", "-x509", "-newkey", "rsa:2048", "-keyout", "ca.key", "-out", "ca.crt", "-days", "1", "-nodes", "-subj", "/CN=test-ca" });
    try runOpenssl(dir_path, &.{ "openssl", "req", "-newkey", "rsa:2048", "-keyout", "srv.key", "-out", "srv.csr", "-nodes", "-subj", "/CN=localhost" });
    try runOpenssl(dir_path, &.{ "openssl", "x509", "-req", "-in", "srv.csr", "-CA", "ca.crt", "-CAkey", "ca.key", "-CAcreateserial", "-out", "srv.crt", "-days", "1" });
    try runOpenssl(dir_path, &.{ "openssl", "req", "-newkey", "rsa:2048", "-keyout", "cli.key", "-out", "cli.csr", "-nodes", "-subj", "/CN=test-client" });
    try runOpenssl(dir_path, &.{ "openssl", "x509", "-req", "-in", "cli.csr", "-CA", "ca.crt", "-CAkey", "ca.key", "-CAcreateserial", "-out", "cli.crt", "-days", "1" });

    const join = struct {
        fn j(a: std.mem.Allocator, dir: []const u8, name: []const u8) ![]u8 {
            return std.fmt.allocPrint(a, "{s}/{s}", .{ dir, name });
        }
    }.j;
    const ca = try join(alloc, dir_path, "ca.crt");
    defer alloc.free(ca);
    const srv_crt = try join(alloc, dir_path, "srv.crt");
    defer alloc.free(srv_crt);
    const srv_key = try join(alloc, dir_path, "srv.key");
    defer alloc.free(srv_key);
    const cli_crt = try join(alloc, dir_path, "cli.crt");
    defer alloc.free(cli_crt);
    const cli_key = try join(alloc, dir_path, "cli.key");
    defer alloc.free(cli_key);

    var store = kv_mod.Store.init(alloc, "node-tls", null, null);
    defer store.deinit();
    var server = try TlsServer.init(alloc, &store, .{ .cert_file = srv_crt, .key_file = srv_key, .ca_file = ca });
    defer server.deinit();
    const serve_thread = try std.Thread.spawn(.{}, struct {
        fn run(s: *TlsServer) void {
            s.serve(15557) catch {};
        }
    }.run, .{&server});
    defer {
        server.stop();
        serve_thread.join();
    }
    // Give the listener a moment to bind.
    sys.sleepNs(200 * std.time.ns_per_ms);

    // With a valid client certificate: handshake succeeds, PING works.
    {
        var client = try TlsClient.connect(alloc, "127.0.0.1", 15557, ca, cli_crt, cli_key);
        defer client.close();
        var out: [256]u8 = undefined;
        const reply = try client.roundTrip("PING", &out);
        try testing.expectEqualStrings("+PONG\n", reply);
        const reply2 = try client.roundTrip("SET tk tv", &out);
        try testing.expectEqualStrings("+OK\n", reply2);
    }
    // Without a client certificate: the server rejects the handshake
    // (its SSL_accept fails — see the server log line above — and it
    // closes the connection), so the client cannot complete even one
    // round trip. Note: OpenSSL's SSL_connect can return success on
    // the client side before the server's fatal alert arrives, so the
    // assertion is on the round trip, not on connect itself.
    {
        var client = try TlsClient.connect(alloc, "127.0.0.1", 15557, ca, null, null);
        defer client.close();
        var out: [256]u8 = undefined;
        try testing.expectError(error.TlsReadFailed, client.roundTrip("PING", &out));
    }
}
