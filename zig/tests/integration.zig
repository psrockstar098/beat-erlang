//! Live integration tests for beat-zig: smoke / multi / vm suites
//! against the real server binary.
//!
//! Usage (from zig/, after `zig build -j2`):
//!   ./zig-out/bin/beat-test smoke|multi|vm|all [--bin <path-to-beat-zig>]
//!
//! smoke: full wire protocol, CRASH isolation, SIGKILL durability
//! (WAL + RocksDB), two-node replication, --no-uring fallback, mTLS.
//! Set BEAT_WORKERS=1 or BEAT_WORKERS=4 to run the whole suite in
//! single-core or multi-core mode (unset = server default, auto).
//!
//! multi: what only multi-core can break — cross-shard keys,
//! pipelined FIFO, QUIT behind pipelined work, concurrent INCR
//! exact total, CRASH in flight, snapshot + SIGKILL + restart at a
//! different worker count, snapshot-only recovery, two-node gossip
//! with both nodes multi-core. BEAT_WORKERS sets worker count
//! (default 4).
//!
//! vm: protocol, trap isolation, fuel fairness, hot-swap,
//! spawn/send, SIGKILL durability through --vm mode.
//!
//! Exits non-zero on the first failure (smoke/multi) or after
//! reporting all failures (vm); prints PASS lines as it goes.

const std = @import("std");
const posix = std.posix;
const linux = std.os.linux;
const sys = @import("sys");

var gpa: std.mem.Allocator = undefined;
var io: std.Io = undefined;
var bin_path: []const u8 = undefined;
var environ_map: *std.process.Environ.Map = undefined;

const Server = struct {
    child: std.process.Child,
    log: ?std.Io.File = null,
    done: bool = false,
};

var servers: std.ArrayList(*Server) = .empty;
var vm_failures: std.ArrayList([]const u8) = .empty;

fn sleepMs(ms: u64) void {
    std.Io.sleep(io, .fromNanoseconds(ms * std.time.ns_per_ms), .awake) catch {};
}

fn cleanupServers() void {
    for (servers.items) |srv| {
        if (!srv.done) {
            srv.child.kill(io);
            srv.done = true;
        }
        if (srv.log) |f| f.close(io);
        srv.log = null;
    }
}

fn fail(label: []const u8) noreturn {
    std.debug.print("FAIL: {s}\n", .{label});
    cleanupServers();
    std.process.exit(1);
}

fn check(cond: bool, label: []const u8) void {
    if (!cond) fail(label);
    std.debug.print("PASS: {s}\n", .{label});
}

/// vm-suite style check: record and continue, report at the end.
fn checkVm(name: []const u8, got: []const u8, want: []const u8) void {
    const ok = std.mem.eql(u8, got, want);
    if (ok) {
        std.debug.print("PASS: {s} -> \"{s}\"\n", .{ name, got });
    } else {
        std.debug.print("FAIL: {s} -> \"{s}\" (want \"{s}\")\n", .{ name, got, want });
        vm_failures.append(gpa, name) catch {};
    }
}

fn runCapture(argv: []const []const u8, cwd: ?[]const u8) !std.process.RunResult {
    return std.process.run(gpa, io, .{
        .argv = argv,
        .cwd = if (cwd) |c| .{ .path = c } else .inherit,
    });
}

/// Kill any stale beat-zig left on the test ports by an earlier run.
fn preflight(ports: []const u16) void {
    const res = runCapture(&.{ "ss", "-ltnp" }, null) catch return;
    defer gpa.free(res.stdout);
    defer gpa.free(res.stderr);
    var lines = std.mem.splitScalar(u8, res.stdout, '\n');
    while (lines.next()) |line| {
        var hit = false;
        for (ports) |port| {
            var buf: [16]u8 = undefined;
            const needle = std.fmt.bufPrint(&buf, ":{d} ", .{port}) catch continue;
            if (std.mem.indexOf(u8, line, needle) != null) hit = true;
        }
        if (!hit) continue;
        var rest = line;
        while (std.mem.indexOf(u8, rest, "pid=")) |idx| {
            rest = rest[idx + 4 ..];
            var end: usize = 0;
            while (end < rest.len and std.ascii.isDigit(rest[end])) end += 1;
            if (end == 0) continue;
            const pid = std.fmt.parseInt(posix.pid_t, rest[0..end], 10) catch continue;
            posix.kill(pid, .KILL) catch {};
            rest = rest[end..];
        }
    }
    sleepMs(1000);
}

const Client = struct {
    fd: posix.fd_t,
    buf: std.ArrayList(u8) = .empty,
    pos: usize = 0,

    fn connect(port: u16, timeout_s: i64) !Client {
        const fd = try sys.socket(posix.AF.INET, posix.SOCK.STREAM, 0);
        errdefer _ = linux.close(fd);
        const tv = posix.timeval{ .sec = timeout_s, .usec = 0 };
        const tv_bytes = std.mem.asBytes(&tv);
        posix.setsockopt(fd, posix.SOL.SOCKET, posix.SO.RCVTIMEO, tv_bytes) catch {};
        posix.setsockopt(fd, posix.SOL.SOCKET, posix.SO.SNDTIMEO, tv_bytes) catch {};
        var addr = posix.sockaddr.in{
            .port = std.mem.nativeToBig(u16, port),
            .addr = std.mem.nativeToBig(u32, 0x7f000001),
        };
        try sys.connect(fd, @ptrCast(&addr), @sizeOf(posix.sockaddr.in));
        return .{ .fd = fd };
    }

    fn close(self: *Client) void {
        _ = linux.close(self.fd);
        self.buf.deinit(gpa);
    }

    fn sendAll(self: *Client, data: []const u8) !void {
        var off: usize = 0;
        while (off < data.len) {
            const n = try sys.send(self.fd, data[off..], linux.MSG.NOSIGNAL);
            if (n == 0) return error.Closed;
            off += n;
        }
    }

    /// One line without the trailing newline, trimmed. Empty slice
    /// means the server closed the connection (EOF with no data).
    fn readLine(self: *Client) ![]u8 {
        while (true) {
            if (std.mem.indexOfScalar(u8, self.buf.items[self.pos..], '\n')) |rel| {
                const line = self.buf.items[self.pos .. self.pos + rel];
                self.pos += rel + 1;
                const trimmed = std.mem.trim(u8, line, " \t\r");
                return gpa.dupe(u8, trimmed);
            }
            var chunk: [8192]u8 = undefined;
            const n = sys.recv(self.fd, &chunk, 0) catch |err| switch (err) {
                error.WouldBlock => return error.Timeout,
                else => return err,
            };
            if (n == 0) {
                // EOF: return any partial line, else empty.
                const rest = self.buf.items[self.pos..];
                self.pos = self.buf.items.len;
                return gpa.dupe(u8, std.mem.trim(u8, rest, " \t\r"));
            }
            try self.buf.appendSlice(gpa, chunk[0..n]);
        }
    }

    /// Raw recv for CRASH checks: returns bytes read (0 = closed).
    fn recvRaw(self: *Client, out: []u8) !usize {
        if (self.pos < self.buf.items.len) {
            const avail = self.buf.items[self.pos..];
            const n = @min(avail.len, out.len);
            @memcpy(out[0..n], avail[0..n]);
            self.pos += n;
            return n;
        }
        return sys.recv(self.fd, out, 0);
    }

    fn readExact(self: *Client, n: usize) []u8 {
        while (self.buf.items.len - self.pos < n) {
            var chunk: [8192]u8 = undefined;
            const got = sys.recv(self.fd, &chunk, 0) catch fail("frame read failed");
            if (got == 0) fail("frame read EOF");
            self.buf.appendSlice(gpa, chunk[0..got]) catch fail("OOM");
        }
        const out = gpa.dupe(u8, self.buf.items[self.pos .. self.pos + n]) catch fail("OOM");
        self.pos += n;
        return out;
    }

    fn cmd(self: *Client, line: []const u8) []u8 {
        self.sendAll(line) catch fail("send failed");
        self.sendAll("\n") catch fail("send failed");
        return self.readLine() catch fail("read failed");
    }

    fn pipeline(self: *Client, lines: []const []const u8) [][]u8 {
        for (lines) |line| {
            self.sendAll(line) catch fail("pipeline send failed");
            self.sendAll("\n") catch fail("pipeline send failed");
        }
        const replies = gpa.alloc([]u8, lines.len) catch fail("OOM");
        for (replies) |*r| r.* = self.readLine() catch fail("pipeline read failed");
        return replies;
    }
};

fn expectCmd(c: *Client, line: []const u8, want: []const u8, label: []const u8) void {
    const got = c.cmd(line);
    defer gpa.free(got);
    if (!std.mem.eql(u8, got, want)) {
        std.debug.print("  got \"{s}\", want \"{s}\"\n", .{ got, want });
        fail(label);
    }
    std.debug.print("PASS: {s}\n", .{label});
}

fn expectCmdPrefix(c: *Client, line: []const u8, prefix: []const u8, label: []const u8) void {
    const got = c.cmd(line);
    defer gpa.free(got);
    if (!std.mem.startsWith(u8, got, prefix)) {
        std.debug.print("  got \"{s}\", want prefix \"{s}\"\n", .{ got, prefix });
        fail(label);
    }
    std.debug.print("PASS: {s}\n", .{label});
}

const StartOpts = struct {
    port: u16,
    data_dir: []const u8,
    base: []const u8,
    logname: []const u8 = "server",
    wipe: bool = true,
    extra: []const []const u8 = &.{},
    workers: ?[]const u8 = null, // null: env/default handling by caller
    node: bool = true,
};

fn startServer(opts: StartOpts) *Server {
    const cwd = std.Io.Dir.cwd();
    if (opts.wipe) {
        cwd.deleteTree(io, opts.data_dir) catch {};
    }
    cwd.createDirPath(io, opts.data_dir) catch {};
    cwd.createDirPath(io, opts.base) catch {};

    const log_path = std.fmt.allocPrint(gpa, "{s}/{s}.log", .{ opts.base, opts.logname }) catch fail("OOM");
    defer gpa.free(log_path);
    const log_file = cwd.createFile(io, log_path, .{}) catch fail("cannot create server log");

    var argv: std.ArrayList([]const u8) = .empty;
    defer argv.deinit(gpa);
    const port_str = std.fmt.allocPrint(gpa, "{d}", .{opts.port}) catch fail("OOM");
    defer gpa.free(port_str);
    argv.appendSlice(gpa, &.{ bin_path, "--port", port_str, "--data-dir", opts.data_dir }) catch fail("OOM");
    var node_str: ?[]u8 = null;
    defer if (node_str) |s| gpa.free(s);
    if (opts.node) {
        node_str = std.fmt.allocPrint(gpa, "node-{d}", .{opts.port}) catch fail("OOM");
        argv.appendSlice(gpa, &.{ "--node", node_str.? }) catch fail("OOM");
    }
    if (opts.workers) |w| argv.appendSlice(gpa, &.{ "--workers", w }) catch fail("OOM");
    argv.appendSlice(gpa, opts.extra) catch fail("OOM");

    const child = std.process.spawn(io, .{
        .argv = argv.items,
        .stdin = .ignore,
        .stdout = .{ .file = log_file },
        .stderr = .{ .file = log_file },
    }) catch fail("cannot spawn server");

    const srv = gpa.create(Server) catch fail("OOM");
    srv.* = .{ .child = child, .log = log_file };
    servers.append(gpa, srv) catch fail("OOM");

    // Wait until PING answers.
    var waited_ms: u64 = 0;
    while (waited_ms < 15_000) {
        if (Client.connect(opts.port, 10)) |conn| {
            var c = conn;
            defer c.close();
            c.sendAll("PING\n") catch {};
            if (c.readLine()) |reply| {
                gpa.free(reply);
                return srv;
            } else |_| {}
        } else |_| {}
        sleepMs(200);
        waited_ms += 200;
    }
    std.debug.print("server on {d} did not come up (log: {s})\n", .{ opts.port, log_path });
    fail("server did not come up");
}

fn signalServer(srv: *Server, sig: posix.SIG) void {
    if (srv.done) return;
    if (srv.child.id) |pid| posix.kill(pid, sig) catch {};
}

fn waitServer(srv: *Server) void {
    if (srv.done) return;
    _ = srv.child.wait(io) catch {};
    srv.done = true;
}

fn stopServer(srv: *Server, sig: posix.SIG) void {
    if (srv.done) return;
    signalServer(srv, sig);
    // wait with 10s timeout, then kill (poll via kill(pid, 0) is not
    // exposed; use a waiter thread).
    const Waiter = struct {
        fn run(s: *Server, done_flag: *std.atomic.Value(bool)) void {
            _ = s.child.wait(io) catch {};
            done_flag.store(true, .release);
        }
    };
    var done_flag = std.atomic.Value(bool).init(false);
    const t = std.Thread.spawn(.{}, Waiter.run, .{ srv, &done_flag }) catch {
        waitServer(srv);
        return;
    };
    var waited_ms: u64 = 0;
    while (!done_flag.load(.acquire) and waited_ms < 10_000) {
        sleepMs(50);
        waited_ms += 50;
    }
    if (!done_flag.load(.acquire)) {
        signalServer(srv, .KILL);
    }
    t.join();
    srv.done = true;
}

// ------------------------------------------------------------------
// smoke
// ------------------------------------------------------------------

fn sendFrame(c: *Client, args: []const []const u8) void {
    var payload_len: usize = 1;
    for (args) |a| payload_len += 4 + a.len;
    const buf = gpa.alloc(u8, 4 + payload_len) catch fail("OOM");
    defer gpa.free(buf);
    std.mem.writeInt(u32, buf[0..4], @intCast(payload_len), .big);
    buf[4] = @intCast(args.len);
    var off: usize = 5;
    for (args) |a| {
        std.mem.writeInt(u32, buf[off..][0..4], @intCast(a.len), .big);
        @memcpy(buf[off + 4 ..][0..a.len], a);
        off += 4 + a.len;
    }
    c.sendAll(buf) catch fail("frame send failed");
}

/// Read one v2 reply frame; returns payload (type byte + body).
fn readFrame(c: *Client) []u8 {
    const hdr = c.readExact(4);
    defer gpa.free(hdr);
    const len = std.mem.readInt(u32, hdr[0..4], .big);
    return c.readExact(len);
}

fn expectFrame(c: *Client, args: []const []const u8, want: []const u8, label: []const u8) void {
    sendFrame(c, args);
    const got = readFrame(c);
    defer gpa.free(got);
    if (!std.mem.eql(u8, got, want)) {
        std.debug.print("  frame got {d} bytes, want {d}\n", .{ got.len, want.len });
        fail(label);
    }
    std.debug.print("  ok: {s}\n", .{label});
}

fn smokeMain() void {
    const base = ".smoke-data";
    std.Io.Dir.cwd().createDirPath(io, base) catch {};
    preflight(&.{ 5555, 5556, 5559 });
    const workers = environ_map.get("BEAT_WORKERS");

    // --- 1. Protocol on the default path ---
    var srv = startServer(.{ .port = 5555, .data_dir = base ++ "/a", .base = base, .logname = "a", .workers = workers });
    var c = Client.connect(5555, 10) catch fail("connect 5555");
    expectCmd(&c, "PING", "+PONG", "PING -> +PONG");
    expectCmd(&c, "SET k1 hello", "+OK", "SET k1 hello -> +OK");
    expectCmd(&c, "GET k1", "$hello", "GET k1 -> $hello");
    expectCmd(&c, "GET missing", "$-1", "GET missing -> $-1");
    expectCmd(&c, "INCR ctr", ":1", "INCR ctr -> :1");
    expectCmd(&c, "INCR ctr", ":2", "INCR ctr -> :2");
    expectCmd(&c, "ADDSET s m1", "+OK", "ADDSET s m1 -> +OK");
    expectCmd(&c, "HASSET s m1", ":1", "HASSET s m1 -> :1");
    expectCmd(&c, "HASSET s m2", ":0", "HASSET s m2 -> :0");
    expectCmd(&c, "CARD s", ":1", "CARD s -> :1");
    expectCmd(&c, "DELSET s m1", ":1", "DELSET s m1 -> :1");
    expectCmd(&c, "DELSET s m1", ":0", "DELSET s m1 again -> :0");
    expectCmd(&c, "CARD s", ":0", "CARD s after DELSET -> :0");
    expectCmd(&c, "INCRBY ctr 10", ":12", "INCRBY ctr 10 -> :12");
    expectCmd(&c, "DECR ctr 2", ":10", "DECR ctr 2 -> :10");
    expectCmd(&c, "TTL ctr", ":-1", "TTL ctr -> :-1");
    expectCmd(&c, "EXPIRE ctr 100", ":1", "EXPIRE ctr 100 -> :1");
    expectCmd(&c, "PUBLISH news hello", ":0", "PUBLISH no subscribers -> :0");
    expectCmd(&c, "DEL k1", ":1", "DEL k1 -> :1");
    expectCmd(&c, "GET k1", "$-1", "GET k1 after DEL -> $-1");
    expectCmdPrefix(&c, "BOGUS x", "-ERR", "BOGUS x -> -ERR");
    expectCmdPrefix(&c, "SET onlyone", "-ERR", "SET onlyone -> -ERR");

    // --- 1b. Hash verbs + HELLO 2 binary framing ---
    expectCmd(&c, "HSET user:1 name alice", ":1", "HSET new field -> :1");
    expectCmd(&c, "HSET user:1 name bob", ":0", "HSET existing field -> :0");
    expectCmd(&c, "HSET user:1 age 30", ":1", "HSET age -> :1");
    expectCmd(&c, "HGET user:1 name", "$bob", "HGET name -> $bob");
    expectCmd(&c, "HGET user:1 missing", "$-1", "HGET missing -> $-1");
    expectCmd(&c, "HLEN user:1", ":2", "HLEN -> :2");
    expectCmd(&c, "HINCRBY user:1 count 5", ":5", "HINCRBY new -> :5");
    expectCmd(&c, "HINCRBY user:1 count -2", ":3", "HINCRBY -> :3 exact");
    expectCmdPrefix(&c, "HINCRBY user:1 name 1", "-ERR hash value is not an integer", "HINCRBY non-integer -> -ERR");
    c.sendAll("HGETALL user:1\n") catch fail("send HGETALL");
    {
        const hdr = c.readLine() catch fail("HGETALL header");
        check(std.mem.eql(u8, hdr, "*6"), "HGETALL header -> *6");
        const want = [_][]const u8{ "$age", "$30", "$count", "$3", "$name", "$bob" };
        for (want) |w| {
            const line = c.readLine() catch fail("HGETALL item");
            check(std.mem.eql(u8, line, w), "HGETALL sorted pair item");
            gpa.free(line);
        }
        gpa.free(hdr);
    }
    expectCmd(&c, "HDEL user:1 age", ":1", "HDEL age -> :1");
    expectCmd(&c, "HDEL user:1 age", ":0", "HDEL age again -> :0");
    expectCmd(&c, "CHANNELS", "*0", "CHANNELS none -> *0");
    expectCmdPrefix(&c, "PSUBSCRIBE [bad", "-ERR invalid pattern", "PSUBSCRIBE bad pattern -> -ERR");
    expectCmd(&c, "HELLO 9", "-ERR unsupported protocol version", "HELLO 9 -> -ERR");
    expectCmd(&c, "HELLO", "+HELLO 1", "HELLO -> +HELLO 1 stays v1");
    {
        var v2c = Client.connect(5555, 10) catch fail("connect v2");
        expectCmd(&v2c, "HELLO 2", "+HELLO 2", "HELLO 2 -> +HELLO 2");
        const bin_val = [_]u8{ 0, 1, 10, 32, 255, 65 };
        expectFrame(&v2c, &.{ "SET", "binkey", &bin_val }, "+OK", "v2 SET binary -> +OK frame");
        var want_bulk: [11]u8 = undefined;
        want_bulk[0] = '$';
        std.mem.writeInt(u32, want_bulk[1..5], 6, .big);
        @memcpy(want_bulk[5..], &bin_val);
        expectFrame(&v2c, &.{ "GET", "binkey" }, &want_bulk, "v2 GET binary verbatim");
        expectFrame(&v2c, &.{ "SET", "emptykey", "" }, "+OK", "v2 SET empty -> +OK");
        expectFrame(&v2c, &.{ "GET", "emptykey" }, "$\x00\x00\x00\x00", "v2 GET empty -> $ len 0");
        expectFrame(&v2c, &.{ "GET", "nope" }, "$\xff\xff\xff\xff", "v2 GET missing -> $ null");
        expectFrame(&v2c, &.{ "HSET", "binhash", "f", &bin_val }, ":\x00\x00\x00\x00\x00\x00\x00\x01", "v2 HSET binary -> :1 frame");
        expectFrame(&v2c, &.{ "HINCRBY", "binhash", "n", "7" }, ":\x00\x00\x00\x00\x00\x00\x00\x07", "v2 HINCRBY -> :7 frame");
        expectFrame(&v2c, &.{"PING"}, "+PONG", "v2 PING -> +PONG frame");
        v2c.close();
    }
    expectCmd(&c, "GET binkey", "-ERR value requires HELLO 2", "v1 GET binary -> -ERR value requires HELLO 2");
    expectCmd(&c, "HGET binhash f", "-ERR value requires HELLO 2", "v1 HGET binary -> -ERR");

    // --- 2. CRASH kills only that connection ---
    var c2 = Client.connect(5555, 10) catch fail("connect 5555 (2)");
    expectCmd(&c2, "PING", "+PONG", "second connection PING -> +PONG");
    c2.sendAll("CRASH\n") catch {};
    var raw: [100]u8 = undefined;
    const got_n = c2.recvRaw(&raw) catch 0;
    check(got_n == 0, "CRASH closes only its own connection");
    c2.close();
    expectCmd(&c, "PING", "+PONG", "server still serves the first connection after CRASH");
    gpa.free(c.cmd("SET durable yes"));
    gpa.free(c.cmd("INCR durable-ctr"));
    gpa.free(c.cmd("HSET durable-hash f1 v1"));
    gpa.free(c.cmd("HINCRBY durable-hash n 41"));
    c.close();

    // --- 3. SIGKILL durability: restart, values must survive ---
    signalServer(srv, .KILL);
    waitServer(srv);
    srv = startServer(.{ .port = 5555, .data_dir = base ++ "/a", .base = base, .logname = "a2", .wipe = false, .workers = workers });
    c = Client.connect(5555, 10) catch fail("connect 5555 after restart");
    expectCmd(&c, "GET durable", "$yes", "GET durable after SIGKILL restart -> $yes");
    expectCmd(&c, "GET durable-ctr", "$1", "GET durable-ctr after SIGKILL restart -> $1");
    expectCmd(&c, "HGET durable-hash f1", "$v1", "HGET after SIGKILL restart -> $v1");
    expectCmd(&c, "HGET durable-hash n", "$41", "HINCRBY result after SIGKILL -> $41");
    expectCmd(&c, "GET binkey", "-ERR value requires HELLO 2", "binary value survives SIGKILL (v1 view)");
    expectCmd(&c, "PING", "+PONG", "PING after restart -> +PONG");
    c.close();
    stopServer(srv, .TERM);

    // --- 4. Two-node replication (A:5555 <-> B:5556) ---
    const sa = startServer(.{ .port = 5555, .data_dir = base ++ "/ra", .base = base, .logname = "ra", .workers = workers, .extra = &.{ "--peers", "127.0.0.1:5556" } });
    const sb = startServer(.{ .port = 5556, .data_dir = base ++ "/rb", .base = base, .logname = "rb", .workers = workers, .extra = &.{ "--peers", "127.0.0.1:5555" } });
    var ca = Client.connect(5555, 10) catch fail("connect A");
    var cb = Client.connect(5556, 10) catch fail("connect B");
    expectCmd(&ca, "SET repl-key repl-val", "+OK", "write SET repl-key on node A -> +OK");
    expectCmd(&ca, "INCR repl-ctr", ":1", "INCR repl-ctr on A -> :1");
    expectCmd(&ca, "ADDSET repl-set m1", "+OK", "ADDSET on A -> +OK");
    var replicated = false;
    for (0..50) |_| {
        const got = cb.cmd("GET repl-key");
        const ok = std.mem.eql(u8, got, "$repl-val");
        gpa.free(got);
        if (ok) {
            replicated = true;
            break;
        }
        sleepMs(100);
    }
    check(replicated, "read repl-key on node B within 5s -> $repl-val");
    expectCmd(&cb, "GET repl-ctr", "$1", "read repl-ctr on B -> $1");
    expectCmd(&cb, "HASSET repl-set m1", ":1", "HASSET repl-set on B -> :1");
    expectCmd(&ca, "HSET repl-hash f hv", ":1", "HSET on A -> :1");
    {
        var sub_b = Client.connect(5556, 10) catch fail("connect sub B");
        expectCmd(&sub_b, "SUBSCRIBE xchan", "+OK 1", "SUBSCRIBE xchan on B");
        expectCmd(&sub_b, "PSUBSCRIBE xpat:*", "+OK 2", "PSUBSCRIBE xpat:* on B -> +OK 2");
        sleepMs(6000); // SUBS announce tick
        ca.sendAll("CHANNELS x*\n") catch fail("send CHANNELS");
        const ch_hdr = ca.readLine() catch fail("CHANNELS header");
        check(std.mem.eql(u8, ch_hdr, "*1"), "CHANNELS on A sees B channel -> *1");
        const ch_item = ca.readLine() catch fail("CHANNELS item");
        check(std.mem.eql(u8, ch_item, "$xchan"), "CHANNELS item -> $xchan");
        gpa.free(ch_hdr);
        gpa.free(ch_item);
        expectCmd(&ca, "PUBLISH xchan cross-node", ":0", "PUBLISH on A local count -> :0");
        const d1 = sub_b.readLine() catch fail("cross-node delivery");
        check(std.mem.eql(u8, d1, "! xchan cross-node"), "cross-node PUBLISH delivered on B");
        gpa.free(d1);
        expectCmd(&ca, "PUBLISH xpat:1 pattern-msg", ":0", "PUBLISH pattern target on A -> :0");
        const d2 = sub_b.readLine() catch fail("cross-node pattern delivery");
        check(std.mem.eql(u8, d2, "! xpat:1 pattern-msg"), "cross-node pattern delivery concrete channel");
        gpa.free(d2);
        expectCmd(&sub_b, "UNSUBSCRIBE xchan", "+OK 1", "UNSUBSCRIBE -> +OK 1");
        expectCmd(&sub_b, "PUNSUBSCRIBE xpat:*", "+OK 0", "PUNSUBSCRIBE -> +OK 0");
        sub_b.close();
    }
    {
        var hash_ok = false;
        for (0..50) |_| {
            const got = cb.cmd("HGET repl-hash f");
            const ok = std.mem.eql(u8, got, "$hv");
            gpa.free(got);
            if (ok) { hash_ok = true; break; }
            sleepMs(100);
        }
        check(hash_ok, "hash field replicated A -> B within 5s");
    }
    ca.close();
    cb.close();
    stopServer(sa, .TERM);
    stopServer(sb, .TERM);

    // --- 5. Explicit --no-uring fallback path ---
    srv = startServer(.{ .port = 5555, .data_dir = base ++ "/c", .base = base, .logname = "c", .workers = workers, .extra = &.{"--no-uring"} });
    c = Client.connect(5555, 10) catch fail("connect --no-uring");
    expectCmd(&c, "PING", "+PONG", "--no-uring PING -> +PONG");
    expectCmd(&c, "SET n u", "+OK", "--no-uring SET -> +OK");
    expectCmd(&c, "GET n", "$u", "--no-uring GET -> $u");
    c.close();
    stopServer(srv, .TERM);

    // --- 5b. Partial TLS flags fail closed (no plaintext fallback) ---
    {
        const partial_cmd = std.fmt.allocPrint(
            gpa,
            "timeout 5 {s} --port 5559 --data-dir {s}/partial --tls-cert whatever.crt; echo exit:$?",
            .{ bin_path, base },
        ) catch fail("OOM");
        defer gpa.free(partial_cmd);
        const partial = runCapture(&.{ "sh", "-c", partial_cmd }, null) catch fail("partial-tls spawn failed");
        defer gpa.free(partial.stdout);
        defer gpa.free(partial.stderr);
        // Must exit non-zero on its own (not via timeout's 124,
        // which would mean it started serving plaintext).
        check(std.mem.indexOf(u8, partial.stdout, "exit:2") != null, "partial --tls-cert only: exits 2, no plaintext serving");
    }

    // --- 6. mTLS: cert client works, no-cert client cannot use it ---
    const certs = base ++ "/certs";
    std.Io.Dir.cwd().deleteTree(io, certs) catch {};
    std.Io.Dir.cwd().createDirPath(io, certs) catch {};
    const openssl_cmds = [_][]const []const u8{
        &.{ "openssl", "req", "-x509", "-newkey", "rsa:2048", "-keyout", "ca.key", "-out", "ca.crt", "-days", "1", "-nodes", "-subj", "/CN=test-ca" },
        &.{ "openssl", "req", "-newkey", "rsa:2048", "-keyout", "srv.key", "-out", "srv.csr", "-nodes", "-subj", "/CN=localhost" },
        &.{ "openssl", "x509", "-req", "-in", "srv.csr", "-CA", "ca.crt", "-CAkey", "ca.key", "-CAcreateserial", "-out", "srv.crt", "-days", "1" },
        &.{ "openssl", "req", "-newkey", "rsa:2048", "-keyout", "cli.key", "-out", "cli.csr", "-nodes", "-subj", "/CN=test-client" },
        &.{ "openssl", "x509", "-req", "-in", "cli.csr", "-CA", "ca.crt", "-CAkey", "ca.key", "-CAcreateserial", "-out", "cli.crt", "-days", "1" },
    };
    for (openssl_cmds) |argv| {
        const res = runCapture(argv, certs) catch fail("openssl spawn failed");
        defer gpa.free(res.stdout);
        defer gpa.free(res.stderr);
        if (!res.term.success()) fail("openssl cert generation failed");
    }
    srv = startServer(.{
        .port = 5555,
        .data_dir = base ++ "/t",
        .base = base,
        .logname = "t",
        .workers = workers,
        .extra = &.{ "--tls-cert", certs ++ "/srv.crt", "--tls-key", certs ++ "/srv.key", "--tls-ca", certs ++ "/ca.crt" },
    });
    // openssl s_client stays open until the server closes, so send
    // QUIT after PING; the server replies +PONG then closes silently.
    // (startServer's plaintext readiness probe gets EOF from the
    // TLS listener, same as before.)
    const with_cert = runCapture(&.{
        "sh",                                                                                                                                                                             "-c",
        "printf 'PING\\nQUIT\\n' | timeout 15 openssl s_client -connect 127.0.0.1:5555 -CAfile " ++ certs ++ "/ca.crt -cert " ++ certs ++ "/cli.crt -key " ++ certs ++ "/cli.key -quiet",
    }, null) catch fail("s_client spawn failed");
    defer gpa.free(with_cert.stdout);
    defer gpa.free(with_cert.stderr);
    check(std.mem.indexOf(u8, with_cert.stdout, "+PONG") != null, "mTLS with client cert: PING -> +PONG");
    const no_cert = runCapture(&.{
        "sh",                                                                                                                  "-c",
        "printf 'PING\\nQUIT\\n' | timeout 15 openssl s_client -connect 127.0.0.1:5555 -CAfile " ++ certs ++ "/ca.crt -quiet",
    }, null) catch fail("s_client spawn failed");
    defer gpa.free(no_cert.stdout);
    defer gpa.free(no_cert.stderr);
    check(std.mem.indexOf(u8, no_cert.stdout, "+PONG") == null, "mTLS without client cert: no +PONG (handshake rejected)");
    stopServer(srv, .TERM);

    std.debug.print("ALL SMOKE TESTS PASSED\n", .{});
}

// ------------------------------------------------------------------
// multi
// ------------------------------------------------------------------

fn expectReplies(replies: [][]u8, expected: []const []const u8, label: []const u8) void {
    if (replies.len != expected.len) fail(label);
    for (replies, expected) |got, want| {
        if (!std.mem.eql(u8, got, want)) {
            std.debug.print("  got \"{s}\", want \"{s}\"\n", .{ got, want });
            fail(label);
        }
    }
    std.debug.print("PASS: {s}\n", .{label});
}

fn incrWorker(port: u16) void {
    var cc = Client.connect(port, 15) catch return;
    defer cc.close();
    const lines: [100][]const u8 = @splat("INCR shared-ctr");
    for (0..20) |_| {
        const replies = cc.pipeline(&lines);
        for (replies) |r| gpa.free(r);
        gpa.free(replies);
    }
}

fn multiMain() void {
    const base = ".multi-data";
    std.Io.Dir.cwd().createDirPath(io, base) catch {};
    preflight(&.{ 5561, 5562 });
    const workers = environ_map.get("BEAT_WORKERS") orelse "4";

    var srv = startServer(.{ .port = 5561, .data_dir = base ++ "/a", .base = base, .logname = "a", .workers = workers, .extra = &.{ "--snapshot-secs", "1" } });
    var c = Client.connect(5561, 15) catch fail("connect 5561");

    // --- Cross-shard keys: 300 keys, exact readback ---
    {
        var lines: std.ArrayList([]const u8) = .empty;
        var expected: std.ArrayList([]const u8) = .empty;
        for (0..300) |i| {
            lines.append(gpa, std.fmt.allocPrint(gpa, "SET key{d} val{d}", .{ i, i }) catch fail("OOM")) catch fail("OOM");
            expected.append(gpa, "+OK") catch fail("OOM");
        }
        expectReplies(c.pipeline(lines.items), expected.items, "300 cross-shard SETs -> +OK");
        lines.clearRetainingCapacity();
        expected.clearRetainingCapacity();
        for (0..300) |i| {
            lines.append(gpa, std.fmt.allocPrint(gpa, "GET key{d}", .{i}) catch fail("OOM")) catch fail("OOM");
            expected.append(gpa, std.fmt.allocPrint(gpa, "$val{d}", .{i}) catch fail("OOM")) catch fail("OOM");
        }
        expectReplies(c.pipeline(lines.items), expected.items, "300 cross-shard GETs exact, in order");
    }

    // --- Pipelined FIFO across shards ---
    {
        var cmds: std.ArrayList([]const u8) = .empty;
        var expected: std.ArrayList([]const u8) = .empty;
        var ctr: usize = 0;
        for (0..200) |i| {
            cmds.append(gpa, std.fmt.allocPrint(gpa, "SET fifo{d} v{d}", .{ i % 50, i }) catch fail("OOM")) catch fail("OOM");
            expected.append(gpa, "+OK") catch fail("OOM");
            cmds.append(gpa, std.fmt.allocPrint(gpa, "GET fifo{d}", .{i % 50}) catch fail("OOM")) catch fail("OOM");
            expected.append(gpa, std.fmt.allocPrint(gpa, "$v{d}", .{i}) catch fail("OOM")) catch fail("OOM");
            ctr += 1;
            cmds.append(gpa, "INCR fifo-ctr") catch fail("OOM");
            expected.append(gpa, std.fmt.allocPrint(gpa, ":{d}", .{ctr}) catch fail("OOM")) catch fail("OOM");
            if (i % 10 == 0) {
                cmds.append(gpa, "PING") catch fail("OOM");
                expected.append(gpa, "+PONG") catch fail("OOM");
            }
        }
        const label = std.fmt.allocPrint(gpa, "pipelined FIFO exact order ({d} commands, one conn)", .{cmds.items.len}) catch fail("OOM");
        expectReplies(c.pipeline(cmds.items), expected.items, label);
    }

    // --- QUIT behind pipelined work ---
    {
        var c2 = Client.connect(5561, 15) catch fail("connect 5561 (2)");
        var lines: std.ArrayList([]const u8) = .empty;
        var expected: std.ArrayList([]const u8) = .empty;
        for (0..100) |i| {
            lines.append(gpa, std.fmt.allocPrint(gpa, "SET q{d} x", .{i}) catch fail("OOM")) catch fail("OOM");
            expected.append(gpa, "+OK") catch fail("OOM");
        }
        // QUIT has no reply (spec): pipeline() reads one reply
        // per line sent, so send QUIT after reading the 100
        // +OK replies, then prove the close is silent.
        expectReplies(c2.pipeline(lines.items), expected.items, "100 pipelined SETs before QUIT -> +OK each");
        c2.sendAll("QUIT\n") catch fail("send QUIT");
        const rest = c2.readLine() catch fail("read after QUIT");
        check(rest.len == 0, "connection closed after QUIT");
        c2.close();
    }

    // --- Concurrent INCR exact total ---
    {
        var threads: [8]std.Thread = undefined;
        for (&threads) |*t| t.* = std.Thread.spawn(.{}, incrWorker, .{@as(u16, 5561)}) catch fail("thread spawn");
        for (threads) |t| t.join();
        expectCmd(&c, "GET shared-ctr", "$16000", "8 conns x 2000 INCR same key -> exact 16000");
    }

    // --- Pub/sub: subscribe, publish from another conn, delivery ---
    {
        var sub = Client.connect(5561, 15) catch fail("connect sub");
        var publisher = Client.connect(5561, 15) catch fail("connect pub");
        expectCmd(&sub, "SUBSCRIBE news", "+OK 1", "SUBSCRIBE news -> +OK 1");
        expectCmd(&sub, "SUBSCRIBE news", "+OK 1", "SUBSCRIBE news again idempotent -> +OK 1");
        expectCmd(&sub, "SUBSCRIBE sports", "+OK 2", "SUBSCRIBE sports -> +OK 2");
        expectCmd(&publisher, "PUBLISH news hello", ":1", "PUBLISH news -> :1 queued");
        const delivery = sub.readLine() catch fail("read delivery");
        check(std.mem.eql(u8, delivery, "! news hello"), "delivery -> ! news hello");
        expectCmd(&publisher, "PUBLISH other x", ":0", "PUBLISH no subscribers -> :0");
        // MEMBERS multi-line over the wire.
        expectCmd(&publisher, "ADDSET ms b", "+OK", "ADDSET ms b");
        expectCmd(&publisher, "ADDSET ms a", "+OK", "ADDSET ms a");
        publisher.sendAll("MEMBERS ms\n") catch fail("send MEMBERS");
        const hdr = publisher.readLine() catch fail("MEMBERS header");
        check(std.mem.eql(u8, hdr, "*2"), "MEMBERS header -> *2");
        const m1 = publisher.readLine() catch fail("MEMBERS m1");
        check(std.mem.eql(u8, m1, "$a"), "MEMBERS first -> $a");
        const m2 = publisher.readLine() catch fail("MEMBERS m2");
        check(std.mem.eql(u8, m2, "$b"), "MEMBERS second -> $b");
        expectCmd(&sub, "PSUBSCRIBE n*", "+OK 3", "PSUBSCRIBE n* -> +OK 3");
        expectCmd(&publisher, "PUBLISH news dedupe", ":1", "PUBLISH exact+pattern -> :1 one copy");
        const dd = sub.readLine() catch fail("dedupe delivery");
        check(std.mem.eql(u8, dd, "! news dedupe"), "exact+pattern one delivery");
        gpa.free(dd);
        expectCmd(&sub, "UNSUBSCRIBE sports", "+OK 2", "UNSUBSCRIBE sports -> +OK 2");
        expectCmd(&sub, "PUNSUBSCRIBE n*", "+OK 1", "PUNSUBSCRIBE n* -> +OK 1");
        publisher.sendAll("CHANNELS\n") catch fail("send CHANNELS multi");
        const chdr = publisher.readLine() catch fail("CHANNELS multi header");
        check(std.mem.eql(u8, chdr, "*1"), "CHANNELS multi -> *1");
        const citem = publisher.readLine() catch fail("CHANNELS multi item");
        check(std.mem.eql(u8, citem, "$news"), "CHANNELS multi item -> $news");
        gpa.free(chdr);
        gpa.free(citem);
        sub.close();
        sleepMs(200);
        expectCmd(&publisher, "PUBLISH news again", ":0", "PUBLISH after subscriber disconnect -> :0");
        publisher.close();
    }

    // --- CRASH with cross-core work in flight ---
    {
        var c3 = Client.connect(5561, 15) catch fail("connect 5561 (3)");
        for (0..50) |i| {
            const line = std.fmt.allocPrint(gpa, "SET crash{d} x\n", .{i}) catch fail("OOM");
            c3.sendAll(line) catch {};
        }
        c3.sendAll("CRASH\n") catch {};
        var raw: [4096]u8 = undefined;
        while (true) {
            const n = c3.recvRaw(&raw) catch 0;
            if (n == 0) break;
        }
        c3.close();
        expectCmd(&c, "PING", "+PONG", "CRASH with work in flight: server + other conns unaffected");
    }

    // --- Snapshot + SIGKILL + restart with a different worker count ---
    expectCmd(&c, "SET snap-key snap-val", "+OK", "SET snap-key");
    for (0..7) |_| gpa.free(c.cmd("INCR snap-ctr"));
    expectCmd(&c, "ADDSET snap-set m1", "+OK", "ADDSET snap-set");
    const snap_path = base ++ "/a/snapshot.txt";
    var snap_found = false;
    var waited_ms: u64 = 0;
    while (waited_ms < 10_000) {
        if (std.Io.Dir.cwd().statFile(io, snap_path, .{})) |st| {
            if (st.size > 0) {
                // Wait one more snapshot cycle so the writes are in.
                sleepMs(1500);
                snap_found = true;
                break;
            }
        } else |_| {}
        sleepMs(200);
        waited_ms += 200;
    }
    if (!snap_found) {
        if (std.Io.Dir.cwd().statFile(io, snap_path, .{})) |_| {
            snap_found = true;
        } else |_| {}
    }
    check(snap_found, "snapshot file written (multi-core)");
    c.close();
    signalServer(srv, .KILL);
    waitServer(srv);

    srv = startServer(.{ .port = 5561, .data_dir = base ++ "/a", .base = base, .logname = "a2", .wipe = false, .workers = "2" });
    c = Client.connect(5561, 15) catch fail("connect after restart");
    expectCmd(&c, "GET snap-key", "$snap-val", "snapshot+WAL restart workers=2: GET snap-key");
    expectCmd(&c, "GET snap-ctr", "$7", "snapshot+WAL restart workers=2: counter = 7");
    expectCmd(&c, "HASSET snap-set m1", ":1", "snapshot+WAL restart workers=2: set member present");
    expectCmd(&c, "GET shared-ctr", "$16000", "SIGKILL durability multi-core: shared-ctr = 16000");
    c.close();
    stopServer(srv, .KILL);

    // Snapshot-only recovery: remove the WAL.
    std.Io.Dir.cwd().deleteFile(io, base ++ "/a/wal.log") catch fail("remove wal.log");
    srv = startServer(.{ .port = 5561, .data_dir = base ++ "/a", .base = base, .logname = "a3", .wipe = false, .workers = workers });
    c = Client.connect(5561, 15) catch fail("connect snapshot-only");
    expectCmd(&c, "GET snap-ctr", "$7", "snapshot-only recovery (WAL removed): counter = 7");
    expectCmd(&c, "HASSET snap-set m1", ":1", "snapshot-only recovery (WAL removed): set member present");
    c.close();
    stopServer(srv, .TERM);

    // --- Two-node gossip, both multi-core ---
    const sa = startServer(.{ .port = 5561, .data_dir = base ++ "/ga", .base = base, .logname = "ga", .workers = workers, .extra = &.{ "--peers", "127.0.0.1:5562" } });
    const sb = startServer(.{ .port = 5562, .data_dir = base ++ "/gb", .base = base, .logname = "gb", .workers = workers, .extra = &.{ "--peers", "127.0.0.1:5561" } });
    var ca = Client.connect(5561, 15) catch fail("connect gossip A");
    var cb = Client.connect(5562, 15) catch fail("connect gossip B");
    {
        var lines: std.ArrayList([]const u8) = .empty;
        for (0..100) |i| lines.append(gpa, std.fmt.allocPrint(gpa, "SET gkey{d} gval{d}", .{ i, i }) catch fail("OOM")) catch fail("OOM");
        const replies = ca.pipeline(lines.items);
        for (replies) |r| gpa.free(r);
    }
    gpa.free(ca.cmd("INCR g-ctr"));
    gpa.free(ca.cmd("ADDSET g-set m1"));
    var replicated = false;
    waited_ms = 0;
    while (waited_ms < 10_000) {
        var lines: std.ArrayList([]const u8) = .empty;
        var expected: std.ArrayList([]const u8) = .empty;
        for (0..100) |i| {
            lines.append(gpa, std.fmt.allocPrint(gpa, "GET gkey{d}", .{i}) catch fail("OOM")) catch fail("OOM");
            expected.append(gpa, std.fmt.allocPrint(gpa, "$gval{d}", .{i}) catch fail("OOM")) catch fail("OOM");
        }
        const got = cb.pipeline(lines.items);
        var all = got.len == expected.items.len;
        if (all) for (got, expected.items) |g, e| {
            if (!std.mem.eql(u8, g, e)) all = false;
        };
        for (got) |g| gpa.free(g);
        if (all) {
            replicated = true;
            break;
        }
        sleepMs(300);
        waited_ms += 300;
    }
    check(replicated, "gossip multi-core: 100 keys replicated A -> B");
    expectCmd(&cb, "GET g-ctr", "$1", "gossip multi-core: counter on B");
    expectCmd(&cb, "HASSET g-set m1", ":1", "gossip multi-core: set on B");
    ca.close();
    cb.close();
    stopServer(sa, .TERM);
    stopServer(sb, .TERM);

    std.debug.print("ALL MULTI-CORE TESTS PASSED\n", .{});
}

// ------------------------------------------------------------------
// vm
// ------------------------------------------------------------------

const vm_port: u16 = 5577;
const vm_data = ".smoke-data/vm";

const VmStarted = struct { srv: *Server, client: Client };

fn vmStartServer() VmStarted {
    return vmStartServerAdmin(true);
}

fn vmStartServerAdmin(admin: bool) VmStarted {
    const extra: []const []const u8 = if (admin)
        &.{ "--vm", "--vm-admin", "--vm-actors", "8", "--vm-fuel", "200000" }
    else
        &.{ "--vm", "--vm-actors", "8", "--vm-fuel", "200000" };
    const srv = startServer(.{
        .port = vm_port,
        .data_dir = vm_data,
        .base = ".smoke-data",
        .logname = "vm-smoke",
        .wipe = false,
        .node = false,
        .extra = extra,
    });
    // startServer already proved PING; hand back a fresh connection
    //.
    const client = Client.connect(vm_port, 10) catch fail("connect vm");
    return .{ .srv = srv, .client = client };
}

fn vmCmd(c: *Client, name: []const u8, line: []const u8, want: []const u8) void {
    const got = c.cmd(line);
    defer gpa.free(got);
    checkVm(name, got, want);
}

fn vmMain() void {
    std.Io.Dir.cwd().deleteTree(io, vm_data) catch {};
    // Admin commands are disabled by default (no --vm-admin):
    // HOTSWAP and SPAWN must be refused, normal commands fine.
    {
        var no_admin = vmStartServerAdmin(false);
        vmCmd(&no_admin.client, "PING without --vm-admin", "PING", "+PONG");
        vmCmd(&no_admin.client, "HOTSWAP disabled by default", "HOTSWAP", "-ERR admin disabled");
        vmCmd(&no_admin.client, "SPAWN disabled by default", "SPAWN", "-ERR admin disabled");
        vmCmd(&no_admin.client, "VERSION still v1", "VERSION", "+VM1");
        no_admin.client.close();
        signalServer(no_admin.srv, .KILL);
        waitServer(no_admin.srv);
        std.Io.Dir.cwd().deleteTree(io, vm_data) catch {};
    }
    var started = vmStartServer();
    var proc = started.srv;
    var c = started.client;
    defer {
        signalServer(proc, .KILL);
        waitServer(proc);
    }

    vmCmd(&c, "PING", "PING", "+PONG");
    vmCmd(&c, "SET", "SET k1 hello", "+OK");
    vmCmd(&c, "GET", "GET k1", "$hello");
    vmCmd(&c, "GET missing", "GET missing", "$-1");
    vmCmd(&c, "INCR", "INCR ctr", ":1");
    vmCmd(&c, "INCR again", "INCR ctr", ":2");
    vmCmd(&c, "ADDSET", "ADDSET s m1", "+OK");
    vmCmd(&c, "HASSET hit", "HASSET s m1", ":1");
    vmCmd(&c, "HASSET miss", "HASSET s m2", ":0");
    vmCmd(&c, "VERSION v1", "VERSION", "+VM1");
    vmCmd(&c, "unknown", "BOGUS x", "-ERR unknown command");
    // H-prefixed non-HOTSWAP lines still reach the guest.
    vmCmd(&c, "HOTSWAPX unknown", "HOTSWAPX", "-ERR unknown command");
    // Token validation edges (guest SWAR validToken).
    vmCmd(&c, "SET boundary token", "SET !~!~!~!~ v", "+OK");
    vmCmd(&c, "GET boundary token", "GET !~!~!~!~", "$v");
    vmCmd(&c, "SET 9-char token", "SET 123456789 abcdefghi", "+OK");
    vmCmd(&c, "GET 9-char token", "GET 123456789", "$abcdefghi");
    vmCmd(&c, "SET DEL byte in key", "SET bad\x7fkey v", "-ERR key must be printable ASCII, 1-256 bytes");
    vmCmd(&c, "SET ctrl byte in value", "SET k bad\x01value", "-ERR value must be printable ASCII, 1-4096 bytes");
    {
        const long_key = gpa.alloc(u8, 257) catch fail("OOM");
        @memset(long_key, 'a');
        const line = std.fmt.allocPrint(gpa, "SET {s} v", .{long_key}) catch fail("OOM");
        vmCmd(&c, "SET 257-char key", line, "-ERR key must be printable ASCII, 1-256 bytes");
    }
    vmCmd(&c, "GET bad key", "GET bad\x7fkey", "-ERR key must be printable ASCII, 1-256 bytes");

    // Spawn + send between actors.
    vmCmd(&c, "SPAWN returns new actor id", "SPAWN", ":8");
    vmCmd(&c, "SEND to spawned actor", "SEND 8 PING", ":0");

    // Fuel fairness: SPIN traps OutOfFuel, actor restarts.
    vmCmd(&c, "SPIN out of fuel", "SPIN", "-ERR actor out of fuel (restarted)");
    var other = Client.connect(vm_port, 10) catch fail("connect vm other");
    vmCmd(&other, "other conn after SPIN", "PING", "+PONG");
    vmCmd(&c, "same conn after SPIN", "PING", "+PONG");

    // Hot-swap v1 -> v2 without dropping host or store.
    vmCmd(&c, "HOTSWAP", "HOTSWAP", "+OK hot-swapped generation 2");
    vmCmd(&c, "VERSION v2", "VERSION", "+VM2");
    vmCmd(&c, "store survives swap", "GET k1", "$hello");
    vmCmd(&c, "padded HOTSWAP", "  HOTSWAP  ", "+OK hot-swapped generation 3");
    vmCmd(&c, "VERSION back to v1", "VERSION", "+VM1");

    // Trap isolation: CRASH closes only this connection.
    c.sendAll("CRASH\n") catch {};
    var raw: [100]u8 = undefined;
    const got_n = c.recvRaw(&raw) catch std.math.maxInt(usize);
    if (got_n == 0) {
        std.debug.print("PASS: CRASH closes connection -> \"\"\n", .{});
    } else {
        std.debug.print("FAIL: CRASH closes connection -> {d} bytes (want EOF)\n", .{got_n});
        vm_failures.append(gpa, "CRASH closes connection") catch {};
    }
    vmCmd(&other, "other conn after CRASH", "PING", "+PONG");
    other.sendAll("QUIT\n") catch {};
    const quit_rest = other.readLine() catch fail("read after vm QUIT");
    checkVm("QUIT silent close", quit_rest, "");
    other.close();
    c.close();

    // SIGKILL durability: acknowledged write survives.
    var c2 = Client.connect(vm_port, 10) catch fail("connect vm c2");
    vmCmd(&c2, "SET before kill", "SET durable yes", "+OK");
    c2.close();
    signalServer(proc, .KILL);
    waitServer(proc);
    started = vmStartServer();
    proc = started.srv;
    var c3 = started.client;
    vmCmd(&c3, "GET after SIGKILL+restart", "GET durable", "$yes");
    vmCmd(&c3, "counter value after restart", "GET ctr", "$2");
    vmCmd(&c3, "INCR continues", "INCR ctr", ":3");
    c3.close();

    if (vm_failures.items.len > 0) {
        std.debug.print("\n{d} FAILURES:", .{vm_failures.items.len});
        for (vm_failures.items) |f| std.debug.print(" {s}", .{f});
        std.debug.print("\n", .{});
        cleanupServers();
        std.process.exit(1);
    }
    std.debug.print("\nALL VM SMOKE TESTS PASSED\n", .{});
}

// ------------------------------------------------------------------

pub fn main(init: std.process.Init) !void {
    gpa = init.gpa;
    io = init.io;
    environ_map = init.environ_map;

    var args_it = std.process.Args.Iterator.init(init.minimal.args);
    _ = args_it.next(); // argv[0]
    const suite = args_it.next() orelse {
        std.debug.print("usage: beat-test smoke|multi|vm|all [--bin <path-to-beat-zig>]\n", .{});
        std.process.exit(2);
    };
    var bin_override: ?[]const u8 = null;
    while (args_it.next()) |arg| {
        if (std.mem.eql(u8, arg, "--bin")) {
            bin_override = args_it.next() orelse {
                std.debug.print("--bin needs a path\n", .{});
                std.process.exit(2);
            };
        } else {
            std.debug.print("unknown argument: {s}\n", .{arg});
            std.process.exit(2);
        }
    }
    if (bin_override) |b| {
        bin_path = b;
    } else {
        // beat-test is installed next to beat-zig in zig-out/bin.
        const exe_dir = std.process.executableDirPathAlloc(io, gpa) catch ".";
        bin_path = std.fmt.allocPrint(gpa, "{s}/beat-zig", .{exe_dir}) catch fail("OOM");
    }

    defer cleanupServers();
    if (std.mem.eql(u8, suite, "smoke")) {
        smokeMain();
    } else if (std.mem.eql(u8, suite, "multi")) {
        multiMain();
    } else if (std.mem.eql(u8, suite, "vm")) {
        vmMain();
    } else if (std.mem.eql(u8, suite, "all")) {
        smokeMain();
        multiMain();
        vmMain();
    } else {
        std.debug.print("usage: beat-test smoke|multi|vm|all [--bin <path-to-beat-zig>]\n", .{});
        std.process.exit(2);
    }
}
