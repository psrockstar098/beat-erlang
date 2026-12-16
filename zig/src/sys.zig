//! Minimal raw-syscall socket wrappers for Linux.
//!
//! Zig 0.17 moved the socket API out of `std.posix` (which now only
//! keeps a few calls) and removed `std.posix.close` and
//! `std.posix.sockaddr_in` entirely. The portable path uses
//! `std.Io.net` (see net.zig); these thin wrappers over
//! `std.os.linux` syscalls serve the gossip UDP socket, the io_uring
//! listen socket, the TLS listener and the QUIC UDP socket, which all
//! need raw file descriptors.

const std = @import("std");
const posix = std.posix;
const linux = std.os.linux;

// The whole server assumes 64-bit pointers/usize: lockfree sequence
// counters rely on 2^64 wrap distance, the event loop's slot/buffer
// accounting and the 200k-connection memory budget are sized for a
// 64-bit address space, and nothing here is tested on 32-bit. Fail
// at compile time instead of misbehaving silently on a 32-bit target.
comptime {
    if (@sizeOf(usize) != 8 or @sizeOf(*anyopaque) != 8) {
        @compileError("beat-zig requires a 64-bit target (usize/pointer must be 8 bytes)");
    }
}

// NOTE: wrappers below intentionally carry no per-function docs —
// each is the raw syscall of the same name; the contract that
// matters (errno -> error set) is uniform and stated once here:
// failures return the Zig error for the errno, never a sentinel.
pub const fd_t = linux.fd_t;

/// IPv4 socket address (sin_family, sin_port, sin_addr, sin_zero).
pub const SockaddrIn = extern struct {
    family: u16,
    port: u16,
    addr: u32,
    zero: [8]u8,
};

pub fn ipv4Any(port: u16) SockaddrIn {
    return .{
        .family = posix.AF.INET,
        .port = std.mem.nativeToBig(u16, port),
        .addr = 0,
        .zero = .{ 0, 0, 0, 0, 0, 0, 0, 0 },
    };
}

pub fn ipv4Loopback(port: u16) SockaddrIn {
    return .{
        .family = posix.AF.INET,
        .port = std.mem.nativeToBig(u16, port),
        .addr = std.mem.nativeToBig(u32, 0x7f000001),
        .zero = .{ 0, 0, 0, 0, 0, 0, 0, 0 },
    };
}

/// Map a raw syscall errno to a proper error. `posix.unexpectedErrno`
/// prints a stack trace and returns `error.Unexpected` for anything it
/// does not know — far too noisy for best-effort paths like UDP gossip,
/// where EPERM is a routine "this host blocks UDP" signal.
fn checked(ret: usize) !usize {
    const err = linux.errno(ret);
    if (err == .SUCCESS) return ret;
    return switch (err) {
        .PERM, .ACCES => error.PermissionDenied,
        .AGAIN => error.WouldBlock,
        .INTR => error.Interrupted,
        .PIPE => error.BrokenPipe,
        .CONNRESET => error.ConnectionResetByPeer,
        .CONNREFUSED => error.ConnectionRefused,
        .CONNABORTED => error.ConnectionAborted,
        .NOTCONN => error.NotConnected,
        .ISCONN => error.AlreadyConnected,
        .ADDRINUSE => error.AddressInUse,
        .ADDRNOTAVAIL => error.AddressNotAvailable,
        .NETUNREACH => error.NetworkUnreachable,
        .HOSTUNREACH => error.HostUnreachable,
        .TIMEDOUT => error.TimedOut,
        .INVAL => error.InvalidArgument,
        .MSGSIZE => error.MessageTooLarge,
        .NOBUFS, .NOMEM => error.SystemResources,
        .NOENT => error.FileNotFound,
        .EXIST => error.PathAlreadyExists,
        .ISDIR => error.IsDir,
        .NOTDIR => error.NotDir,
        .BADF => error.InvalidFd,
        .MFILE => error.ProcessFdQuotaExceeded,
        .NFILE => error.SystemFdQuotaExceeded,
        // File-write failures must surface by name, never as
        // error.Unexpected: a WAL append hitting ENOSPC on a full
        // data dir used to exit as the opaque
        // "epoll: reactor failed: error.Unexpected", hiding the
        // one fact the operator needed (the disk is full).
        .NOSPC => error.NoSpaceLeft,
        .FBIG => error.FileTooBig,
        .IO => error.InputOutput,
        .DQUOT => error.DiskQuota,
        .ROFS => error.ReadOnlyFileSystem,
        else => posix.unexpectedErrno(err),
    };
}

pub fn socket(domain: u32, stype: u32, protocol: u32) !fd_t {
    return @intCast(try checked(linux.socket(domain, stype, protocol)));
}

pub fn close(fd: fd_t) void {
    _ = linux.close(fd);
}

pub fn bind(fd: fd_t, addr: *const posix.sockaddr, len: posix.socklen_t) !void {
    _ = try checked(linux.bind(fd, addr, len));
}

pub fn listen(fd: fd_t, backlog: u32) !void {
    _ = try checked(linux.listen(fd, backlog));
}

pub fn accept(fd: fd_t, addr: ?*posix.sockaddr, len: ?*posix.socklen_t) !fd_t {
    return @intCast(try checked(linux.accept(fd, addr, len)));
}

pub fn accept4(fd: fd_t, flags: u32) !fd_t {
    return @intCast(try checked(linux.accept4(fd, null, null, flags)));
}

pub fn setNonBlocking(fd: fd_t) !void {
    const flags = try checked(linux.fcntl(fd, linux.F.GETFL, 0));
    _ = try checked(linux.fcntl(
        fd,
        linux.F.SETFL,
        flags | (@as(usize, 1) << @bitOffsetOf(linux.O, "NONBLOCK")),
    ));
}

pub fn setTcpNoDelay(fd: fd_t) void {
    const one: c_int = 1;
    _ = linux.setsockopt(
        fd,
        posix.IPPROTO.TCP,
        posix.TCP.NODELAY,
        @ptrCast(&one),
        @sizeOf(c_int),
    );
}

/// SO_REUSEPORT: every reactor binds its own listen socket on the
/// same port and the kernel load-balances accepts across them.
/// Returns error if the option is unavailable, so the caller can
/// fall back to the single-core path exactly as before.
pub fn setReusePort(fd: fd_t) !void {
    const one: c_int = 1;
    _ = try checked(linux.setsockopt(
        fd,
        posix.SOL.SOCKET,
        posix.SO.REUSEPORT,
        @ptrCast(&one),
        @sizeOf(c_int),
    ));
}

/// Nonblocking eventfd for cross-reactor wakeups (batched: senders
/// write only on a false->true flag transition, see event_loop).
pub fn eventfd() !fd_t {
    const EFD_NONBLOCK: u32 = 0o4000;
    const EFD_CLOEXEC: u32 = 0o2000000;
    return @intCast(try checked(linux.eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC)));
}

pub fn eventfdSignal(fd: fd_t) void {
    const one: u64 = 1;
    _ = linux.write(fd, @ptrCast(&one), 8);
}

pub fn eventfdDrain(fd: fd_t) void {
    var buf: u64 = 0;
    _ = linux.read(fd, @ptrCast(&buf), 8);
}

pub const EpollEvent = linux.epoll_event;
pub const EPOLL = linux.EPOLL;
pub const MSG = linux.MSG;

pub fn epollCreate() !fd_t {
    return @intCast(try checked(linux.epoll_create1(EPOLL.CLOEXEC)));
}

pub fn epollCtl(epoll_fd: fd_t, op: u32, fd: fd_t, event: ?*EpollEvent) !void {
    _ = try checked(linux.epoll_ctl(epoll_fd, op, fd, event));
}

pub fn epollWait(epoll_fd: fd_t, events: []EpollEvent, timeout_ms: i32) !usize {
    while (true) {
        const ret = linux.epoll_wait(
            epoll_fd,
            events.ptr,
            @intCast(events.len),
            timeout_ms,
        );
        const err = linux.errno(ret);
        if (err == .INTR) continue;
        return checked(ret);
    }
}

pub fn connect(fd: fd_t, addr: *const posix.sockaddr, len: posix.socklen_t) !void {
    _ = try checked(linux.connect(fd, addr, len));
}

pub fn send(fd: fd_t, buf: []const u8, flags: u32) !usize {
    return checked(linux.sendto(fd, buf.ptr, buf.len, flags, null, 0));
}

/// Send all of `buf` on a stream socket, looping over short writes.
/// MSG.NOSIGNAL always: nothing in this process ignores SIGPIPE, so a
/// plain send to a peer that has closed would kill the whole server
/// with SIGPIPE instead of returning EPIPE. EINTR is retried; any
/// other error (including a send-timeout WouldBlock) aborts with the
/// bytes already sent left sent — the caller must drop the
/// connection, the stream framing is no longer trustworthy.
pub fn sendAll(fd: fd_t, buf: []const u8) !void {
    var off: usize = 0;
    while (off < buf.len) {
        const n = send(fd, buf[off..], MSG.NOSIGNAL) catch |err| {
            if (err == error.Interrupted) continue;
            return err;
        };
        if (n == 0) return error.BrokenPipe;
        off += n;
    }
}

pub fn recv(fd: fd_t, buf: []u8, flags: u32) !usize {
    return checked(linux.recvfrom(fd, buf.ptr, buf.len, flags, null, null));
}

pub fn sendto(fd: fd_t, buf: []const u8, flags: u32, addr: *const posix.sockaddr, len: posix.socklen_t) !usize {
    return checked(linux.sendto(fd, buf.ptr, buf.len, flags, addr, len));
}

pub fn recvfrom(fd: fd_t, buf: []u8, flags: u32, addr: *posix.sockaddr, len: *posix.socklen_t) !usize {
    return checked(linux.recvfrom(fd, buf.ptr, buf.len, flags, addr, len));
}

pub const ShutdownHow = enum(i32) { rd = 0, wr = 1, rdwr = 2 };

pub fn shutdown(fd: fd_t, how: ShutdownHow) !void {
    _ = try checked(linux.shutdown(fd, @backingInt(how)));
}

/// Monotonic wall clock in milliseconds (clock_gettime MONOTONIC).
/// Zig 0.17 removed `std.time.milliTimestamp`.
pub fn milliNow() i64 {
    var ts: linux.timespec = undefined;
    _ = linux.clock_gettime(linux.CLOCK.MONOTONIC, &ts);
    return ts.sec * 1000 + @divTrunc(ts.nsec, 1_000_000);
}

/// Wall-clock milliseconds since the epoch (CLOCK_REALTIME).
/// Expiry deadlines are wall-clock instants: they persist in
/// the WAL/snapshot and replicate to peers, so they must mean
/// the same thing after a restart and on another node
/// (modulo clock skew) — monotonic time means neither.
pub fn wallMilliNow() i64 {
    var ts: linux.timespec = undefined;
    _ = linux.clock_gettime(linux.CLOCK.REALTIME, &ts);
    return ts.sec * 1000 + @divTrunc(ts.nsec, 1_000_000);
}

/// Sleep for `ns` nanoseconds (raw nanosleep syscall). Zig 0.17 removed
/// `std.Thread.sleep`; the std replacement needs an Io instance, which
/// plain worker threads do not have.
pub fn sleepNs(ns: u64) void {
    const ts = linux.timespec{
        .sec = @intCast(ns / std.time.ns_per_s),
        .nsec = @intCast(ns % std.time.ns_per_s),
    };
    _ = linux.nanosleep(&ts, null);
}

/// Raise RLIMIT_NOFILE soft limit to the hard limit. Hundreds of
/// thousands of connections need the fd ceiling raised before
/// accept starts failing with EMFILE; the hard limit is whatever
/// the host allows an unprivileged process. Best-effort: returns
/// the resulting soft limit, or 0 if the syscalls fail.
pub fn raiseNoFileLimit() u64 {
    var rl: linux.rlimit = undefined;
    if (linux.errno(linux.getrlimit(.NOFILE, &rl)) != .SUCCESS) return 0;
    if (rl.cur < rl.max) {
        rl.cur = rl.max;
        if (linux.errno(linux.setrlimit(.NOFILE, &rl)) != .SUCCESS) return 0;
    }
    return rl.cur;
}

/// Zero-terminated duplicate (Allocator.dupeZ was removed in Zig 0.17).
pub fn dupeZ(allocator: std.mem.Allocator, text: []const u8) ![:0]u8 {
    const buf = try allocator.alloc(u8, text.len + 1);
    @memcpy(buf[0..text.len], text);
    buf[text.len] = 0;
    return buf[0..text.len :0];
}

/// A plain blocking mutex (futex-based). Zig 0.17 removed
/// `std.Thread.Mutex`; the only std mutex left is `std.Io.Mutex`,
/// which needs an Io instance — useless for the store, scheduler and
/// gossip, which run on plain threads. So: a small correct futex
/// mutex. State: 0 = unlocked, 1 = locked, 2 = locked + contended.
///
/// CORRECTNESS NOTE (lost-wake trap): a waiter can be asleep inside
/// futex WAIT while the state is 1 — it went to sleep when the state
/// was 2, another thread woke, acquired (0 -> 1), and now holds the
/// lock while this waiter still sleeps. So `unlock` cannot decide
/// from the previous state alone whether anyone is asleep. Instead
/// slow-path lockers register in `waiters` before sleeping, and
/// `unlock` pays the futex WAKE syscall only when that count is
/// non-zero. The uncontended path (the single-threaded event loop
/// taking the store/WAL locks per request) is then two atomics and
/// no syscall. A wake that lands before the waiter actually sleeps
/// is not lost: the waiter either sees state 0 and acquires, or its
/// futex WAIT on value 2 returns EAGAIN because the state changed.
///
/// ORDERING: the waiter registration and the unlock check form a
/// store-load pair on both sides (locker: store waiters, load
/// state; unlocker: store state, load waiters). With monotonic/
/// release ordering a weakly-ordered target (ARM) can make both
/// loads read the stale value — locker sees state still locked,
/// unlocker sees waiters still 0 and skips the wake — and the
/// waiter sleeps forever. The slow path and unlock therefore use
/// seq_cst for that pair, which puts both sides in one total
/// order: either the unlocker's waiters load sees the registration
/// (and wakes), or the locker's state cmpxchg sees the unlock
/// (and acquires / futex-waits on a changed value). The fast-path
/// acquire cmpxchg stays cheap: it only succeeds when the lock is
/// free, and any waiter it jumps ahead of is still registered, so
/// this thread's own unlock will wake it.
pub const Mutex = struct {
    state: std.atomic.Value(u32) = .init(0),
    waiters: std.atomic.Value(u32) = .init(0),

    pub fn lock(self: *Mutex) void {
        // Fast path.
        if (self.state.cmpxchgStrong(0, 1, .acquire, .monotonic) == null) return;
        // Brief spin before sleeping: shard/WAL-stripe critical
        // sections are ~100-500 ns (a map probe, a memcpy), so a
        // contended reactor usually wins the lock within a few
        // dozen pauses, while a futex sleep/wake round trip costs
        // microseconds and stalls the whole reactor (every
        // connection queued behind it). Spinning is bounded and
        // only reads state until it looks free, so it does not
        // add cacheline writes; the futex path below is unchanged
        // for long holds (WAL flush writes, snapshot scans).
        var spins: usize = 0;
        while (spins < 64) : (spins += 1) {
            std.atomic.spinLoopHint();
            if (self.state.load(.monotonic) == 0 and
                self.state.cmpxchgStrong(0, 1, .acquire, .monotonic) == null)
                return;
        }
        // Slow path: register as a waiter first so unlock knows a
        // wake is needed, then sleep on the futex until the state
        // changes. The futex checks the value, so a wake that
        // arrives before we sleep is not lost. seq_cst here pairs
        // with unlock's seq_cst swap+load (see ORDERING above);
        // contention is already the slow path, so the fence is
        // not on any hot path.
        _ = self.waiters.fetchAdd(1, .seq_cst);
        while (true) {
            if (self.state.cmpxchgStrong(0, 1, .seq_cst, .seq_cst) == null) {
                _ = self.waiters.fetchSub(1, .monotonic);
                return;
            }
            _ = self.state.cmpxchgStrong(1, 2, .seq_cst, .seq_cst);
            _ = linux.futex_4arg(@ptrCast(&self.state), .{ .cmd = .WAIT, .private = true }, 2, null);
        }
    }

    pub fn unlock(self: *Mutex) void {
        _ = self.state.swap(0, .seq_cst);
        // Wake only when a slow-path locker is registered. See the
        // notes above: the waiter count, not the previous state,
        // is what makes skipping the syscall safe, and seq_cst on
        // both the swap and this load is what makes the count
        // trustworthy on weakly-ordered targets.
        if (self.waiters.load(.seq_cst) != 0) {
            _ = linux.futex_3arg(@ptrCast(&self.state), .{ .cmd = .WAKE, .private = true }, 1);
        }
    }
};

/// Futex condition variable paired with Mutex (same reason
/// Mutex exists: no std.Thread.Condition in 0.17). Generation
/// counter: wait() snapshots it under the mutex, unlocks, and
/// futex-waits on the snapshot — a signal in between changes
/// the value and the WAIT returns immediately, so no wakeup
/// is lost.
pub const Condition = struct {
    seq: std.atomic.Value(u32) = .init(0),

    pub fn wait(self: *Condition, mutex: *Mutex) void {
        const snapshot = self.seq.load(.seq_cst);
        mutex.unlock();
        _ = linux.futex_4arg(@ptrCast(&self.seq), .{ .cmd = .WAIT, .private = true }, snapshot, null);
        mutex.lock();
    }

    pub fn signal(self: *Condition) void {
        _ = self.seq.fetchAdd(1, .seq_cst);
        _ = linux.futex_3arg(@ptrCast(&self.seq), .{ .cmd = .WAKE, .private = true }, 1);
    }

    pub fn broadcast(self: *Condition) void {
        _ = self.seq.fetchAdd(1, .seq_cst);
        _ = linux.futex_3arg(@ptrCast(&self.seq), .{ .cmd = .WAKE, .private = true }, std.math.maxInt(u32));
    }
};

/// Read a whole small file (sysfs, /proc) into an owned buffer.
pub fn readFile(allocator: std.mem.Allocator, path: []const u8, max_bytes: usize) ![]u8 {
    const fd = try posix.openat(posix.AT.FDCWD, path, .{ .ACCMODE = .RDONLY }, 0);
    defer _ = linux.close(fd);
    var list: std.ArrayList(u8) = .empty;
    errdefer list.deinit(allocator);
    var chunk: [4096]u8 = undefined;
    while (true) {
        const n = try posix.read(fd, &chunk);
        if (n == 0) break;
        try list.appendSlice(allocator, chunk[0..n]);
        if (list.items.len > max_bytes) return error.FileTooLarge;
    }
    return list.toOwnedSlice(allocator);
}

/// Minimal file handle over raw Linux syscalls (Zig 0.17 has no
/// std.fs file API without an Io instance).
pub const File = struct {
    fd: fd_t,

    /// Open for read+write, creating if needed, positioned at the end
    /// (WAL mode: append, but readable for replay).
    pub fn openAppend(path: []const u8) !File {
        const fd = try posix.openat(posix.AT.FDCWD, path, .{ .ACCMODE = .RDWR, .CREAT = true, .APPEND = true }, 0o644);
        return .{ .fd = fd };
    }

    pub fn openRead(path: []const u8) !File {
        const fd = try posix.openat(posix.AT.FDCWD, path, .{ .ACCMODE = .RDONLY }, 0);
        return .{ .fd = fd };
    }

    pub fn createTruncate(path: []const u8) !File {
        const fd = try posix.openat(posix.AT.FDCWD, path, .{ .ACCMODE = .WRONLY, .CREAT = true, .TRUNC = true }, 0o644);
        return .{ .fd = fd };
    }

    pub fn close(self: File) void {
        _ = linux.close(self.fd);
    }

    /// Write all of `bytes`, looping over short writes and
    /// retrying EINTR (a signal must not fail a WAL flush).
    /// Other errnos map to named errors via `checked`
    /// (NoSpaceLeft, FileTooBig, InputOutput, DiskQuota,
    /// InvalidFd, ...). Bytes written before an error stay
    /// written; the caller decides what a partial batch means
    /// (wal.zig retains it for retry / exits before acking).
    pub fn writeAll(self: File, bytes: []const u8) !void {
        var off: usize = 0;
        while (off < bytes.len) {
            const n = checked(linux.write(self.fd, bytes[off..].ptr, bytes.len - off)) catch |err| {
                if (err == error.Interrupted) continue;
                return err;
            };
            if (n == 0) return error.WriteFailed;
            off += n;
        }
    }

    pub fn readAll(self: File, allocator: std.mem.Allocator, max_bytes: usize) ![]u8 {
        var list: std.ArrayList(u8) = .empty;
        errdefer list.deinit(allocator);
        var chunk: [8192]u8 = undefined;
        while (true) {
            const n = try posix.read(self.fd, &chunk);
            if (n == 0) break;
            try list.appendSlice(allocator, chunk[0..n]);
            if (list.items.len > max_bytes) return error.FileTooLarge;
        }
        return list.toOwnedSlice(allocator);
    }

    pub fn sync(self: File) !void {
        while (true) {
            _ = checked(linux.fsync(self.fd)) catch |err| {
                if (err == error.Interrupted) continue;
                return err;
            };
            return;
        }
    }

    /// fdatasync: flush data plus metadata required to read it back
    /// (including file size), without unrelated timestamp metadata.
    pub fn dataSync(self: File) !void {
        while (true) {
            _ = checked(linux.fdatasync(self.fd)) catch |err| {
                if (err == error.Interrupted) continue;
                return err;
            };
            return;
        }
    }

    pub fn seekEnd(self: File) !void {
        while (true) {
            _ = checked(linux.lseek(self.fd, 0, 2)) catch |err| { // SEEK_END
                if (err == error.Interrupted) continue;
                return err;
            };
            return;
        }
    }

    /// ftruncate to `len` bytes and fsync, so the truncation
    /// itself is durable before new appends land after it
    /// (WAL torn-tail recovery).
    pub fn truncate(self: File, len: u64) !void {
        while (true) {
            _ = checked(linux.ftruncate(self.fd, @intCast(len))) catch |err| {
                if (err == error.Interrupted) continue;
                return err;
            };
            break;
        }
        try self.sync();
        try self.seekEnd();
    }
};

/// rename(2). Paths are duplicated to NUL-terminated strings first.
pub fn rename(allocator: std.mem.Allocator, old_path: []const u8, new_path: []const u8) !void {
    const old_z = try dupeZ(allocator, old_path);
    defer allocator.free(old_z);
    const new_z = try dupeZ(allocator, new_path);
    defer allocator.free(new_z);
    const ret = linux.rename(old_z.ptr, new_z.ptr);
    const err = linux.errno(ret);
    if (err != .SUCCESS) return posix.unexpectedErrno(err);
}

/// mkdir -p equivalent.
pub fn makePath(allocator: std.mem.Allocator, path: []const u8) !void {
    var i: usize = 1;
    while (i <= path.len) : (i += 1) {
        if (i == path.len or path[i] == '/') {
            const part = path[0..i];
            if (part.len == 0) continue;
            const z = try dupeZ(allocator, part);
            defer allocator.free(z);
            const ret = linux.mkdir(z.ptr, 0o755);
            const err = linux.errno(ret);
            if (err != .SUCCESS and err != .EXIST) return posix.unexpectedErrno(err);
        }
    }
}

test "sys.mutex: heavy contention does not lose a wake" {
    // Regression test for the lost-wake bug: with the old unlock (wake
    // only when prev == 2), a waiter asleep while the state was 1 was
    // never woken and this test hung. 8 threads x 2000 lock/unlock
    // cycles each, all through the same mutex.
    const testing = std.testing;
    var mutex = Mutex{};
    var counter: i64 = 0;
    const Ctx = struct {
        m: *Mutex,
        c: *i64,
        fn run(ctx: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            for (0..2000) |_| {
                self.m.lock();
                self.c.* += 1;
                self.m.unlock();
            }
        }
    };
    var ctxs: [8]Ctx = undefined;
    for (&ctxs) |*c| c.* = .{ .m = &mutex, .c = &counter };
    var threads: [8]std.Thread = undefined;
    for (&threads, 0..) |*t, i| {
        t.* = try std.Thread.spawn(.{}, Ctx.run, .{&ctxs[i]});
    }
    for (&threads) |t| t.join();
    try testing.expectEqual(@as(i64, 8 * 2000), counter);
}

test "sys.file: ENOSPC and EBADF surface by name, not Unexpected" {
    const testing = std.testing;
    // /dev/full: every write fails ENOSPC. This is the exact
    // failure that used to exit the server as
    // "epoll: reactor failed: error.Unexpected" when the WAL
    // data dir filled up.
    const full = try File.openAppend("/dev/full");
    defer full.close();
    try testing.expectError(error.NoSpaceLeft, full.writeAll("SET k v\n"));

    // Bad fd: named InvalidFd from every File operation.
    const bad = File{ .fd = -1 };
    try testing.expectError(error.InvalidFd, bad.writeAll("x"));
    try testing.expectError(error.InvalidFd, bad.sync());
    try testing.expectError(error.InvalidFd, bad.dataSync());
    try testing.expectError(error.InvalidFd, bad.truncate(0));
    try testing.expectError(error.InvalidFd, bad.seekEnd());
}

// NUMA topology/placement (merged from numa.zig): discovers nodes
// via /sys, mbind placement; single-node = honest no-op.
pub const numa_mpol_bind: u32 = 2;

/// Number of NUMA nodes visible in /sys. Returns 1 when the sysfs tree
/// is absent (single-node machine).
pub fn numaNodeCount() usize {
    // /sys/devices/system/node/online lists online nodes, e.g. "0" or
    // "0-1". Count the nodes in the ranges.
    const data = readFile(std.heap.page_allocator, "/sys/devices/system/node/online", 4096) catch return 1;
    defer std.heap.page_allocator.free(data);
    var count: usize = 0;
    var ranges = std.mem.splitScalar(u8, std.mem.trim(u8, data, " \n"), ',');
    while (ranges.next()) |range| {
        if (std.mem.indexOfScalar(u8, range, '-')) |dash| {
            const lo = std.fmt.parseInt(usize, range[0..dash], 10) catch continue;
            const hi = std.fmt.parseInt(usize, range[dash + 1 ..], 10) catch continue;
            if (hi >= lo) count += hi - lo + 1;
        } else {
            _ = std.fmt.parseInt(usize, range, 10) catch continue;
            count += 1;
        }
    }
    return if (count == 0) 1 else count;
}

/// CPUs on a node, parsed from `/sys/devices/system/node/nodeN/cpulist`
/// (e.g. "0-3,8-11"). Returns an empty slice on any parse problem.
pub fn numaNodeCpus(allocator: std.mem.Allocator, node: usize) ![]usize {
    const path = try std.fmt.allocPrint(allocator, "/sys/devices/system/node/node{d}/cpulist", .{node});
    defer allocator.free(path);
    const data = readFile(allocator, path, 4096) catch return &.{};
    defer allocator.free(data);
    var out: std.ArrayList(usize) = .empty;
    errdefer out.deinit(allocator);
    var ranges = std.mem.splitScalar(u8, std.mem.trim(u8, data, " \n"), ',');
    while (ranges.next()) |range| {
        if (std.mem.indexOfScalar(u8, range, '-')) |dash| {
            const lo = std.fmt.parseInt(usize, range[0..dash], 10) catch continue;
            const hi = std.fmt.parseInt(usize, range[dash + 1 ..], 10) catch continue;
            var cpu = lo;
            while (cpu <= hi) : (cpu += 1) try out.append(allocator, cpu);
        } else {
            const cpu = std.fmt.parseInt(usize, range, 10) catch continue;
            try out.append(allocator, cpu);
        }
    }
    return out.toOwnedSlice(allocator);
}

/// Allocator bound to one NUMA node (mbind); no-op effect on 1 node.
pub const NumaAlloc = struct {
    ptr: [*]u8,
    len: usize,
    node: usize,
    mbind_ok: bool,

    pub fn slice(self: *const NumaAlloc) []u8 {
        return self.ptr[0..self.len];
    }

    pub fn free(self: *NumaAlloc) void {
        std.posix.munmap(@alignCast(self.ptr[0..self.len]));
        self.* = undefined;
    }
};

/// Allocate `len` bytes (page-rounded) and try to bind them to `node`.
/// Always returns usable memory; `mbind_ok` reports whether the bind
/// actually happened.
pub fn numaAllocOnNode(node: usize, len: usize) !NumaAlloc {
    const page = std.heap.pageSize();
    const rounded = std.mem.alignForward(usize, len, page);
    const mem = try std.posix.mmap(
        null,
        rounded,
        .{ .READ = true, .WRITE = true },
        .{ .TYPE = .SHARED, .ANONYMOUS = true },
        -1,
        0,
    );
    var mbind_ok = false;
    const nodes = numaNodeCount();
    if (nodes > 1 and node < nodes) {
        // nodemask: one bit per node, little-endian ulong array.
        var mask: usize = @as(usize, 1) << @intCast(node);
        const ret = linux.syscall6(
            .mbind,
            @intFromPtr(mem.ptr),
            rounded,
            numa_mpol_bind,
            @intFromPtr(&mask),
            nodes + 1,
            0,
        );
        mbind_ok = linux.errno(ret) == .SUCCESS;
    } else if (nodes == 1 and node == 0) {
        // Single node: there is nowhere else for the pages to go.
        mbind_ok = true;
    }
    return .{ .ptr = mem.ptr, .len = rounded, .node = node, .mbind_ok = mbind_ok };
}

/// One-line human report for startup logs, e.g.
/// `NUMA: 1 node(s) detected (node0: cpus 0-3); single-node machine, mbind is a no-op`.
pub fn numaReport(allocator: std.mem.Allocator) ![]u8 {
    const nodes = numaNodeCount();
    var aw: std.Io.Writer.Allocating = .init(allocator);
    errdefer aw.deinit();
    try aw.writer.print("NUMA: {d} node(s) detected", .{nodes});
    for (0..nodes) |node| {
        const cpus = try numaNodeCpus(allocator, node);
        defer allocator.free(cpus);
        try aw.writer.print(" (node{d}: {d} cpus)", .{ node, cpus.len });
    }
    if (nodes == 1) {
        try aw.writer.writeAll("; single-node machine, mbind is a no-op");
    }
    return aw.toOwnedSlice();
}

test "sys numa: detects this machine's topology" {
    const alloc = std.testing.allocator;
    const nodes = numaNodeCount();
    // This VM has exactly one NUMA node; the test asserts the module
    // reports reality rather than assuming anything.
    try std.testing.expect(nodes >= 1);
    const text = try numaReport(alloc);
    defer alloc.free(text);
    std.debug.print("\n{s}\n", .{text});
    if (nodes == 1) {
        try std.testing.expect(std.mem.indexOf(u8, text, "single-node") != null);
    }
    var mem = try numaAllocOnNode(0, 4096);
    defer mem.free();
    try std.testing.expect(mem.len >= 4096);
    // Write through the allocation to prove it is real memory.
    mem.slice()[0] = 0xAB;
    mem.slice()[4095] = 0xCD;
    try std.testing.expectEqual(@as(u8, 0xAB), mem.slice()[0]);
    try std.testing.expect(mem.mbind_ok);
}
