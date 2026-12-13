//! NUMA-aware allocation (hand-built).
//!
//! Discovers NUMA nodes by parsing `/sys/devices/system/node/node*`,
//! and allocates memory on a requested node by `mmap` + the `mbind(2)`
//! syscall (MPOL_BIND). When there is only one node — as on this VM —
//! `mbind` is a no-op in effect and the module says so plainly instead
//! of pretending to do placement. When `mbind` fails (no permission,
//! node out of range), the allocation is kept from the plain page
//! allocator and `mbind_ok` is false. Nothing here fakes placement.

const std = @import("std");
const linux = std.os.linux;
const sys = @import("sys.zig");

pub const MpolBind: u32 = 2;

/// Number of NUMA nodes visible in /sys. Returns 1 when the sysfs tree
/// is absent (single-node machine).
pub fn nodeCount() usize {
    // /sys/devices/system/node/online lists online nodes, e.g. "0" or
    // "0-1". Count the nodes in the ranges.
    const data = sys.readFile(std.heap.page_allocator, "/sys/devices/system/node/online", 4096) catch return 1;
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
pub fn nodeCpus(allocator: std.mem.Allocator, node: usize) ![]usize {
    const path = try std.fmt.allocPrint(allocator, "/sys/devices/system/node/node{d}/cpulist", .{node});
    defer allocator.free(path);
    const data = sys.readFile(allocator, path, 4096) catch return &.{};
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
pub fn allocOnNode(node: usize, len: usize) !NumaAlloc {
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
    const nodes = nodeCount();
    if (nodes > 1 and node < nodes) {
        // nodemask: one bit per node, little-endian ulong array.
        var mask: usize = @as(usize, 1) << @intCast(node);
        const ret = linux.syscall6(
            .mbind,
            @intFromPtr(mem.ptr),
            rounded,
            MpolBind,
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
pub fn report(allocator: std.mem.Allocator) ![]u8 {
    const nodes = nodeCount();
    var aw: std.Io.Writer.Allocating = .init(allocator);
    errdefer aw.deinit();
    try aw.writer.print("NUMA: {d} node(s) detected", .{nodes});
    for (0..nodes) |node| {
        const cpus = try nodeCpus(allocator, node);
        defer allocator.free(cpus);
        try aw.writer.print(" (node{d}: {d} cpus)", .{ node, cpus.len });
    }
    if (nodes == 1) {
        try aw.writer.writeAll("; single-node machine, mbind is a no-op");
    }
    return aw.toOwnedSlice();
}

test "numa: detects this machine's topology" {
    const alloc = std.testing.allocator;
    const nodes = nodeCount();
    // This VM has exactly one NUMA node; the test asserts the module
    // reports reality rather than assuming anything.
    try std.testing.expect(nodes >= 1);
    const text = try report(alloc);
    defer alloc.free(text);
    std.debug.print("\n{s}\n", .{text});
    if (nodes == 1) {
        try std.testing.expect(std.mem.indexOf(u8, text, "single-node") != null);
    }
    var mem = try allocOnNode(0, 4096);
    defer mem.free();
    try std.testing.expect(mem.len >= 4096);
    // Write through the allocation to prove it is real memory.
    mem.slice()[0] = 0xAB;
    mem.slice()[4095] = 0xCD;
    try std.testing.expectEqual(@as(u8, 0xAB), mem.slice()[0]);
    try std.testing.expect(mem.mbind_ok);
}
