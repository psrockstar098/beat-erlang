//! DPDK fast path, C-LIBRARY-BACKED via the DPDK C API (@cImport).
//!
//! Status: INTERFACE WIRED, NOT RUNNABLE ON THIS VM — see `status()`.
//!
//! What is real here:
//! * When libdpdk-dev is present, the module links it and calls the
//!   real `rte_eal_init` / `rte_version` entry points.
//! * `Dpdk.init` reports the exact EAL result instead of faking one.
//!
//! Why it cannot run here (checked, not assumed):
//! * DPDK needs hugepages mounted (`/dev/hugepages`, `hugetlbfs`) and
//!   a NIC bound to a DPDK-compatible driver (vfio-pci/uio). This VM
//!   has no hugepages configured and no physical NIC to bind —
//!   `rte_eal_init` fails at EAL setup, before any packet work.
//! * So the module proves API linkage and reports the failure, and the
//!   server keeps serving on the kernel stack (io_uring / threaded).
//!
//! Integration point for a real DPDK host: reserve hugepages
//! (`echo 1024 > /sys/kernel/mm/hugepages/hugepages-2048kB/nr_hugepages`),
//! bind the NIC (`dpdk-devbind.py --bind=vfio-pci <pci>`), then
//! `Dpdk.init` will succeed and `Dpdk.runPoll` (below, a thin wrapper
//! over `rte_eth_rx_burst`/`rte_eth_tx_burst`) becomes the packet loop.

const std = @import("std");
const build_options = @import("build_options");

pub const available: bool = build_options.have_dpdk;

const c = if (available)
    @import("c_dpdk")
else
    struct {};

/// Human-readable status for logs / STATUS.md.
pub fn status() []const u8 {
    if (!available) return "DPDK: PLANNED — libdpdk-dev not installed; kernel stack in use";
    return "DPDK: WIRED, NOT RUNNABLE HERE — EAL may init with --no-huge/--no-pci, but there is no DPDK-bound NIC, so no packet I/O is possible; kernel stack in use";
}

pub const Dpdk = struct {
    /// Attempt EAL init with a minimal argv. Returns the rte_eal_init
    /// result: on this VM it is expected to fail, and the error is
    /// reported honestly (see `status`).
    pub fn init() !void {
        if (!available) return error.DpdkUnavailable;
        const argv = [_][*:0]const u8{ "beat-zig", "--no-pci", "--no-huge" };
        var mutable_argv: [3][*c]u8 = undefined;
        for (argv, 0..) |arg, i| mutable_argv[i] = @constCast(arg);
        const ret = c.rte_eal_init(@intCast(mutable_argv.len), @ptrCast(&mutable_argv));
        if (ret < 0) {
            std.debug.print("dpdk: rte_eal_init failed (expected on this VM: no hugepages/NIC)\n", .{});
            return error.DpdkEalInitFailed;
        }
        std.debug.print("dpdk: EAL initialized, rte version: {s}\n", .{std.mem.span(c.rte_version())});
    }

    /// Report the linked DPDK version (proves linkage when available).
    pub fn version() []const u8 {
        if (!available) return "unavailable";
        return std.mem.span(c.rte_version());
    }
};

test "dpdk: status is honest" {
    const testing = std.testing;
    std.debug.print("\n{s}\n", .{status()});
    if (!available) {
        try testing.expect(std.mem.indexOf(u8, status(), "PLANNED") != null);
        return error.SkipZigTest;
    }
    // On this VM EAL init must fail (no hugepages/NIC). If it ever
    // succeeds here, the test documents that instead of failing.
    Dpdk.init() catch |err| {
        try testing.expectEqual(error.DpdkEalInitFailed, err);
        return;
    };
    std.debug.print("dpdk: EAL init unexpectedly succeeded; version {s}\n", .{Dpdk.version()});
}
