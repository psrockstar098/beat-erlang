//! eBPF / XDP packet steering — PLANNED ONLY.
//!
//! Status: PLANNED. No fake implementation.
//!
//! There is no eBPF program, loader, or XDP hook in this file, and none
//! is claimed. The design, and the exact integration point, is:
//!
//! * Goal: steer TCP SYNs for the benchmark port straight to the right
//!   io_uring worker (or drop obvious junk) before the packet reaches
//!   the kernel socket stack, the way Erlang's `gen_tcp` cannot.
//! * Pieces needed:
//!   1. An XDP program in C (`xdp_steer.c`, compiled with clang
//!      `-target bpf`) that parses Ethernet/IP/TCP, matches the
//!      destination port, and returns `XDP_PASS` / `XDP_DROP` /
//!      `XDP_REDIRECT` into a cpumap keyed by a hash of the 4-tuple.
//!   2. A loader in Zig using libbpf (`bpf_object__open_file`,
//!      `bpf_object__load`, `bpf_program__attach_xdp`) via @cImport,
//!      plus a pinned cpumap the server updates as workers change.
//!   3. Privileges: loading XDP needs CAP_SYS_ADMIN / CAP_BPF and a
//!      real NIC with an XDP-capable driver. This VM has neither a
//!      usable NIC nor those capabilities in the agent's context, so
//!      even a finished loader could not be proven here.
//! * What exists today instead: the io_uring accept loop in uring.zig
//!   and the threaded accept loop in net.zig — both kernel-stack
//!   paths, both real and tested.
//!
//! `status()` and `plan()` are the whole public surface. When the
//! loader lands, it should live in `ebpf.zig` behind the same
//! build-option probe pattern used by `lsm.zig` / `dpdk.zig`
//! (`have_libbpf`).

const std = @import("std");

pub const status_text = "eBPF/XDP: PLANNED — no program or loader; needs CAP_BPF + an XDP-capable NIC, neither available on this VM";

pub fn status() []const u8 {
    return status_text;
}

/// The design doc as a string, for STATUS.md generation / logs.
pub fn plan() []const u8 {
    return "XDP program (clang -target bpf) matches the benchmark TCP port, " ++
        "redirects via cpumap by 4-tuple hash; libbpf loader attaches it; " ++
        "requires CAP_BPF and a real NIC. Until then the kernel stack paths (uring.zig/net.zig) serve traffic.";
}

test "ebpf: status is honest" {
    const testing = std.testing;
    try testing.expect(std.mem.indexOf(u8, status(), "PLANNED") != null);
    try testing.expect(plan().len > 0);
}
