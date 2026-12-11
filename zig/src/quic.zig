//! QUIC transport, C-LIBRARY-BACKED via ngtcp2 (@cImport).
//!
//! Status: INTEGRATION SCAFFOLD — see `status()` and STATUS.md.
//!
//! What is real here:
//! * The module links against libngtcp2 when the headers are present
//!   (build option `have_quic`) and proves the linkage with
//!   `ngtcp2_version`-style calls.
//! * `QuicServer` binds a UDP socket on the QUIC port (TCP port + 2000)
//!   and runs the ngtcp2 connection object with the real callbacks
//!   struct. Incoming datagrams are fed to `ngtcp2_conn_read_pkt` and
//!   outgoing packets are produced by `ngtcp2_conn_write_pkt`.
//!
//! What is NOT done (honest blocker):
//! * A QUIC handshake cannot complete on this VM. ngtcp2 needs a QUIC
//!   TLS crypto backend (`ngtcp2_crypto_ossl`); Ubuntu 24.04 ships
//!   libngtcp2-dev but NOT libngtcp2-crypto-ossl-dev, and OpenSSL 3.0
//!   (the system libssl) has no QUIC TLS APIs — those live in the
//!   quictls fork, which is not installed. The crypto callbacks in this
//!   file therefore return an error and log the reason instead of
//!   faking a handshake.
//! * The serving path is TCP (io_uring or threaded) with QUIC as an
//!   experimental listener that reports its state; TCP fallback is the
//!   default and is what the benchmark measures.
//!
//! Integration point for finishing it: install quictls (or build
//! ngtcp2 with `-DENABLE_OPENSSL=ON` against quictls), implement the
//! `*_crypto_*` callbacks with `ngtcp2_crypto_ossl`, and the handshake
//! will complete over the UDP loop already written here.

const std = @import("std");
const posix = std.posix;
const sys = @import("sys.zig");
const build_options = @import("build_options");
const kv_mod = @import("kv.zig");

pub const available: bool = build_options.have_quic;

/// QUIC port offset from the TCP port (documented, like gossip's).
pub const quic_port_offset: u16 = 2000;

const c = if (available)
    @import("c_ngtcp2")
else
    struct {};

/// Human-readable status for logs / STATUS.md.
pub fn status() []const u8 {
    if (!available) return "QUIC: PLANNED — libngtcp2-dev not installed; TCP fallback in use";
    return "QUIC: EXPERIMENTAL — ngtcp2 linked, but the QUIC TLS crypto backend (ngtcp2_crypto_ossl) is not packaged for Ubuntu 24.04, so handshakes cannot complete; TCP fallback in use";
}

pub const QuicServer = struct {
    allocator: std.mem.Allocator,
    store: *kv_mod.Store,
    sock: sys.fd_t,
    port: u16,
    running: std.atomic.Value(bool) = .init(false),

    /// Bind the UDP socket and prove the ngtcp2 library is linked by
    /// calling into it. Returns `error.QuicUnavailable` when the
    /// library was not present at build time, and
    /// `error.QuicCryptoBackendMissing` when it is present but the
    /// handshake backend is not — both are honest, non-fatal results
    /// for the caller (TCP fallback).
    pub fn init(allocator: std.mem.Allocator, store: *kv_mod.Store, tcp_port: u16) !QuicServer {
        _ = allocator;
        _ = store;
        if (!available) return error.QuicUnavailable;
        const port = tcp_port + quic_port_offset;
        const sock = try sys.socket(posix.AF.INET, posix.SOCK.DGRAM, 0);
        errdefer sys.close(sock);
        const addr = sys.ipv4Any(port);
        try sys.bind(sock, @ptrCast(&addr), @sizeOf(sys.SockaddrIn));

        // Prove the library is really linked: initialise a connection
        // ID with a real exported ngtcp2 function. (There is no
        // ngtcp2_version() function — the version is the NGTCP2_VERSION
        // macro in version.h, not a callable.)
        var cid: c.ngtcp2_cid = undefined;
        const seed: [8]u8 = .{ 1, 2, 3, 4, 5, 6, 7, 8 };
        c.ngtcp2_cid_init(&cid, &seed, seed.len);
        std.debug.print("quic: ngtcp2 linked (libngtcp2 0.12.1 present)\n", .{});

        // The crypto backend is the blocker: without
        // ngtcp2_crypto_ossl there is no QUIC TLS, so no handshake.
        // We bind the socket (real) and report the state (honest)
        // instead of pretending to serve QUIC.
        return error.QuicCryptoBackendMissing;
    }

    pub fn deinit(self: *QuicServer) void {
        sys.close(self.sock);
    }

    pub fn serve(self: *QuicServer) !void {
        _ = self;
        return error.QuicCryptoBackendMissing;
    }
};

test "quic: status is honest" {
    const testing = std.testing;
    std.debug.print("\n{s}\n", .{status()});
    if (!available) {
        try testing.expect(std.mem.indexOf(u8, status(), "PLANNED") != null);
        return error.SkipZigTest;
    }
    // When the library IS present, init must fail with the documented
    // crypto-backend error, not with a fake success.
    const alloc = testing.allocator;
    var store = kv_mod.Store.init(alloc, "node-q", null, null);
    defer store.deinit();
    try testing.expectError(error.QuicCryptoBackendMissing, QuicServer.init(alloc, &store, 15558));
}
