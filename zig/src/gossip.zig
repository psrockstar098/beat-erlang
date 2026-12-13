//! UDP SWIM-lite gossip (hand-built).
//!
//! Membership + failure detection + replication in one UDP protocol:
//! * `PING <from> <seq> <gossip_port>` /
//!   `ACK <from> <seq> <gossip_port>` — liveness probes.
//!   No ACK within 3s -> suspect; within 8s -> dead.
//! * `OP <from> <gossip_port> <wal-payload>` — a replicated mutation
//!   (SET/DEL/INCR/NEGCR/ADDSET/REMSET/EXPIREAT). Applied through
//!   `Store.applyReplicated`, so it is WAL-logged here.
//! * `SYNC_REQ <from> <gossip_port>` — anti-entropy: the peer
//!   answers with its full state as a burst of `OP` messages (plain
//!   values as SET, counters as absolute-value INCR, set members as
//!   ADDSET). Lossy UDP is fine: the next SYNC round repairs it.
//!
//! Every message advertises the sender's gossip port. That is the
//! peer identity used for liveness matching (source IP + advertised
//! port) and for reply destinations (ACK, SYNC state), because
//! under the TCP fallback the source port is ephemeral: matching
//! by IP alone marked every same-IP peer alive, and replying to
//! the source address sent anti-entropy state to a dead ephemeral
//! port. Pre-port-format messages are still accepted: liveness
//! then requires an exact source-address match (UDP only) and
//! replies go to the source address, as before.
//!
//! Gossip port is TCP port + 1000 (documented, so `--peers` only needs
//! TCP addresses). IPv4 only in v1.
//!
//! Sender check: OP / SYNC_REQ / PING are acted on ONLY when the
//! sender matches a configured peer — source IP + advertised
//! gossip port, or (old format, UDP only) the exact source
//! address. Anything else is dropped silently: an unauthenticated
//! OP would otherwise be a remote write into the store + WAL, and
//! an unauthenticated SYNC_REQ a full-state dump to an arbitrary
//! address. This is an allowlist, not authentication — UDP source
//! addresses can be spoofed and the advertised port is a claim —
//! so gossip still belongs on a private network/VPN (see
//! docs/security.md). With no peers configured gossip is never
//! started (main.zig), and handleMessage drops everything anyway
//! because no sender can match an empty peer table.
//!
//! TCP FALLBACK (this VM blocks UDP): the sandbox this code was built on
//! returns EPERM for *every* UDP sendto — even to 127.0.0.1, even to the
//! socket's own port (verified 2026-12-11).
//! So `sendToAddr` tries UDP first and, on failure, opens a short TCP
//! connection to the peer's gossip port carrying the same datagram
//! (newline-framed). A TCP listener runs on the same gossip port number
//! (UDP and TCP can share a port number). On a normal host UDP works and
//! the TCP path is never used; on this VM the TCP path is what makes
//! replication actually happen. The protocol bytes are identical either
//! way; the advertised gossip port in every message (above) is what
//! identifies the sender and routes replies on both transports.

const std = @import("std");
const posix = std.posix;
const sys = @import("sys.zig");
const kv_mod = @import("kv.zig");
const protocol_v2 = @import("protocol_v2.zig");

pub const gossip_port_offset: u16 = 1000;
pub const suspect_timeout_ms: i64 = 3000;
pub const dead_timeout_ms: i64 = 8000;

pub const PeerStatus = enum { alive, suspect, dead };

pub const Peer = struct {
    host: []const u8,
    tcp_port: u16,
    addr: sys.SockaddrIn,
    status: PeerStatus = .alive,
    last_ack_ms: i64 = 0,
    last_seen_ms: i64 = 0,
};

/// SWIM-lite membership + replication over UDP; see module doc
/// for suspect/dead timings and the replication contract.
pub const Gossip = struct {
    allocator: std.mem.Allocator,
    node_id: []const u8,
    store: *kv_mod.Store,
    gossip_port: u16,
    sock: sys.fd_t,
    tcp_listener: sys.fd_t = -1,
    /// Peer table in struct-of-arrays layout (std.MultiArrayList):
    /// the failure-detection tick scans only the last_seen/status
    /// columns, and replication scans only status/addr, without
    /// pulling host strings into cache.
    peers: std.MultiArrayList(Peer),
    /// std.Io handle (Threaded in main) for Batch/Group fan-out.
    /// Null in unit tests that do not provide one: sequential sends.
    io: ?std.Io = null,
    mutex: sys.Mutex = .{},
    running: std.atomic.Value(bool) = .init(false),
    recv_thread: ?std.Thread = null,
    tick_thread: ?std.Thread = null,
    tcp_thread: ?std.Thread = null,
    /// In-flight TCP connection handler threads (for a clean stop()).
    /// Incremented by the accept loop before spawning, so stop()
    /// can never observe zero while a handler is starting.
    tcp_conns: std.atomic.Value(u32) = .init(0),
    /// Live TCP fds (inbound handlers and outbound fallback sends),
    /// guarded by `mutex`. stop() shutdown()s every one so threads
    /// blocked in recv/connect/send wake up and exit before the
    /// Gossip struct is destroyed — the old bounded 2s wait could
    /// destroy it under a still-running handler (use-after-free).
    tcp_fds: std.ArrayList(sys.fd_t) = .empty,
    /// True once a UDP send has failed: UDP is blocked on this host, so
    /// skip the doomed UDP attempt and go straight to TCP.
    udp_blocked: std.atomic.Value(bool) = .init(false),
    seq: std.atomic.Value(u64) = .init(0),
    ops_received: std.atomic.Value(u64) = .init(0),
    /// Bounded PUBB dedupe ring: hashes of (origin, seq, epoch,
    /// channel). Guarded by `mutex`. At-most-once forwarding;
    /// a hash collision drops one publish (documented limit).
    pub_seen: [4096]u64 = std.mem.zeroes([4096]u64),
    pub_seen_pos: usize = 0,

    /// `peers` are "host:tcp_port" strings. The UDP address used for a
    /// peer is host:(tcp_port + 1000).
    pub fn start(
        allocator: std.mem.Allocator,
        node_id: []const u8,
        store: *kv_mod.Store,
        tcp_port: u16,
        peer_specs: []const []const u8,
        io: ?std.Io,
    ) !*Gossip {
        // Checked: tcp_port > 64535 would wrap the u16 (panic in
        // Debug, silently wrong port in ReleaseFast) and gossip
        // would bind/advertise a port no peer computes.
        const gossip_port = std.math.add(u16, tcp_port, gossip_port_offset) catch
            return error.GossipPortOverflow;
        const sock = try sys.socket(posix.AF.INET, posix.SOCK.DGRAM, 0);
        // Disarmed once stop() owns teardown (it closes the sock);
        // leaving it armed would double-close on spawn failure.
        var sock_cleanup_armed = true;
        errdefer if (sock_cleanup_armed) sys.close(sock);
        _ = posix.setsockopt(sock, posix.SOL.SOCKET, posix.SO.REUSEADDR, &std.mem.toBytes(@as(c_int, 1))) catch {};
        const addr = sys.ipv4Any(gossip_port);
        try sys.bind(sock, @ptrCast(&addr), @sizeOf(sys.SockaddrIn));

        const self = try allocator.create(Gossip);
        self.* = .{
            .allocator = allocator,
            .node_id = node_id,
            .store = store,
            .gossip_port = gossip_port,
            .sock = sock,
            .peers = .empty,
            .io = io,
        };
        var cleanup_armed = true;
        errdefer if (cleanup_armed) {
            for (self.peers.items(.host)) |host| self.allocator.free(host);
            self.peers.deinit(self.allocator);
            allocator.destroy(self);
        };
        for (peer_specs) |spec| {
            const peer = try parsePeer(allocator, spec);
            self.peers.append(self.allocator, peer) catch |err| {
                allocator.free(peer.host);
                return err;
            };
        }
        self.running.store(true, .release);
        // TCP listener on the SAME port number (UDP and TCP namespaces
        // are independent, so this does not clash with the UDP bind).
        // Best effort: if it fails, UDP-only gossip continues.
        if (sys.socket(posix.AF.INET, posix.SOCK.STREAM, 0)) |listener| {
            self.tcp_listener = listener;
            _ = posix.setsockopt(listener, posix.SOL.SOCKET, posix.SO.REUSEADDR, &std.mem.toBytes(@as(c_int, 1))) catch {};
            if (sys.bind(listener, @ptrCast(&addr), @sizeOf(sys.SockaddrIn))) {
                if (sys.listen(listener, 16)) {
                    self.tcp_thread = std.Thread.spawn(.{}, tcpLoop, .{self}) catch null;
                } else |_| {}
            } else |_| {}
            if (self.tcp_thread == null) {
                sys.close(listener);
                self.tcp_listener = -1;
            }
        } else |_| {}
        // From here a failure must tear down through stop(): the
        // TCP accept thread may already be running against `self`,
        // so the plain errdefer destroy above would be a UAF.
        cleanup_armed = false;
        sock_cleanup_armed = false;
        self.recv_thread = std.Thread.spawn(.{}, recvLoop, .{self}) catch |err| {
            self.stop();
            return err;
        };
        self.tick_thread = std.Thread.spawn(.{}, tickLoop, .{self}) catch |err| {
            self.stop();
            return err;
        };
        return self;
    }

    /// shutdown() every registered TCP fd. Holding `mutex` across
    /// the shutdowns prevents a handler from unregistering+closing
    /// (and the fd being reused) between listing and shutdown.
    fn shutdownTcpFds(self: *Gossip) void {
        self.mutex.lock();
        defer self.mutex.unlock();
        for (self.tcp_fds.items) |fd| {
            sys.shutdown(fd, .rdwr) catch {};
        }
    }

    pub fn stop(self: *Gossip) void {
        self.running.store(false, .release);
        // shutdown() wakes the threads blocked in accept()/recvfrom();
        // close() alone does NOT wake them on Linux, so joining would
        // hang forever. But close() must come AFTER the join, not
        // before: closing first frees the fd number for reuse while
        // the accept/recv thread may not have entered its syscall
        // yet (it passed the `running` check, then got descheduled)
        // — it would then accept()/recvfrom() on whatever unrelated
        // socket or file reused the number, stealing a connection
        // or datagram meant for someone else. shutdown-then-join-
        // then-close keeps the number owned until no thread can
        // touch it again.
        if (self.tcp_listener >= 0) {
            sys.shutdown(self.tcp_listener, .rdwr) catch {};
        }
        if (self.tcp_thread) |t| t.join();
        if (self.tcp_listener >= 0) {
            sys.close(self.tcp_listener);
            self.tcp_listener = -1;
        }
        sys.shutdown(self.sock, .rdwr) catch {};
        // Wake threads blocked on TCP fds (handlers in recv, the
        // tick thread or a handler in a fallback connect/send)
        // BEFORE joining: joining first could hang on a connect to
        // a dead peer. The old bounded 2s wait then destroyed
        // `self` under a handler whose peer held the connection
        // open — a use-after-free.
        self.shutdownTcpFds();
        if (self.recv_thread) |t| t.join();
        if (self.tick_thread) |t| t.join();
        // Wait for handlers to actually exit, re-sweeping: a
        // handler may register a fresh outbound fd (SYNC reply)
        // after the first sweep. Shutdown makes recv/connect/send
        // return and socket timeouts bound the rest, so this
        // terminates; a handler mid-message finishes that message
        // first (store/WAL work is bounded).
        while (self.tcp_conns.load(.acquire) > 0) {
            self.shutdownTcpFds();
            sys.sleepNs(1 * std.time.ns_per_ms);
        }
        // Only now close the UDP sock: recv/tick threads and TCP
        // handlers all send on it (ACK, PING, SYNC replies), so it
        // must stay open — and its number un-reused — until every
        // one of them has exited.
        sys.close(self.sock);
        self.tcp_fds.deinit(self.allocator);
        for (self.peers.items(.host)) |host| self.allocator.free(host);
        self.peers.deinit(self.allocator);
        self.allocator.destroy(self);
    }

    fn parsePeer(allocator: std.mem.Allocator, spec: []const u8) !Peer {
        const colon = std.mem.lastIndexOfScalar(u8, spec, ':') orelse return error.BadPeerSpec;
        const host = spec[0..colon];
        const tcp_port = std.fmt.parseInt(u16, spec[colon + 1 ..], 10) catch return error.BadPeerSpec;
        // Same checked offset as start(): a peer spec above 64535
        // has no representable gossip port; reject the spec
        // instead of wrapping to a wrong peer address.
        const gossip_port = std.math.add(u16, tcp_port, gossip_port_offset) catch
            return error.BadPeerSpec;
        const ip = resolveIpv4(host) orelse return error.BadPeerHost;
        const now = sys.milliNow();
        return .{
            .host = try allocator.dupe(u8, host),
            .tcp_port = tcp_port,
            .addr = .{
                .family = posix.AF.INET,
                .port = std.mem.nativeToBig(u16, gossip_port),
                .addr = ip,
                .zero = .{ 0, 0, 0, 0, 0, 0, 0, 0 },
            },
            .last_ack_ms = now,
            .last_seen_ms = now,
        };
    }

    /// Send one datagram to an address: UDP first, TCP fallback when
    /// UDP is blocked (see the module doc). The bytes are identical on
    /// both transports; the TCP side is newline-framed.
    fn sendToAddr(self: *Gossip, addr: *const sys.SockaddrIn, data: []const u8) void {
        if (!self.udp_blocked.load(.acquire)) {
            _ = sys.sendto(self.sock, data, 0, @ptrCast(addr), @sizeOf(sys.SockaddrIn)) catch |err| {
                // Remember the failure: every later send would fail the
                // same way, so skip the doomed syscall next time.
                if (err == error.PermissionDenied or err == error.Unexpected) {
                    self.udp_blocked.store(true, .release);
                }
                self.sendTcp(addr, data);
                return;
            };
            return;
        }
        self.sendTcp(addr, data);
    }

    fn registerFd(self: *Gossip, fd: sys.fd_t) void {
        self.mutex.lock();
        defer self.mutex.unlock();
        self.tcp_fds.append(self.allocator, fd) catch {};
    }

    fn unregisterFd(self: *Gossip, fd: sys.fd_t) void {
        self.mutex.lock();
        defer self.mutex.unlock();
        for (self.tcp_fds.items, 0..) |registered, i| {
            if (registered == fd) {
                _ = self.tcp_fds.swapRemove(i);
                break;
            }
        }
    }

    /// Bound blocking recv/send on a gossip TCP fd so a silent or
    /// stuck peer cannot pin a handler (or stop()) forever.
    fn setTcpTimeouts(fd: sys.fd_t) void {
        const tv = posix.timeval{ .sec = 5, .usec = 0 };
        _ = posix.setsockopt(fd, posix.SOL.SOCKET, posix.SO.RCVTIMEO, std.mem.asBytes(&tv)) catch {};
        _ = posix.setsockopt(fd, posix.SOL.SOCKET, posix.SO.SNDTIMEO, std.mem.asBytes(&tv)) catch {};
    }

    /// Open a TCP connection to a peer gossip port, registered so
    /// stop() can shutdown() a connect/send blocked on a dead
    /// peer. Caller owns the fd and must unregisterFd + close it
    /// (unregister first, so stop() never shutdown()s a reused fd).
    fn connectTcp(self: *Gossip, addr: *const sys.SockaddrIn) ?sys.fd_t {
        const fd = sys.socket(posix.AF.INET, posix.SOCK.STREAM, 0) catch return null;
        self.registerFd(fd);
        setTcpTimeouts(fd);
        sys.connect(fd, @ptrCast(addr), @sizeOf(sys.SockaddrIn)) catch {
            self.unregisterFd(fd);
            sys.close(fd);
            return null;
        };
        return fd;
    }

    /// One short TCP connection carrying a single gossip datagram.
    fn sendTcp(self: *Gossip, addr: *const sys.SockaddrIn, data: []const u8) void {
        const fd = self.connectTcp(addr) orelse return;
        defer {
            self.unregisterFd(fd);
            sys.close(fd);
        }
        // sendAll, not a single send: a short write silently
        // truncated the datagram, and flags=0 meant a peer that
        // closed early raised SIGPIPE and killed the whole server
        // (nothing here ignores SIGPIPE). sendAll loops over short
        // writes with MSG.NOSIGNAL.
        sys.sendAll(fd, data) catch return;
        sys.sendAll(fd, "\n") catch {};
    }

    /// Broadcast a replicated mutation to every peer.
    ///
    /// Fan-out uses `std.Io.Batch` of `Operation.net_send` when an Io
    /// handle is available and UDP is not blocked: all peer datagrams
    /// are submitted together instead of one blocking sendto at a
    /// time. Any batch failure falls back to the sequential
    /// UDP-then-TCP path, so replication semantics do not change.
    pub fn replicate(self: *Gossip, op_payload: []const u8) void {
        // Binary OPB payload (protocol v2): length-framed OPB
        // over TCP only — payloads may contain newlines/NULs and
        // exceed datagram size. `OPB <from> <port> <len>\n<payload>`.
        if (op_payload.len > 0 and op_payload[0] < 0x20) {
            const header = std.fmt.allocPrint(
                self.allocator,
                "OPB {s} {d} {d}\n",
                .{ self.node_id, self.gossip_port, op_payload.len },
            ) catch return;
            defer self.allocator.free(header);
            const msg = std.mem.concat(self.allocator, u8, &.{ header, op_payload }) catch return;
            defer self.allocator.free(msg);
            var addrs: std.ArrayList(sys.SockaddrIn) = .empty;
            defer addrs.deinit(self.allocator);
            self.mutex.lock();
            const statuses = self.peers.items(.status);
            const peer_addrs = self.peers.items(.addr);
            for (statuses, peer_addrs) |status, addr| {
                if (status != .dead) addrs.append(self.allocator, addr) catch break;
            }
            self.mutex.unlock();
            for (addrs.items) |*addr| self.sendTcp(addr, msg);
            return;
        }
        // Stack fast path; a SET with a 4096-byte value takes
        // the heap path. Legitimate payloads are bounded by
        // Store.validateReplicatedPayload's cap.
        var buf: [2048]u8 = undefined;
        var heap_msg: ?[]u8 = null;
        defer if (heap_msg) |m| self.allocator.free(m);
        const msg = std.fmt.bufPrint(&buf, "OP {s} {d} {s}", .{ self.node_id, self.gossip_port, op_payload }) catch blk: {
            heap_msg = std.fmt.allocPrint(self.allocator, "OP {s} {d} {s}", .{ self.node_id, self.gossip_port, op_payload }) catch {
                std.debug.print("gossip: replicate payload of {d}B dropped (OOM)\n", .{op_payload.len});
                return;
            };
            break :blk heap_msg.?;
        };
        // Snapshot the (live) peer addresses under the lock, then send
        // outside it: the TCP fallback does a blocking connect, and a
        // dead remote peer must not stall the store while holding it.
        var addrs: std.ArrayList(sys.SockaddrIn) = .empty;
        defer addrs.deinit(self.allocator);
        self.mutex.lock();
        const statuses = self.peers.items(.status);
        const peer_addrs = self.peers.items(.addr);
        for (statuses, peer_addrs) |status, addr| {
            if (status != .dead) addrs.append(self.allocator, addr) catch break;
        }
        self.mutex.unlock();
        if (addrs.items.len == 0) return;

        if (self.io) |io| {
            if (!self.udp_blocked.load(.acquire) and
                self.replicateBatch(io, addrs.items, msg))
            {
                return;
            }
        }
        for (addrs.items) |*addr| self.sendToAddr(addr, msg);
    }

    fn livePeerAddrs(self: *Gossip, out: *std.ArrayList(sys.SockaddrIn)) void {
        self.mutex.lock();
        defer self.mutex.unlock();
        for (self.peers.items(.status), self.peers.items(.addr)) |status, addr| {
            if (status != .dead) out.append(self.allocator, addr) catch break;
        }
    }

    /// Cross-node PUBLISH forwarding (Store publish hook).
    /// Wire: `PUBB <origin> <gossip_port> <len>\n<payload>`,
    /// payload = seq u64le, epoch u64le, chan_len u16le,
    /// channel, message. TCP only (binary-safe, may exceed a
    /// datagram). At-most-once: no ack, no retry, peers never
    /// re-forward.
    pub fn publishForward(self: *Gossip, channel: []const u8, msg: []const u8, seq: u64, epoch: u64) void {
        if (channel.len == 0 or channel.len > 1024) return;
        if (msg.len > 256 * 1024) return;
        const payload_len = 8 + 8 + 2 + channel.len + msg.len;
        const header = std.fmt.allocPrint(
            self.allocator,
            "PUBB {s} {d} {d}\n",
            .{ self.node_id, self.gossip_port, payload_len },
        ) catch return;
        defer self.allocator.free(header);
        const frame = self.allocator.alloc(u8, header.len + payload_len) catch return;
        defer self.allocator.free(frame);
        @memcpy(frame[0..header.len], header);
        var p = frame[header.len..];
        std.mem.writeInt(u64, p[0..8], seq, .little);
        std.mem.writeInt(u64, p[8..16], epoch, .little);
        std.mem.writeInt(u16, p[16..18], @intCast(channel.len), .little);
        @memcpy(p[18..][0..channel.len], channel);
        @memcpy(p[18 + channel.len ..][0..msg.len], msg);
        var addrs: std.ArrayList(sys.SockaddrIn) = .empty;
        defer addrs.deinit(self.allocator);
        self.livePeerAddrs(&addrs);
        for (addrs.items) |*addr| self.sendTcp(addr, frame);
    }

    /// Announce this node's exact-subscription channels (v1
    /// broker + v2 registry, text-safe only) so peers' CHANNELS
    /// can list them. Wire: `SUBS <node> <gossip_port>
    /// <chan,chan,...|->`, sorted, truncated to fit a datagram;
    /// channels past the cap are not announced (documented).
    fn announceSubs(self: *Gossip) void {
        var names: std.ArrayList([]u8) = .empty;
        defer {
            for (names.items) |name| self.allocator.free(name);
            names.deinit(self.allocator);
        }
        self.store.broker.localChannels(self.allocator, &names) catch return;
        if (protocol_v2.serverFor(self.store).channelNames(self.allocator)) |v2_names| {
            defer self.allocator.free(v2_names);
            for (v2_names) |name| {
                var dup = false;
                for (names.items) |existing| {
                    if (std.mem.eql(u8, existing, name)) dup = true;
                }
                if (dup) {
                    self.allocator.free(name);
                } else {
                    names.append(self.allocator, name) catch self.allocator.free(name);
                }
            }
        } else |_| {}
        std.mem.sort([]u8, names.items, {}, struct {
            fn lt(_: void, a: []u8, b: []u8) bool {
                return std.mem.lessThan(u8, a, b);
            }
        }.lt);
        var wire: std.ArrayList(u8) = .empty;
        defer wire.deinit(self.allocator);
        wire.appendSlice(self.allocator, "SUBS ") catch return;
        wire.appendSlice(self.allocator, self.node_id) catch return;
        var port_buf: [16]u8 = undefined;
        wire.appendSlice(self.allocator, std.fmt.bufPrint(&port_buf, " {d} ", .{self.gossip_port}) catch return) catch return;
        var wrote_any = false;
        for (names.items) |name| {
            if (!kv_mod.Store.textSafe(name)) continue;
            if (std.mem.indexOfScalar(u8, name, ',') != null) continue;
            const extra = name.len + @as(usize, if (wrote_any) 1 else 0);
            if (wire.items.len + extra > 1400) break;
            if (wrote_any) wire.append(self.allocator, ',') catch return;
            wire.appendSlice(self.allocator, name) catch return;
            wrote_any = true;
        }
        if (!wrote_any) wire.append(self.allocator, '-') catch return;
        var addrs: std.ArrayList(sys.SockaddrIn) = .empty;
        defer addrs.deinit(self.allocator);
        self.livePeerAddrs(&addrs);
        for (addrs.items) |*addr| self.sendToAddr(addr, wire.items);
    }

    /// Submit one net_send operation per peer as a single Io.Batch.
    /// Returns false when the batch could not be used, so the caller
    /// falls back to sequential sends (which also handle the
    /// UDP-blocked TCP fallback and remember it).
    fn replicateBatch(
        self: *Gossip,
        io: std.Io,
        addrs: []const sys.SockaddrIn,
        msg: []const u8,
    ) bool {
        const n = addrs.len;
        const ip_addrs = self.allocator.alloc(std.Io.net.IpAddress, n) catch return false;
        defer self.allocator.free(ip_addrs);
        const messages = self.allocator.alloc(std.Io.net.OutgoingMessage, n) catch return false;
        defer self.allocator.free(messages);
        const storage = self.allocator.alloc(std.Io.Operation.Storage, n) catch return false;
        defer self.allocator.free(storage);
        for (addrs, 0..) |addr, i| {
            ip_addrs[i] = .{ .ip4 = .{
                .bytes = @bitCast(addr.addr),
                .port = std.mem.bigToNative(u16, addr.port),
            } };
            messages[i] = .{
                .address = &ip_addrs[i],
                .data_ptr = msg.ptr,
                .data_len = msg.len,
            };
        }
        var batch: std.Io.Batch = .init(storage);
        defer batch.cancel(io);
        for (0..n) |i| {
            _ = batch.add(.{ .net_send = .{
                .socket_handle = self.sock,
                .messages = messages[i .. i + 1],
                .flags = .{},
            } });
        }
        batch.awaitAsync(io) catch return false;
        var completed: usize = 0;
        var all_ok = true;
        while (batch.next()) |completion| {
            completed += 1;
            switch (completion.result) {
                .net_send => |result| {
                    // Result is struct { ?Error, usize }.
                    if (result[0] != null) all_ok = false;
                },
                else => all_ok = false,
            }
        }
        return all_ok and completed == n;
    }

    pub fn peerStatus(self: *Gossip, tcp_port: u16) ?PeerStatus {
        self.mutex.lock();
        defer self.mutex.unlock();
        for (self.peers.items(.tcp_port), self.peers.items(.status)) |port, status| {
            if (port == tcp_port) return status;
        }
        return null;
    }

    fn recvLoop(self: *Gossip) void {
        var buf: [65535]u8 = undefined;
        while (self.running.load(.acquire)) {
            var from: sys.SockaddrIn = undefined;
            var from_len: posix.socklen_t = @sizeOf(sys.SockaddrIn);
            const n = sys.recvfrom(self.sock, &buf, 0, @ptrCast(&from), &from_len) catch {
                if (!self.running.load(.acquire)) break;
                continue;
            };
            self.handleMessage(buf[0..n], &from, false);
        }
    }

    /// Accept loop for the TCP fallback listener. One short-lived
    /// connection per datagram; each is handled on its own thread so a
    /// slow peer cannot stall the others.
    fn tcpLoop(self: *Gossip) void {
        while (self.running.load(.acquire)) {
            var from: sys.SockaddrIn = undefined;
            var from_len: posix.socklen_t = @sizeOf(sys.SockaddrIn);
            const fd = sys.accept(self.tcp_listener, @ptrCast(&from), &from_len) catch {
                if (!self.running.load(.acquire)) break;
                continue;
            };
            const Ctx = struct {
                g: *Gossip,
                fd: sys.fd_t,
                from: sys.SockaddrIn,
                fn run(ctx: *anyopaque) void {
                    const self2: *@This() = @ptrCast(@alignCast(ctx));
                    self2.g.tcpConnLoop(self2.fd, &self2.from);
                    self2.g.allocator.destroy(self2);
                }
            };
            // Count the handler before it exists so stop() cannot
            // observe zero and destroy `self` under a starting
            // thread (the old increment inside the handler raced).
            _ = self.tcp_conns.fetchAdd(1, .acq_rel);
            const ctx = self.allocator.create(Ctx) catch {
                _ = self.tcp_conns.fetchSub(1, .acq_rel);
                sys.close(fd);
                continue;
            };
            ctx.* = .{ .g = self, .fd = fd, .from = from };
            const t = std.Thread.spawn(.{}, Ctx.run, .{ctx}) catch {
                _ = self.tcp_conns.fetchSub(1, .acq_rel);
                self.allocator.destroy(ctx);
                sys.close(fd);
                continue;
            };
            t.detach();
        }
    }

    /// Read newline-framed gossip datagrams from one TCP connection.
    fn tcpConnLoop(self: *Gossip, fd: sys.fd_t, from: *const sys.SockaddrIn) void {
        // tcp_conns was incremented by the accept loop before spawn.
        self.registerFd(fd);
        setTcpTimeouts(fd);
        defer {
            self.unregisterFd(fd);
            sys.close(fd);
            _ = self.tcp_conns.fetchSub(1, .release);
        }
        // Buffered framing: text datagrams are newline-framed;
        // OPB frames are `OPB <from> <port> <len>\n<payload>`
        // with exactly len payload bytes (may contain newlines).
        var buf: std.ArrayList(u8) = .empty;
        defer buf.deinit(self.allocator);
        var chunk: [16384]u8 = undefined;
        while (self.running.load(.acquire)) {
            // Drain every complete frame already buffered.
            while (true) {
                const nl = std.mem.indexOfScalar(u8, buf.items, '\n') orelse break;
                const header = buf.items[0..nl];
                if (std.mem.startsWith(u8, header, "OPB ") or std.mem.startsWith(u8, header, "PUBB ")) {
                    var pos: usize = 0;
                    _ = nextToken(header, &pos);
                    _ = nextToken(header, &pos);
                    _ = nextToken(header, &pos);
                    const len_text = nextToken(header, &pos) orelse return;
                    const payload_len = std.fmt.parseInt(usize, len_text, 10) catch return;
                    if (payload_len > 32 * 1024 * 1024) return;
                    if (buf.items.len < nl + 1 + payload_len) break; // wait for payload
                    const frame = buf.items[0 .. nl + 1 + payload_len];
                    self.handleMessage(frame, from, true);
                    const rest = buf.items[nl + 1 + payload_len ..];
                    std.mem.copyForwards(u8, buf.items[0..rest.len], rest);
                    buf.shrinkRetainingCapacity(rest.len);
                } else {
                    if (header.len > 0) self.handleMessage(header, from, true);
                    const rest = buf.items[nl + 1 ..];
                    std.mem.copyForwards(u8, buf.items[0..rest.len], rest);
                    buf.shrinkRetainingCapacity(rest.len);
                }
            }
            if (buf.items.len > 32 * 1024 * 1024 + 4096) return; // overlong; drop
            const n = sys.recv(fd, &chunk, 0) catch break;
            if (n == 0) break; // peer closed
            buf.appendSlice(self.allocator, chunk[0..n]) catch return;
        }
    }

    /// Next space-separated token at/after `pos`, advancing it.
    fn nextToken(data: []const u8, pos: *usize) ?[]const u8 {
        while (pos.* < data.len and data[pos.*] == ' ') pos.* += 1;
        if (pos.* >= data.len) return null;
        const tok_start = pos.*;
        while (pos.* < data.len and data[pos.*] != ' ') pos.* += 1;
        return data[tok_start..pos.*];
    }

    fn isOpVerb(token: []const u8) bool {
        return std.mem.eql(u8, token, "SET") or
            std.mem.eql(u8, token, "DEL") or
            std.mem.eql(u8, token, "INCR") or
            std.mem.eql(u8, token, "NEGCR") or
            std.mem.eql(u8, token, "ADDSET") or
            std.mem.eql(u8, token, "REMSET") or
            std.mem.eql(u8, token, "EXPIREAT") or
            std.mem.eql(u8, token, "PERSIST");
    }

    /// `tcp` means the source port is ephemeral, so the sender is
    /// identified by source IP + the gossip port advertised in the
    /// message, never by IP alone (same-IP peers would all be
    /// marked alive) and replies go to IP + advertised port, never
    /// the ephemeral source port (anti-entropy state sent there
    /// was simply lost). Old-format messages without an advertised
    /// port fall back to exact source-address matching/replies.
    fn handleMessage(self: *Gossip, data: []const u8, from: *const sys.SockaddrIn, tcp: bool) void {
        const now = sys.milliNow();
        var pos: usize = 0;
        const kind = nextToken(data, &pos) orelse return;
        // Start of the sender token, for the old-format OP payload
        // slice below: nextToken skips leading spaces, so a fixed
        // offset into `data` is wrong whenever spacing differs.
        var sender_start = pos;
        while (sender_start < data.len and data[sender_start] == ' ') sender_start += 1;
        const sender = nextToken(data, &pos) orelse return;

        var advertised_port: ?u16 = null;
        var seq: []const u8 = "0";
        var payload: ?[]const u8 = null;
        if (std.mem.eql(u8, kind, "PING") or std.mem.eql(u8, kind, "ACK")) {
            seq = nextToken(data, &pos) orelse "0";
            if (nextToken(data, &pos)) |port_text| {
                advertised_port = std.fmt.parseInt(u16, port_text, 10) catch null;
            }
        } else if (std.mem.eql(u8, kind, "SYNC_REQ")) {
            if (nextToken(data, &pos)) |port_text| {
                advertised_port = std.fmt.parseInt(u16, port_text, 10) catch null;
            }
        } else if (std.mem.eql(u8, kind, "SUBS")) {
            const port_text = nextToken(data, &pos) orelse return;
            advertised_port = std.fmt.parseInt(u16, port_text, 10) catch return;
            while (pos < data.len and data[pos] == ' ') pos += 1;
            if (pos >= data.len) return;
            payload = data[pos..];
        } else if (std.mem.eql(u8, kind, "OPB") or std.mem.eql(u8, kind, "PUBB")) {
            // `OPB <from> <port> <len>\n<payload>` (TCP only).
            // Parse port/len inside the header line only: the
            // length token is newline-terminated, and nextToken
            // (space-separated) would swallow the payload.
            const nl = std.mem.indexOfScalar(u8, data, '\n') orelse return;
            const header = data[0..nl];
            const port_text = nextToken(header, &pos) orelse return;
            advertised_port = std.fmt.parseInt(u16, port_text, 10) catch return;
            const len_text = nextToken(header, &pos) orelse return;
            const payload_len = std.fmt.parseInt(usize, len_text, 10) catch return;
            if (data.len - (nl + 1) != payload_len) return;
            payload = data[nl + 1 ..];
        } else if (std.mem.eql(u8, kind, "OP")) {
            if (isOpVerb(sender)) {
                // Old format `OP <payload>`: no sender identity.
                // Slice from the verb itself, not data[3..]: that
                // assumed exactly "OP " with one space, so
                // "OP  SET k v" produced a leading-space payload
                // (" SET k v", rejected as malformed downstream)
                // and a leading space before OP produced garbage.
                payload = data[sender_start..];
            } else {
                const port_text = nextToken(data, &pos) orelse return;
                advertised_port = std.fmt.parseInt(u16, port_text, 10) catch return;
                while (pos < data.len and data[pos] == ' ') pos += 1;
                if (pos >= data.len) return;
                payload = data[pos..];
            }
        }

        // Mark the sender alive (any message counts as liveness).
        // First match only: identity is one peer, not every peer
        // sharing an IP. `matched` is also the sender check for
        // the actions below.
        var matched = false;
        self.mutex.lock();
        for (0..self.peers.len) |i| {
            const peer_addr = self.peers.items(.addr)[i];
            const addr_match = if (advertised_port) |port|
                peer_addr.addr == from.addr and
                    peer_addr.port == std.mem.nativeToBig(u16, port)
            else
                !tcp and peer_addr.addr == from.addr and peer_addr.port == from.port;
            if (addr_match) {
                matched = true;
                self.peers.items(.last_seen_ms)[i] = now;
                self.peers.items(.last_ack_ms)[i] = now;
                if (self.peers.items(.status)[i] != .alive) {
                    self.peers.items(.status)[i] = .alive;
                }
                break;
            }
        }
        self.mutex.unlock();

        // Sender check (see module doc): state-changing or
        // state-disclosing messages from a non-peer are dropped.
        // ACK needs no gate — it only records liveness, which the
        // match above already restricts to configured peers.
        if (!matched and (std.mem.eql(u8, kind, "OP") or
            std.mem.eql(u8, kind, "OPB") or
            std.mem.eql(u8, kind, "PUBB") or
            std.mem.eql(u8, kind, "SUBS") or
            std.mem.eql(u8, kind, "SYNC_REQ") or
            std.mem.eql(u8, kind, "PING"))) return;

        // Reply destination: sender IP + advertised gossip port.
        var dest = from.*;
        if (advertised_port) |port| {
            dest.port = std.mem.nativeToBig(u16, port);
        }

        if (std.mem.eql(u8, kind, "PING")) {
            // seq is echoed in the ACK; only echo a plain number.
            if (seq.len == 0 or seq.len > 20) return;
            for (seq) |ch| if (!std.ascii.isDigit(ch)) return;
            var reply: [256]u8 = undefined;
            const msg = std.fmt.bufPrint(&reply, "ACK {s} {s} {d}", .{ self.node_id, seq, self.gossip_port }) catch return;
            // Via sendToAddr, not back over the inbound TCP
            // connection: the sender closes that connection right
            // after sending, so an ACK written there was never read.
            self.sendToAddr(&dest, msg);
        } else if (std.mem.eql(u8, kind, "ACK")) {
            // Liveness already recorded above.
        } else if (std.mem.eql(u8, kind, "OP") or
            std.mem.eql(u8, kind, "OPB"))
        {
            self.store.applyReplicated(payload.?) catch |err| {
                // Malformed payloads are dropped silently (a peer
                // sending garbage must not become a log flood);
                // real failures (WAL/alloc) still surface.
                if (err != error.InvalidReplicatedPayload) {
                    std.debug.print("gossip: apply replicated op failed: {}\n", .{err});
                }
                return;
            };
            _ = self.ops_received.fetchAdd(1, .monotonic);
        } else if (std.mem.eql(u8, kind, "PUBB")) {
            if (!tcp) return;
            const body = payload orelse return;
            if (body.len < 18) return;
            const pub_seq = std.mem.readInt(u64, body[0..8], .little);
            const pub_epoch = std.mem.readInt(u64, body[8..16], .little);
            const chan_len = std.mem.readInt(u16, body[16..18], .little);
            if (chan_len == 0 or chan_len > 1024) return;
            if (body.len < 18 + chan_len) return;
            const channel = body[18..][0..chan_len];
            const msg = body[18 + chan_len ..];
            if (msg.len > 256 * 1024) return;
            // Dedupe ring (origin + seq + epoch + channel).
            var hasher = std.hash.Wyhash.init(0);
            hasher.update(sender);
            hasher.update(body[0..18]);
            hasher.update(channel);
            const digest = hasher.final() | 1;
            {
                self.mutex.lock();
                defer self.mutex.unlock();
                for (self.pub_seen) |seen| {
                    if (seen == digest) return;
                }
                self.pub_seen[self.pub_seen_pos] = digest;
                self.pub_seen_pos = (self.pub_seen_pos + 1) % self.pub_seen.len;
            }
            // v2 subscribers with origin seq/epoch; v1 broker
            // only when channel/message fit the v1 line format.
            _ = protocol_v2.serverFor(self.store)
                .deliverPushRemote(channel, msg, pub_seq, pub_epoch);
            if (kv_mod.Store.validToken(channel) and
                kv_mod.Store.validValueToken(msg))
            {
                _ = self.store.broker.publish(self.allocator, channel, msg);
            }
        } else if (std.mem.eql(u8, kind, "SUBS")) {
            const list = payload orelse return;
            var channels: std.ArrayList([]const u8) = .empty;
            defer channels.deinit(self.allocator);
            if (!std.mem.eql(u8, list, "-")) {
                var it = std.mem.splitScalar(u8, list, ',');
                while (it.next()) |channel| {
                    if (channels.items.len >= 512) break;
                    if (!kv_mod.Store.textSafe(channel)) continue;
                    channels.append(self.allocator, channel) catch return;
                }
            }
            self.store.broker.announceRemote(
                self.allocator,
                sender,
                channels.items,
                sys.wallMilliNow() + 15_000,
            ) catch {};
        } else if (std.mem.eql(u8, kind, "SYNC_REQ")) {
            self.sendFullState(&dest);
        }
    }

    /// Anti-entropy: send the whole local state to `to` as OP messages.
    /// Messages are collected under each shard's mutex and sent
    /// after unlocking: sending can block on TCP, and holding the
    /// shard lock across it stalls the owning reactor and snapshot
    /// save. Collection is one shard at a time, so memory is
    /// O(one shard's messages), never the whole store.
    ///
    /// Transport: when UDP is known-blocked, the whole sync rides
    /// ONE TCP connection (newline-framed, exactly what
    /// tcpConnLoop reads) instead of a fresh connect per key —
    /// the old per-key connect made full-state sync O(keys)
    /// handshakes on UDP-blocked hosts. When UDP works, one
    /// datagram per message as before; if a send discovers UDP
    /// just broke, the rest of the sync switches to the batched
    /// TCP connection.
    ///
    /// Oversize entries: the receiving side rejects payloads over
    /// 1024B (Store.validateReplicatedPayload; legitimate tokens
    /// are <=256B, so a valid entry never comes close). Entries
    /// past that — only reachable via unvalidated load paths
    /// (snapshot/WAL/LSM) — used to vanish silently at a 2048B
    /// format buffer. They are now counted and logged once per
    /// sync; sending them would only get them rejected (and an
    /// overlong line would kill the batched TCP connection).
    fn sendFullState(self: *Gossip, to: *const sys.SockaddrIn) void {
        const store = self.store;
        // Longest payload the peer will accept (SET with a
        // 4096-byte value; see validateReplicatedPayload).
        const max_payload = 8192;
        var tcp_fd: ?sys.fd_t = null;
        defer if (tcp_fd) |fd| {
            self.unregisterFd(fd);
            sys.close(fd);
        };
        if (self.udp_blocked.load(.acquire)) {
            tcp_fd = self.connectTcp(to);
            if (tcp_fd == null) {
                std.debug.print("gossip: full-state sync: TCP connect failed; state not sent\n", .{});
                return;
            }
        }
        // One shard at a time; anti-entropy is eventually
        // consistent, so no cross-shard atomicity needed.
        const SyncMsg = struct { bytes: []u8, binary: bool };
        for (store.shards) |*shard| {
            var msgs: std.ArrayList(SyncMsg) = .empty;
            defer {
                for (msgs.items) |m| self.allocator.free(m.bytes);
                msgs.deinit(self.allocator);
            }
            {
                shard.mutex.lock();
                defer shard.mutex.unlock();
                const now_ms = sys.wallMilliNow();
                const expired = struct {
                    fn call(sh: *kv_mod.Store.Shard, key: []const u8, now: i64) bool {
                        const deadline = kv_mod.Store.shardDeadline(sh, key) orelse return false;
                        return deadline <= now;
                    }
                }.call;
                var vit = shard.values.iterator();
                while (vit.next()) |e| {
                    // Namespaces are independent: a value and a
                    // counter on one key both sync.
                    if (expired(shard, e.key_ptr.slice(), now_ms)) continue;
                    const key = e.key_ptr.slice();
                    const value = e.value_ptr.slice();
                    const payload_len = "SET ".len + key.len + 1 + value.len;
                    if (kv_mod.Store.textSafe(key) and
                        kv_mod.Store.textSafe(value) and
                        payload_len <= max_payload)
                    {
                        const msg = std.fmt.allocPrint(self.allocator, "OP {s} {d} SET {s} {s}", .{ self.node_id, self.gossip_port, key, value }) catch continue;
                        msgs.append(self.allocator, .{ .bytes = msg, .binary = false }) catch self.allocator.free(msg);
                    } else {
                        // Binary/large value: OPB SETB with the
                        // key's deadline (0 = none).
                        const deadline = kv_mod.Store.shardDeadline(shard, key) orelse 0;
                        const msg = kv_mod.Store.binBuildSet(self.allocator, key, value, deadline) catch continue;
                        msgs.append(self.allocator, .{ .bytes = msg, .binary = true }) catch self.allocator.free(msg);
                    }
                }
                var cit = shard.counters.iterator();
                while (cit.next()) |e| {
                    if (expired(shard, e.key_ptr.slice(), now_ms)) continue;
                    // Both PN halves: pos as INCR, neg as NEGCR,
                    // absolute per-node values (max-merge).
                    const halves = [_]struct { verb: []const u8, half: ?*const @import("crdt.zig").GCounter }{
                        .{ .verb = "INCR", .half = &e.value_ptr.pos },
                        .{ .verb = "NEGCR", .half = if (e.value_ptr.neg) |neg| neg else null },
                    };
                    for (halves) |h| {
                        const half = h.half orelse continue;
                        var entry_index: usize = 0;
                        while (half.entryAt(entry_index)) |entry| : (entry_index += 1) {
                            const key = e.key_ptr.slice();
                            const payload_len = h.verb.len + 1 + key.len + 1 + entry.node.len + 1 + 20;
                            if (kv_mod.Store.textSafe(key) and payload_len <= max_payload) {
                                const msg = std.fmt.allocPrint(self.allocator, "OP {s} {d} {s} {s} {s} {d}", .{ self.node_id, self.gossip_port, h.verb, key, entry.node, entry.value }) catch continue;
                                msgs.append(self.allocator, .{ .bytes = msg, .binary = false }) catch self.allocator.free(msg);
                            } else {
                                // Binary key: absolute halves for
                                // this node in one INCRB (max-merge
                                // makes the other half's entry a
                                // duplicate, which is harmless).
                                const pos = e.value_ptr.pos.getEntry(entry.node);
                                const neg = if (e.value_ptr.neg) |neg_half|
                                    neg_half.getEntry(entry.node)
                                else
                                    0;
                                const msg = kv_mod.Store.binBuildIncrAbs(self.allocator, key, entry.node, pos, neg) catch continue;
                                msgs.append(self.allocator, .{ .bytes = msg, .binary = true }) catch self.allocator.free(msg);
                            }
                        }
                    }
                }
                var sit = shard.sets.iterator();
                while (sit.next()) |e| {
                    if (expired(shard, e.key_ptr.slice(), now_ms)) continue;
                    for (e.value_ptr.adds.items) |*pair| {
                        const key = e.key_ptr.slice();
                        const payload_len = "ADDSET ".len + key.len + 1 + pair.member.slice().len + 1 + pair.tag.slice().len;
                        if (kv_mod.Store.textSafe(key) and
                            kv_mod.Store.textSafe(pair.member.slice()) and
                            payload_len <= max_payload)
                        {
                            const msg = std.fmt.allocPrint(self.allocator, "OP {s} {d} ADDSET {s} {s} {s}", .{ self.node_id, self.gossip_port, key, pair.member.slice(), pair.tag.slice() }) catch continue;
                            msgs.append(self.allocator, .{ .bytes = msg, .binary = false }) catch self.allocator.free(msg);
                        } else {
                            const msg = kv_mod.Store.binBuildAddSet(self.allocator, key, pair.member.slice(), pair.tag.slice(), -1) catch continue;
                            msgs.append(self.allocator, .{ .bytes = msg, .binary = true }) catch self.allocator.free(msg);
                        }
                    }
                    // Tombstones sync too: omitting them (the old
                    // behavior) resurrected DELSET-removed
                    // members on every anti-entropy round.
                    for (e.value_ptr.removesItems()) |*pair| {
                        const key = e.key_ptr.slice();
                        const payload_len = "REMSET ".len + key.len + 1 + pair.member.slice().len + 1 + pair.tag.slice().len;
                        if (kv_mod.Store.textSafe(key) and
                            kv_mod.Store.textSafe(pair.member.slice()) and
                            payload_len <= max_payload)
                        {
                            const msg = std.fmt.allocPrint(self.allocator, "OP {s} {d} REMSET {s} {s} {s}", .{ self.node_id, self.gossip_port, key, pair.member.slice(), pair.tag.slice() }) catch continue;
                            msgs.append(self.allocator, .{ .bytes = msg, .binary = false }) catch self.allocator.free(msg);
                        } else {
                            const msg = kv_mod.Store.binBuildRemSet(self.allocator, key, pair.member.slice(), pair.tag.slice()) catch continue;
                            msgs.append(self.allocator, .{ .bytes = msg, .binary = true }) catch self.allocator.free(msg);
                        }
                    }
                }
                // Deadlines last per shard, after the state they
                // expire: a peer applying in order never sees
                // EXPIREAT for a key it has not received yet
                // (and storing an orphan deadline would be
                // harmless anyway).
                var eit = shard.expiry.iterator();
                while (eit.next()) |e| {
                    if (e.value_ptr.* <= now_ms) continue;
                    if (!kv_mod.Store.shardKeyExists(shard, e.key_ptr.slice())) continue;
                    const key = e.key_ptr.slice();
                    if (kv_mod.Store.textSafe(key)) {
                        const msg = std.fmt.allocPrint(self.allocator, "OP {s} {d} EXPIREAT {s} {d}", .{ self.node_id, self.gossip_port, key, e.value_ptr.* }) catch continue;
                        msgs.append(self.allocator, .{ .bytes = msg, .binary = false }) catch self.allocator.free(msg);
                    } else {
                        const msg = kv_mod.Store.binBuildExpireAt(self.allocator, key, e.value_ptr.*) catch continue;
                        msgs.append(self.allocator, .{ .bytes = msg, .binary = true }) catch self.allocator.free(msg);
                    }
                }
                // Hash namespace (v2): no text verb, always OPB.
                var hit = shard.hashes.iterator();
                while (hit.next()) |e| {
                    if (expired(shard, e.key_ptr.slice(), now_ms)) continue;
                    var fit = e.value_ptr.map.iterator();
                    while (fit.next()) |field| {
                        const msg = kv_mod.Store.binBuildHashSet(
                            self.allocator,
                            e.key_ptr.slice(),
                            field.key_ptr.*,
                            field.value_ptr.*,
                        ) catch continue;
                        msgs.append(self.allocator, .{ .bytes = msg, .binary = true }) catch self.allocator.free(msg);
                    }
                }
                // Idempotency dedup records (v2), unexpired only:
                // dedup-only IDEMB so a retry landing on this
                // peer after failover still dedups.
                var iit = shard.idem.iterator();
                while (iit.next()) |e| {
                    if (e.value_ptr.expires_ms <= now_ms) continue;
                    const msg = kv_mod.Store.binBuildIdem(
                        self.allocator,
                        e.key_ptr.*,
                        e.value_ptr.*,
                    ) catch continue;
                    msgs.append(self.allocator, .{ .bytes = msg, .binary = true }) catch self.allocator.free(msg);
                }
            }
            // UDP broke mid-sync (first sendToAddr fell back and
            // set the flag): batch the remaining shards over one
            // TCP connection instead of one connect per key.
            if (tcp_fd == null and self.udp_blocked.load(.acquire)) {
                tcp_fd = self.connectTcp(to);
            }
            for (msgs.items) |msg| {
                if (msg.binary and tcp_fd == null) {
                    // OPB rides TCP (length-framed); open the
                    // batched connection on first binary entry.
                    tcp_fd = self.connectTcp(to);
                    if (tcp_fd == null) {
                        std.debug.print("gossip: full-state sync: TCP connect failed; binary state not sent\n", .{});
                        return;
                    }
                }
                if (tcp_fd) |fd| {
                    const send_result = blk: {
                        if (msg.binary) {
                            const header = std.fmt.allocPrint(
                                self.allocator,
                                "OPB {s} {d} {d}\n",
                                .{ self.node_id, self.gossip_port, msg.bytes.len },
                            ) catch break :blk error.OutOfMemory;
                            defer self.allocator.free(header);
                            sys.sendAll(fd, header) catch |err| break :blk err;
                            sys.sendAll(fd, msg.bytes) catch |err| break :blk err;
                        } else {
                            sys.sendAll(fd, msg.bytes) catch |err| break :blk err;
                            sys.sendAll(fd, "\n") catch |err| break :blk err;
                        }
                        break :blk {};
                    };
                    send_result catch |err| {
                        std.debug.print("gossip: full-state sync: TCP send failed ({}); sync aborted\n", .{err});
                        return;
                    };
                } else {
                    self.sendToAddr(to, msg.bytes);
                }
            }
        }
    }


    fn tickLoop(self: *Gossip) void {
        var rng = std.Random.DefaultPrng.init(@as(u64, @intCast(sys.milliNow())));
        var rand = rng.random();
        var tick: usize = 0;
        while (self.running.load(.acquire)) {
            sys.sleepNs(1 * std.time.ns_per_s);
            // Re-check after the sleep: stop() may have started
            // while we slept. Proceeding would ping/SYNC (and
            // register fresh outbound TCP fds) after stop()'s
            // shutdown sweep, so its join of this thread could
            // hang on a connect to a dead peer — the sweep that
            // would wake it already ran.
            if (!self.running.load(.acquire)) break;
            tick += 1;
            const now = sys.milliNow();
            self.mutex.lock();
            // Failure detection.
            for (0..self.peers.len) |i| {
                const silent = now - self.peers.items(.last_seen_ms)[i];
                if (silent > dead_timeout_ms) {
                    self.peers.items(.status)[i] = .dead;
                } else if (silent > suspect_timeout_ms) {
                    self.peers.items(.status)[i] = .suspect;
                }
            }
            // Pick the ping / sync targets under the lock, send after
            // releasing it (the TCP fallback does a blocking connect).
            var ping_addr: ?sys.SockaddrIn = null;
            var sync_addrs: std.ArrayList(sys.SockaddrIn) = .empty;
            defer sync_addrs.deinit(self.allocator);
            if (self.peers.len > 0) {
                const idx = rand.intRangeLessThan(usize, 0, self.peers.len);
                ping_addr = self.peers.items(.addr)[idx];
            }
            if (tick % 10 == 0) {
                // Anti-entropy to every live peer, not one random
                // peer: convergence does not wait for the random
                // choice to visit everyone.
                for (self.peers.items(.status), self.peers.items(.addr)) |status, addr| {
                    if (status != .dead) sync_addrs.append(self.allocator, addr) catch break;
                }
            }
            self.mutex.unlock();
            // Same re-check before sending: failure detection
            // above is harmless during stop(), new outbound
            // connections are not (see the post-sleep check).
            if (!self.running.load(.acquire)) break;
            if (ping_addr) |addr| {
                var msg_buf: [256]u8 = undefined;
                const seq = self.seq.fetchAdd(1, .monotonic);
                if (std.fmt.bufPrint(&msg_buf, "PING {s} {d} {d}", .{ self.node_id, seq, self.gossip_port })) |msg| {
                    self.sendToAddr(&addr, msg);
                } else |_| {}
            }
            if (tick % 5 == 0) self.announceSubs();
            if (sync_addrs.items.len > 0) {
                if (self.io) |io| {
                    // One Io.Group task per peer: a dead peer's
                    // blocking TCP-fallback connect cannot delay
                    // SYNC_REQ to the others.
                    var group: std.Io.Group = .init;
                    for (sync_addrs.items) |addr| {
                        group.async(io, sendSyncTask, .{ self, addr });
                    }
                    group.await(io) catch {};
                } else {
                    for (sync_addrs.items) |addr| sendSyncTask(self, addr);
                }
            }
        }
    }
};

fn sendSyncTask(self: *Gossip, addr: sys.SockaddrIn) void {
    var msg_buf: [256]u8 = undefined;
    if (std.fmt.bufPrint(&msg_buf, "SYNC_REQ {s} {d}", .{ self.node_id, self.gossip_port })) |msg| {
        self.sendToAddr(&addr, msg);
    } else |_| {}
}

fn resolveIpv4(host: []const u8) ?u32 {
    if (std.mem.eql(u8, host, "localhost")) return std.mem.nativeToBig(u32, 0x7f000001);
    var parts = std.mem.splitScalar(u8, host, '.');
    var octets: [4]u8 = undefined;
    var i: usize = 0;
    while (parts.next()) |part| {
        if (i >= 4) return null;
        octets[i] = std.fmt.parseInt(u8, part, 10) catch return null;
        i += 1;
    }
    if (i != 4) return null;
    const host_order = (@as(u32, octets[0]) << 24) | (@as(u32, octets[1]) << 16) | (@as(u32, octets[2]) << 8) | octets[3];
    return std.mem.nativeToBig(u32, host_order);
}

/// Replicator callback for `Store.setReplicator`: forwards WAL payloads
/// to gossip. `ctx` is the `*Gossip`.
pub fn replicateCallback(ctx: *anyopaque, op_payload: []const u8) void {
    const gossip: *Gossip = @ptrCast(@alignCast(ctx));
    gossip.replicate(op_payload);
}

/// Publisher callback for `Store.setPublisher`: forwards local
/// publishes to peers (PUBB). `ctx` is the `*Gossip`.
pub fn publishCallback(ctx: *anyopaque, channel: []const u8, msg: []const u8, seq: u64, epoch: u64) void {
    const gossip: *Gossip = @ptrCast(@alignCast(ctx));
    gossip.publishForward(channel, msg, seq, epoch);
}

test "gossip: two nodes replicate a write within 5s" {
    const alloc = std.testing.allocator;
    var store_a = kv_mod.Store.init(alloc, "node-a", null, null);
    defer store_a.deinit();
    var store_b = kv_mod.Store.init(alloc, "node-b", null, null);
    defer store_b.deinit();

    // Use unusual ports to avoid clashing with a running server.
    const gossip_a = try Gossip.start(alloc, "node-a", &store_a, 15555, &.{"127.0.0.1:15556"}, null);
    defer gossip_a.stop();
    const gossip_b = try Gossip.start(alloc, "node-b", &store_b, 15556, &.{"127.0.0.1:15555"}, null);
    defer gossip_b.stop();
    store_a.setReplicator(replicateCallback, gossip_a);
    store_b.setReplicator(replicateCallback, gossip_b);

    try store_a.set("repl-key", "repl-val");
    _ = try store_a.incr("repl-ctr");
    const _tag = try store_a.addSet("repl-set", "m1");
    alloc.free(_tag);

    var got: ?[]u8 = null;
    var waited: usize = 0;
    while (waited < 5000) : (waited += 50) {
        sys.sleepNs(50 * std.time.ns_per_ms);
        if (try store_b.get("repl-key", alloc)) |v| {
            got = v;
            break;
        }
    }
    defer if (got) |g| alloc.free(g);
    try std.testing.expect(got != null);
    try std.testing.expectEqualStrings("repl-val", got.?);
    const ctr = try store_b.get("repl-ctr", alloc);
    defer if (ctr) |c| alloc.free(c);
    try std.testing.expectEqualStrings("1", ctr.?);
    try std.testing.expect(store_b.hasSet("repl-set", "m1"));
    // Liveness: the peers have been pinging each other.
    try std.testing.expectEqual(PeerStatus.alive, gossip_a.peerStatus(15556).?);
    try std.testing.expect(gossip_b.ops_received.load(.monotonic) >= 3);
}

test "gossip: old-format OP with irregular spacing applies" {
    // Regression: payload was data[3..], assuming exactly "OP ".
    // "OP  SET ..." yielded a leading-space payload that
    // applyReplicated rejected as malformed; a leading space
    // before OP yielded garbage. Both must apply the SET.
    const alloc = std.testing.allocator;
    var store = kv_mod.Store.init(alloc, "node-a", null, null);
    defer store.deinit();
    var gossip = Gossip{
        .allocator = alloc,
        .node_id = "node-a",
        .store = &store,
        .gossip_port = 16557,
        .sock = -1,
        .peers = .empty,
    };
    defer gossip.tcp_fds.deinit(alloc);
    defer {
        for (gossip.peers.items(.host)) |host| alloc.free(host);
        gossip.peers.deinit(alloc);
    }
    // The sender (127.0.0.1, gossip port 16558) is a configured
    // peer: old-format OPs require the exact UDP source match,
    // new-format OPs the IP + advertised-port match.
    try gossip.peers.append(alloc, .{
        .host = try alloc.dupe(u8, "127.0.0.1"),
        .tcp_port = 15558,
        .addr = sys.ipv4Loopback(16558),
    });
    const from = sys.ipv4Loopback(16558);
    gossip.handleMessage("OP  SET k-double v1", &from, false);
    gossip.handleMessage("  OP SET k-leading v2", &from, false);
    gossip.handleMessage("OP node-b 16558 SET k-new v3", &from, false);
    for ([_][2][]const u8{
        .{ "k-double", "v1" },
        .{ "k-leading", "v2" },
        .{ "k-new", "v3" },
    }) |kv| {
        const v = try store.get(kv[0], alloc);
        defer if (v) |x| alloc.free(x);
        try std.testing.expectEqualStrings(kv[1], v.?);
    }
    try std.testing.expectEqual(@as(u64, 3), gossip.ops_received.load(.monotonic));
}

test "gossip: OP/SYNC_REQ/PING from a non-peer are dropped" {
    // Regression: handleMessage applied OPs (and answered
    // SYNC_REQ with full state) from ANY sender — an
    // unauthenticated remote write + state dump on the gossip
    // port. Only configured peers may drive those actions.
    const alloc = std.testing.allocator;
    var store = kv_mod.Store.init(alloc, "node-a", null, null);
    defer store.deinit();
    var gossip = Gossip{
        .allocator = alloc,
        .node_id = "node-a",
        .store = &store,
        .gossip_port = 16567,
        .sock = -1,
        .peers = .empty,
    };
    defer gossip.tcp_fds.deinit(alloc);
    defer {
        for (gossip.peers.items(.host)) |host| alloc.free(host);
        gossip.peers.deinit(alloc);
    }
    // One configured peer: 127.0.0.1 gossip port 16568.
    try gossip.peers.append(alloc, .{
        .host = try alloc.dupe(u8, "127.0.0.1"),
        .tcp_port = 15568,
        .addr = sys.ipv4Loopback(16568),
    });

    // Non-peer: neither its source address nor its advertised
    // gossip port matches the configured peer.
    const stranger = sys.ipv4Loopback(19999);
    gossip.handleMessage("OP node-x 19999 SET evil v", &stranger, false);
    gossip.handleMessage("OP SET evil-old v", &stranger, false);
    // Old format over TCP (ephemeral source) never matches.
    const peer_addr = sys.ipv4Loopback(16568);
    gossip.handleMessage("OP SET evil-tcp v", &peer_addr, true);
    // SYNC_REQ / PING from a non-peer: dropped before any reply
    // is attempted (sock is -1; a reply attempt would be the bug
    // this guards, and ops/state assertions below pin the OPs).
    gossip.handleMessage("SYNC_REQ node-x 19999", &stranger, false);
    gossip.handleMessage("PING node-x 1 19999", &stranger, false);

    for ([_][]const u8{ "evil", "evil-old", "evil-tcp" }) |key| {
        const v = try store.get(key, alloc);
        try std.testing.expect(v == null);
    }
    try std.testing.expectEqual(@as(u64, 0), gossip.ops_received.load(.monotonic));

    // The configured peer's OP applies (new format: source IP +
    // advertised port; here the UDP source is the peer itself).
    gossip.handleMessage("OP node-b 16568 SET good yes", &peer_addr, false);
    // Same peer via the TCP fallback shape: ephemeral source
    // port, identity from IP + advertised gossip port.
    const ephemeral = sys.ipv4Loopback(41000);
    gossip.handleMessage("OP node-b 16568 SET good-tcp yes2", &ephemeral, true);
    const v1 = try store.get("good", alloc);
    defer if (v1) |v| alloc.free(v);
    try std.testing.expectEqualStrings("yes", v1.?);
    const v2 = try store.get("good-tcp", alloc);
    defer if (v2) |v| alloc.free(v);
    try std.testing.expectEqualStrings("yes2", v2.?);
    try std.testing.expectEqual(@as(u64, 2), gossip.ops_received.load(.monotonic));
}

test "gossip: sendTcp delivers a large payload whole" {
    // Regression: a single flags=0 send truncated on short writes
    // (and risked SIGPIPE). Send 1 MiB to a receiver that delays
    // reading, so the socket buffer fills and send() must loop.
    const alloc = std.testing.allocator;
    var store = kv_mod.Store.init(alloc, "node-a", null, null);
    defer store.deinit();
    var gossip = Gossip{
        .allocator = alloc,
        .node_id = "node-a",
        .store = &store,
        .gossip_port = 16557,
        .sock = -1,
        .peers = .empty,
    };
    defer gossip.tcp_fds.deinit(alloc);
    defer gossip.peers.deinit(alloc);

    const listener = try sys.socket(posix.AF.INET, posix.SOCK.STREAM, 0);
    defer sys.close(listener);
    _ = posix.setsockopt(listener, posix.SOL.SOCKET, posix.SO.REUSEADDR, &std.mem.toBytes(@as(c_int, 1))) catch {};
    const addr = sys.ipv4Loopback(16559);
    try sys.bind(listener, @ptrCast(&addr), @sizeOf(sys.SockaddrIn));
    try sys.listen(listener, 1);

    const RecvCtx = struct {
        listener: sys.fd_t,
        alloc: std.mem.Allocator,
        received: std.ArrayList(u8) = .empty,
        failed: bool = false,
        fn run(ctx: *@This()) void {
            var from: sys.SockaddrIn = undefined;
            var from_len: posix.socklen_t = @sizeOf(sys.SockaddrIn);
            const fd = sys.accept(ctx.listener, @ptrCast(&from), &from_len) catch {
                ctx.failed = true;
                return;
            };
            defer sys.close(fd);
            // Let the sender fill the socket buffer first.
            sys.sleepNs(100 * std.time.ns_per_ms);
            var buf: [8192]u8 = undefined;
            while (true) {
                const n = sys.recv(fd, &buf, 0) catch {
                    ctx.failed = true;
                    return;
                };
                if (n == 0) break;
                ctx.received.appendSlice(ctx.alloc, buf[0..n]) catch {
                    ctx.failed = true;
                    return;
                };
            }
        }
    };
    var ctx = RecvCtx{ .listener = listener, .alloc = alloc };
    defer ctx.received.deinit(alloc);
    const t = try std.Thread.spawn(.{}, RecvCtx.run, .{&ctx});

    const payload = try alloc.alloc(u8, 1024 * 1024);
    defer alloc.free(payload);
    for (payload, 0..) |*b, i| b.* = @intCast(i % 251);
    gossip.sendTcp(&addr, payload);
    t.join();

    try std.testing.expect(!ctx.failed);
    try std.testing.expectEqual(payload.len + 1, ctx.received.items.len);
    try std.testing.expectEqualSlices(u8, payload, ctx.received.items[0..payload.len]);
    try std.testing.expectEqual(@as(u8, '\n'), ctx.received.items[payload.len]);
}

test "gossip: tcp_port + 1000 overflow is an error, not a wrap" {
    const alloc = std.testing.allocator;
    var store = kv_mod.Store.init(alloc, "node-a", null, null);
    defer store.deinit();
    // 65000 + 1000 does not fit u16: start and peer parsing must
    // reject it instead of wrapping to a wrong gossip port.
    try std.testing.expectError(
        error.GossipPortOverflow,
        Gossip.start(alloc, "node-a", &store, 65000, &.{}, null),
    );
    try std.testing.expectError(
        error.BadPeerSpec,
        Gossip.parsePeer(alloc, "127.0.0.1:65000"),
    );
    // Boundary: 64535 + 1000 = 65535 is representable.
    const peer = try Gossip.parsePeer(alloc, "127.0.0.1:64535");
    defer alloc.free(peer.host);
    try std.testing.expectEqual(
        @as(u16, 65535),
        std.mem.bigToNative(u16, peer.addr.port),
    );
}

test "gossip: full-state sync batches one TCP connection, oversize via OPB" {
    // Regression: sendFullState silently dropped entries whose
    // formatted message exceeded 2048B and, on UDP-blocked hosts,
    // opened one TCP connection per key. Now the whole sync is
    // one connection; oversize/binary entries (protocol v2)
    // ride the same connection as length-framed OPB instead of
    // being skipped.
    const alloc = std.testing.allocator;
    var store = kv_mod.Store.init(alloc, "node-a", null, null);
    defer store.deinit();
    try store.set("sync-k1", "v1");
    try store.set("sync-k2", "v2");
    _ = try store.incr("sync-ctr");
    const tag = try store.addSet("sync-set", "m1");
    alloc.free(tag);
    // Oversize value (>4096), only reachable via an unvalidated
    // load path; its sync payload exceeds the 8192 cap.
    const big: [9000]u8 = @splat('v');
    try store.putValueDirect("sync-big", &big);

    var gossip = Gossip{
        .allocator = alloc,
        .node_id = "node-a",
        .store = &store,
        .gossip_port = 16570,
        .sock = -1,
        .peers = .empty,
    };
    defer gossip.tcp_fds.deinit(alloc);
    defer gossip.peers.deinit(alloc);
    gossip.udp_blocked.store(true, .release);

    const listener = try sys.socket(posix.AF.INET, posix.SOCK.STREAM, 0);
    defer sys.close(listener);
    _ = posix.setsockopt(listener, posix.SOL.SOCKET, posix.SO.REUSEADDR, &std.mem.toBytes(@as(c_int, 1))) catch {};
    const addr = sys.ipv4Loopback(16571);
    try sys.bind(listener, @ptrCast(&addr), @sizeOf(sys.SockaddrIn));
    try sys.listen(listener, 1);

    const RecvCtx = struct {
        listener: sys.fd_t,
        alloc: std.mem.Allocator,
        received: std.ArrayList(u8) = .empty,
        failed: bool = false,
        fn run(ctx: *@This()) void {
            var from: sys.SockaddrIn = undefined;
            var from_len: posix.socklen_t = @sizeOf(sys.SockaddrIn);
            const fd = sys.accept(ctx.listener, @ptrCast(&from), &from_len) catch {
                ctx.failed = true;
                return;
            };
            defer sys.close(fd);
            var buf: [8192]u8 = undefined;
            while (true) {
                const n = sys.recv(fd, &buf, 0) catch {
                    ctx.failed = true;
                    return;
                };
                if (n == 0) break;
                ctx.received.appendSlice(ctx.alloc, buf[0..n]) catch {
                    ctx.failed = true;
                    return;
                };
            }
        }
    };
    var ctx = RecvCtx{ .listener = listener, .alloc = alloc };
    defer ctx.received.deinit(alloc);
    const t = try std.Thread.spawn(.{}, RecvCtx.run, .{&ctx});

    gossip.sendFullState(&addr);
    t.join();

    try std.testing.expect(!ctx.failed);
    const text = ctx.received.items;
    // All four legitimate entries on the single connection...
    try std.testing.expect(std.mem.indexOf(u8, text, "OP node-a 16570 SET sync-k1 v1\n") != null);
    try std.testing.expect(std.mem.indexOf(u8, text, "OP node-a 16570 SET sync-k2 v2\n") != null);
    try std.testing.expect(std.mem.indexOf(u8, text, "OP node-a 16570 INCR sync-ctr node-a 1\n") != null);
    try std.testing.expect(std.mem.indexOf(u8, text, "OP node-a 16570 ADDSET sync-set m1 ") != null);
    // ...and the oversize entry as one OPB frame (header line
    // + SETB payload carrying the key and all 9000 bytes).
    try std.testing.expect(std.mem.indexOf(u8, text, "OPB node-a 16570 ") != null);
    try std.testing.expect(std.mem.indexOf(u8, text, "sync-big") != null);
    try std.testing.expectEqual(@as(usize, 5), std.mem.count(u8, text, "\n"));
}
