//! Optimized epoll TCP server.
//!
//! This is the measured fallback when io_uring is unavailable (the
//! sandbox VM blocks `io_uring_setup` with EPERM). It replaces the old
//! thread-per-connection path with one nonblocking event loop:
//!
//! * connections are 32-byte slots in a chunked table that never
//!   moves; queues and epoll carry (slot id, generation) references,
//!   so a stale reference to a closed-and-recycled connection is
//!   detected and skipped instead of dereferencing reused state
//!   (the old *Conn queues could corrupt the connection list that
//!   way when a round cap left unvisited entries behind);
//! * idle connections hold no heap buffers: recv goes into one
//!   shared 32 KiB scratch buffer and complete lines execute in
//!   place; only a partial line or leftover pipeline is stashed in
//!   a pooled buffer, and drained output buffers return to the pool;
//! * ready connections are served round-robin from a ring buffer
//!   with a per-connection command budget, so one pipelining client
//!   cannot monopolize the loop;
//! * replies are held until the WAL group-commit buffer has been
//!   written to the kernel (see wal.zig; fdatasync is a background
//!   thread's job, so the loop never waits on it and never needs
//!   1 ms idle wakeups for it);
//! * output backpressure pauses reads instead of buffering without
//!   bound; a half-closed peer (shutdown WR) still gets its pending
//!   replies flushed, and RDHUP interest is dropped whenever reads
//!   are paused/closing so a half-close cannot spin the loop at
//!   100% CPU; accept pauses on EMFILE instead of busy-looping on
//!   the level-triggered listen socket.
//!
//! A connection is a small state machine here rather than an OS thread.
//! `CRASH` destroys only that connection state; the loop and every other
//! connection keep serving.

const std = @import("std");
const posix = std.posix;
const sys = @import("sys.zig");
const kv_mod = @import("kv.zig");
const simd_mod = @import("simd.zig");

const Store = kv_mod.Store;

// Batch limits: rounds are sized so the WAL flush + send pass runs
// often enough to keep p99 down at 20k-100k connections, while one
// round still sweeps thousands of connections. The per-connection
// cap of 32 is the fairness guard.
const max_events = 4096;
const max_accepts_per_round = 4096;
const max_conn_visits_per_round = 4096;
const max_commands_per_conn_round = 32;
const max_commands_per_round = 16384;
const max_send_per_conn_round = 64 * 1024;
const max_line_len = 8192;
const read_pause_bytes = 1024 * 1024;
const read_resume_bytes = 256 * 1024;
const scratch_len = 32 * 1024;
/// Idle connections hold no heap I/O buffers: drained in/out buffers
/// go back to this bounded pool and are re-obtained on next use, so
/// RSS scales with active connections, not held ones. Oversized
/// buffers (backpressure) are freed instead of pooled.
const max_pooled_bufs = 4096;
const max_pooled_buf_bytes = 128 * 1024;

const chunk_slots = 4096;
const no_buf: u32 = std.math.maxInt(u32);
const listen_ref: u64 = std.math.maxInt(u64);

const Flags = packed struct(u8) {
    close_after_send: bool = false,
    read_paused: bool = false,
    peer_eof: bool = false,
    queued: bool = false,
    dirty: bool = false,
    _pad: u3 = 0,
};

/// One connection. 32 bytes; chunks of these are allocated once and
/// never moved or copied, so slot ids are stable for the life of
/// the server. `gen` increments on every reuse: a queued reference
/// carrying an old generation is stale and must be skipped.
const Slot = struct {
    fd: sys.fd_t = -1,
    gen: u32 = 0,
    in_off: u32 = 0,
    out_off: u32 = 0,
    in_idx: u32 = no_buf,
    out_idx: u32 = no_buf,
    interest: u32 = 0,
    flags: Flags = .{},
};

fn makeRef(id: u32, gen: u32) u64 {
    return (@as(u64, gen) << 32) | id;
}
fn refId(ref: u64) u32 {
    return @truncate(ref);
}
fn refGen(ref: u64) u32 {
    return @truncate(ref >> 32);
}

pub const EpollServer = struct {
    allocator: std.mem.Allocator,
    store: *Store,
    epoll_fd: sys.fd_t,
    listen_fd: sys.fd_t,
    chunks: std.ArrayList(*[chunk_slots]Slot) = .empty,
    slot_count: u32 = 0,
    free_ids: std.ArrayList(u32) = .empty,
    /// Ready queue: power-of-two ring of connection references.
    ready: []u64,
    ready_head: usize = 0,
    ready_tail: usize = 0,
    dirty: std.ArrayList(u64) = .empty,
    /// Buffer pool: slots hold a drained buffer or null; free_bufs
    /// is the stack of reusable indices.
    bufs: std.ArrayList(?std.ArrayList(u8)) = .empty,
    free_bufs: std.ArrayList(u32) = .empty,
    pooled_bufs: usize = 0,
    accepts_paused: bool = false,
    /// Shared recv scratch: complete lines execute directly from
    /// here; only leftovers are copied into a pooled buffer.
    scratch_in: []u8,
    /// Heap-allocated: 4096 epoll events do not belong on the stack.
    events: []sys.EpollEvent,
    crashes: std.atomic.Value(u64) = .init(0),

    pub fn init(allocator: std.mem.Allocator, store: *Store, port: u16) !EpollServer {
        const listen_fd = try sys.socket(
            posix.AF.INET,
            posix.SOCK.STREAM | posix.SOCK.NONBLOCK | posix.SOCK.CLOEXEC,
            0,
        );
        errdefer sys.close(listen_fd);
        try posix.setsockopt(
            listen_fd,
            posix.SOL.SOCKET,
            posix.SO.REUSEADDR,
            &std.mem.toBytes(@as(c_int, 1)),
        );
        // TCP_NODELAY on the listen socket is inherited by accepted
        // sockets on Linux: one setsockopt here instead of per accept.
        sys.setTcpNoDelay(listen_fd);
        const addr = sys.ipv4Any(port);
        try sys.bind(listen_fd, @ptrCast(&addr), @sizeOf(sys.SockaddrIn));
        try sys.listen(listen_fd, 65535);

        const epoll_fd = try sys.epollCreate();
        errdefer sys.close(epoll_fd);
        const events = try allocator.alloc(sys.EpollEvent, max_events);
        errdefer allocator.free(events);
        const scratch_in = try allocator.alloc(u8, scratch_len);
        errdefer allocator.free(scratch_in);
        const ready = try allocator.alloc(u64, 1024);
        errdefer allocator.free(ready);
        var event = sys.EpollEvent{
            .events = sys.EPOLL.IN,
            .data = .{ .ptr = listen_ref },
        };
        try sys.epollCtl(epoll_fd, sys.EPOLL.CTL_ADD, listen_fd, &event);

        return .{
            .allocator = allocator,
            .store = store,
            .epoll_fd = epoll_fd,
            .listen_fd = listen_fd,
            .ready = ready,
            .scratch_in = scratch_in,
            .events = events,
        };
    }

    pub fn deinit(self: *EpollServer) void {
        for (self.chunks.items) |chunk| {
            for (chunk) |*slot| {
                if (slot.fd >= 0) sys.close(slot.fd);
            }
            self.allocator.destroy(chunk);
        }
        self.chunks.deinit(self.allocator);
        self.free_ids.deinit(self.allocator);
        self.allocator.free(self.ready);
        self.dirty.deinit(self.allocator);
        for (self.bufs.items) |*maybe_buf| {
            if (maybe_buf.*) |*buf| buf.deinit(self.allocator);
        }
        self.bufs.deinit(self.allocator);
        self.free_bufs.deinit(self.allocator);
        self.allocator.free(self.scratch_in);
        self.allocator.free(self.events);
        sys.close(self.listen_fd);
        sys.close(self.epoll_fd);
    }

    pub fn totalCrashes(self: *EpollServer) u64 {
        return self.crashes.load(.monotonic);
    }

    fn slotPtr(self: *EpollServer, id: u32) *Slot {
        return &self.chunks.items[id / chunk_slots][id % chunk_slots];
    }

    /// A reference is live only if the slot still holds the same
    /// generation and an open fd. Anything else is a stale queue
    /// entry from a previous incarnation of the slot.
    fn validRef(self: *EpollServer, ref: u64) ?u32 {
        const id = refId(ref);
        if (id >= self.slot_count) return null;
        const slot = self.slotPtr(id);
        if (slot.gen != refGen(ref) or slot.fd < 0) return null;
        return id;
    }

    fn pendingOut(self: *EpollServer, slot: *const Slot) usize {
        if (slot.out_idx == no_buf) return 0;
        const buf = self.bufs.items[slot.out_idx].?;
        return buf.items.len - slot.out_off;
    }

    // -- buffer pool -------------------------------------------------------

    /// Obtain a pooled buffer index. Valgrind annotations (no-ops
    /// unless running under valgrind): pooled buffers are marked
    /// undefined on release and defined again on obtain, so a
    /// use-after-recycle read is caught by memcheck instead of
    /// silently reading stale data. Always paired.
    fn obtainBuf(self: *EpollServer) !u32 {
        if (self.free_bufs.pop()) |idx| {
            if (self.bufs.items[idx]) |*buf| {
                std.valgrind.memcheck.makeMemDefined(buf.allocatedSlice());
                self.pooled_bufs -= 1;
            } else {
                self.bufs.items[idx] = .empty;
            }
            return idx;
        }
        // Best-effort pre-reserve so releaseBuf's free-list append
        // cannot fail (it degrades to freeing the buffer, never a
        // leak, if it ever does).
        self.free_bufs.ensureTotalCapacity(
            self.allocator,
            self.bufs.items.len + 1,
        ) catch {};
        try self.bufs.append(self.allocator, .empty);
        return @intCast(self.bufs.items.len - 1);
    }

    fn releaseBuf(self: *EpollServer, idx: u32) void {
        const buf = &self.bufs.items[idx].?;
        if (buf.capacity == 0 or buf.capacity > max_pooled_buf_bytes or
            self.pooled_bufs >= max_pooled_bufs)
        {
            buf.deinit(self.allocator);
            self.bufs.items[idx] = null;
        } else {
            buf.clearRetainingCapacity();
            std.valgrind.memcheck.makeMemUndefined(buf.allocatedSlice());
            self.pooled_bufs += 1;
        }
        self.free_bufs.append(self.allocator, idx) catch {
            // Cannot track the slot for reuse: free the buffer so
            // nothing leaks; the null slot is simply abandoned.
            if (self.bufs.items[idx]) |*b| {
                b.deinit(self.allocator);
                self.bufs.items[idx] = null;
                self.pooled_bufs -= 1;
            }
        };
    }

    fn ensureOutBuf(self: *EpollServer, slot: *Slot) !void {
        if (slot.out_idx == no_buf) slot.out_idx = try self.obtainBuf();
    }

    // -- connection lifecycle ----------------------------------------------

    fn allocSlot(self: *EpollServer, fd: sys.fd_t) !u32 {
        const id = if (self.free_ids.pop()) |free_id| free_id else blk: {
            if (self.slot_count / chunk_slots >= self.chunks.items.len) {
                const chunk = try self.allocator.create([chunk_slots]Slot);
                for (chunk) |*slot| slot.* = .{};
                self.chunks.append(self.allocator, chunk) catch |err| {
                    self.allocator.destroy(chunk);
                    return err;
                };
            }
            const new_id = self.slot_count;
            self.slot_count += 1;
            break :blk new_id;
        };
        const slot = self.slotPtr(id);
        slot.gen +%= 1;
        if (slot.gen == 0) slot.gen = 1;
        slot.fd = fd;
        slot.in_off = 0;
        slot.out_off = 0;
        slot.in_idx = no_buf;
        slot.out_idx = no_buf;
        slot.interest = 0;
        slot.flags = .{};
        return id;
    }

    fn markDead(self: *EpollServer, id: u32) void {
        const slot = self.slotPtr(id);
        if (slot.fd < 0) return;
        sys.epollCtl(self.epoll_fd, sys.EPOLL.CTL_DEL, slot.fd, null) catch {};
        sys.close(slot.fd);
        slot.fd = -1;
        if (slot.in_idx != no_buf) {
            self.releaseBuf(slot.in_idx);
            slot.in_idx = no_buf;
        }
        if (slot.out_idx != no_buf) {
            self.releaseBuf(slot.out_idx);
            slot.out_idx = no_buf;
        }
        slot.in_off = 0;
        slot.out_off = 0;
        slot.interest = 0;
        slot.flags = .{};
        // OOM here only loses slot reuse (the chunk is freed at
        // deinit); queued references to this slot are already
        // invalidated by fd < 0 and the next generation bump.
        self.free_ids.append(self.allocator, id) catch {};
        // A closed socket may have freed the fd accept was waiting
        // for (EMFILE pause).
        if (self.accepts_paused) self.resumeAccepts();
    }

    fn pauseAccepts(self: *EpollServer) void {
        if (self.accepts_paused) return;
        self.accepts_paused = true;
        var event = sys.EpollEvent{
            .events = 0,
            .data = .{ .ptr = listen_ref },
        };
        sys.epollCtl(self.epoll_fd, sys.EPOLL.CTL_MOD, self.listen_fd, &event) catch {};
        std.debug.print("epoll: accept paused (fd quota); resuming on close\n", .{});
    }

    fn resumeAccepts(self: *EpollServer) void {
        self.accepts_paused = false;
        var event = sys.EpollEvent{
            .events = sys.EPOLL.IN,
            .data = .{ .ptr = listen_ref },
        };
        sys.epollCtl(self.epoll_fd, sys.EPOLL.CTL_MOD, self.listen_fd, &event) catch {
            self.accepts_paused = true;
        };
    }

    fn acceptReady(self: *EpollServer) void {
        var accepted: usize = 0;
        while (accepted < max_accepts_per_round) : (accepted += 1) {
            const fd = sys.accept4(
                self.listen_fd,
                posix.SOCK.NONBLOCK | posix.SOCK.CLOEXEC,
            ) catch |err| {
                if (err == error.WouldBlock) return;
                if (err == error.ProcessFdQuotaExceeded or
                    err == error.SystemFdQuotaExceeded)
                {
                    // Level-triggered listen socket would wake
                    // epoll_wait every iteration and spin at 100%
                    // CPU printing errors. Pause until a close.
                    self.pauseAccepts();
                    return;
                }
                std.debug.print("epoll: accept failed: {}\n", .{err});
                return;
            };
            const id = self.allocSlot(fd) catch {
                sys.close(fd);
                return;
            };
            const slot = self.slotPtr(id);
            var event = sys.EpollEvent{
                .events = sys.EPOLL.IN | sys.EPOLL.RDHUP,
                .data = .{ .ptr = makeRef(id, slot.gen) },
            };
            sys.epollCtl(self.epoll_fd, sys.EPOLL.CTL_ADD, fd, &event) catch {
                self.markDead(id);
                continue;
            };
            slot.interest = event.events;
        }
    }

    // -- queues --------------------------------------------------------------

    fn queueReady(self: *EpollServer, id: u32) void {
        const slot = self.slotPtr(id);
        if (slot.fd < 0 or slot.flags.queued) return;
        if (self.ready_tail - self.ready_head == self.ready.len) {
            // Grow the ring (power of two), linearizing entries.
            const new_ring = self.allocator.alloc(u64, self.ready.len * 2) catch {
                self.markDead(id);
                return;
            };
            const mask = self.ready.len - 1;
            var i: usize = 0;
            while (self.ready_head + i < self.ready_tail) : (i += 1) {
                new_ring[i] = self.ready[(self.ready_head + i) & mask];
            }
            self.allocator.free(self.ready);
            self.ready = new_ring;
            self.ready_tail = i;
            self.ready_head = 0;
        }
        slot.flags.queued = true;
        self.ready[self.ready_tail & (self.ready.len - 1)] = makeRef(id, slot.gen);
        self.ready_tail += 1;
    }

    fn markDirty(self: *EpollServer, id: u32) void {
        const slot = self.slotPtr(id);
        if (slot.fd < 0 or slot.flags.dirty or self.pendingOut(slot) == 0) return;
        slot.flags.dirty = true;
        self.dirty.append(self.allocator, makeRef(id, slot.gen)) catch {
            slot.flags.dirty = false;
            self.markDead(id);
        };
    }

    fn updateInterest(self: *EpollServer, id: u32) void {
        const slot = self.slotPtr(id);
        if (slot.fd < 0) return;
        var events: u32 = 0;
        // RDHUP is registered only while we are actually reading.
        // With reads paused or closing, a half-closed peer would
        // otherwise wake epoll_wait every loop and spin the CPU.
        if (!slot.flags.read_paused and !slot.flags.close_after_send and
            !slot.flags.peer_eof)
        {
            events |= sys.EPOLL.IN | sys.EPOLL.RDHUP;
        }
        if (self.pendingOut(slot) > 0) events |= sys.EPOLL.OUT;
        if (events == slot.interest) return;
        var event = sys.EpollEvent{
            .events = events,
            .data = .{ .ptr = makeRef(id, slot.gen) },
        };
        sys.epollCtl(
            self.epoll_fd,
            sys.EPOLL.CTL_MOD,
            slot.fd,
            &event,
        ) catch {
            self.markDead(id);
            return;
        };
        slot.interest = events;
    }

    // -- request processing --------------------------------------------------

    const ExecOutcome = enum { ok, quit, dead };

    /// Execute one line, appending the reply to the slot's out
    /// buffer. The line slice must not alias the out buffer (it
    /// points into scratch or the in buffer).
    fn execLine(self: *EpollServer, id: u32, line: []const u8) ExecOutcome {
        const slot = self.slotPtr(id);
        self.ensureOutBuf(slot) catch {
            self.markDead(id);
            return .dead;
        };
        const out_buf = &self.bufs.items[slot.out_idx].?;
        const result = self.store.executeInto(line, out_buf) catch |err| {
            if (err == error.ActorCrashed) {
                _ = self.crashes.fetchAdd(1, .monotonic);
                std.debug.print(
                    "epoll: connection actor crashed (fd {d}); server continues\n",
                    .{slot.fd},
                );
                self.markDead(id);
                return .dead;
            }
            out_buf.appendSlice(self.allocator, "-ERR internal error\n") catch {
                self.markDead(id);
                return .dead;
            };
            self.markDirty(id);
            return .ok;
        };
        self.markDirty(id);
        return if (result == .quit) .quit else .ok;
    }

    fn lineTooLong(self: *EpollServer, id: u32) void {
        const slot = self.slotPtr(id);
        self.ensureOutBuf(slot) catch {
            self.markDead(id);
            return;
        };
        const out_buf = &self.bufs.items[slot.out_idx].?;
        out_buf.appendSlice(self.allocator, "-ERR line too long\n") catch {
            self.markDead(id);
            return;
        };
        if (slot.in_idx != no_buf) {
            self.releaseBuf(slot.in_idx);
            slot.in_idx = no_buf;
            slot.in_off = 0;
        }
        slot.flags.close_after_send = true;
        self.markDirty(id);
    }

    /// Peer sent EOF (recv 0 / HUP). Pending replies are still
    /// flushed before closing — a client that shutdown(WR) after
    /// its request expects the answer. Interest drops to OUT-only
    /// so the half-close cannot spin the loop.
    fn peerEof(self: *EpollServer, id: u32) void {
        const slot = self.slotPtr(id);
        slot.flags.peer_eof = true;
        if (self.pendingOut(slot) > 0) {
            slot.flags.close_after_send = true;
            self.markDirty(id);
            self.updateInterest(id);
        } else {
            self.markDead(id);
        }
    }

    /// Process at most the fairness budget for one connection.
    /// Returns the number of commands executed.
    fn processConn(self: *EpollServer, id: u32) usize {
        var commands: usize = 0;
        // Level-triggered epoll re-notifies while data remains, so
        // one recv per visit is enough unless it filled the whole
        // buffer (more may already be queued).
        var may_recv = true;
        while (commands < max_commands_per_conn_round) {
            const slot = self.slotPtr(id);
            if (slot.fd < 0 or slot.flags.close_after_send or
                slot.flags.peer_eof) break;

            if (slot.in_idx != no_buf) {
                // Buffered path: partial line / leftover pipeline.
                const in_buf = &self.bufs.items[slot.in_idx].?;
                const buffered = in_buf.items[slot.in_off..];
                if (simd_mod.indexOfNewline(buffered)) |nl| {
                    if (nl > max_line_len) {
                        self.lineTooLong(id);
                        break;
                    }
                    const outcome = self.execLine(id, buffered[0..nl]);
                    if (outcome == .dead or slot.fd < 0) return commands;
                    // Re-fetch: execLine may have grown the buffer
                    // pool array, moving the ArrayList structs.
                    const in_buf2 = &self.bufs.items[slot.in_idx].?;
                    // Advance the consumption offset; compact only
                    // when the dead prefix is large or drained.
                    slot.in_off += @intCast(nl + 1);
                    if (slot.in_off == in_buf2.items.len) {
                        self.releaseBuf(slot.in_idx);
                        slot.in_idx = no_buf;
                        slot.in_off = 0;
                    } else if (slot.in_off >= 4096) {
                        const rest = in_buf2.items[slot.in_off..];
                        std.mem.copyForwards(u8, in_buf2.items[0..rest.len], rest);
                        in_buf2.shrinkRetainingCapacity(rest.len);
                        slot.in_off = 0;
                    }
                    commands += 1;
                    if (outcome == .quit) {
                        slot.flags.close_after_send = true;
                        break;
                    }
                    continue;
                }
                if (buffered.len > max_line_len) {
                    self.lineTooLong(id);
                    break;
                }
                if (slot.flags.read_paused or !may_recv) break;
                in_buf.ensureUnusedCapacity(self.allocator, 256) catch {
                    self.markDead(id);
                    return commands;
                };
                const spare = in_buf.allocatedSlice()[in_buf.items.len..];
                const n = sys.recv(slot.fd, spare, 0) catch |err| {
                    if (err == error.WouldBlock) break;
                    self.markDead(id);
                    return commands;
                };
                if (n == 0) {
                    self.peerEof(id);
                    break;
                }
                in_buf.items.len += n;
                may_recv = n == spare.len;
                continue;
            }

            // Scratch path: no partial line buffered. Recv into the
            // shared scratch and execute complete lines in place.
            if (slot.flags.read_paused or !may_recv) break;
            const n = sys.recv(slot.fd, self.scratch_in, 0) catch |err| {
                if (err == error.WouldBlock) break;
                self.markDead(id);
                return commands;
            };
            if (n == 0) {
                self.peerEof(id);
                break;
            }
            may_recv = n == self.scratch_in.len;
            var data = self.scratch_in[0..n];
            var quit = false;
            while (commands < max_commands_per_conn_round) {
                const nl = simd_mod.indexOfNewline(data) orelse break;
                if (nl > max_line_len) {
                    self.lineTooLong(id);
                    return commands;
                }
                const outcome = self.execLine(id, data[0..nl]);
                if (outcome == .dead or slot.fd < 0) return commands;
                data = data[nl + 1 ..];
                commands += 1;
                if (outcome == .quit) {
                    quit = true;
                    break;
                }
            }
            if (quit) {
                slot.flags.close_after_send = true;
                break;
            }
            if (data.len > 0) {
                // Partial line or budget-exhausted leftover: stash
                // in a pooled buffer; the buffered path (or the
                // fairness requeue) picks it up from there.
                if (simd_mod.indexOfNewline(data) == null and
                    data.len > max_line_len)
                {
                    self.lineTooLong(id);
                    break;
                }
                const idx = self.obtainBuf() catch {
                    self.markDead(id);
                    return commands;
                };
                const buf = &self.bufs.items[idx].?;
                buf.appendSlice(self.allocator, data) catch {
                    self.releaseBuf(idx);
                    self.markDead(id);
                    return commands;
                };
                slot.in_idx = idx;
                slot.in_off = 0;
            }
        }

        const slot = self.slotPtr(id);
        if (slot.fd >= 0 and self.pendingOut(slot) > read_pause_bytes and
            !slot.flags.read_paused)
        {
            slot.flags.read_paused = true;
            self.updateInterest(id);
        }
        return commands;
    }

    fn hasBufferedLine(self: *EpollServer, slot: *const Slot) bool {
        if (slot.in_idx == no_buf) return false;
        const buf = self.bufs.items[slot.in_idx].?;
        return simd_mod.indexOfNewline(buf.items[slot.in_off..]) != null;
    }

    fn processReady(self: *EpollServer) !void {
        var visits: usize = 0;
        var commands: usize = 0;
        while (self.ready_head < self.ready_tail and
            visits < max_conn_visits_per_round and
            commands < max_commands_per_round)
        {
            const ref = self.ready[self.ready_head & (self.ready.len - 1)];
            self.ready_head += 1;
            // Stale references (slot closed/recycled since queueing)
            // are skipped; the queued flag belongs to the current
            // incarnation and must not be cleared for them.
            const id = self.validRef(ref) orelse continue;
            const slot = self.slotPtr(id);
            slot.flags.queued = false;
            if (slot.flags.close_after_send or slot.flags.peer_eof) continue;
            visits += 1;
            commands += self.processConn(id);
            // Fairness: a connection with more complete lines goes
            // to the tail, behind every other ready connection.
            if (slot.fd >= 0 and !slot.flags.close_after_send and
                !slot.flags.peer_eof and self.hasBufferedLine(slot))
            {
                self.queueReady(id);
            }
        }
        if (self.ready_head == self.ready_tail) {
            self.ready_head = 0;
            self.ready_tail = 0;
        }

        // Durability barrier for this batch: WAL records reach the
        // kernel before any reply produced above is sent.
        try self.store.flushWalForReplies();
    }

    fn sendDirty(self: *EpollServer) void {
        var i: usize = 0;
        while (i < self.dirty.items.len) : (i += 1) {
            const id = self.validRef(self.dirty.items[i]) orelse continue;
            const slot = self.slotPtr(id);
            slot.flags.dirty = false;

            var sent_total: usize = 0;
            while (self.pendingOut(slot) > 0 and
                sent_total < max_send_per_conn_round)
            {
                const out_buf = &self.bufs.items[slot.out_idx].?;
                const pending = out_buf.items[slot.out_off..];
                const chunk = pending[0..@min(
                    pending.len,
                    max_send_per_conn_round - sent_total,
                )];
                const sent = sys.send(slot.fd, chunk, sys.MSG.NOSIGNAL) catch |err| {
                    if (err == error.WouldBlock) break;
                    self.markDead(id);
                    break;
                };
                if (sent == 0) break;
                slot.out_off += @intCast(sent);
                sent_total += sent;
            }
            if (slot.fd < 0) continue;

            if (self.pendingOut(slot) == 0) {
                slot.out_off = 0;
                if (slot.flags.close_after_send) {
                    self.markDead(id);
                    continue;
                }
                // Drained: return the buffer to the pool so an idle
                // connection retains no heap I/O memory.
                if (slot.out_idx != no_buf) {
                    self.releaseBuf(slot.out_idx);
                    slot.out_idx = no_buf;
                }
            } else if (slot.out_off > 64 * 1024) {
                const out_buf = &self.bufs.items[slot.out_idx].?;
                const rest = out_buf.items[slot.out_off..];
                std.mem.copyForwards(u8, out_buf.items[0..rest.len], rest);
                out_buf.shrinkRetainingCapacity(rest.len);
                slot.out_off = 0;
            }

            if (slot.flags.read_paused and
                self.pendingOut(slot) < read_resume_bytes)
            {
                slot.flags.read_paused = false;
                self.queueReady(id);
            }
            self.updateInterest(id);
        }
        self.dirty.clearRetainingCapacity();
    }

    pub fn run(self: *EpollServer, port: u16) !void {
        std.debug.print("listening on 0.0.0.0:{d}\n", .{port});
        std.debug.print("net: epoll event-loop path active\n", .{});

        while (true) {
            // No 1 ms WAL-sync wakeups: fdatasync is the WAL
            // background thread's job now.
            const timeout_ms: i32 = if (self.ready_head < self.ready_tail)
                0
            else
                1000;
            const n = try sys.epollWait(self.epoll_fd, self.events, timeout_ms);
            for (self.events[0..n]) |event| {
                if (event.data.ptr == listen_ref) {
                    if (!self.accepts_paused) self.acceptReady();
                    continue;
                }
                const id = self.validRef(event.data.ptr) orelse continue;
                if (event.events & sys.EPOLL.OUT != 0) {
                    self.markDirty(id);
                }
                if (event.events & (sys.EPOLL.IN | sys.EPOLL.RDHUP) != 0) {
                    self.queueReady(id);
                } else if (event.events & sys.EPOLL.ERR != 0) {
                    self.markDead(id);
                } else if (event.events & sys.EPOLL.HUP != 0) {
                    self.peerEof(id);
                }
            }

            try self.processReady();
            self.sendDirty();
        }
    }
};

pub fn serve(
    allocator: std.mem.Allocator,
    store: *Store,
    port: u16,
) !void {
    var server = try EpollServer.init(allocator, store, port);
    defer server.deinit();
    try server.run(port);
}

test "event_loop: slot is 32 bytes" {
    try std.testing.expectEqual(@as(usize, 32), @sizeOf(Slot));
}
