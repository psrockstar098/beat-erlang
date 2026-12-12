//! VM Zig guest actor: the KV/echo protocol executed inside a
//! zwasm instance (wasm32-freestanding, ReleaseFast via build.zig).
//! The host (vm.zig) owns epoll, the store, WAL, gossip and
//! supervision; this module owns protocol parsing, validation and
//! reply formatting, and reaches storage only through the
//! `env.kv_*` host imports.
//!
//! Actor ABI (host validates export signatures at instantiate):
//!   imports env.self_id() i32
//!           env.log(ptr, len) void
//!           env.send(to, ptr, len) i32        (0 ok, -1 no actor/full)
//!           env.spawn(module_id) i32         (new actor id, -1 failed)
//!           env.kv_get(kp,kl,op,oc) i32      (full value len, -1 missing;
//!                                              copies min(len, oc) bytes,
//!                                              len > oc means truncated)
//!           env.kv_set(kp,kl,vp,vl) i32      (0 ok, -1 error)
//!           env.kv_del(kp,kl) i32            (1 deleted, 0 absent, -1 error)
//!           env.kv_incr(kp,kl,out) i32       (0 ok + i64 LE written at out,
//!                                              -1 error — out-param so a
//!                                              legit -1 counter value cannot
//!                                              collide with the error)
//!           env.kv_addset(kp,kl,mp,ml) i32   (0 ok, -1 error)
//!           env.kv_hasset(kp,kl,mp,ml) i32   (1 present, 0 absent)
//!   exports memory, init() void,
//!           handle(ptr, len, out, out_cap) i64
//!             bits 0..31: reply length (<= out_cap)
//!             bit 32:     quit after sending the reply
//!             bits 33..63: zero
//!           msg_buf() i32, out_buf() i32       (host scratch buffers)
//!
//! VM-only commands on top of the raw protocol: VERSION, STATE,
//! SELF, SPAWN, SEND <id> <word>, SPIN (fuel demo). CRASH traps
//! (unreachable) exactly like a crashing Erlang process: the host
//! supervisor restarts this actor and closes the connection.

const std = @import("std");
const options = @import("guest_options");

extern "env" fn self_id() i32;
extern "env" fn log(ptr: [*]const u8, len: i32) void;
extern "env" fn send(to: i32, ptr: [*]const u8, len: i32) i32;
extern "env" fn spawn(module_id: i32) i32;
extern "env" fn kv_get(kp: [*]const u8, kl: i32, op: [*]u8, oc: i32) i32;
extern "env" fn kv_set(kp: [*]const u8, kl: i32, vp: [*]const u8, vl: i32) i32;
extern "env" fn kv_del(kp: [*]const u8, kl: i32) i32;
extern "env" fn kv_incr(kp: [*]const u8, kl: i32, out: *i64) i32;
extern "env" fn kv_addset(kp: [*]const u8, kl: i32, mp: [*]const u8, ml: i32) i32;
extern "env" fn kv_hasset(kp: [*]const u8, kl: i32, mp: [*]const u8, ml: i32) i32;

pub const panic = std.debug.no_panic;

// Sized with the 16 KiB guest stack (build.zig) to fit one
// 64 KiB linear-memory page per instance: 8K msg + 4K out +
// 16K stack + globals. Reply worst case is a 256-byte value or
// an echoed unknown command, both far under 4 KiB.
var msg_storage: [8 * 1024]u8 = undefined;
var out_storage: [4 * 1024]u8 = undefined;
var handled: u64 = 0;

export fn msg_buf() i32 {
    return @intCast(@intFromPtr(&msg_storage));
}

export fn out_buf() i32 {
    return @intCast(@intFromPtr(&out_storage));
}

export fn init() void {
    handled = 0;
    const msg = "vm actor init";
    log(msg.ptr, msg.len);
}

const max_token_len = 256;

fn validToken(tok: []const u8) bool {
    // One shared copy, not inlined at all 9 call sites: guest
    // code is decoded per actor instance, so inlining the SWAR
    // body cost ~13 KiB RSS per actor (measured) for no gain.
    return @call(.never_inline, validTokenInner, .{tok});
}

fn swarPrintable(w: u64) bool {
    // hasless/hasmore (classic bit tricks) flag any byte
    // < 0x21 or > 0x7e in the word; verified exact against the
    // byte loop over all byte values in every position with
    // boundary neighbors + 2M randomized words.
    const ones: u64 = 0x0101_0101_0101_0101;
    const highs: u64 = 0x8080_8080_8080_8080;
    const too_low = (w -% ones * 0x21) & ~w & highs;
    const too_high = (w +% ones * (127 - 0x7e)) | w;
    return (too_low | (too_high & highs)) == 0;
}

fn validTokenInner(tok: []const u8) bool {
    if (tok.len == 0 or tok.len > max_token_len) return false;
    // SWAR range check: this runs interpreted, so per-byte
    // validation of every key/value was a visible slice of
    // handle() (SET was 1039 fuel/cmd before this shape).
    if (tok.len >= 8) {
        var i: usize = 0;
        while (i + 8 < tok.len) : (i += 8) {
            if (!swarPrintable(std.mem.readInt(u64, tok[i..][0..8], .little))) return false;
        }
        // Overlap tail: re-checking the last 8 bytes is the
        // same predicate, no byte loop for the remainder.
        return swarPrintable(std.mem.readInt(u64, tok[tok.len - 8 ..][0..8], .little));
    }
    // Short token (the bench shape: keys/values under 8 bytes):
    // one masked word instead of a byte loop. The 8-byte load
    // may read past the token into the following bytes, so it
    // is only done when the token sits in msg_storage with 8
    // bytes of room — the load then cannot cross the linear
    // memory end. Excess bytes are masked to 'A' (printable),
    // so only token bytes decide.
    const base = @intFromPtr(&msg_storage);
    const ptr = @intFromPtr(tok.ptr);
    if (ptr >= base and ptr + 8 <= base + msg_storage.len) {
        const raw = std.mem.readInt(u64, @as([*]const u8, @ptrFromInt(ptr))[0..8], .little);
        const keep: u64 = (@as(u64, 1) << @intCast(tok.len * 8)) - 1;
        const w = (raw & keep) | (~keep & 0x4141_4141_4141_4141);
        return swarPrintable(w);
    }
    for (tok) |ch| {
        if (ch < 0x21 or ch > 0x7e) return false;
    }
    return true;
}

const Reply = struct {
    buf: []u8,
    len: usize = 0,

    fn add(self: *Reply, s: []const u8) void {
        const n = @min(s.len, self.buf.len - self.len);
        @memcpy(self.buf[self.len..][0..n], s[0..n]);
        self.len += n;
    }

    fn addU64(self: *Reply, v: u64) void {
        var tmp: [20]u8 = undefined;
        var n: usize = 0;
        var x = v;
        if (x == 0) {
            tmp[n] = '0';
            n += 1;
        }
        var rev: [20]u8 = undefined;
        var r: usize = 0;
        while (x > 0) : (x /= 10) {
            rev[r] = @intCast('0' + x % 10);
            r += 1;
        }
        while (r > 0) {
            r -= 1;
            tmp[n] = rev[r];
            n += 1;
        }
        self.add(tmp[0..n]);
    }

    fn addInt(self: *Reply, v: i64) void {
        // Hot replies are small non-negative ints (DEL/HASSET
        // 0|1, SELF/SPAWN/SEND ids): one digit, no division
        // loop, no tmp buffer round-trip.
        if (v >= 0 and v <= 9) {
            self.buf[self.len] = @intCast('0' + v);
            self.len += 1;
            return;
        }
        if (v < 0) {
            self.add("-");
            // Wrapping negate: -%minInt(i64) bit-casts to 2^63,
            // where plain -v would panic/UB.
            self.addU64(@bitCast(-%v));
        } else {
            self.addU64(@intCast(v));
        }
    }
};

fn tokenize(line: []const u8, tokens: *[4][]const u8) ?usize {
    var count: usize = 0;
    var i: usize = 0;
    while (i < line.len) {
        while (i < line.len and (line[i] == ' ' or line[i] == '\t' or line[i] == '\r')) : (i += 1) {}
        if (i >= line.len) break;
        if (count == tokens.len) return null;
        const start = i;
        while (i < line.len and line[i] != ' ' and line[i] != '\t' and line[i] != '\r') : (i += 1) {}
        tokens[count] = line[start..i];
        count += 1;
    }
    return count;
}

fn eql(a: []const u8, b: []const u8) bool {
    return std.mem.eql(u8, a, b);
}

/// Actor id for SEND: decimal i32, optional sign, anything
/// else -1. Hand-rolled so std.fmt stays out of the guest
/// (decoded code is per-actor memory); same acceptance as
/// std.fmt.parseInt(i32, s, 10) for token-shaped input.
fn parseActorId(s: []const u8) i32 {
    if (s.len == 0) return -1;
    var i: usize = 0;
    var neg = false;
    if (s[0] == '+' or s[0] == '-') {
        neg = s[0] == '-';
        i = 1;
        if (s.len == 1) return -1;
    }
    var v: i64 = 0;
    while (i < s.len) : (i += 1) {
        const ch = s[i];
        if (ch < '0' or ch > '9') return -1;
        v = v * 10 + (ch - '0');
        if (v > 2147483648) return -1;
    }
    const signed = if (neg) -v else v;
    if (signed > 2147483647 or signed < -2147483648) return -1;
    return @intCast(signed);
}

fn unknown(reply: *Reply, cmd: []const u8) void {
    // Never reflect raw client bytes: echo only a short printable
    // token, else a generic error (same rule as the raw path).
    if (cmd.len <= 64 and validToken(cmd)) {
        reply.add("-ERR unknown command '");
        reply.add(cmd);
        reply.add("'\n");
    } else {
        reply.add("-ERR unknown command\n");
    }
}

/// Dispatch by command length, then first byte(s): most
/// commands reach their eql confirm in one guard instead of
/// walking the bucket. Returns quit.
fn run(cmd: []const u8, args: []const []const u8, reply: *Reply) bool {
    switch (cmd.len) {
        3 => {
            if (cmd[0] == 'G' and eql(cmd, "GET")) {
                if (args.len != 1) {
                    reply.add("-ERR GET needs <key>\n");
                } else {
                    // Value lands after the '$' prefix in the reply buffer.
                    const cap: i32 = @intCast(reply.buf.len - 2);
                    const n = kv_get(args[0].ptr, @intCast(args[0].len), reply.buf.ptr + 1, cap);
                    if (n == -2) {
                        reply.add("-ERR bad key\n");
                    } else if (n < 0) {
                        reply.add("$-1\n");
                    } else if (n > cap) {
                        reply.add("-ERR value too large\n");
                    } else {
                        reply.buf[0] = '$';
                        reply.len = 1 + @as(usize, @intCast(n));
                        reply.add("\n");
                    }
                }
            } else if (cmd[0] == 'S' and eql(cmd, "SET")) {
                if (args.len != 2) {
                    reply.add("-ERR SET needs <key> <value>\n");
                } else {
                    const rc = kv_set(args[0].ptr, @intCast(args[0].len), args[1].ptr, @intCast(args[1].len));
                    if (rc == -2) {
                        reply.add("-ERR key/value must be printable ASCII, max 256 bytes, no spaces\n");
                    } else if (rc != 0) {
                        reply.add("-ERR store error\n");
                    } else {
                        reply.add("+OK\n");
                    }
                }
            } else if (cmd[0] == 'D' and eql(cmd, "DEL")) {
                if (args.len != 1) {
                    reply.add("-ERR DEL needs <key>\n");
                } else {
                    const rc = kv_del(args[0].ptr, @intCast(args[0].len));
                    if (rc == -2) {
                        reply.add("-ERR bad key\n");
                    } else if (rc < 0) {
                        reply.add("-ERR store error\n");
                    } else {
                        reply.add(":");
                        reply.addInt(rc);
                        reply.add("\n");
                    }
                }
            } else unknown(reply, cmd);
        },
        4 => {
            if (cmd[0] == 'P' and eql(cmd, "PING")) {
                if (args.len != 0) reply.add("-ERR PING takes no arguments\n") else reply.add("+PONG\n");
            } else if (cmd[0] == 'Q' and eql(cmd, "QUIT")) {
                reply.add("+BYE\n");
                return true;
            } else if (cmd[0] == 'S' and cmd[1] == 'E' and eql(cmd, "SELF")) {
                reply.add(":");
                reply.addInt(self_id());
                reply.add("\n");
            } else if (cmd[0] == 'S' and cmd[1] == 'E' and eql(cmd, "SEND")) {
                if (args.len != 2) {
                    reply.add("-ERR SEND needs <actor-id> <word>\n");
                } else {
                    const to = parseActorId(args[0]);
                    reply.add(":");
                    reply.addInt(if (to < 0) -1 else send(to, args[1].ptr, @intCast(args[1].len)));
                    reply.add("\n");
                }
            } else if (cmd[0] == 'S' and cmd[1] == 'P' and eql(cmd, "SPIN")) {
                // Fuel demo: never returns on its own. The host
                // fuel budget traps this with OutOfFuel and
                // restarts the actor; every other actor keeps
                // serving (preemptive fairness).
                var x: u64 = 0;
                while (true) {
                    x +%= 1;
                    std.mem.doNotOptimizeAway(x);
                }
            } else if (cmd[0] == 'I' and eql(cmd, "INCR")) {
                if (args.len != 1) {
                    reply.add("-ERR INCR needs <key>\n");
                } else {
                    var value: i64 = 0;
                    const rc = kv_incr(args[0].ptr, @intCast(args[0].len), &value);
                    if (rc == -2) {
                        reply.add("-ERR bad key\n");
                    } else if (rc != 0) {
                        reply.add("-ERR store error\n");
                    } else {
                        reply.add(":");
                        reply.addInt(value);
                        reply.add("\n");
                    }
                }
            } else unknown(reply, cmd);
        },
        5 => {
            if (cmd[0] == 'C' and eql(cmd, "CRASH")) {
                // @trap, not unreachable: unreachable is UB in
                // ReleaseFast and the compiler may optimize the
                // comparison away.
                @trap();
            } else if (cmd[0] == 'S' and cmd[1] == 'T' and eql(cmd, "STATE")) {
                reply.add(":");
                reply.addU64(handled);
                reply.add("\n");
            } else if (cmd[0] == 'S' and cmd[1] == 'P' and eql(cmd, "SPAWN")) {
                reply.add(":");
                reply.addInt(spawn(0));
                reply.add("\n");
            } else unknown(reply, cmd);
        },
        6 => {
            if (cmd[0] == 'A' and eql(cmd, "ADDSET")) {
                if (args.len != 2) {
                    reply.add("-ERR ADDSET needs <key> <member>\n");
                } else {
                    const rc = kv_addset(args[0].ptr, @intCast(args[0].len), args[1].ptr, @intCast(args[1].len));
                    if (rc == -2) {
                        reply.add("-ERR key/member must be printable ASCII, max 256 bytes, no spaces\n");
                    } else if (rc != 0) {
                        reply.add("-ERR store error\n");
                    } else {
                        reply.add("+OK\n");
                    }
                }
            } else if (cmd[0] == 'H' and eql(cmd, "HASSET")) {
                if (args.len != 2) {
                    reply.add("-ERR HASSET needs <key> <member>\n");
                } else {
                    const rc = kv_hasset(args[0].ptr, @intCast(args[0].len), args[1].ptr, @intCast(args[1].len));
                    if (rc == -2) {
                        reply.add("-ERR bad key/member\n");
                    } else {
                        reply.add(":");
                        reply.addInt(rc);
                        reply.add("\n");
                    }
                }
            } else unknown(reply, cmd);
        },
        7 => {
            if (cmd[0] == 'V' and eql(cmd, "VERSION")) {
                reply.add("+VM");
                reply.addInt(options.guest_version);
                reply.add("\n");
            } else unknown(reply, cmd);
        },
        else => unknown(reply, cmd),
    }
    return false;
}

export fn handle(ptr: [*]const u8, len: i32, out: [*]u8, out_cap: i32) i64 {
    handled += 1;
    const line = ptr[0..@intCast(len)];
    var reply = Reply{ .buf = out[0..@intCast(out_cap)] };
    var tokens: [4][]const u8 = undefined;
    const count = tokenize(line, &tokens) orelse {
        reply.add("-ERR too many arguments\n");
        return @intCast(reply.len);
    };
    if (count == 0) {
        reply.add("-ERR empty command\n");
        return @intCast(reply.len);
    }
    const quit = run(tokens[0], tokens[1..count], &reply);
    const quit_bit: i64 = if (quit) @as(i64, 1) << 32 else 0;
    return @as(i64, @intCast(reply.len)) | quit_bit;
}
