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
extern "env" fn kv_delset(kp: [*]const u8, kl: i32, mp: [*]const u8, ml: i32) i32;
extern "env" fn kv_card(kp: [*]const u8, kl: i32) i32;
extern "env" fn kv_members(kp: [*]const u8, kl: i32, op: [*]u8, oc: i32) i32;
extern "env" fn kv_incrby(kp: [*]const u8, kl: i32, delta: i64, out: *i64) i32;
extern "env" fn kv_expire(kp: [*]const u8, kl: i32, seconds: i64) i32;
extern "env" fn kv_ttl(kp: [*]const u8, kl: i32, out: *i64) i32;
extern "env" fn kv_publish(cp: [*]const u8, cl: i32, mp: [*]const u8, ml: i32) i32;
extern "env" fn kv_hset(kp: [*]const u8, kl: i32, fp: [*]const u8, fl: i32, vp: [*]const u8, vl: i32) i32;
extern "env" fn kv_hget(kp: [*]const u8, kl: i32, fp: [*]const u8, fl: i32, op: [*]u8, oc: i32) i32;
extern "env" fn kv_hdel(kp: [*]const u8, kl: i32, fp: [*]const u8, fl: i32) i32;
extern "env" fn kv_hlen(kp: [*]const u8, kl: i32) i32;
extern "env" fn kv_hincrby(kp: [*]const u8, kl: i32, fp: [*]const u8, fl: i32, delta: i64, out: *i64) i32;
extern "env" fn kv_hgetall(kp: [*]const u8, kl: i32, op: [*]u8, oc: i32) i32;
extern "env" fn kv_channels(pp: [*]const u8, pl: i32, op: [*]u8, oc: i32) i32;

pub const panic = std.debug.no_panic;

// Sized with the 16 KiB guest stack (build.zig) to fit one
// 64 KiB linear-memory page per instance: 8K msg + 16K out +
// 16K stack + globals. The 16K out buffer covers a 4096-byte
// GET value and MEMBERS replies up to 16 KiB (raw MEMBERS is
// uncapped; beyond that the guest replies -ERR value too
// large, a documented VM edge).
var msg_storage: [8 * 1024]u8 = undefined;
var out_storage: [16 * 1024]u8 = undefined;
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

fn tokenize(line: []const u8, tokens: *[4][]const u8) usize {
    var count: usize = 0;
    var i: usize = 0;
    while (i < line.len) {
        while (i < line.len and line[i] == ' ') : (i += 1) {}
        if (i >= line.len) break;
        const start = i;
        while (i < line.len and line[i] != ' ') : (i += 1) {}
        if (count < tokens.len) tokens[count] = line[start..i];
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

/// Strict wire integer (docs/protocol.md): optional '-',
/// digits only, no '+', no leading zeros, i64 range.
fn parseStrictI64(text: []const u8) ?i64 {
    if (text.len == 0) return null;
    var i: usize = 0;
    var neg = false;
    if (text[0] == '-') {
        neg = true;
        i = 1;
        if (text.len == 1) return null;
    }
    if (text.len - i > 1 and text[i] == '0') return null;
    var value: u64 = 0;
    while (i < text.len) : (i += 1) {
        const ch = text[i];
        if (ch < '0' or ch > '9') return null;
        value = value * 10 + (ch - '0');
        if (value > 9223372036854775808) return null;
    }
    if (neg) {
        if (value == 9223372036854775808) return -9223372036854775808;
        return -@as(i64, @intCast(value));
    }
    if (value > 9223372036854775807) return null;
    return @intCast(value);
}

fn unknown(reply: *Reply) void {
    // Spec: exact string, input never reflected back.
    reply.add("-ERR unknown command\n");
}

const err_key = "-ERR key must be printable ASCII, 1-256 bytes\n";
const err_value = "-ERR value must be printable ASCII, 1-4096 bytes\n";
const err_int = "-ERR value is not an integer or out of range\n";
const err_hello2 = "-ERR value requires HELLO 2\n";

fn wrongArgs(reply: *Reply, cmd: []const u8) void {
    reply.add("-ERR wrong number of arguments for ");
    reply.add(cmd);
    reply.add("\n");
}

/// Dispatch by command length, then first byte(s). `argc` is
/// the true argument count (may exceed args.len when the line
/// had more tokens than the tokenize buffer holds). Returns
/// quit. Reply/error bytes match docs/protocol.md exactly;
/// SUBSCRIBE never reaches the guest (host-intercepted).
fn run(cmd: []const u8, args: []const []const u8, argc: usize, reply: *Reply) bool {
    switch (cmd.len) {
        3 => {
            if (cmd[0] == 'G' and eql(cmd, "GET")) {
                if (argc != 1) {
                    wrongArgs(reply, "GET");
                } else {
                    const cap: i32 = @intCast(reply.buf.len - 2);
                    const n = kv_get(args[0].ptr, @intCast(args[0].len), reply.buf.ptr + 1, cap);
                    if (n == -2) {
                        reply.add(err_key);
                    } else if (n == -4) {
                        reply.add(err_hello2);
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
                if (argc != 2) {
                    wrongArgs(reply, "SET");
                } else {
                    const rc = kv_set(args[0].ptr, @intCast(args[0].len), args[1].ptr, @intCast(args[1].len));
                    if (rc == -2) {
                        reply.add(err_key);
                    } else if (rc == -3) {
                        reply.add(err_value);
                    } else if (rc != 0) {
                        reply.add("-ERR store error\n");
                    } else {
                        reply.add("+OK\n");
                    }
                }
            } else if (cmd[0] == 'D' and eql(cmd, "DEL")) {
                if (argc != 1) {
                    wrongArgs(reply, "DEL");
                } else {
                    const rc = kv_del(args[0].ptr, @intCast(args[0].len));
                    if (rc == -2) {
                        reply.add(err_key);
                    } else if (rc < 0) {
                        reply.add("-ERR store error\n");
                    } else {
                        reply.add(":");
                        reply.addInt(rc);
                        reply.add("\n");
                    }
                }
            } else if (cmd[0] == 'T' and eql(cmd, "TTL")) {
                if (argc != 1) {
                    wrongArgs(reply, "TTL");
                } else {
                    var value: i64 = 0;
                    const rc = kv_ttl(args[0].ptr, @intCast(args[0].len), &value);
                    if (rc == -2) {
                        reply.add(err_key);
                    } else if (rc != 0) {
                        reply.add("-ERR store error\n");
                    } else {
                        reply.add(":");
                        reply.addInt(value);
                        reply.add("\n");
                    }
                }
            } else unknown(reply);
        },
        4 => {
            if (cmd[0] == 'P' and eql(cmd, "PING")) {
                if (argc != 0) wrongArgs(reply, "PING") else reply.add("+PONG\n");
            } else if (cmd[0] == 'Q' and eql(cmd, "QUIT")) {
                // Spec: no reply, connection closes.
                if (argc != 0) wrongArgs(reply, "QUIT") else return true;
            } else if (cmd[0] == 'S' and cmd[1] == 'E' and eql(cmd, "SELF")) {
                reply.add(":");
                reply.addInt(self_id());
                reply.add("\n");
            } else if (cmd[0] == 'S' and cmd[1] == 'E' and eql(cmd, "SEND")) {
                if (argc != 2) {
                    reply.add("-ERR SEND needs <actor-id> <word>\n");
                } else {
                    const to = parseActorId(args[0]);
                    reply.add(":");
                    reply.addInt(if (to < 0) -1 else send(to, args[1].ptr, @intCast(args[1].len)));
                    reply.add("\n");
                }
            } else if (cmd[0] == 'S' and cmd[1] == 'P' and eql(cmd, "SPIN")) {
                var x: u64 = 0;
                while (true) {
                    x +%= 1;
                    std.mem.doNotOptimizeAway(x);
                }
            } else if (cmd[0] == 'I' and eql(cmd, "INCR")) {
                if (argc != 1) {
                    wrongArgs(reply, "INCR");
                } else {
                    var value: i64 = 0;
                    const rc = kv_incr(args[0].ptr, @intCast(args[0].len), &value);
                    if (rc == -2) {
                        reply.add(err_key);
                    } else if (rc != 0) {
                        reply.add("-ERR store error\n");
                    } else {
                        reply.add(":");
                        reply.addInt(value);
                        reply.add("\n");
                    }
                }
            } else if (cmd[0] == 'D' and eql(cmd, "DECR")) {
                if (argc != 1 and argc != 2) {
                    wrongArgs(reply, "DECR");
                } else {
                    var magnitude: i64 = 1;
                    var bad = false;
                    if (argc == 2) {
                        if (parseStrictI64(args[1])) |v| {
                            magnitude = v;
                        } else {
                            reply.add(err_int);
                            bad = true;
                        }
                        if (!bad and magnitude < 0) {
                            reply.add("-ERR decrement delta must not be negative\n");
                            bad = true;
                        }
                    }
                    if (!bad) {
                        var value: i64 = 0;
                        const rc = kv_incrby(args[0].ptr, @intCast(args[0].len), -magnitude, &value);
                        if (rc == -2) {
                            reply.add(err_key);
                        } else if (rc == -3) {
                            reply.add("-ERR increment or decrement would overflow\n");
                        } else if (rc != 0) {
                            reply.add("-ERR store error\n");
                        } else {
                            reply.add(":");
                            reply.addInt(value);
                            reply.add("\n");
                        }
                    }
                }
            } else if (cmd[0] == 'H' and eql(cmd, "HSET")) {
                if (argc != 3) {
                    wrongArgs(reply, "HSET");
                } else {
                    const rc = kv_hset(args[0].ptr, @intCast(args[0].len), args[1].ptr, @intCast(args[1].len), args[2].ptr, @intCast(args[2].len));
                    if (rc == -2) {
                        reply.add(err_key);
                    } else if (rc == -3) {
                        reply.add(err_value);
                    } else if (rc < 0) {
                        reply.add("-ERR store error\n");
                    } else {
                        reply.add(":");
                        reply.addInt(rc);
                        reply.add("\n");
                    }
                }
            } else if (cmd[0] == 'H' and eql(cmd, "HGET")) {
                if (argc != 2) {
                    wrongArgs(reply, "HGET");
                } else {
                    const cap: i32 = @intCast(reply.buf.len - 2);
                    const n = kv_hget(args[0].ptr, @intCast(args[0].len), args[1].ptr, @intCast(args[1].len), reply.buf.ptr + 1, cap);
                    if (n == -2) {
                        reply.add(err_key);
                    } else if (n == -4) {
                        reply.add(err_hello2);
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
            } else if (cmd[0] == 'H' and eql(cmd, "HDEL")) {
                if (argc != 2) {
                    wrongArgs(reply, "HDEL");
                } else {
                    const rc = kv_hdel(args[0].ptr, @intCast(args[0].len), args[1].ptr, @intCast(args[1].len));
                    if (rc == -2) {
                        reply.add(err_key);
                    } else if (rc < 0) {
                        reply.add("-ERR store error\n");
                    } else {
                        reply.add(":");
                        reply.addInt(rc);
                        reply.add("\n");
                    }
                }
            } else if (cmd[0] == 'H' and eql(cmd, "HLEN")) {
                if (argc != 1) {
                    wrongArgs(reply, "HLEN");
                } else {
                    const rc = kv_hlen(args[0].ptr, @intCast(args[0].len));
                    if (rc == -2) {
                        reply.add(err_key);
                    } else if (rc < 0) {
                        reply.add("-ERR store error\n");
                    } else {
                        reply.add(":");
                        reply.addInt(rc);
                        reply.add("\n");
                    }
                }
            } else if (cmd[0] == 'C' and eql(cmd, "CARD")) {
                if (argc != 1) {
                    wrongArgs(reply, "CARD");
                } else {
                    const rc = kv_card(args[0].ptr, @intCast(args[0].len));
                    if (rc == -2) {
                        reply.add(err_key);
                    } else if (rc < 0) {
                        reply.add("-ERR store error\n");
                    } else {
                        reply.add(":");
                        reply.addInt(rc);
                        reply.add("\n");
                    }
                }
            } else unknown(reply);
        },
        5 => {
            if (cmd[0] == 'C' and eql(cmd, "CRASH")) {
                @trap();
            } else if (cmd[0] == 'S' and cmd[1] == 'T' and eql(cmd, "STATE")) {
                reply.add(":");
                reply.addU64(handled);
                reply.add("\n");
            } else if (cmd[0] == 'S' and cmd[1] == 'P' and eql(cmd, "SPAWN")) {
                reply.add(":");
                reply.addInt(spawn(0));
                reply.add("\n");
            } else unknown(reply);
        },
        6 => {
            if (cmd[0] == 'A' and eql(cmd, "ADDSET")) {
                if (argc != 2) {
                    wrongArgs(reply, "ADDSET");
                } else {
                    const rc = kv_addset(args[0].ptr, @intCast(args[0].len), args[1].ptr, @intCast(args[1].len));
                    if (rc == -2) {
                        reply.add(err_key);
                    } else if (rc != 0) {
                        reply.add("-ERR store error\n");
                    } else {
                        reply.add("+OK\n");
                    }
                }
            } else if (cmd[0] == 'H' and eql(cmd, "HASSET")) {
                if (argc != 2) {
                    wrongArgs(reply, "HASSET");
                } else {
                    const rc = kv_hasset(args[0].ptr, @intCast(args[0].len), args[1].ptr, @intCast(args[1].len));
                    if (rc == -2) {
                        reply.add(err_key);
                    } else {
                        reply.add(":");
                        reply.addInt(rc);
                        reply.add("\n");
                    }
                }
            } else if (cmd[0] == 'D' and eql(cmd, "DELSET")) {
                if (argc != 2) {
                    wrongArgs(reply, "DELSET");
                } else {
                    const rc = kv_delset(args[0].ptr, @intCast(args[0].len), args[1].ptr, @intCast(args[1].len));
                    if (rc == -2) {
                        reply.add(err_key);
                    } else if (rc < 0) {
                        reply.add("-ERR store error\n");
                    } else {
                        reply.add(":");
                        reply.addInt(rc);
                        reply.add("\n");
                    }
                }
            } else if (cmd[0] == 'I' and eql(cmd, "INCRBY")) {
                if (argc != 2) {
                    wrongArgs(reply, "INCRBY");
                } else if (parseStrictI64(args[1])) |delta| {
                    var value: i64 = 0;
                    const rc = kv_incrby(args[0].ptr, @intCast(args[0].len), delta, &value);
                    if (rc == -2) {
                        reply.add(err_key);
                    } else if (rc == -3) {
                        reply.add("-ERR increment or decrement would overflow\n");
                    } else if (rc != 0) {
                        reply.add("-ERR store error\n");
                    } else {
                        reply.add(":");
                        reply.addInt(value);
                        reply.add("\n");
                    }
                } else {
                    reply.add(err_int);
                }
            } else if (cmd[0] == 'E' and eql(cmd, "EXPIRE")) {
                if (argc != 2) {
                    wrongArgs(reply, "EXPIRE");
                } else if (parseStrictI64(args[1])) |seconds| {
                    if (seconds < 0 or seconds > 2147483647) {
                        reply.add("-ERR invalid expire time\n");
                    } else {
                        const rc = kv_expire(args[0].ptr, @intCast(args[0].len), seconds);
                        if (rc == -2) {
                            reply.add(err_key);
                        } else if (rc < 0) {
                            reply.add("-ERR store error\n");
                        } else {
                            reply.add(":");
                            reply.addInt(rc);
                            reply.add("\n");
                        }
                    }
                } else {
                    reply.add(err_int);
                }
            } else unknown(reply);
        },
        7 => {
            if (cmd[0] == 'V' and eql(cmd, "VERSION")) {
                reply.add("+VM");
                reply.addInt(options.guest_version);
                reply.add("\n");
            } else if (cmd[0] == 'M' and eql(cmd, "MEMBERS")) {
                if (argc != 1) {
                    wrongArgs(reply, "MEMBERS");
                } else {
                    const cap: i32 = @intCast(reply.buf.len);
                    const n = kv_members(args[0].ptr, @intCast(args[0].len), reply.buf.ptr, cap);
                    if (n == -2) {
                        reply.add(err_key);
                    } else if (n == -3) {
                        // Documented VM edge: reply exceeds the
                        // 16 KiB guest out buffer (raw has no cap).
                        reply.add("-ERR value too large\n");
                    } else if (n < 0) {
                        reply.add("-ERR store error\n");
                    } else {
                        reply.len = @intCast(n);
                    }
                }
            } else if (cmd[0] == 'H' and eql(cmd, "HGETALL")) {
                if (argc != 1) {
                    wrongArgs(reply, "HGETALL");
                } else {
                    const cap: i32 = @intCast(reply.buf.len);
                    const n = kv_hgetall(args[0].ptr, @intCast(args[0].len), reply.buf.ptr, cap);
                    if (n == -2) {
                        reply.add(err_key);
                    } else if (n == -4) {
                        reply.add(err_hello2);
                    } else if (n == -3) {
                        reply.add("-ERR value too large\n");
                    } else if (n < 0) {
                        reply.add("-ERR store error\n");
                    } else {
                        reply.len = @intCast(n);
                    }
                }
            } else if (cmd[0] == 'H' and eql(cmd, "HINCRBY")) {
                if (argc != 3) {
                    wrongArgs(reply, "HINCRBY");
                } else if (parseStrictI64(args[2])) |delta| {
                    var value: i64 = 0;
                    const rc = kv_hincrby(args[0].ptr, @intCast(args[0].len), args[1].ptr, @intCast(args[1].len), delta, &value);
                    if (rc == -2) {
                        reply.add(err_key);
                    } else if (rc == -3) {
                        reply.add("-ERR increment or decrement would overflow\n");
                    } else if (rc == -4) {
                        reply.add("-ERR hash value is not an integer\n");
                    } else if (rc != 0) {
                        reply.add("-ERR store error\n");
                    } else {
                        reply.add(":");
                        reply.addInt(value);
                        reply.add("\n");
                    }
                } else {
                    reply.add(err_int);
                }
            } else if (cmd[0] == 'P' and eql(cmd, "PUBLISH")) {
                if (argc != 2) {
                    wrongArgs(reply, "PUBLISH");
                } else {
                    const rc = kv_publish(args[0].ptr, @intCast(args[0].len), args[1].ptr, @intCast(args[1].len));
                    if (rc == -2) {
                        reply.add(err_key);
                    } else if (rc == -3) {
                        reply.add(err_value);
                    } else if (rc < 0) {
                        reply.add("-ERR store error\n");
                    } else {
                        reply.add(":");
                        reply.addInt(rc);
                        reply.add("\n");
                    }
                }
            } else unknown(reply);
        },
        8 => {
            if (cmd[0] == 'C' and eql(cmd, "CHANNELS")) {
                if (argc > 1) {
                    wrongArgs(reply, "CHANNELS");
                } else {
                    const cap: i32 = @intCast(reply.buf.len);
                    const pp: [*]const u8 = if (argc == 1) args[0].ptr else reply.buf.ptr;
                    const pl: i32 = if (argc == 1) @intCast(args[0].len) else 0;
                    const n = kv_channels(pp, pl, reply.buf.ptr, cap);
                    if (n == -2) {
                        // Host returns -2 for both a bad token
                        // and an invalid pattern; distinguish by
                        // re-checking token shape here.
                        if (argc == 1 and validToken(args[0])) {
                            reply.add("-ERR invalid pattern\n");
                        } else {
                            reply.add(err_key);
                        }
                    } else if (n == -3) {
                        reply.add("-ERR value too large\n");
                    } else if (n < 0) {
                        reply.add("-ERR store error\n");
                    } else {
                        reply.len = @intCast(n);
                    }
                }
            } else unknown(reply);
        },
        else => unknown(reply),
    }
    return false;
}

export fn handle(ptr: [*]const u8, len: i32, out: [*]u8, out_cap: i32) i64 {
    handled += 1;
    var line = ptr[0..@intCast(len)];
    if (line.len > 0 and line[line.len - 1] == '\r')
        line = line[0 .. line.len - 1];
    var reply = Reply{ .buf = out[0..@intCast(out_cap)] };
    var tokens: [4][]const u8 = undefined;
    const count = tokenize(line, &tokens);
    if (count == 0) {
        reply.add("-ERR empty command\n");
        return @intCast(reply.len);
    }
    const filled = @min(count, tokens.len);
    const quit = run(tokens[0], tokens[1..filled], count - 1, &reply);
    const quit_bit: i64 = if (quit) @as(i64, 1) << 32 else 0;
    return @as(i64, @intCast(reply.len)) | quit_bit;
}
