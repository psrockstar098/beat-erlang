//! SIMD / crypto helpers.
//!
//! Honest labelling (see README capability matrix):
//! * `hashBytes` / `keysEqual` are HAND-BUILT SIMD: Zig `@Vector` code that
//!   lowers to AVX2/AVX512 on this CPU (the compiler emits `vpxor`/`vpcmpeqb`
//!   etc.; check with `objdump -d` on the built binary). There is no
//!   third-party SIMD library here because none was needed — Zig's own
//!   vector lowering is the assembly path.
//! * `sha256` is C/ASM-LIBRARY-BACKED: OpenSSL libcrypto's EVP interface,
//!   whose SHA-256 is hand-optimized assembly on x86_64 (AVX2/SHA-NI paths
//!   inside libcrypto). Used for snapshot/WAL integrity digests.

const std = @import("std");
const build_options = @import("build_options");

const have_openssl = build_options.have_tls;
const c = if (have_openssl) @import("c_openssl") else struct {};

/// 4-lane vectorized FNV-1a hash.
///
/// The input is split into 4 independent lanes hashed in parallel with a
/// `@Vector(4, u64)`; lanes are combined at the end. A scalar reference
/// implementation of the same 4-lane algorithm lives in `hashBytesScalar`
/// and the test proves both agree byte-for-byte.
pub fn hashBytes(data: []const u8) u64 {
    const lanes: @Vector(4, u64) = @splat(0xcbf29ce484222325);
    const prime: @Vector(4, u64) = @splat(0x100000001b3);
    var state = lanes;
    var i: usize = 0;
    // Process 4 bytes per step, one per lane.
    while (i + 4 <= data.len) : (i += 4) {
        const bytes: @Vector(4, u8) = .{ data[i], data[i + 1], data[i + 2], data[i + 3] };
        const widened: @Vector(4, u64) = bytes;
        state ^= widened;
        state *%= prime;
    }
    // Tail bytes (0..3 of them), one per lane. Lanes without a tail byte
    // must NOT be stepped ((state ^ 0) * prime != state), so build a mask
    // and select per lane. (Runtime indexing into a @Vector is illegal in
    // Zig 0.17 — vectors only take comptime-known indices.)
    const tail_len = data.len - i;
    if (tail_len > 0) {
        var tail: [4]u64 = .{ 0, 0, 0, 0 };
        var mask_arr: [4]bool = .{ false, false, false, false };
        for (0..tail_len) |t| {
            tail[t] = data[i + t];
            mask_arr[t] = true;
        }
        const tail_v: @Vector(4, u64) = tail;
        const mask: @Vector(4, bool) = mask_arr;
        const stepped = (state ^ tail_v) *% prime;
        state = @select(u64, mask, stepped, state);
    }
    // Combine lanes.
    return @reduce(.Xor, state);
}

/// Scalar reference for the same 4-lane algorithm (used by the test).
pub fn hashBytesScalar(data: []const u8) u64 {
    var state = [4]u64{ 0xcbf29ce484222325, 0xcbf29ce484222325, 0xcbf29ce484222325, 0xcbf29ce484222325 };
    var i: usize = 0;
    while (i + 4 <= data.len) : (i += 4) {
        for (0..4) |lane| {
            state[lane] ^= data[i + lane];
            state[lane] *%= 0x100000001b3;
        }
    }
    var lane: usize = 0;
    while (i < data.len) : (i += 1) {
        state[lane] ^= data[i];
        state[lane] *%= 0x100000001b3;
        lane = (lane + 1) % 4;
    }
    return state[0] ^ state[1] ^ state[2] ^ state[3];
}

/// Vectorized fixed-size key comparison: true when the first `n` bytes of
/// `a` and `b` are equal, compared 16 bytes at a time with `@Vector(16, u8)`.
/// Used by the LSM memtable key comparisons on the hot path.
pub fn keysEqual(a: []const u8, b: []const u8) bool {
    if (a.len != b.len) return false;
    var i: usize = 0;
    while (i + 16 <= a.len) : (i += 16) {
        const va: @Vector(16, u8) = a[i..][0..16].*;
        const vb: @Vector(16, u8) = b[i..][0..16].*;
        if (!@reduce(.And, va == vb)) return false;
    }
    while (i < a.len) : (i += 1) {
        if (a[i] != b[i]) return false;
    }
    return true;
}

/// Vectorized bytewise "starts with" check, 16 bytes at a time.
pub fn startsWith(haystack: []const u8, needle: []const u8) bool {
    if (needle.len > haystack.len) return false;
    return keysEqual(haystack[0..needle.len], needle);
}

/// SHA-256 via OpenSSL EVP (assembly-backed inside libcrypto).
/// Returns error.Sha256Unavailable when OpenSSL was not present at build time.
pub fn sha256(data: []const u8) ![32]u8 {
    if (!have_openssl) return error.Sha256Unavailable;
    var digest: [32]u8 = undefined;
    var digest_len: usize = 0;
    // EVP_Q_digest is the one-shot interface; returns 1 on success.
    if (c.EVP_Q_digest(null, "SHA256", null, data.ptr, data.len, &digest, &digest_len) != 1) {
        return error.Sha256Failed;
    }
    return digest;
}

/// Hex-encode a digest for logs / snapshot headers.
pub fn hexEncode(digest: []const u8, out: []u8) []u8 {
    const hex = "0123456789abcdef";
    std.debug.assert(out.len >= digest.len * 2);
    for (digest, 0..) |b, i| {
        out[i * 2] = hex[b >> 4];
        out[i * 2 + 1] = hex[b & 0x0f];
    }
    return out[0 .. digest.len * 2];
}

test "simd hash matches scalar reference" {
    const testing = std.testing;
    const cases = [_][]const u8{
        "",
        "a",
        "hello",
        "0123456789abcdef",
        "the quick brown fox jumps over the lazy dog",
    };
    for (cases) |input| {
        try testing.expectEqual(hashBytesScalar(input), hashBytes(input));
    }
    // Long inputs crossing many vector lanes.
    var k100: [100]u8 = undefined;
    @memset(&k100, 'k');
    var x101: [101]u8 = undefined;
    @memset(&x101, 'x');
    try testing.expectEqual(hashBytesScalar(&k100), hashBytes(&k100));
    try testing.expectEqual(hashBytesScalar(&x101), hashBytes(&x101));
    // Different inputs hash differently (sanity, not a proof of quality).
    try testing.expect(hashBytes("key-a") != hashBytes("key-b"));
    try testing.expect(hashBytes("key-a") != hashBytes("key-a "));
}

test "simd keysEqual is exact" {
    const testing = std.testing;
    try testing.expect(keysEqual("hello world 123456", "hello world 123456"));
    try testing.expect(!keysEqual("hello world 123456", "hello world 123457"));
    try testing.expect(!keysEqual("short", "longer"));
    try testing.expect(keysEqual("", ""));
    try testing.expect(keysEqual("0123456789abcdef0123456789abcdef", "0123456789abcdef0123456789abcdef"));
    try testing.expect(!keysEqual("0123456789abcdef0123456789abcdef", "0123456789abcdef0123456789abcdeX"));
    try testing.expect(startsWith("hello world", "hello"));
    try testing.expect(!startsWith("hello world", "world"));
}

test "openssl sha256 matches known vector" {
    const testing = std.testing;
    if (!have_openssl) return error.SkipZigTest;
    // SHA-256("abc") = ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad
    const digest = try sha256("abc");
    var hex: [64]u8 = undefined;
    const got = hexEncode(&digest, &hex);
    try testing.expectEqualStrings(
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
        got,
    );
    try testing.expectEqual(sha256("abc"), sha256("abc"));
    try testing.expect(!std.mem.eql(u8, &(try sha256("abc")), &(try sha256("abd"))));
}

/// Find the first newline with a vector scan (std.simd helpers).
/// This is on the serving hot path: every received chunk is scanned
/// for complete protocol lines. Falls back to a scalar tail.
pub fn indexOfNewline(data: []const u8) ?usize {
    // Short-line fast path: protocol lines are usually < 32 B and
    // arrive one per recv (pipeline 1), so the newline is the
    // last byte. Confirming no earlier newline still needs a
    // scan, but a plain scalar scan of <= 32 B beats vector
    // setup + firstTrue on this path.
    if (data.len <= 32) {
        for (data, 0..) |b, idx| {
            if (b == '\n') return idx;
        }
        return null;
    }
    const lane_count = std.simd.suggestVectorLength(u8) orelse 16;
    const Vec = @Vector(lane_count, u8);
    const needles: Vec = @splat('\n');
    var i: usize = 0;
    while (i + lane_count <= data.len) : (i += lane_count) {
        const chunk: Vec = data[i..][0..lane_count].*;
        if (std.simd.firstTrue(chunk == needles)) |offset| {
            return i + offset;
        }
    }
    // 16-byte pass for the common 16..31-byte protocol line, which
    // the wide-vector loop above cannot cover on AVX2/AVX512 hosts.
    if (lane_count > 16 and i + 16 <= data.len) {
        const chunk16: @Vector(16, u8) = data[i..][0..16].*;
        const needles16: @Vector(16, u8) = @splat('\n');
        if (std.simd.firstTrue(chunk16 == needles16)) |offset| {
            return i + offset;
        }
        i += 16;
    }
    while (i < data.len) : (i += 1) {
        if (data[i] == '\n') return i;
    }
    return null;
}

test "simd: indexOfNewline" {
    const testing = std.testing;
    try testing.expectEqual(@as(?usize, 4), indexOfNewline("PING\n"));
    try testing.expectEqual(@as(?usize, null), indexOfNewline("PING"));
    try testing.expectEqual(
        @as(?usize, 42),
        indexOfNewline("SET somekey somevalue-with-more-bytes-here\nGET k\n"),
    );
    try testing.expectEqual(@as(?usize, 0), indexOfNewline("\n"));
}
