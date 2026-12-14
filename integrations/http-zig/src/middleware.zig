//! http.zig middleware backed by BEAT (via store.zig's raw client).
//!
//!   Cache     — GET response cache: hit short-circuits the handler,
//!               miss runs it and stores res.body with a TTL.
//!   RateLimit — fixed-window limiter: INCR + EXPIRE-on-first-hit.
//!   Session   — helpers (load/save/touch) over a BEAT hash + TTL;
//!               http.zig has no per-request context slot to stash a
//!               loaded session in without a custom dispatch, so
//!               session load is an explicit call in the handler
//!               (one line), not magic middleware. The example app
//!               shows both the cookie route and the explicit route.
//!
//! Failure policy (all three): if the store is unreachable the
//! request fails open for Cache (handler runs, X-Cache: BYPASS) and
//! fails closed for RateLimit only if `fail_closed` is set — default
//! is fail-open with X-RateLimit: BYPASS, because a limiter outage
//! taking the site down is usually worse than a brief unmetered
//! window. Either way the bypass is visible in a header, never
//! silent. Session load returns null on store error (treated as
//! logged-out) — callers that must distinguish can use the pool
//! directly.

const std = @import("std");
const httpz = @import("httpz");
const store = @import("store.zig");

pub const Cache = struct {
    pool: *store.Pool,
    ttl_s: u32,
    prefix: []const u8,

    pub const Config = struct {
        pool: *store.Pool,
        ttl_s: u32 = 60,
        prefix: []const u8 = "cache:",
    };

    pub fn init(config: Config) !Cache {
        return .{ .pool = config.pool, .ttl_s = config.ttl_s, .prefix = config.prefix };
    }

    pub fn execute(self: *const Cache, req: *httpz.Request, res: *httpz.Response, executor: anytype) !void {
        if (req.method != .GET) return executor.next();
        const alloc = res.arena;
        const key = std.fmt.allocPrint(alloc, "{s}{s}", .{ self.prefix, req.url.path }) catch return executor.next();
        if (!store.validKey(key)) return executor.next();

        const conn = self.pool.checkout() catch {
            res.header("X-Cache", "BYPASS");
            return executor.next();
        };
        const hit = conn.get(key) catch {
            self.pool.checkin(conn);
            res.header("X-Cache", "BYPASS");
            return executor.next();
        };
        self.pool.checkin(conn);
        if (hit) |body| {
            // body is pool-allocator owned; copy into the request
            // arena so lifetime matches the response.
            res.body = alloc.dupe(u8, body) catch body;
            if (res.body.ptr != body.ptr) self.pool.allocator.free(body);
            res.status = 200;
            res.content_type = .JSON;
            res.header("X-Cache", "HIT");
            return;
        }

        try executor.next();

        if (res.status != 200 or res.body.len == 0) return;
        res.header("X-Cache", "MISS");
        const wconn = self.pool.checkout() catch return;
        defer self.pool.checkin(wconn);
        wconn.setEx(key, res.body, self.ttl_s) catch {};
    }
};

pub const RateLimit = struct {
    pool: *store.Pool,
    limit: i64,
    window_s: u32,
    prefix: []const u8,
    fail_closed: bool,

    pub const Config = struct {
        pool: *store.Pool,
        limit: i64,
        window_s: u32 = 60,
        prefix: []const u8 = "rl:",
        fail_closed: bool = false,
    };

    pub fn init(config: Config) !RateLimit {
        return .{
            .pool = config.pool,
            .limit = config.limit,
            .window_s = config.window_s,
            .prefix = config.prefix,
            .fail_closed = config.fail_closed,
        };
    }

    pub fn execute(self: *const RateLimit, req: *httpz.Request, res: *httpz.Response, executor: anytype) !void {
        // Bucket by path: /limited/alice and /limited/bob are
        // independent; put the identity (user id / API key / IP) in
        // the path or adapt `key` derivation here.
        const alloc = res.arena;
        const key = std.fmt.allocPrint(alloc, "{s}{s}", .{ self.prefix, req.url.path }) catch return executor.next();
        if (!store.validKey(key)) return executor.next();

        const conn = self.pool.checkout() catch {
            return self.onStoreError(res, executor);
        };
        const count = conn.incrWindow(key, self.window_s) catch {
            self.pool.checkin(conn);
            return self.onStoreError(res, executor);
        };
        self.pool.checkin(conn);

        const remaining = @max(0, self.limit - count);
        res.header("X-RateLimit-Limit", std.fmt.allocPrint(alloc, "{d}", .{self.limit}) catch "");
        res.header("X-RateLimit-Remaining", std.fmt.allocPrint(alloc, "{d}", .{remaining}) catch "");
        if (count > self.limit) {
            res.status = 429;
            res.content_type = .JSON;
            res.header("Retry-After", std.fmt.allocPrint(alloc, "{d}", .{self.window_s}) catch "60");
            res.body = "{\"error\":\"rate limited\"}";
            return;
        }
        return executor.next();
    }

    fn onStoreError(self: *const RateLimit, res: *httpz.Response, executor: anytype) !void {
        if (self.fail_closed) {
            res.status = 503;
            res.content_type = .JSON;
            res.body = "{\"error\":\"rate limiter unavailable\"}";
            return;
        }
        res.header("X-RateLimit", "BYPASS");
        return executor.next();
    }
};

/// Session store over a BEAT hash: sess:<id> {user: ..., ...} with a
/// sliding TTL refreshed on save/touch. Values are binary-safe in
/// BEAT v2, so a serialized session blob fits the `data` field.
pub const Session = struct {
    pool: *store.Pool,
    ttl_s: u32 = 3600,

    fn key(self: *const Session, alloc: std.mem.Allocator, id: []const u8) ![]u8 {
        _ = self;
        return std.fmt.allocPrint(alloc, "sess:{s}", .{id});
    }

    pub fn save(self: *const Session, alloc: std.mem.Allocator, id: []const u8, field: []const u8, value: []const u8) !void {
        const k = try self.key(alloc, id);
        if (!store.validKey(k)) return error.InvalidSessionId;
        const conn = try self.pool.checkout();
        defer self.pool.checkin(conn);
        try conn.hsetEx(k, field, value, self.ttl_s);
    }

    /// Returns pool-allocator-owned value or null (missing/expired/
    /// store down — see failure policy at the top of this file).
    pub fn load(self: *const Session, alloc: std.mem.Allocator, id: []const u8, field: []const u8) ?[]u8 {
        const k = self.key(alloc, id) catch return null;
        if (!store.validKey(k)) return null;
        const conn = self.pool.checkout() catch return null;
        defer self.pool.checkin(conn);
        return conn.hget(k, field) catch null;
    }
};
