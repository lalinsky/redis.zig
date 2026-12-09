//! Commands queued on one connection and sent together.
//!
//! Queued commands sit in the connection's write buffer, and part of them
//! may already be sent when the buffer fills up. Until `exec` reads their
//! replies, the connection can't be used for anything else. A pipeline
//! dropped with commands still queued leaves the connection broken.

const std = @import("std");
const Allocator = std.mem.Allocator;
const protocol = @import("protocol.zig");
const Connection = @import("Connection.zig");
const Pool = @import("Client.zig").Pool;
const Reply = @import("Reply.zig");

const Pipeline = @This();

conn: *Connection,
pool: ?*Pool,
/// How to read the reply of each command queued by this pipeline and not
/// executed yet, allocated from the connection's allocator. The connection
/// counts them too, in `conn.pipelined`, so it can't run other commands.
pending: std.ArrayList(Kind) = .empty,

/// How to read a reply, and which `Result` it becomes.
const Kind = enum { ok, integer, boolean, ok_or_nil, float, string, ttl, expire_time };

/// The result of one command: what the command returns on `Connection`, or
/// the error the server replied with. Check for `.err` before reading the
/// value.
pub const Result = union(enum) {
    ok,
    integer: i64,
    boolean: bool,
    /// Null only for `zscore` of a missing member.
    float: ?f64,
    /// Null when the key, field or element doesn't exist.
    string: ?[]u8,
    /// The result of `ttl`.
    ttl: Connection.Ttl,
    /// The result of `expiretime`.
    expire_time: Connection.ExpireTime,
    /// The Redis error reply, such as `WRONGTYPE Operation against a key
    /// holding the wrong kind of value`. `Reply.errorFromMessage` tells
    /// what kind of error it is.
    err: []u8,
};

pub fn init(conn: *Connection, pool: ?*Pool) Pipeline {
    return .{ .conn = conn, .pool = pool };
}

/// Check that no other pipeline queued commands on the connection, since
/// their replies would be read in the wrong place.
fn checkOwner(self: *Pipeline) void {
    std.debug.assert(!self.conn.reply_open); // a Reply is open on the connection
    std.debug.assert(self.conn.pipelined == self.pending.items.len); // another Pipeline has commands queued on the connection
}

/// Free the queued commands and give the connection back. Commands queued
/// but not executed may already be partly sent, so they leave the
/// connection broken.
pub fn deinit(self: *Pipeline) void {
    if (self.pending.items.len > 0) {
        self.conn.pipelined = 0;
        self.conn.broken = true;
    }
    self.clearPending();
    if (self.pool) |pool| {
        if (self.conn.broken) pool.discard(self.conn) else pool.release(self.conn);
    }
}

/// Forget the queued commands, and free the list of them.
fn clearPending(self: *Pipeline) void {
    self.pending.deinit(self.conn.gpa);
    self.pending = .empty;
}

/// Write a command given as a list of arguments to the connection's buffer
/// and record the type of its reply.
fn queue(self: *Pipeline, args: []const []const u8, kind: Kind) !void {
    try self.queueWith(protocol.writeCommand, .{args}, kind);
}

/// Like `queue`, for a command written by `writeFn(writer, write_args...)`.
/// Room to record it is made first, so a command that doesn't fit in memory
/// never reaches the connection.
fn queueWith(self: *Pipeline, comptime writeFn: anytype, write_args: anytype, kind: Kind) !void {
    if (self.conn.broken) {
        // A failed write cleared the connection's count.
        self.clearPending();
        return error.ConnectionBroken;
    }
    self.checkOwner();
    try self.pending.ensureUnusedCapacity(self.conn.gpa, 1);
    @call(.auto, writeFn, .{self.conn.writer()} ++ write_args) catch |err| {
        self.clearPending();
        return self.conn.writeFailed(err);
    };
    self.pending.appendAssumeCapacity(kind);
    self.conn.pipelined = self.pending.items.len;
}

/// Read one reply. A Redis error reply becomes `.err`.
fn readResult(self: *Pipeline, kind: Kind, allocator: Allocator) !Result {
    var reply = self.conn.openReply();
    defer reply.deinit();
    if (try reply.peekError()) |message| return .{ .err = try allocator.dupe(u8, message) };
    return switch (kind) {
        .ok => {
            try protocol.readOk(&reply);
            return .ok;
        },
        .integer => .{ .integer = try reply.readInteger() },
        .boolean => .{ .boolean = try reply.readInteger() != 0 },
        .ok_or_nil => .{ .boolean = try protocol.readOkOrNil(&reply) },
        .float => .{ .float = try protocol.readFloatOrNull(&reply) },
        .string => .{ .string = try protocol.readBulkAlloc(&reply, allocator) },
        .ttl => .{ .ttl = try protocol.readTtl(&reply) },
        .expire_time => .{ .expire_time = try protocol.readExpireTime(&reply) },
    };
}

/// Read and discard `count` replies.
fn skipReplies(self: *Pipeline, count: usize) !void {
    for (0..count) |_| {
        var reply = self.conn.openReply();
        defer reply.deinit();
        try reply.finish();
    }
}

// --- Command queueing ---

pub fn set(self: *Pipeline, key: []const u8, value: []const u8, expiry: Connection.Expiry) !void {
    try self.queueWith(protocol.writeSet, .{ key, value, expiry, &.{} }, .ok);
}

pub fn setnx(self: *Pipeline, key: []const u8, value: []const u8, expiry: Connection.Expiry) !void {
    try self.queueWith(protocol.writeSet, .{ key, value, expiry, &.{"NX"} }, .ok_or_nil);
}

pub fn setxx(self: *Pipeline, key: []const u8, value: []const u8, expiry: Connection.Expiry) !void {
    try self.queueWith(protocol.writeSet, .{ key, value, expiry, &.{"XX"} }, .ok_or_nil);
}

pub fn setget(self: *Pipeline, key: []const u8, value: []const u8, expiry: Connection.Expiry) !void {
    try self.queueWith(protocol.writeSet, .{ key, value, expiry, &.{"GET"} }, .string);
}

pub fn get(self: *Pipeline, key: []const u8) !void {
    try self.queue(&.{ "GET", key }, .string);
}

pub fn mset(self: *Pipeline, pairs: []const Connection.KeyValue) !void {
    try self.queueWith(protocol.writePairs, .{ "MSET", pairs }, .ok);
}

pub fn msetnx(self: *Pipeline, pairs: []const Connection.KeyValue) !void {
    try self.queueWith(protocol.writePairs, .{ "MSETNX", pairs }, .boolean);
}

pub fn append(self: *Pipeline, key: []const u8, value: []const u8) !void {
    try self.queue(&.{ "APPEND", key, value }, .integer);
}

pub fn strlen(self: *Pipeline, key: []const u8) !void {
    try self.queue(&.{ "STRLEN", key }, .integer);
}

pub fn getdel(self: *Pipeline, key: []const u8) !void {
    try self.queue(&.{ "GETDEL", key }, .string);
}

pub fn incrbyfloat(self: *Pipeline, key: []const u8, delta: f64) !void {
    var delta_buf: [32]u8 = undefined;
    try self.queue(&.{ "INCRBYFLOAT", key, protocol.formatFloat(&delta_buf, delta) }, .float);
}

pub fn getex(self: *Pipeline, key: []const u8, expiry: Connection.Expiry) !void {
    try self.queueWith(protocol.writeGetex, .{ key, expiry }, .string);
}

pub fn getrange(self: *Pipeline, key: []const u8, start: i64, end: i64) !void {
    var start_buf: [20]u8 = undefined;
    var end_buf: [20]u8 = undefined;
    try self.queue(&.{ "GETRANGE", key, protocol.formatInt(&start_buf, start), protocol.formatInt(&end_buf, end) }, .string);
}

pub fn setrange(self: *Pipeline, key: []const u8, offset: usize, value: []const u8) !void {
    var offset_buf: [20]u8 = undefined;
    try self.queue(&.{ "SETRANGE", key, protocol.formatInt(&offset_buf, offset), value }, .integer);
}

pub fn copy(self: *Pipeline, source: []const u8, destination: []const u8, opts: Connection.CopyOpts) !void {
    const args: []const []const u8 = if (opts.replace) &.{ "COPY", source, destination, "REPLACE" } else &.{ "COPY", source, destination };
    try self.queue(args, .boolean);
}

pub fn expiretime(self: *Pipeline, key: []const u8) !void {
    try self.queue(&.{ "PEXPIRETIME", key }, .expire_time);
}

pub fn del(self: *Pipeline, keys: []const []const u8) !void {
    try self.keysCommand("DEL", keys);
}

pub fn incr(self: *Pipeline, key: []const u8) !void {
    try self.queue(&.{ "INCR", key }, .integer);
}

pub fn incrby(self: *Pipeline, key: []const u8, delta: i64) !void {
    var delta_buf: [32]u8 = undefined;
    const delta_str = std.fmt.bufPrint(&delta_buf, "{d}", .{delta}) catch unreachable;
    try self.queue(&.{ "INCRBY", key, delta_str }, .integer);
}

pub fn decr(self: *Pipeline, key: []const u8) !void {
    try self.queue(&.{ "DECR", key }, .integer);
}

pub fn decrby(self: *Pipeline, key: []const u8, delta: i64) !void {
    var delta_buf: [32]u8 = undefined;
    const delta_str = std.fmt.bufPrint(&delta_buf, "{d}", .{delta}) catch unreachable;
    try self.queue(&.{ "DECRBY", key, delta_str }, .integer);
}

pub fn expire(self: *Pipeline, key: []const u8, duration: std.Io.Duration) !void {
    try self.queueWith(protocol.writeExpire, .{ key, duration }, .boolean);
}

pub fn ttl(self: *Pipeline, key: []const u8) !void {
    try self.queue(&.{ "PTTL", key }, .ttl);
}

pub fn exists(self: *Pipeline, keys: []const []const u8) !void {
    try self.keysCommand("EXISTS", keys);
}

pub fn unlink(self: *Pipeline, keys: []const []const u8) !void {
    try self.keysCommand("UNLINK", keys);
}

fn keysCommand(self: *Pipeline, name: []const u8, keys: []const []const u8) !void {
    try self.queueWith(protocol.writeNamedCommand, .{ name, keys }, .integer);
}

pub fn expireat(self: *Pipeline, key: []const u8, timestamp: std.Io.Timestamp) !void {
    try self.queueWith(protocol.writeExpireat, .{ key, timestamp }, .boolean);
}

pub fn persist(self: *Pipeline, key: []const u8) !void {
    try self.queue(&.{ "PERSIST", key }, .boolean);
}

pub fn rename(self: *Pipeline, key: []const u8, new_key: []const u8) !void {
    try self.queue(&.{ "RENAME", key, new_key }, .ok);
}

pub fn renamenx(self: *Pipeline, key: []const u8, new_key: []const u8) !void {
    try self.queue(&.{ "RENAMENX", key, new_key }, .boolean);
}

// --- Hash commands ---

pub fn hget(self: *Pipeline, key: []const u8, field: []const u8) !void {
    try self.queue(&.{ "HGET", key, field }, .string);
}

pub fn hset(self: *Pipeline, key: []const u8, field: []const u8, value: []const u8) !void {
    try self.queue(&.{ "HSET", key, field, value }, .integer);
}

pub fn hmset(self: *Pipeline, key: []const u8, fields: []const Connection.FieldValue) !void {
    try self.queueWith(protocol.writeHset, .{ key, fields }, .integer);
}

pub fn hdel(self: *Pipeline, key: []const u8, fields: []const []const u8) !void {
    try self.keyListCommand("HDEL", key, fields);
}

pub fn hexists(self: *Pipeline, key: []const u8, field: []const u8) !void {
    try self.queue(&.{ "HEXISTS", key, field }, .boolean);
}

pub fn hlen(self: *Pipeline, key: []const u8) !void {
    try self.queue(&.{ "HLEN", key }, .integer);
}

pub fn hincrbyfloat(self: *Pipeline, key: []const u8, field: []const u8, delta: f64) !void {
    var delta_buf: [32]u8 = undefined;
    try self.queue(&.{ "HINCRBYFLOAT", key, field, protocol.formatFloat(&delta_buf, delta) }, .float);
}

pub fn hsetnx(self: *Pipeline, key: []const u8, field: []const u8, value: []const u8) !void {
    try self.queue(&.{ "HSETNX", key, field, value }, .boolean);
}

pub fn hincrby(self: *Pipeline, key: []const u8, field: []const u8, delta: i64) !void {
    var delta_buf: [32]u8 = undefined;
    const delta_str = std.fmt.bufPrint(&delta_buf, "{d}", .{delta}) catch unreachable;
    try self.queue(&.{ "HINCRBY", key, field, delta_str }, .integer);
}

// --- List commands ---

pub fn lpush(self: *Pipeline, key: []const u8, elements: []const []const u8) !void {
    try self.keyListCommand("LPUSH", key, elements);
}

pub fn rpush(self: *Pipeline, key: []const u8, elements: []const []const u8) !void {
    try self.keyListCommand("RPUSH", key, elements);
}

fn keyListCommand(self: *Pipeline, name: []const u8, key: []const u8, items: []const []const u8) !void {
    try self.queueWith(protocol.writeKeyCommand, .{ name, key, items }, .integer);
}

pub fn lpop(self: *Pipeline, key: []const u8) !void {
    try self.queue(&.{ "LPOP", key }, .string);
}

pub fn rpop(self: *Pipeline, key: []const u8) !void {
    try self.queue(&.{ "RPOP", key }, .string);
}

pub fn llen(self: *Pipeline, key: []const u8) !void {
    try self.queue(&.{ "LLEN", key }, .integer);
}

pub fn lmove(self: *Pipeline, source: []const u8, destination: []const u8, from: Connection.ListEnd, to: Connection.ListEnd) !void {
    try self.queue(&.{ "LMOVE", source, destination, from.arg(), to.arg() }, .string);
}

pub fn linsert(self: *Pipeline, key: []const u8, position: Connection.InsertPosition, pivot: []const u8, element: []const u8) !void {
    try self.queue(&.{ "LINSERT", key, position.arg(), pivot, element }, .integer);
}

pub fn lindex(self: *Pipeline, key: []const u8, index: i64) !void {
    var index_buf: [20]u8 = undefined;
    try self.queue(&.{ "LINDEX", key, protocol.formatInt(&index_buf, index) }, .string);
}

pub fn lset(self: *Pipeline, key: []const u8, index: i64, element: []const u8) !void {
    var index_buf: [20]u8 = undefined;
    try self.queue(&.{ "LSET", key, protocol.formatInt(&index_buf, index), element }, .ok);
}

pub fn lrem(self: *Pipeline, key: []const u8, count: i64, element: []const u8) !void {
    var count_buf: [20]u8 = undefined;
    try self.queue(&.{ "LREM", key, protocol.formatInt(&count_buf, count), element }, .integer);
}

pub fn ltrim(self: *Pipeline, key: []const u8, start: i64, stop: i64) !void {
    var start_buf: [20]u8 = undefined;
    var stop_buf: [20]u8 = undefined;
    try self.queue(&.{ "LTRIM", key, protocol.formatInt(&start_buf, start), protocol.formatInt(&stop_buf, stop) }, .ok);
}

// --- Set commands ---

pub fn sadd(self: *Pipeline, key: []const u8, members: []const []const u8) !void {
    try self.keyListCommand("SADD", key, members);
}

pub fn srem(self: *Pipeline, key: []const u8, members: []const []const u8) !void {
    try self.keyListCommand("SREM", key, members);
}

pub fn scard(self: *Pipeline, key: []const u8) !void {
    try self.queue(&.{ "SCARD", key }, .integer);
}

pub fn sismember(self: *Pipeline, key: []const u8, member: []const u8) !void {
    try self.queue(&.{ "SISMEMBER", key, member }, .boolean);
}

pub fn smove(self: *Pipeline, source: []const u8, destination: []const u8, member: []const u8) !void {
    try self.queue(&.{ "SMOVE", source, destination, member }, .boolean);
}

pub fn srandmember(self: *Pipeline, key: []const u8) !void {
    try self.queue(&.{ "SRANDMEMBER", key }, .string);
}

pub fn spop(self: *Pipeline, key: []const u8) !void {
    try self.queue(&.{ "SPOP", key }, .string);
}

// --- Sorted set commands ---

pub fn zadd(self: *Pipeline, key: []const u8, members: []const Connection.MemberScore) !void {
    try self.queueWith(protocol.writeZadd, .{ key, members }, .integer);
}

pub fn zrem(self: *Pipeline, key: []const u8, members: []const []const u8) !void {
    try self.keyListCommand("ZREM", key, members);
}

pub fn zscore(self: *Pipeline, key: []const u8, member: []const u8) !void {
    try self.queue(&.{ "ZSCORE", key, member }, .float);
}

pub fn zincrby(self: *Pipeline, key: []const u8, member: []const u8, delta: f64) !void {
    var delta_buf: [32]u8 = undefined;
    try self.queue(&.{ "ZINCRBY", key, protocol.formatFloat(&delta_buf, delta), member }, .float);
}

pub fn zcard(self: *Pipeline, key: []const u8) !void {
    try self.queue(&.{ "ZCARD", key }, .integer);
}

pub fn zcount(self: *Pipeline, key: []const u8, min: f64, max: f64) !void {
    var min_buf: [32]u8 = undefined;
    var max_buf: [32]u8 = undefined;
    try self.queue(&.{ "ZCOUNT", key, protocol.formatFloat(&min_buf, min), protocol.formatFloat(&max_buf, max) }, .integer);
}

// --- Server commands ---

pub fn ping(self: *Pipeline) !void {
    try self.queue(&.{"PING"}, .ok);
}

pub fn flushdb(self: *Pipeline) !void {
    try self.queue(&.{"FLUSHDB"}, .ok);
}

pub fn dbsize(self: *Pipeline) !void {
    try self.queue(&.{"DBSIZE"}, .integer);
}

// --- Execution ---

/// Send all queued commands and read their replies.
///
/// The results are allocated from `allocator` and owned by the caller. With
/// an arena, free the arena. Otherwise use `freeResults`. A command that the
/// server rejected gets `.err` with the error message.
///
/// If reading a reply fails with an error that leaves the connection in step,
/// such as running out of memory, the remaining replies are skipped and the
/// error is returned. The commands were still executed, and the connection
/// and the pipeline can be used again.
pub fn exec(self: *Pipeline, allocator: Allocator) ![]Result {
    const count = self.pending.items.len;
    if (self.conn.broken) {
        self.clearPending();
        return error.ConnectionBroken;
    }
    self.checkOwner();
    // From here on, the replies are read or the connection is broken.
    var kinds = self.pending;
    self.pending = .empty;
    defer kinds.deinit(self.conn.gpa);
    self.conn.pipelined = 0;

    self.conn.writer().flush() catch |err| return self.conn.writeFailed(err);

    // Some commands may already have been sent while queueing, so the replies
    // are read (or skipped) even if there is nowhere to store them.
    const results = allocator.alloc(Result, count) catch |err| {
        try self.skipReplies(count);
        return err;
    };
    var done: usize = 0;
    errdefer {
        freeValues(allocator, results[0..done]);
        allocator.free(results);
    }

    for (kinds.items, results) |kind, *result| {
        result.* = self.readResult(kind, allocator) catch |err| {
            // The reply that failed was skipped by its deinit.
            if (!self.conn.broken) try self.skipReplies(count - done - 1);
            return err;
        };
        done += 1;
        self.conn.used = true;
    }
    return results;
}

/// Free the results returned by `exec`.
pub fn freeResults(allocator: Allocator, results: []Result) void {
    freeValues(allocator, results);
    allocator.free(results);
}

fn freeValues(allocator: Allocator, results: []const Result) void {
    for (results) |result| switch (result) {
        .string => |value| if (value) |v| allocator.free(v),
        .err => |message| allocator.free(message),
        .ok, .integer, .boolean, .float, .ttl, .expire_time => {},
    };
}

// --- Tests ---

const testing = @import("testing.zig");

test "pipeline set + get" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    var pipe = Pipeline.init(&conn, null);

    try pipe.set("pipe_key1", "value1", .persist);
    try pipe.set("pipe_key2", "value2", .persist);
    try pipe.get("pipe_key1");
    try pipe.get("pipe_key2");

    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();

    const results = try pipe.exec(arena.allocator());
    try std.testing.expectEqual(4, results.len);

    // SET results
    try std.testing.expectEqual(.ok, std.meta.activeTag(results[0]));
    try std.testing.expectEqual(.ok, std.meta.activeTag(results[1]));

    // GET results
    try std.testing.expectEqualStrings("value1", results[2].string.?);
    try std.testing.expectEqualStrings("value2", results[3].string.?);
}

test "pipeline multiple incr" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    // Set initial value
    conn.set("pipe_counter", "0", .persist) catch {};

    var pipe = Pipeline.init(&conn, null);

    try pipe.incr("pipe_counter");
    try pipe.incr("pipe_counter");
    try pipe.incr("pipe_counter");

    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();

    const results = try pipe.exec(arena.allocator());
    try std.testing.expectEqual(3, results.len);

    try std.testing.expectEqual(1, results[0].integer);
    try std.testing.expectEqual(2, results[1].integer);
    try std.testing.expectEqual(3, results[2].integer);
}

test "pipeline mixed commands" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    var pipe = Pipeline.init(&conn, null);

    try pipe.set("pipe_mix", "100", .persist);
    try pipe.incr("pipe_mix");
    try pipe.get("pipe_mix");
    try pipe.del(&.{"pipe_mix"});
    try pipe.get("pipe_mix");

    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();

    const results = try pipe.exec(arena.allocator());
    try std.testing.expectEqual(5, results.len);

    try std.testing.expectEqual(.ok, std.meta.activeTag(results[0]));
    try std.testing.expectEqual(101, results[1].integer);
    try std.testing.expectEqualStrings("101", results[2].string.?);
    try std.testing.expectEqual(1, results[3].integer);
    try std.testing.expect(results[4].string == null);
}

test "pipeline list commands" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();
    _ = try conn.del(&.{"pipe_list"});

    var pipe = Pipeline.init(&conn, null);
    try pipe.rpush("pipe_list", &.{ "a", "b", "c" });
    try pipe.lpush("pipe_list", &.{"z"});
    try pipe.llen("pipe_list");
    try pipe.lindex("pipe_list", 0);
    try pipe.lset("pipe_list", 0, "y");
    try pipe.lrem("pipe_list", 1, "a");
    try pipe.ltrim("pipe_list", 0, 1);
    try pipe.lpop("pipe_list");
    try pipe.rpop("pipe_list");
    try pipe.rpop("pipe_list");

    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const results = try pipe.exec(arena.allocator());

    try std.testing.expectEqual(3, results[0].integer);
    try std.testing.expectEqual(4, results[1].integer);
    try std.testing.expectEqual(4, results[2].integer);
    try std.testing.expectEqualStrings("z", results[3].string.?);
    try std.testing.expectEqual(.ok, std.meta.activeTag(results[4]));
    try std.testing.expectEqual(1, results[5].integer);
    try std.testing.expectEqual(.ok, std.meta.activeTag(results[6]));
    try std.testing.expectEqualStrings("y", results[7].string.?);
    try std.testing.expectEqualStrings("b", results[8].string.?);
    try std.testing.expectEqual(null, results[9].string);
}

test "pipeline key and set commands" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();
    _ = try conn.del(&.{ "pipe_keys_a", "pipe_keys_b", "pipe_set" });
    try conn.set("pipe_keys_a", "1", .persist);

    var pipe = Pipeline.init(&conn, null);
    try pipe.expire("pipe_keys_a", .fromMilliseconds(60_500));
    try pipe.ttl("pipe_keys_a");
    try pipe.persist("pipe_keys_a");
    try pipe.ttl("pipe_keys_a");
    try pipe.expireat("pipe_keys_a", .fromNanoseconds(4_000_000_000_500 * std.time.ns_per_ms));
    try pipe.rename("pipe_keys_a", "pipe_keys_b");
    try pipe.renamenx("pipe_keys_b", "pipe_keys_a");
    try pipe.sadd("pipe_set", &.{ "x", "y" });
    try pipe.srem("pipe_set", &.{"y"});
    try pipe.scard("pipe_set");
    try pipe.sismember("pipe_set", "x");
    try pipe.spop("pipe_set");
    try pipe.unlink(&.{ "pipe_keys_a", "pipe_keys_b" });

    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const results = try pipe.exec(arena.allocator());

    try std.testing.expect(results[0].boolean);
    const ms = results[1].ttl.in.toMilliseconds();
    try std.testing.expect(ms > 50_000 and ms <= 60_500);
    try std.testing.expect(results[2].boolean);
    try std.testing.expectEqual(Connection.Ttl.persistent, results[3].ttl);
    try std.testing.expect(results[4].boolean);
    try std.testing.expectEqual(.ok, std.meta.activeTag(results[5]));
    try std.testing.expect(results[6].boolean);
    try std.testing.expectEqual(2, results[7].integer);
    try std.testing.expectEqual(1, results[8].integer);
    try std.testing.expectEqual(1, results[9].integer);
    try std.testing.expect(results[10].boolean);
    try std.testing.expectEqualStrings("x", results[11].string.?);
    try std.testing.expectEqual(1, results[12].integer);
}

test "pipeline string commands" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();
    _ = try conn.del(&.{ "pipe_str_a", "pipe_str_b", "pipe_str_hash", "pipe_str_float" });

    var pipe = Pipeline.init(&conn, null);
    try pipe.mset(&.{ .{ .key = "pipe_str_a", .value = "ab" }, .{ .key = "pipe_str_b", .value = "c" } });
    try pipe.msetnx(&.{.{ .key = "pipe_str_a", .value = "x" }});
    try pipe.append("pipe_str_a", "c");
    try pipe.strlen("pipe_str_a");
    try pipe.getdel("pipe_str_b");
    try pipe.incrbyfloat("pipe_str_float", 0.5);
    try pipe.hsetnx("pipe_str_hash", "f", "1");
    try pipe.hincrbyfloat("pipe_str_hash", "f", 0.5);
    try pipe.setnx("pipe_str_a", "x", .persist);
    try pipe.setxx("pipe_str_a", "abcd", .{ .in = .fromSeconds(60) });
    try pipe.setget("pipe_str_a", "e", .keep);

    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const results = try pipe.exec(arena.allocator());

    try std.testing.expectEqual(.ok, std.meta.activeTag(results[0]));
    try std.testing.expect(!results[1].boolean);
    try std.testing.expectEqual(3, results[2].integer);
    try std.testing.expectEqual(3, results[3].integer);
    try std.testing.expectEqualStrings("c", results[4].string.?);
    try std.testing.expectEqual(0.5, results[5].float.?);
    try std.testing.expect(results[6].boolean);
    try std.testing.expectEqual(1.5, results[7].float.?);
    try std.testing.expect(!results[8].boolean);
    try std.testing.expect(results[9].boolean);
    try std.testing.expectEqualStrings("abcd", results[10].string.?);
    _ = try conn.del(&.{"pipe_str_float"});
}

test "pipeline sorted set commands" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();
    _ = try conn.del(&.{"pipe_zset"});

    var pipe = Pipeline.init(&conn, null);
    try pipe.zadd("pipe_zset", &.{ .{ .member = "a", .score = 1 }, .{ .member = "b", .score = 2 } });
    try pipe.zincrby("pipe_zset", "a", 0.5);
    try pipe.zscore("pipe_zset", "missing");
    try pipe.zcount("pipe_zset", 0, std.math.inf(f64));
    try pipe.zrem("pipe_zset", &.{"b"});
    try pipe.zcard("pipe_zset");

    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const results = try pipe.exec(arena.allocator());

    try std.testing.expectEqual(2, results[0].integer);
    try std.testing.expectEqual(1.5, results[1].float.?);
    try std.testing.expectEqual(null, results[2].float);
    try std.testing.expectEqual(2, results[3].integer);
    try std.testing.expectEqual(1, results[4].integer);
    try std.testing.expectEqual(1, results[5].integer);
}

test "pipeline misc commands" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();
    _ = try conn.del(&.{ "pipe_misc_a", "pipe_misc_b", "pipe_misc_list", "pipe_misc_set", "pipe_misc_set2" });
    try conn.set("pipe_misc_a", "hello", .persist);
    _ = try conn.rpush("pipe_misc_list", &.{ "a", "b" });
    _ = try conn.sadd("pipe_misc_set", &.{"m"});

    var pipe = Pipeline.init(&conn, null);
    try pipe.getex("pipe_misc_a", .{ .in = .fromSeconds(60) });
    try pipe.expiretime("pipe_misc_a");
    try pipe.expiretime("pipe_misc_missing");
    try pipe.getrange("pipe_misc_a", 1, 2);
    try pipe.setrange("pipe_misc_a", 5, "!");
    try pipe.copy("pipe_misc_a", "pipe_misc_b", .{});
    try pipe.lmove("pipe_misc_list", "pipe_misc_list", .left, .right);
    try pipe.linsert("pipe_misc_list", .before, "a", "x");
    try pipe.srandmember("pipe_misc_set");
    try pipe.smove("pipe_misc_set", "pipe_misc_set2", "m");

    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const results = try pipe.exec(arena.allocator());

    try std.testing.expectEqualStrings("hello", results[0].string.?);
    try std.testing.expect(results[1].expire_time.at.toSeconds() > 1_700_000_000);
    try std.testing.expectEqual(Connection.ExpireTime.missing, results[2].expire_time);
    try std.testing.expectEqualStrings("el", results[3].string.?);
    try std.testing.expectEqual(6, results[4].integer);
    try std.testing.expect(results[5].boolean);
    try std.testing.expectEqualStrings("a", results[6].string.?);
    try std.testing.expectEqual(3, results[7].integer);
    try std.testing.expectEqualStrings("m", results[8].string.?);
    try std.testing.expect(results[9].boolean);
    _ = try conn.del(&.{ "pipe_misc_a", "pipe_misc_b", "pipe_misc_list", "pipe_misc_set2" });
}

test "pipeline error handling" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    var pipe = Pipeline.init(&conn, null);

    // SET a string value, then INCR it (will fail), then GET it (should still work)
    try pipe.set("pipe_err", "not_a_number", .persist);
    try pipe.incr("pipe_err");
    try pipe.get("pipe_err");

    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();

    const results = try pipe.exec(arena.allocator());
    try std.testing.expectEqual(3, results.len);

    try std.testing.expectEqual(.ok, std.meta.activeTag(results[0]));
    try std.testing.expectStringStartsWith(results[1].err, "ERR value is not an integer");
    try std.testing.expectEqualStrings("not_a_number", results[2].string.?);
}

test "a command that can't be recorded isn't sent" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    const gpa = conn.gpa;
    var failing: std.testing.FailingAllocator = .init(gpa, .{ .fail_index = 0 });
    conn.gpa = failing.allocator();
    defer conn.gpa = gpa;

    var pipe = Pipeline.init(&conn, null);
    defer pipe.deinit();
    try std.testing.expectError(error.OutOfMemory, pipe.ping());
    try std.testing.expect(!conn.broken);
    try std.testing.expectEqual(0, conn.writer().buffered().len);
    conn.gpa = gpa;
    try conn.ping();
}

test "pipeline with many commands" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();
    _ = try conn.del(&.{"pipe_many"});

    var pipe = Pipeline.init(&conn, null);
    defer pipe.deinit();
    for (0..1000) |_| try pipe.incr("pipe_many");

    const results = try pipe.exec(std.testing.allocator);
    defer freeResults(std.testing.allocator, results);
    try std.testing.expectEqual(1000, results.len);
    for (results, 1..) |result, i| try std.testing.expectEqual(@as(i64, @intCast(i)), result.integer);
    _ = try conn.del(&.{"pipe_many"});
}

test "a failed write while queueing leaves the connection broken, not stuck" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    var pipe = Pipeline.init(&conn, null);
    try pipe.ping();
    // What queue() does when writing the next command fails.
    try std.testing.expectEqual(error.WriteFailed, conn.writeFailed(error.WriteFailed));

    try std.testing.expectError(error.ConnectionBroken, pipe.exec(std.testing.allocator));
    try std.testing.expectError(error.ConnectionBroken, conn.ping());
    try std.testing.expectError(error.ConnectionBroken, pipe.exec(std.testing.allocator));
}

test "an empty pipeline leaves another pipeline's commands alone" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    var a = Pipeline.init(&conn, null);
    var b = Pipeline.init(&conn, null);
    try a.ping();
    // b has nothing queued, so dropping it doesn't touch a's commands.
    b.deinit();
    try std.testing.expect(!conn.broken);

    const results = try a.exec(std.testing.allocator);
    defer freeResults(std.testing.allocator, results);
    try std.testing.expectEqual(.ok, std.meta.activeTag(results[0]));
    try conn.ping();
}

test "pipeline out of memory skips the remaining replies" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    try conn.set("pipe_oom", "value", .persist);
    try conn.set("pipe_oom_text", "text", .persist);

    // Fail each allocation in turn. Every failure must free what was already
    // read and leave the connection and the pipeline usable.
    var fail_index: usize = 0;
    while (true) : (fail_index += 1) {
        var failing: std.testing.FailingAllocator = .init(std.testing.allocator, .{ .fail_index = fail_index });

        var pipe = Pipeline.init(&conn, null);
        try pipe.get("pipe_oom");
        try pipe.incr("pipe_oom_counter");
        try pipe.incr("pipe_oom_text");
        try pipe.get("pipe_oom");

        if (pipe.exec(failing.allocator())) |results| {
            defer freeResults(failing.allocator(), results);
            try std.testing.expectEqualStrings("value", results[0].string.?);
            try std.testing.expectStringStartsWith(results[2].err, "ERR");
            try std.testing.expectEqualStrings("value", results[3].string.?);
            break;
        } else |err| {
            try std.testing.expectEqual(error.OutOfMemory, err);
            try std.testing.expect(!conn.broken);
            try std.testing.expectEqual(0, conn.pipelined);
            try std.testing.expectEqual(0, pipe.pending.items.len);
            try conn.ping();
        }
    }
    // The results slice, both values and the error message were allocated.
    try std.testing.expectEqual(4, fail_index);
}
