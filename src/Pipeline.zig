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

const max_commands = 64;

conn: *Connection,
pool: ?*Pool,
/// The kind of reply of each queued command.
pending_buf: [max_commands]ResponseType = undefined,
/// Commands queued by this pipeline and not executed yet. The connection
/// counts them too, in `conn.pipelined`, so it can't run other commands.
pending_len: usize = 0,

pub const ResponseType = enum { simple_string, integer, bulk_string, ok_or_nil };

pub const Result = union(enum) {
    ok: void,
    integer: i64,
    bulk_string: ?[]u8,
    redis_error: void,
};

pub fn init(conn: *Connection, pool: ?*Pool) Pipeline {
    return .{ .conn = conn, .pool = pool };
}

/// Check that no other pipeline queued commands on the connection, since
/// their replies would be read in the wrong place.
fn checkOwner(self: *Pipeline) void {
    std.debug.assert(!self.conn.reply_open); // a Reply is open on the connection
    std.debug.assert(self.conn.pipelined == self.pending_len); // another Pipeline has commands queued on the connection
}

/// Give the connection back. Commands queued but not executed may already
/// be partly sent, so they leave the connection broken.
pub fn deinit(self: *Pipeline) void {
    if (self.pending_len > 0) {
        self.pending_len = 0;
        self.conn.pipelined = 0;
        self.conn.broken = true;
    }
    if (self.pool) |pool| {
        if (self.conn.broken) pool.discard(self.conn) else pool.release(self.conn);
    }
}

/// Write a command to the connection's buffer and record the type of its reply.
/// The limit is checked first, so a rejected command never reaches the connection.
fn queue(self: *Pipeline, args: []const []const u8, resp_type: ResponseType) !void {
    if (self.conn.broken) {
        // A failed write cleared the connection's count.
        self.pending_len = 0;
        return error.ConnectionBroken;
    }
    self.checkOwner();
    const count = self.pending_len;
    if (count >= max_commands) return error.TooManyCommands;
    protocol.writeCommand(&self.conn.writer.interface, args) catch |err| {
        self.pending_len = 0;
        return self.conn.writeFailed(err);
    };
    self.pending_buf[count] = resp_type;
    self.pending_len = count + 1;
    self.conn.pipelined = count + 1;
}

/// Read one reply. A Redis error reply becomes `.redis_error`.
fn readResult(self: *Pipeline, resp_type: ResponseType, allocator: Allocator) !Result {
    var reply = self.conn.openReply();
    defer reply.deinit();
    const result: (Reply.Error || error{OutOfMemory})!Result = switch (resp_type) {
        .simple_string => if (protocol.readOk(&reply)) .ok else |err| err,
        .ok_or_nil => if (protocol.readOkOrNil(&reply)) |was_set| .{ .integer = @intFromBool(was_set) } else |err| err,
        .integer => if (reply.readInteger()) |v| .{ .integer = v } else |err| err,
        .bulk_string => if (protocol.readBulkAlloc(&reply, allocator)) |v| .{ .bulk_string = v } else |err| err,
    };
    return result catch |err| switch (err) {
        error.RedisError => .{ .redis_error = {} },
        else => |e| e,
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
    var args_buf: [7][]const u8 = undefined;
    var num_buf: [32]u8 = undefined;
    try self.queue(protocol.setArgs(&args_buf, &num_buf, key, value, expiry, &.{}), .simple_string);
}

/// The result is `.integer`, 1 if the value was set and 0 if not, like
/// `hsetnx`.
pub fn setnx(self: *Pipeline, key: []const u8, value: []const u8, expiry: Connection.Expiry) !void {
    var args_buf: [7][]const u8 = undefined;
    var num_buf: [32]u8 = undefined;
    try self.queue(protocol.setArgs(&args_buf, &num_buf, key, value, expiry, &.{"NX"}), .ok_or_nil);
}

/// The result is `.integer`, 1 if the value was set and 0 if not.
pub fn setxx(self: *Pipeline, key: []const u8, value: []const u8, expiry: Connection.Expiry) !void {
    var args_buf: [7][]const u8 = undefined;
    var num_buf: [32]u8 = undefined;
    try self.queue(protocol.setArgs(&args_buf, &num_buf, key, value, expiry, &.{"XX"}), .ok_or_nil);
}

pub fn setget(self: *Pipeline, key: []const u8, value: []const u8, expiry: Connection.Expiry) !void {
    var args_buf: [7][]const u8 = undefined;
    var num_buf: [32]u8 = undefined;
    try self.queue(protocol.setArgs(&args_buf, &num_buf, key, value, expiry, &.{"GET"}), .bulk_string);
}

pub fn get(self: *Pipeline, key: []const u8) !void {
    try self.queue(&.{ "GET", key }, .bulk_string);
}

pub fn mset(self: *Pipeline, pairs: []const Connection.KeyValue) !void {
    var args_buf: [1 + 2 * Connection.max_keys][]const u8 = undefined;
    try self.queue(try protocol.pairArgs(&args_buf, "MSET", pairs), .simple_string);
}

pub fn msetnx(self: *Pipeline, pairs: []const Connection.KeyValue) !void {
    var args_buf: [1 + 2 * Connection.max_keys][]const u8 = undefined;
    try self.queue(try protocol.pairArgs(&args_buf, "MSETNX", pairs), .integer);
}

pub fn append(self: *Pipeline, key: []const u8, value: []const u8) !void {
    try self.queue(&.{ "APPEND", key, value }, .integer);
}

pub fn strlen(self: *Pipeline, key: []const u8) !void {
    try self.queue(&.{ "STRLEN", key }, .integer);
}

pub fn getdel(self: *Pipeline, key: []const u8) !void {
    try self.queue(&.{ "GETDEL", key }, .bulk_string);
}

/// The new value is returned as a string, `Result.bulk_string`.
pub fn incrbyfloat(self: *Pipeline, key: []const u8, delta: f64) !void {
    var delta_buf: [32]u8 = undefined;
    try self.queue(&.{ "INCRBYFLOAT", key, protocol.formatFloat(&delta_buf, delta) }, .bulk_string);
}

pub fn getex(self: *Pipeline, key: []const u8, expiry: Connection.Expiry) !void {
    var args_buf: [4][]const u8 = undefined;
    var num_buf: [32]u8 = undefined;
    args_buf[0] = "GETEX";
    const args = protocol.getexArgs(args_buf[1..4], &num_buf, key, expiry);
    try self.queue(args_buf[0 .. 1 + args.len], .bulk_string);
}

pub fn getrange(self: *Pipeline, key: []const u8, start: i64, end: i64) !void {
    var start_buf: [20]u8 = undefined;
    var end_buf: [20]u8 = undefined;
    try self.queue(&.{ "GETRANGE", key, protocol.formatInt(&start_buf, start), protocol.formatInt(&end_buf, end) }, .bulk_string);
}

pub fn setrange(self: *Pipeline, key: []const u8, offset: usize, value: []const u8) !void {
    var offset_buf: [20]u8 = undefined;
    try self.queue(&.{ "SETRANGE", key, protocol.formatInt(&offset_buf, offset), value }, .integer);
}

pub fn copy(self: *Pipeline, source: []const u8, destination: []const u8, opts: Connection.CopyOpts) !void {
    const args: []const []const u8 = if (opts.replace) &.{ "COPY", source, destination, "REPLACE" } else &.{ "COPY", source, destination };
    try self.queue(args, .integer);
}

pub fn expiretime(self: *Pipeline, key: []const u8) !void {
    try self.queue(&.{ "EXPIRETIME", key }, .integer);
}

pub fn pexpiretime(self: *Pipeline, key: []const u8) !void {
    try self.queue(&.{ "PEXPIRETIME", key }, .integer);
}

pub fn del(self: *Pipeline, keys: []const []const u8) !void {
    if (keys.len > Connection.max_keys) return error.TooManyKeys;
    var args_buf: [Connection.max_keys + 1][]const u8 = undefined;
    args_buf[0] = "DEL";
    @memcpy(args_buf[1 .. 1 + keys.len], keys);
    try self.queue(args_buf[0 .. 1 + keys.len], .integer);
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

pub fn expire(self: *Pipeline, key: []const u8, seconds: u32) !void {
    var seconds_buf: [32]u8 = undefined;
    const seconds_str = std.fmt.bufPrint(&seconds_buf, "{d}", .{seconds}) catch unreachable;
    try self.queue(&.{ "EXPIRE", key, seconds_str }, .integer);
}

pub fn ttl(self: *Pipeline, key: []const u8) !void {
    try self.queue(&.{ "TTL", key }, .integer);
}

pub fn exists(self: *Pipeline, keys: []const []const u8) !void {
    try self.keysCommand("EXISTS", keys);
}

pub fn unlink(self: *Pipeline, keys: []const []const u8) !void {
    try self.keysCommand("UNLINK", keys);
}

fn keysCommand(self: *Pipeline, name: []const u8, keys: []const []const u8) !void {
    if (keys.len > Connection.max_keys) return error.TooManyKeys;
    var args_buf: [Connection.max_keys + 1][]const u8 = undefined;
    args_buf[0] = name;
    @memcpy(args_buf[1 .. 1 + keys.len], keys);
    try self.queue(args_buf[0 .. 1 + keys.len], .integer);
}

pub fn pexpire(self: *Pipeline, key: []const u8, milliseconds: i64) !void {
    var ms_buf: [20]u8 = undefined;
    try self.queue(&.{ "PEXPIRE", key, protocol.formatInt(&ms_buf, milliseconds) }, .integer);
}

pub fn expireat(self: *Pipeline, key: []const u8, unix_seconds: i64) !void {
    var time_buf: [20]u8 = undefined;
    try self.queue(&.{ "EXPIREAT", key, protocol.formatInt(&time_buf, unix_seconds) }, .integer);
}

pub fn persist(self: *Pipeline, key: []const u8) !void {
    try self.queue(&.{ "PERSIST", key }, .integer);
}

pub fn pttl(self: *Pipeline, key: []const u8) !void {
    try self.queue(&.{ "PTTL", key }, .integer);
}

pub fn rename(self: *Pipeline, key: []const u8, new_key: []const u8) !void {
    try self.queue(&.{ "RENAME", key, new_key }, .simple_string);
}

pub fn renamenx(self: *Pipeline, key: []const u8, new_key: []const u8) !void {
    try self.queue(&.{ "RENAMENX", key, new_key }, .integer);
}

// --- Hash commands ---

pub fn hget(self: *Pipeline, key: []const u8, field: []const u8) !void {
    try self.queue(&.{ "HGET", key, field }, .bulk_string);
}

pub fn hset(self: *Pipeline, key: []const u8, field: []const u8, value: []const u8) !void {
    try self.queue(&.{ "HSET", key, field, value }, .integer);
}

pub fn hmset(self: *Pipeline, key: []const u8, fields: []const Connection.FieldValue) !void {
    if (fields.len > Connection.max_keys) return error.TooManyKeys;
    var args_buf: [2 + Connection.max_keys * 2][]const u8 = undefined;
    args_buf[0] = "HSET";
    args_buf[1] = key;
    for (fields, 0..) |fv, i| {
        args_buf[2 + i * 2] = fv.field;
        args_buf[2 + i * 2 + 1] = fv.value;
    }
    try self.queue(args_buf[0 .. 2 + fields.len * 2], .integer);
}

pub fn hdel(self: *Pipeline, key: []const u8, fields: []const []const u8) !void {
    if (fields.len > Connection.max_keys) return error.TooManyKeys;
    var args_buf: [Connection.max_keys + 2][]const u8 = undefined;
    args_buf[0] = "HDEL";
    args_buf[1] = key;
    @memcpy(args_buf[2 .. 2 + fields.len], fields);
    try self.queue(args_buf[0 .. 2 + fields.len], .integer);
}

pub fn hexists(self: *Pipeline, key: []const u8, field: []const u8) !void {
    try self.queue(&.{ "HEXISTS", key, field }, .integer);
}

pub fn hlen(self: *Pipeline, key: []const u8) !void {
    try self.queue(&.{ "HLEN", key }, .integer);
}

/// The new value is returned as a string, `Result.bulk_string`.
pub fn hincrbyfloat(self: *Pipeline, key: []const u8, field: []const u8, delta: f64) !void {
    var delta_buf: [32]u8 = undefined;
    try self.queue(&.{ "HINCRBYFLOAT", key, field, protocol.formatFloat(&delta_buf, delta) }, .bulk_string);
}

pub fn hsetnx(self: *Pipeline, key: []const u8, field: []const u8, value: []const u8) !void {
    try self.queue(&.{ "HSETNX", key, field, value }, .integer);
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
    if (items.len > Connection.max_keys) return error.TooManyKeys;
    var args_buf: [Connection.max_keys + 2][]const u8 = undefined;
    args_buf[0] = name;
    args_buf[1] = key;
    @memcpy(args_buf[2 .. 2 + items.len], items);
    try self.queue(args_buf[0 .. 2 + items.len], .integer);
}

pub fn lpop(self: *Pipeline, key: []const u8) !void {
    try self.queue(&.{ "LPOP", key }, .bulk_string);
}

pub fn rpop(self: *Pipeline, key: []const u8) !void {
    try self.queue(&.{ "RPOP", key }, .bulk_string);
}

pub fn llen(self: *Pipeline, key: []const u8) !void {
    try self.queue(&.{ "LLEN", key }, .integer);
}

pub fn lmove(self: *Pipeline, source: []const u8, destination: []const u8, from: Connection.ListEnd, to: Connection.ListEnd) !void {
    try self.queue(&.{ "LMOVE", source, destination, from.arg(), to.arg() }, .bulk_string);
}

pub fn linsert(self: *Pipeline, key: []const u8, position: Connection.InsertPosition, pivot: []const u8, element: []const u8) !void {
    try self.queue(&.{ "LINSERT", key, position.arg(), pivot, element }, .integer);
}

pub fn lindex(self: *Pipeline, key: []const u8, index: i64) !void {
    var index_buf: [20]u8 = undefined;
    try self.queue(&.{ "LINDEX", key, protocol.formatInt(&index_buf, index) }, .bulk_string);
}

pub fn lset(self: *Pipeline, key: []const u8, index: i64, element: []const u8) !void {
    var index_buf: [20]u8 = undefined;
    try self.queue(&.{ "LSET", key, protocol.formatInt(&index_buf, index), element }, .simple_string);
}

pub fn lrem(self: *Pipeline, key: []const u8, count: i64, element: []const u8) !void {
    var count_buf: [20]u8 = undefined;
    try self.queue(&.{ "LREM", key, protocol.formatInt(&count_buf, count), element }, .integer);
}

pub fn ltrim(self: *Pipeline, key: []const u8, start: i64, stop: i64) !void {
    var start_buf: [20]u8 = undefined;
    var stop_buf: [20]u8 = undefined;
    try self.queue(&.{ "LTRIM", key, protocol.formatInt(&start_buf, start), protocol.formatInt(&stop_buf, stop) }, .simple_string);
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
    try self.queue(&.{ "SISMEMBER", key, member }, .integer);
}

pub fn smove(self: *Pipeline, source: []const u8, destination: []const u8, member: []const u8) !void {
    try self.queue(&.{ "SMOVE", source, destination, member }, .integer);
}

pub fn srandmember(self: *Pipeline, key: []const u8) !void {
    try self.queue(&.{ "SRANDMEMBER", key }, .bulk_string);
}

pub fn spop(self: *Pipeline, key: []const u8) !void {
    try self.queue(&.{ "SPOP", key }, .bulk_string);
}

// --- Sorted set commands ---

pub fn zadd(self: *Pipeline, key: []const u8, members: []const Connection.MemberScore) !void {
    var args_buf: [2 + 2 * Connection.max_keys][]const u8 = undefined;
    var score_bufs: [Connection.max_keys][32]u8 = undefined;
    try self.queue(try protocol.zaddArgs(&args_buf, &score_bufs, key, members), .integer);
}

pub fn zrem(self: *Pipeline, key: []const u8, members: []const []const u8) !void {
    try self.keyListCommand("ZREM", key, members);
}

/// The score is returned as a string, `Result.bulk_string`, null if the
/// member isn't in the sorted set.
pub fn zscore(self: *Pipeline, key: []const u8, member: []const u8) !void {
    try self.queue(&.{ "ZSCORE", key, member }, .bulk_string);
}

/// The new score is returned as a string, `Result.bulk_string`.
pub fn zincrby(self: *Pipeline, key: []const u8, member: []const u8, delta: f64) !void {
    var delta_buf: [32]u8 = undefined;
    try self.queue(&.{ "ZINCRBY", key, protocol.formatFloat(&delta_buf, delta), member }, .bulk_string);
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
    try self.queue(&.{"PING"}, .simple_string);
}

pub fn flushdb(self: *Pipeline) !void {
    try self.queue(&.{"FLUSHDB"}, .simple_string);
}

pub fn dbsize(self: *Pipeline) !void {
    try self.queue(&.{"DBSIZE"}, .integer);
}

// --- Execution ---

/// Send all queued commands and read their replies.
///
/// The results are allocated from `allocator` and owned by the caller. With
/// an arena, free the arena. Otherwise use `freeResults`.
///
/// If reading a reply fails with an error that leaves the connection in step,
/// such as running out of memory, the remaining replies are skipped and the
/// error is returned. The commands were still executed, and the connection
/// and the pipeline can be used again.
pub fn exec(self: *Pipeline, allocator: Allocator) ![]Result {
    const count = self.pending_len;
    if (self.conn.broken) {
        self.pending_len = 0;
        return error.ConnectionBroken;
    }
    self.checkOwner();
    // From here on, the replies are read or the connection is broken.
    self.pending_len = 0;
    self.conn.pipelined = 0;

    self.conn.writer.interface.flush() catch |err| return self.conn.writeFailed(err);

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

    for (self.pending_buf[0..count], results) |resp_type, *result| {
        result.* = self.readResult(resp_type, allocator) catch |err| {
            // The reply that failed was skipped by its deinit.
            if (!self.conn.broken) try self.skipReplies(count - done - 1);
            return err;
        };
        done += 1;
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
        .bulk_string => |value| if (value) |v| allocator.free(v),
        .ok, .integer, .redis_error => {},
    };
}

// --- Tests ---

const testing = @import("testing.zig");

test "pipeline set + get" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    var pipe = Pipeline.init(&conn, null);

    try pipe.set("pipe_key1", "value1", .none);
    try pipe.set("pipe_key2", "value2", .none);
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
    try std.testing.expectEqualStrings("value1", results[2].bulk_string.?);
    try std.testing.expectEqualStrings("value2", results[3].bulk_string.?);
}

test "pipeline multiple incr" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    // Set initial value
    conn.set("pipe_counter", "0", .none) catch {};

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

    try pipe.set("pipe_mix", "100", .none);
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
    try std.testing.expectEqualStrings("101", results[2].bulk_string.?);
    try std.testing.expectEqual(1, results[3].integer);
    try std.testing.expect(results[4].bulk_string == null);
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
    try std.testing.expectEqualStrings("z", results[3].bulk_string.?);
    try std.testing.expectEqual(.ok, std.meta.activeTag(results[4]));
    try std.testing.expectEqual(1, results[5].integer);
    try std.testing.expectEqual(.ok, std.meta.activeTag(results[6]));
    try std.testing.expectEqualStrings("y", results[7].bulk_string.?);
    try std.testing.expectEqualStrings("b", results[8].bulk_string.?);
    try std.testing.expectEqual(null, results[9].bulk_string);
}

test "pipeline key and set commands" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();
    _ = try conn.del(&.{ "pipe_keys_a", "pipe_keys_b", "pipe_set" });
    try conn.set("pipe_keys_a", "1", .none);

    var pipe = Pipeline.init(&conn, null);
    try pipe.pexpire("pipe_keys_a", 60_000);
    try pipe.persist("pipe_keys_a");
    try pipe.pttl("pipe_keys_a");
    try pipe.expireat("pipe_keys_a", 4_000_000_000);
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

    try std.testing.expectEqual(1, results[0].integer);
    try std.testing.expectEqual(1, results[1].integer);
    try std.testing.expectEqual(-1, results[2].integer);
    try std.testing.expectEqual(1, results[3].integer);
    try std.testing.expectEqual(.ok, std.meta.activeTag(results[4]));
    try std.testing.expectEqual(1, results[5].integer);
    try std.testing.expectEqual(2, results[6].integer);
    try std.testing.expectEqual(1, results[7].integer);
    try std.testing.expectEqual(1, results[8].integer);
    try std.testing.expectEqual(1, results[9].integer);
    try std.testing.expectEqualStrings("x", results[10].bulk_string.?);
    try std.testing.expectEqual(1, results[11].integer);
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
    try pipe.setnx("pipe_str_a", "x", .none);
    try pipe.setxx("pipe_str_a", "abcd", .{ .in = .fromSeconds(60) });
    try pipe.setget("pipe_str_a", "e", .keep_ttl);

    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const results = try pipe.exec(arena.allocator());

    try std.testing.expectEqual(.ok, std.meta.activeTag(results[0]));
    try std.testing.expectEqual(0, results[1].integer);
    try std.testing.expectEqual(3, results[2].integer);
    try std.testing.expectEqual(3, results[3].integer);
    try std.testing.expectEqualStrings("c", results[4].bulk_string.?);
    try std.testing.expect(results[5].bulk_string != null);
    try std.testing.expectEqual(1, results[6].integer);
    try std.testing.expectEqualStrings("1.5", results[7].bulk_string.?);
    try std.testing.expectEqual(0, results[8].integer);
    try std.testing.expectEqual(1, results[9].integer);
    try std.testing.expectEqualStrings("abcd", results[10].bulk_string.?);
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
    try std.testing.expectEqualStrings("1.5", results[1].bulk_string.?);
    try std.testing.expectEqual(null, results[2].bulk_string);
    try std.testing.expectEqual(2, results[3].integer);
    try std.testing.expectEqual(1, results[4].integer);
    try std.testing.expectEqual(1, results[5].integer);
}

test "pipeline misc commands" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();
    _ = try conn.del(&.{ "pipe_misc_a", "pipe_misc_b", "pipe_misc_list", "pipe_misc_set", "pipe_misc_set2" });
    try conn.set("pipe_misc_a", "hello", .none);
    _ = try conn.rpush("pipe_misc_list", &.{ "a", "b" });
    _ = try conn.sadd("pipe_misc_set", &.{"m"});

    var pipe = Pipeline.init(&conn, null);
    try pipe.getex("pipe_misc_a", .{ .in = .fromSeconds(60) });
    try pipe.expiretime("pipe_misc_a");
    try pipe.pexpiretime("pipe_misc_missing");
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

    try std.testing.expectEqualStrings("hello", results[0].bulk_string.?);
    try std.testing.expect(results[1].integer > 0);
    try std.testing.expectEqual(-2, results[2].integer);
    try std.testing.expectEqualStrings("el", results[3].bulk_string.?);
    try std.testing.expectEqual(6, results[4].integer);
    try std.testing.expectEqual(1, results[5].integer);
    try std.testing.expectEqualStrings("a", results[6].bulk_string.?);
    try std.testing.expectEqual(3, results[7].integer);
    try std.testing.expectEqualStrings("m", results[8].bulk_string.?);
    try std.testing.expectEqual(1, results[9].integer);
    _ = try conn.del(&.{ "pipe_misc_a", "pipe_misc_b", "pipe_misc_list", "pipe_misc_set2" });
}

test "pipeline error handling" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    var pipe = Pipeline.init(&conn, null);

    // SET a string value, then INCR it (will fail), then GET it (should still work)
    try pipe.set("pipe_err", "not_a_number", .none);
    try pipe.incr("pipe_err");
    try pipe.get("pipe_err");

    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();

    const results = try pipe.exec(arena.allocator());
    try std.testing.expectEqual(3, results.len);

    try std.testing.expectEqual(.ok, std.meta.activeTag(results[0]));
    try std.testing.expectEqual(.redis_error, std.meta.activeTag(results[1]));
    try std.testing.expectEqualStrings("not_a_number", results[2].bulk_string.?);
}

test "pipeline rejects a command over the limit without sending it" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    try conn.set("pipe_limit", "value", .none);

    var pipe = Pipeline.init(&conn, null);
    for (0..max_commands) |_| try pipe.incr("pipe_limit_counter");
    try std.testing.expectError(error.TooManyCommands, pipe.ping());

    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();

    const results = try pipe.exec(arena.allocator());
    try std.testing.expectEqual(max_commands, results.len);

    // No reply from the rejected command is left on the connection.
    var buf: [64]u8 = undefined;
    try std.testing.expectEqualStrings("value", (try conn.getBuf(&buf, "pipe_limit")).?);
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

    try conn.set("pipe_oom", "value", .none);

    // Fail each allocation in turn. Every failure must free what was already
    // read and leave the connection and the pipeline usable.
    var fail_index: usize = 0;
    while (true) : (fail_index += 1) {
        var failing: std.testing.FailingAllocator = .init(std.testing.allocator, .{ .fail_index = fail_index });

        var pipe = Pipeline.init(&conn, null);
        try pipe.get("pipe_oom");
        try pipe.incr("pipe_oom_counter");
        try pipe.get("pipe_oom");

        if (pipe.exec(failing.allocator())) |results| {
            defer freeResults(failing.allocator(), results);
            try std.testing.expectEqualStrings("value", results[0].bulk_string.?);
            try std.testing.expectEqualStrings("value", results[2].bulk_string.?);
            break;
        } else |err| {
            try std.testing.expectEqual(error.OutOfMemory, err);
            try std.testing.expect(!conn.broken);
            try std.testing.expectEqual(0, conn.pipelined);
            try std.testing.expectEqual(0, pipe.pending_len);
            try conn.ping();
        }
    }
    // The results slice and both values were allocated.
    try std.testing.expectEqual(3, fail_index);
}
