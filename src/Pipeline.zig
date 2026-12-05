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
const Pool = @import("Pool.zig");
const Reply = @import("Reply.zig");

const Pipeline = @This();

const max_commands = 64;

conn: *Connection,
pool: ?*Pool,
/// The kind of reply of each queued command; `conn.pipelined` of them.
pending_buf: [max_commands]ResponseType = undefined,

pub const ResponseType = enum { simple_string, integer, bulk_string, ok_or_nil };

pub const Result = union(enum) {
    ok: void,
    integer: i64,
    bulk_string: ?[]u8,
    redis_error: void,
};

pub fn init(conn: *Connection, pool: ?*Pool) Pipeline {
    std.debug.assert(conn.pipelined == 0); // another Pipeline has commands queued on the connection
    return .{ .conn = conn, .pool = pool };
}

/// Give the connection back. Commands queued but not executed may already
/// be partly sent, so they leave the connection broken.
pub fn deinit(self: *Pipeline) void {
    if (self.conn.pipelined > 0) {
        self.conn.pipelined = 0;
        self.conn.broken = true;
    }
    if (self.pool) |pool| {
        pool.release(self.conn, !self.conn.broken);
    }
}

/// Write a command to the connection's buffer and record the type of its reply.
/// The limit is checked first, so a rejected command never reaches the connection.
fn queue(self: *Pipeline, args: []const []const u8, resp_type: ResponseType) !void {
    std.debug.assert(!self.conn.reply_open); // a Reply is open on the connection
    if (self.conn.broken) return error.ConnectionBroken;
    const count = self.conn.pipelined;
    if (count >= max_commands) return error.TooManyCommands;
    protocol.writeCommand(&self.conn.writer.interface, args) catch |err| return self.conn.writeFailed(err);
    self.pending_buf[count] = resp_type;
    self.conn.pipelined = count + 1;
}

/// Read one reply. A Redis error reply becomes `.redis_error`.
fn readResult(self: *Pipeline, resp_type: ResponseType, allocator: Allocator) !Result {
    var reply = self.conn.openReply();
    defer reply.deinit();
    const result: (Reply.Error || error{OutOfMemory})!Result = switch (resp_type) {
        .simple_string => if (protocol.readOk(&reply)) .ok else |err| err,
        .ok_or_nil => if (protocol.readOkOrNil(&reply)) .ok else |err| err,
        .integer => if (reply.readInteger()) |v| .{ .integer = v } else |err| err,
        .bulk_string => if (protocol.readBulk(&reply, allocator)) |v| .{ .bulk_string = v } else |err| err,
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

pub fn set(self: *Pipeline, key: []const u8, value: []const u8, opts: Connection.SetOpts) !void {
    var ex_buf: [32]u8 = undefined;
    var cmd = opts.buildArgs(key, value, &ex_buf);
    try self.queue(cmd.args[0..cmd.len], .ok_or_nil);
}

pub fn get(self: *Pipeline, key: []const u8) !void {
    try self.queue(&.{ "GET", key }, .bulk_string);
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

pub fn incrBy(self: *Pipeline, key: []const u8, delta: i64) !void {
    var delta_buf: [32]u8 = undefined;
    const delta_str = std.fmt.bufPrint(&delta_buf, "{d}", .{delta}) catch unreachable;
    try self.queue(&.{ "INCRBY", key, delta_str }, .integer);
}

pub fn decr(self: *Pipeline, key: []const u8) !void {
    try self.queue(&.{ "DECR", key }, .integer);
}

pub fn decrBy(self: *Pipeline, key: []const u8, delta: i64) !void {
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
    if (keys.len > Connection.max_keys) return error.TooManyKeys;
    var args_buf: [Connection.max_keys + 1][]const u8 = undefined;
    args_buf[0] = "EXISTS";
    @memcpy(args_buf[1 .. 1 + keys.len], keys);
    try self.queue(args_buf[0 .. 1 + keys.len], .integer);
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

pub fn hincrby(self: *Pipeline, key: []const u8, field: []const u8, delta: i64) !void {
    var delta_buf: [32]u8 = undefined;
    const delta_str = std.fmt.bufPrint(&delta_buf, "{d}", .{delta}) catch unreachable;
    try self.queue(&.{ "HINCRBY", key, field, delta_str }, .integer);
}

// --- Server commands ---

pub fn ping(self: *Pipeline) !void {
    try self.queue(&.{"PING"}, .simple_string);
}

pub fn flushDB(self: *Pipeline) !void {
    try self.queue(&.{"FLUSHDB"}, .simple_string);
}

pub fn dbSize(self: *Pipeline) !void {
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
    std.debug.assert(!self.conn.reply_open); // a Reply is open on the connection
    const count = self.conn.pipelined;
    if (self.conn.broken) {
        self.conn.pipelined = 0;
        return error.ConnectionBroken;
    }
    // From here on, the replies are read or the connection is broken.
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

    try pipe.set("pipe_key1", "value1", .{});
    try pipe.set("pipe_key2", "value2", .{});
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
    conn.set("pipe_counter", "0", .{}) catch {};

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

    try pipe.set("pipe_mix", "100", .{});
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

test "pipeline error handling" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    var pipe = Pipeline.init(&conn, null);

    // SET a string value, then INCR it (will fail), then GET it (should still work)
    try pipe.set("pipe_err", "not_a_number", .{});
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

    try conn.set("pipe_limit", "value", .{});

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

test "pipeline out of memory skips the remaining replies" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    try conn.set("pipe_oom", "value", .{});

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
            try conn.ping();
        }
    }
    // The results slice and both values were allocated.
    try std.testing.expectEqual(3, fail_index);
}
