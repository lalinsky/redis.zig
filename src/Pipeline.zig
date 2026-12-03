const std = @import("std");
const Allocator = std.mem.Allocator;
const Protocol = @import("Protocol.zig");
const Connection = @import("Connection.zig");
const Pool = @import("Pool.zig");

const Pipeline = @This();

const max_commands = 64;

conn: *Connection,
pool: ?*Pool,
pending_buf: [max_commands]ResponseType = undefined,
pending_len: usize = 0,
healthy: bool = true,

pub const ResponseType = enum {
    simple_string,
    integer,
    bulk_string,
    ok_or_nil,
    bulk_string_array,
    opt_bulk_string_array,
    field_pairs,
};

pub const Result = union(enum) {
    ok: void,
    integer: i64,
    bulk_string: ?[]u8,
    bulk_string_array: [][]u8,
    opt_bulk_string_array: []?[]u8,
    field_pairs: []Connection.FieldValue,
    redis_error: void,
};

pub fn init(conn: *Connection, pool: ?*Pool) Pipeline {
    return .{ .conn = conn, .pool = pool };
}

pub fn deinit(self: *Pipeline) void {
    if (self.pool) |pool| {
        pool.release(self.conn, self.healthy);
    }
}

fn protocol(self: *Pipeline) Protocol {
    return self.conn.protocol();
}

fn appendPending(self: *Pipeline, resp_type: ResponseType) !void {
    if (self.pending_len >= max_commands) return error.TooManyCommands;
    self.pending_buf[self.pending_len] = resp_type;
    self.pending_len += 1;
}

fn writeCommand(self: *Pipeline, args: []const []const u8) !void {
    const p = self.protocol();
    return p.writeCommandNoFlush(args) catch |err| switch (err) {
        error.WriteFailed => return self.conn.writer.err orelse error.WriteFailed,
        else => return err,
    };
}

fn readResponse(self: *Pipeline, resp_type: ResponseType, allocator: Allocator) !Result {
    const p = self.protocol();
    const result: Protocol.AllocError!Result = switch (resp_type) {
        .simple_string => if (p.readSimpleStringResponse()) .ok else |err| err,
        .ok_or_nil => if (p.readOkOrNilResponse()) .ok else |err| err,
        .integer => if (p.readIntegerResponse()) |v| .{ .integer = v } else |err| err,
        .bulk_string => if (p.readBulkStringResponse(allocator)) |v| .{ .bulk_string = v } else |err| err,
        .bulk_string_array => if (p.readBulkStringArrayResponse(allocator)) |v| .{ .bulk_string_array = v } else |err| err,
        .opt_bulk_string_array => if (p.readOptBulkStringArrayResponse(allocator)) |v| .{ .opt_bulk_string_array = v } else |err| err,
        .field_pairs => if (p.readFieldPairsResponse(allocator)) |v| .{ .field_pairs = v } else |err| err,
    };
    return result catch |err| {
        if (err == error.RedisError) return .{ .redis_error = {} };
        return self.mapReadError(err);
    };
}

fn mapReadError(self: *Pipeline, err: anyerror) anyerror {
    self.healthy = false;
    return switch (err) {
        error.ReadFailed => self.conn.reader.err orelse error.ReadFailed,
        else => err,
    };
}

// --- Command queueing ---

pub fn set(self: *Pipeline, key: []const u8, value: []const u8, opts: Connection.SetOpts) !void {
    var ex_buf: [32]u8 = undefined;
    var cmd = opts.buildArgs(key, value, &ex_buf);
    try self.writeCommand(cmd.args[0..cmd.len]);
    try self.appendPending(.ok_or_nil);
}

pub fn get(self: *Pipeline, key: []const u8) !void {
    try self.writeCommand(&.{ "GET", key });
    try self.appendPending(.bulk_string);
}

pub fn del(self: *Pipeline, keys: []const []const u8) !void {
    if (keys.len > Connection.max_keys) return error.TooManyKeys;
    var args_buf: [Connection.max_keys + 1][]const u8 = undefined;
    args_buf[0] = "DEL";
    @memcpy(args_buf[1 .. 1 + keys.len], keys);
    try self.writeCommand(args_buf[0 .. 1 + keys.len]);
    try self.appendPending(.integer);
}

pub fn mget(self: *Pipeline, keys: []const []const u8) !void {
    if (keys.len > Connection.max_keys) return error.TooManyKeys;
    var args_buf: [Connection.max_keys + 1][]const u8 = undefined;
    args_buf[0] = "MGET";
    @memcpy(args_buf[1 .. 1 + keys.len], keys);
    try self.writeCommand(args_buf[0 .. 1 + keys.len]);
    try self.appendPending(.opt_bulk_string_array);
}

pub fn incr(self: *Pipeline, key: []const u8) !void {
    try self.writeCommand(&.{ "INCR", key });
    try self.appendPending(.integer);
}

pub fn incrBy(self: *Pipeline, key: []const u8, delta: i64) !void {
    var delta_buf: [32]u8 = undefined;
    const delta_str = std.fmt.bufPrint(&delta_buf, "{d}", .{delta}) catch unreachable;
    try self.writeCommand(&.{ "INCRBY", key, delta_str });
    try self.appendPending(.integer);
}

pub fn decr(self: *Pipeline, key: []const u8) !void {
    try self.writeCommand(&.{ "DECR", key });
    try self.appendPending(.integer);
}

pub fn decrBy(self: *Pipeline, key: []const u8, delta: i64) !void {
    var delta_buf: [32]u8 = undefined;
    const delta_str = std.fmt.bufPrint(&delta_buf, "{d}", .{delta}) catch unreachable;
    try self.writeCommand(&.{ "DECRBY", key, delta_str });
    try self.appendPending(.integer);
}

pub fn expire(self: *Pipeline, key: []const u8, seconds: u32) !void {
    var seconds_buf: [32]u8 = undefined;
    const seconds_str = std.fmt.bufPrint(&seconds_buf, "{d}", .{seconds}) catch unreachable;
    try self.writeCommand(&.{ "EXPIRE", key, seconds_str });
    try self.appendPending(.integer);
}

pub fn ttl(self: *Pipeline, key: []const u8) !void {
    try self.writeCommand(&.{ "TTL", key });
    try self.appendPending(.integer);
}

pub fn exists(self: *Pipeline, keys: []const []const u8) !void {
    if (keys.len > Connection.max_keys) return error.TooManyKeys;
    var args_buf: [Connection.max_keys + 1][]const u8 = undefined;
    args_buf[0] = "EXISTS";
    @memcpy(args_buf[1 .. 1 + keys.len], keys);
    try self.writeCommand(args_buf[0 .. 1 + keys.len]);
    try self.appendPending(.integer);
}

// --- Hash commands ---

pub fn hget(self: *Pipeline, key: []const u8, field: []const u8) !void {
    try self.appendPending(.bulk_string);
    try self.writeCommand(&.{ "HGET", key, field });
}

pub fn hset(self: *Pipeline, key: []const u8, field: []const u8, value: []const u8) !void {
    try self.appendPending(.integer);
    try self.writeCommand(&.{ "HSET", key, field, value });
}

pub fn hmset(self: *Pipeline, key: []const u8, fields: []const Connection.FieldValue) !void {
    if (fields.len > Connection.max_keys) return error.TooManyKeys;
    try self.appendPending(.integer);
    var args_buf: [2 + Connection.max_keys * 2][]const u8 = undefined;
    args_buf[0] = "HSET";
    args_buf[1] = key;
    for (fields, 0..) |fv, i| {
        args_buf[2 + i * 2] = fv.field;
        args_buf[2 + i * 2 + 1] = fv.value;
    }
    try self.writeCommand(args_buf[0 .. 2 + fields.len * 2]);
}

pub fn hdel(self: *Pipeline, key: []const u8, fields: []const []const u8) !void {
    if (fields.len > Connection.max_keys) return error.TooManyKeys;
    try self.appendPending(.integer);
    var args_buf: [Connection.max_keys + 2][]const u8 = undefined;
    args_buf[0] = "HDEL";
    args_buf[1] = key;
    @memcpy(args_buf[2 .. 2 + fields.len], fields);
    try self.writeCommand(args_buf[0 .. 2 + fields.len]);
}

pub fn hexists(self: *Pipeline, key: []const u8, field: []const u8) !void {
    try self.appendPending(.integer);
    try self.writeCommand(&.{ "HEXISTS", key, field });
}

pub fn hlen(self: *Pipeline, key: []const u8) !void {
    try self.appendPending(.integer);
    try self.writeCommand(&.{ "HLEN", key });
}

pub fn hincrby(self: *Pipeline, key: []const u8, field: []const u8, delta: i64) !void {
    try self.appendPending(.integer);
    var delta_buf: [32]u8 = undefined;
    const delta_str = std.fmt.bufPrint(&delta_buf, "{d}", .{delta}) catch unreachable;
    try self.writeCommand(&.{ "HINCRBY", key, field, delta_str });
}

pub fn hgetall(self: *Pipeline, key: []const u8) !void {
    try self.appendPending(.field_pairs);
    try self.writeCommand(&.{ "HGETALL", key });
}

pub fn hkeys(self: *Pipeline, key: []const u8) !void {
    try self.appendPending(.bulk_string_array);
    try self.writeCommand(&.{ "HKEYS", key });
}

pub fn hvals(self: *Pipeline, key: []const u8) !void {
    try self.appendPending(.bulk_string_array);
    try self.writeCommand(&.{ "HVALS", key });
}

pub fn hmget(self: *Pipeline, key: []const u8, fields: []const []const u8) !void {
    if (fields.len > Connection.max_keys) return error.TooManyKeys;
    try self.appendPending(.opt_bulk_string_array);
    var args_buf: [Connection.max_keys + 2][]const u8 = undefined;
    args_buf[0] = "HMGET";
    args_buf[1] = key;
    @memcpy(args_buf[2 .. 2 + fields.len], fields);
    try self.writeCommand(args_buf[0 .. 2 + fields.len]);
}

// --- Server commands ---

pub fn ping(self: *Pipeline) !void {
    try self.writeCommand(&.{"PING"});
    try self.appendPending(.simple_string);
}

pub fn flushDB(self: *Pipeline) !void {
    try self.writeCommand(&.{"FLUSHDB"});
    try self.appendPending(.simple_string);
}

pub fn dbSize(self: *Pipeline) !void {
    try self.writeCommand(&.{"DBSIZE"});
    try self.appendPending(.integer);
}

// --- Execution ---

/// Send all queued commands and read their replies.
/// Replies are allocated from `allocator` and owned by the caller;
/// an arena is the easiest way to free them.
pub fn exec(self: *Pipeline, allocator: Allocator) ![]Result {
    const count = self.pending_len;

    const results = try allocator.alloc(Result, count);

    // Flush all buffered commands
    self.protocol().writer.flush() catch |err| switch (err) {
        error.WriteFailed => {
            self.healthy = false;
            return self.conn.writer.err orelse error.WriteFailed;
        },
    };

    // Read all responses
    for (self.pending_buf[0..count], results) |resp_type, *result| {
        result.* = try self.readResponse(resp_type, allocator);
    }

    self.pending_len = 0;
    return results;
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

test "pipeline mget and hash arrays" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    _ = try conn.del(&.{ "pipe_mget1", "pipe_mget_missing", "pipe_hash" });

    var pipe = Pipeline.init(&conn, null);

    try pipe.set("pipe_mget1", "v1", .{});
    try pipe.mget(&.{ "pipe_mget1", "pipe_mget_missing" });
    try pipe.hset("pipe_hash", "f1", "v1");
    try pipe.hgetall("pipe_hash");
    try pipe.hkeys("pipe_hash");
    try pipe.hmget("pipe_hash", &.{ "f1", "missing" });

    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();

    const results = try pipe.exec(arena.allocator());
    try std.testing.expectEqual(6, results.len);

    const values = results[1].opt_bulk_string_array;
    try std.testing.expectEqual(2, values.len);
    try std.testing.expectEqualStrings("v1", values[0].?);
    try std.testing.expect(values[1] == null);

    const pairs = results[3].field_pairs;
    try std.testing.expectEqual(1, pairs.len);
    try std.testing.expectEqualStrings("f1", pairs[0].field);
    try std.testing.expectEqualStrings("v1", pairs[0].value);

    try std.testing.expectEqual(1, results[4].bulk_string_array.len);
    try std.testing.expectEqualStrings("f1", results[4].bulk_string_array[0]);

    try std.testing.expectEqualStrings("v1", results[5].opt_bulk_string_array[0].?);
    try std.testing.expect(results[5].opt_bulk_string_array[1] == null);
}
