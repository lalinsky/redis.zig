const std = @import("std");
const Allocator = std.mem.Allocator;
const protocol = @import("protocol.zig");
const Pipeline = @import("Pipeline.zig");
const Reply = @import("Reply.zig");
const iterator = @import("iterator.zig");
const BorrowedString = @import("BorrowedString.zig");

const Connection = @This();

pub const max_keys = 64;

pub const FieldValue = protocol.FieldValue;

node: std.SinglyLinkedList.Node = .{},
gpa: Allocator,
io: std.Io,
stream: std.Io.net.Stream,
reader: std.Io.net.Stream.Reader,
writer: std.Io.net.Stream.Writer,
read_buffer: []u8,
write_buffer: []u8,
/// Set while a `Reply` is reading from the connection.
reply_open: bool = false,
/// Commands written by a `Pipeline` whose replies haven't been read yet.
pipelined: usize = 0,
/// Set when an error left the connection out of step with the server, such
/// as a failed read or write. Commands then return `error.ConnectionBroken`.
broken: bool = false,

pub const Options = struct {
    read_buffer_size: usize = 4096,
    write_buffer_size: usize = 4096,
    connect_timeout: std.Io.Timeout = .none,
    read_timeout: std.Io.Timeout = .none,
    write_timeout: std.Io.Timeout = .none,
};

pub const Error = Reply.Error || std.Io.Writer.Error || std.Io.net.Stream.Writer.Error || error{ConnectionBroken};

pub fn connect(self: *Connection, gpa: Allocator, io: std.Io, host: []const u8, port: u16, options: Options) !void {
    const stream = try (try std.Io.net.HostName.init(host)).connect(io, port, .{
        .mode = .stream,
        .timeout = options.connect_timeout,
    });
    errdefer stream.close(io);

    const read_buffer = try gpa.alloc(u8, options.read_buffer_size);
    errdefer gpa.free(read_buffer);

    const write_buffer = try gpa.alloc(u8, options.write_buffer_size);
    errdefer gpa.free(write_buffer);

    var reader = stream.reader(io, read_buffer);
    var writer = stream.writer(io, write_buffer);

    if (options.read_timeout != .none) {
        if (@hasField(std.Io.net.Stream.Reader, "timeout")) {
            reader.timeout = options.read_timeout;
        } else {
            @panic("read_timeout is set but std.Io.net.Stream.Reader does not support timeouts yet, see https://codeberg.org/ziglang/zig/issues/32166");
        }
    }

    if (options.write_timeout != .none) {
        if (@hasField(std.Io.net.Stream.Writer, "timeout")) {
            writer.timeout = options.write_timeout;
        } else {
            @panic("write_timeout is set but std.Io.net.Stream.Writer does not support timeouts yet, see https://codeberg.org/ziglang/zig/issues/32166");
        }
    }

    self.* = .{
        .gpa = gpa,
        .io = io,
        .stream = stream,
        .reader = reader,
        .writer = writer,
        .read_buffer = read_buffer,
        .write_buffer = write_buffer,
    };
}

pub fn close(self: *Connection) void {
    self.stream.close(self.io);
    self.gpa.free(self.read_buffer);
    self.gpa.free(self.write_buffer);
}

pub fn pipeline(self: *Connection) Pipeline {
    std.debug.assert(!self.reply_open); // the last reply from query() wasn't closed
    return Pipeline.init(self, null);
}

/// Send a command and return a cursor over its reply.
///
/// Strings read with `Reply.readString` are borrowed from the connection's
/// read buffer; use `Reply.readStringAlloc` or `Reply.readStringBuf` for
/// longer ones. The connection can't send other commands until the reply is
/// closed with `Reply.deinit`, which skips whatever wasn't read.
///
/// Unlike `Client.query`, commands that change the connection's state, such
/// as MULTI, WATCH or SELECT, can be sent here.
///
/// A `Reply` reads exactly one reply. Commands that make the server send
/// more than one, or keep sending (the SUBSCRIBE family, MONITOR, SYNC),
/// return `error.UnsupportedCommand` without being sent.
pub fn query(self: *Connection, name: []const u8, args: []const []const u8) !Reply {
    for (multi_reply_commands) |command_name| {
        if (std.ascii.eqlIgnoreCase(name, command_name)) return error.UnsupportedCommand;
    }
    try self.begin();
    protocol.writeNamedCommand(&self.writer.interface, name, args) catch |err| return self.writeFailed(err);
    return self.send();
}

/// Commands after which the server sends more than one reply, or keeps
/// sending, so a single `Reply` would leave data on the connection.
const multi_reply_commands = [_][]const u8{
    "SUBSCRIBE",   "PSUBSCRIBE",   "SSUBSCRIBE",
    "UNSUBSCRIBE", "PUNSUBSCRIBE", "SUNSUBSCRIBE",
    "MONITOR",     "SYNC",         "PSYNC",
};

/// Check that a command can be sent now.
fn begin(self: *Connection) error{ConnectionBroken}!void {
    std.debug.assert(!self.reply_open); // the last Reply wasn't closed with deinit
    std.debug.assert(self.pipelined == 0); // a Pipeline has commands that weren't executed
    if (self.broken) return error.ConnectionBroken;
}

/// Flush the written command and return a cursor over its reply.
fn send(self: *Connection) Error!Reply {
    self.writer.interface.flush() catch |err| return self.writeFailed(err);
    return self.openReply();
}

/// A cursor over the next reply on the connection, for a command that was
/// already sent (used by `Pipeline`). `Reply.deinit` marks the connection
/// broken if the reply couldn't be read to its end.
pub fn openReply(self: *Connection) Reply {
    self.reply_open = true;
    return .{ .reader = &self.reader.interface, .conn = self };
}

/// Mark the connection broken after a failed write, which may have sent
/// part of a command, and return the connection's own error (used by
/// `Pipeline`).
pub fn writeFailed(self: *Connection, err: std.Io.Writer.Error) Error {
    self.broken = true;
    // Queued pipeline commands won't get their replies read.
    self.pipelined = 0;
    return switch (err) {
        error.WriteFailed => self.writer.err orelse error.WriteFailed,
    };
}

/// Send a command and read its reply with `readFn(reply, extra...)`. The
/// rest of the reply is skipped, also after an error.
fn command(self: *Connection, args: []const []const u8, comptime readFn: anytype, extra: anytype) !Payload(@TypeOf(readFn)) {
    try self.begin();
    protocol.writeCommand(&self.writer.interface, args) catch |err| return self.writeFailed(err);
    var r = try self.send();
    defer r.deinit();
    return @call(.auto, readFn, .{&r} ++ extra);
}

fn Payload(comptime F: type) type {
    const Return = @typeInfo(F).@"fn".return_type.?;
    return @typeInfo(Return).error_union.payload;
}

// --- String commands ---

/// GET key - Get the value of a key, borrowed from the read buffer
///
/// The result holds the connection until `deinit`. A value that doesn't fit
/// in the read buffer returns `error.ValueTooLarge`; use `getAlloc` for it.
pub fn get(self: *Connection, key: []const u8) !BorrowedString {
    return .init(try self.query("GET", &.{key}));
}

/// GET key - Get the value of a key, copied into memory from `allocator`
pub fn getAlloc(self: *Connection, allocator: Allocator, key: []const u8) !?[]u8 {
    return self.command(&.{ "GET", key }, protocol.readBulkAlloc, .{allocator});
}

/// GET key - Get the value of a key into `buf`
///
/// Returns `error.ValueTooLarge` if the value doesn't fit. The value is
/// skipped, so the connection stays usable.
pub fn getBuf(self: *Connection, buf: []u8, key: []const u8) !?[]u8 {
    return self.command(&.{ "GET", key }, protocol.readBulkBuf, .{buf});
}

/// SET key value [EX seconds] - Set the string value of a key
pub fn set(self: *Connection, key: []const u8, value: []const u8, opts: SetOpts) !void {
    var ex_buf: [32]u8 = undefined;
    var cmd = opts.buildArgs(key, value, &ex_buf);
    try self.command(cmd.args[0..cmd.len], protocol.readOkOrNil, .{});
}

pub const SetOpts = struct {
    ex: ?u32 = null, // expire seconds
    nx: bool = false, // only set if not exists
    xx: bool = false, // only set if exists
    get: bool = false, // return old value

    pub const SetArgs = struct { args: [8][]const u8 = undefined, len: usize = 0 };

    pub fn buildArgs(opts: SetOpts, key: []const u8, value: []const u8, ex_buf: *[32]u8) SetArgs {
        var result: SetArgs = .{};
        result.args[result.len] = "SET";
        result.len += 1;
        result.args[result.len] = key;
        result.len += 1;
        result.args[result.len] = value;
        result.len += 1;

        if (opts.ex) |seconds| {
            result.args[result.len] = "EX";
            result.len += 1;
            const ex_str = std.fmt.bufPrint(ex_buf, "{d}", .{seconds}) catch unreachable;
            result.args[result.len] = ex_str;
            result.len += 1;
        }

        if (opts.nx) {
            result.args[result.len] = "NX";
            result.len += 1;
        } else if (opts.xx) {
            result.args[result.len] = "XX";
            result.len += 1;
        }

        if (opts.get) {
            result.args[result.len] = "GET";
            result.len += 1;
        }

        return result;
    }
};

/// MGET key [key ...] - Iterate over the values of keys, null for a
/// missing key
///
/// The iterator holds the connection until `deinit`.
pub fn mget(self: *Connection, keys: []const []const u8) !iterator.NullableStringIterator {
    return .init(try self.query("MGET", keys));
}

/// DEL key [key ...] - Delete one or more keys
pub fn del(self: *Connection, keys: []const []const u8) !i64 {
    if (keys.len > max_keys) return error.TooManyKeys;
    var args_buf: [max_keys + 1][]const u8 = undefined;
    args_buf[0] = "DEL";
    @memcpy(args_buf[1 .. 1 + keys.len], keys);
    return self.command(args_buf[0 .. 1 + keys.len], Reply.readInteger, .{});
}

/// INCR key - Increment the integer value of a key by one
pub fn incr(self: *Connection, key: []const u8) !i64 {
    return self.command(&.{ "INCR", key }, Reply.readInteger, .{});
}

/// INCRBY key increment - Increment the integer value of a key by the given amount
pub fn incrBy(self: *Connection, key: []const u8, delta: i64) !i64 {
    var delta_buf: [32]u8 = undefined;
    const delta_str = std.fmt.bufPrint(&delta_buf, "{d}", .{delta}) catch unreachable;
    return self.command(&.{ "INCRBY", key, delta_str }, Reply.readInteger, .{});
}

/// DECR key - Decrement the integer value of a key by one
pub fn decr(self: *Connection, key: []const u8) !i64 {
    return self.command(&.{ "DECR", key }, Reply.readInteger, .{});
}

/// DECRBY key decrement - Decrement the integer value of a key by the given amount
pub fn decrBy(self: *Connection, key: []const u8, delta: i64) !i64 {
    var delta_buf: [32]u8 = undefined;
    const delta_str = std.fmt.bufPrint(&delta_buf, "{d}", .{delta}) catch unreachable;
    return self.command(&.{ "DECRBY", key, delta_str }, Reply.readInteger, .{});
}

/// EXPIRE key seconds - Set a timeout on key
pub fn expire(self: *Connection, key: []const u8, seconds: u32) !bool {
    var seconds_buf: [32]u8 = undefined;
    const seconds_str = std.fmt.bufPrint(&seconds_buf, "{d}", .{seconds}) catch unreachable;
    const result = try self.command(&.{ "EXPIRE", key, seconds_str }, Reply.readInteger, .{});
    return result == 1;
}

/// TTL key - Get the time to live for a key in seconds
pub fn ttl(self: *Connection, key: []const u8) !i64 {
    return self.command(&.{ "TTL", key }, Reply.readInteger, .{});
}

/// EXISTS key [key ...] - Determine if keys exist
pub fn exists(self: *Connection, keys: []const []const u8) !i64 {
    if (keys.len > max_keys) return error.TooManyKeys;
    var args_buf: [max_keys + 1][]const u8 = undefined;
    args_buf[0] = "EXISTS";
    @memcpy(args_buf[1 .. 1 + keys.len], keys);
    return self.command(args_buf[0 .. 1 + keys.len], Reply.readInteger, .{});
}

// --- Hash commands ---

/// HGET key field - Get the value of a hash field, borrowed from the read
/// buffer
///
/// The result holds the connection until `deinit`. A value that doesn't fit
/// in the read buffer returns `error.ValueTooLarge`; use `hgetAlloc` for it.
pub fn hget(self: *Connection, key: []const u8, field: []const u8) !BorrowedString {
    return .init(try self.query("HGET", &.{ key, field }));
}

/// HGET key field - Get the value of a hash field, copied into memory from
/// `allocator`
pub fn hgetAlloc(self: *Connection, allocator: Allocator, key: []const u8, field: []const u8) !?[]u8 {
    return self.command(&.{ "HGET", key, field }, protocol.readBulkAlloc, .{allocator});
}

/// HGET key field - Get the value of a hash field into `buf`
///
/// Returns `error.ValueTooLarge` if the value doesn't fit. The value is
/// skipped, so the connection stays usable.
pub fn hgetBuf(self: *Connection, buf: []u8, key: []const u8, field: []const u8) !?[]u8 {
    return self.command(&.{ "HGET", key, field }, protocol.readBulkBuf, .{buf});
}

/// HSET key field value - Set a hash field, returns number of new fields added
pub fn hset(self: *Connection, key: []const u8, field: []const u8, value: []const u8) !i64 {
    return self.command(&.{ "HSET", key, field, value }, Reply.readInteger, .{});
}

/// HSET key field value [field value ...] - Set multiple hash fields
pub fn hmset(self: *Connection, key: []const u8, fields: []const FieldValue) !i64 {
    if (fields.len > max_keys) return error.TooManyKeys;
    var args_buf: [2 + max_keys * 2][]const u8 = undefined;
    args_buf[0] = "HSET";
    args_buf[1] = key;
    for (fields, 0..) |fv, i| {
        args_buf[2 + i * 2] = fv.field;
        args_buf[2 + i * 2 + 1] = fv.value;
    }
    return self.command(args_buf[0 .. 2 + fields.len * 2], Reply.readInteger, .{});
}

/// HDEL key field [field ...] - Delete one or more hash fields
pub fn hdel(self: *Connection, key: []const u8, fields: []const []const u8) !i64 {
    if (fields.len > max_keys) return error.TooManyKeys;
    var args_buf: [max_keys + 2][]const u8 = undefined;
    args_buf[0] = "HDEL";
    args_buf[1] = key;
    @memcpy(args_buf[2 .. 2 + fields.len], fields);
    return self.command(args_buf[0 .. 2 + fields.len], Reply.readInteger, .{});
}

/// HEXISTS key field - Determine if a hash field exists
pub fn hexists(self: *Connection, key: []const u8, field: []const u8) !bool {
    const result = try self.command(&.{ "HEXISTS", key, field }, Reply.readInteger, .{});
    return result == 1;
}

/// HLEN key - Get the number of fields in a hash
pub fn hlen(self: *Connection, key: []const u8) !i64 {
    return self.command(&.{ "HLEN", key }, Reply.readInteger, .{});
}

/// HINCRBY key field increment - Increment the integer value of a hash field
pub fn hincrby(self: *Connection, key: []const u8, field: []const u8, delta: i64) !i64 {
    var delta_buf: [32]u8 = undefined;
    const delta_str = std.fmt.bufPrint(&delta_buf, "{d}", .{delta}) catch unreachable;
    return self.command(&.{ "HINCRBY", key, field, delta_str }, Reply.readInteger, .{});
}

/// HGETALL key - Iterate over the fields and values of a hash
///
/// The iterator holds the connection until `deinit`.
pub fn hgetall(self: *Connection, key: []const u8) !iterator.FieldValueIterator {
    return .init(try self.query("HGETALL", &.{key}));
}

/// HKEYS key - Iterate over the field names of a hash
///
/// The iterator holds the connection until `deinit`.
pub fn hkeys(self: *Connection, key: []const u8) !iterator.StringIterator {
    return .init(try self.query("HKEYS", &.{key}));
}

/// HVALS key - Iterate over the values of a hash
///
/// The iterator holds the connection until `deinit`.
pub fn hvals(self: *Connection, key: []const u8) !iterator.StringIterator {
    return .init(try self.query("HVALS", &.{key}));
}

/// HMGET key field [field ...] - Iterate over the values of hash fields,
/// null for a missing field
///
/// The iterator holds the connection until `deinit`.
pub fn hmget(self: *Connection, key: []const u8, fields: []const []const u8) !iterator.NullableStringIterator {
    if (fields.len > max_keys) return error.TooManyKeys;
    var args_buf: [max_keys + 1][]const u8 = undefined;
    args_buf[0] = key;
    @memcpy(args_buf[1 .. 1 + fields.len], fields);
    return .init(try self.query("HMGET", args_buf[0 .. 1 + fields.len]));
}

// --- Server commands ---

/// PING - Ping the server
pub fn ping(self: *Connection) !void {
    try self.command(&.{"PING"}, protocol.readOk, .{});
}

/// FLUSHDB - Remove all keys from the current database
pub fn flushDB(self: *Connection) !void {
    try self.command(&.{"FLUSHDB"}, protocol.readOk, .{});
}

/// DBSIZE - Return the number of keys in the current database
pub fn dbSize(self: *Connection) !i64 {
    return self.command(&.{"DBSIZE"}, Reply.readInteger, .{});
}

// --- Tests ---

const testing = @import("testing.zig");

test "simple get/set" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    try conn.set("test_key", "test_value", .{});

    const value = try conn.getAlloc(std.testing.allocator, "test_key");
    defer if (value) |v| std.testing.allocator.free(v);

    try std.testing.expect(value != null);
    try std.testing.expectEqualStrings("test_value", value.?);
}

test "get borrows the value" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{ .read_buffer_size = 64 });
    defer conn.close();

    try conn.set("borrowed_key", "borrowed", .{});
    _ = try conn.del(&.{"borrowed_missing"});
    {
        var value = try conn.get("borrowed_key");
        defer value.deinit();
        try std.testing.expectEqualStrings("borrowed", value.value.?);
    }
    {
        var value = try conn.get("borrowed_missing");
        defer value.deinit();
        try std.testing.expectEqual(null, value.value);
    }

    // A value longer than the read buffer is skipped.
    const big: []const u8 = &@as([100]u8, @splat('x'));
    try conn.set("borrowed_big", big, .{});
    try std.testing.expectError(error.ValueTooLarge, conn.get("borrowed_big"));
    const owned = (try conn.getAlloc(std.testing.allocator, "borrowed_big")).?;
    defer std.testing.allocator.free(owned);
    try std.testing.expectEqualStrings(big, owned);

    // HGET in all three forms.
    _ = try conn.hset("borrowed_hash", "f", "v");
    {
        var value = try conn.hget("borrowed_hash", "f");
        defer value.deinit();
        try std.testing.expectEqualStrings("v", value.value.?);
    }
    var buf: [8]u8 = undefined;
    try std.testing.expectEqualStrings("v", (try conn.hgetBuf(&buf, "borrowed_hash", "f")).?);
    try std.testing.expectEqual(null, try conn.hgetBuf(&buf, "borrowed_hash", "missing"));
}

test "getBuf" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    try conn.set("getbuf_key", "0123456789", .{});

    var buf: [10]u8 = undefined;
    try std.testing.expectEqualStrings("0123456789", (try conn.getBuf(&buf, "getbuf_key")).?);

    // A value that doesn't fit is skipped and the connection stays usable.
    var small: [9]u8 = undefined;
    try std.testing.expectError(error.ValueTooLarge, conn.getBuf(&small, "getbuf_key"));
    try conn.ping();
}

test "query" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    try conn.set("query_a", "1", .{});
    try conn.set("query_b", "two", .{});

    {
        var reply = try conn.query("MGET", &.{ "query_a", "query_missing", "query_b" });
        defer reply.deinit();

        try std.testing.expectEqual(3, try reply.readArray());
        try std.testing.expectEqualStrings("1", (try reply.readString()).?);
        try std.testing.expectEqual(null, try reply.readString());
        try std.testing.expectEqualStrings("two", (try reply.readString()).?);
        try std.testing.expect(reply.done());
    }

    {
        // A Redis error reply is read like any other value.
        var reply = try conn.query("INCR", &.{"query_b"});
        defer reply.deinit();
        try std.testing.expectError(error.RedisError, reply.readInteger());
    }

    // Commands with more than one reply aren't sent.
    try std.testing.expectError(error.UnsupportedCommand, conn.query("subscribe", &.{ "a", "b" }));
    try conn.ping();
}

test "canceling while a reply is skipped re-arms the cancelation" {
    const io = std.testing.io;
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, io, "127.0.0.1", testing.node1, .{});
    defer conn.close();
    _ = try conn.del(&.{"conn_cancel_list"});

    const S = struct {
        fn run(c: *Connection, _io: std.Io, in_deinit: *std.atomic.Value(bool)) !void {
            // deinit blocks while it skips the reply, which takes up to 2
            // seconds to arrive since the list is empty.
            // Signal even if query fails, so the test fails instead of waiting.
            var signaled = false;
            defer if (!signaled) in_deinit.store(true, .release);
            var reply = try c.query("BLPOP", &.{ "conn_cancel_list", "2" });
            signaled = true;
            in_deinit.store(true, .release);
            reply.deinit();
            // The cancelation that interrupted deinit has to reach this.
            try _io.sleep(.fromSeconds(10), .awake);
        }
    };
    var in_deinit: std.atomic.Value(bool) = .init(false);
    const start = std.Io.Clock.awake.now(io);
    var future = try io.concurrent(S.run, .{ &conn, io, &in_deinit });
    // Cancel only once the worker is about to skip the reply, so the
    // cancelation lands in deinit and not in query.
    while (!in_deinit.load(.acquire)) try io.sleep(.fromMilliseconds(5), .awake);
    try io.sleep(.fromMilliseconds(100), .awake);
    try std.testing.expectError(error.Canceled, future.cancel(io));
    try std.testing.expect(start.durationTo(std.Io.Clock.awake.now(io)).toMilliseconds() < 1000);

    // The rest of the reply wasn't read, so the connection can't be used.
    try std.testing.expect(conn.broken);
    try std.testing.expectError(error.ConnectionBroken, conn.ping());
}

test "get non-existent key returns null" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    var buf: [1024]u8 = undefined;
    const value = try conn.getBuf(&buf, "non_existent_key_12345");

    try std.testing.expect(value == null);
}

test "set with expiration" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    try conn.set("ttl_key", "ttl_value", .{ .ex = 60 });

    var buf: [1024]u8 = undefined;
    const value = try conn.getBuf(&buf, "ttl_key");

    try std.testing.expect(value != null);
    try std.testing.expectEqualStrings("ttl_value", value.?);

    const ttl_val = try conn.ttl("ttl_key");
    try std.testing.expect(ttl_val > 0 and ttl_val <= 60);
}

test "del" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    try conn.set("delete_key", "to_be_deleted", .{});
    const deleted = try conn.del(&.{"delete_key"});
    try std.testing.expectEqual(1, deleted);

    var buf: [1024]u8 = undefined;
    const value = try conn.getBuf(&buf, "delete_key");
    try std.testing.expect(value == null);
}

test "incr/decr" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    try conn.set("counter", "10", .{});

    const val1 = try conn.incrBy("counter", 5);
    try std.testing.expectEqual(15, val1);

    const val2 = try conn.decrBy("counter", 3);
    try std.testing.expectEqual(12, val2);

    const val3 = try conn.incr("counter");
    try std.testing.expectEqual(13, val3);

    const val4 = try conn.decr("counter");
    try std.testing.expectEqual(12, val4);
}

test "exists" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    try conn.set("exists_key1", "value1", .{});
    try conn.set("exists_key2", "value2", .{});

    const count = try conn.exists(&.{ "exists_key1", "exists_key2", "nonexistent" });
    try std.testing.expectEqual(2, count);
}

test "ping" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    try conn.ping();
}

test "expire and ttl" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    try conn.set("expire_test", "value", .{});

    const was_set = try conn.expire("expire_test", 100);
    try std.testing.expect(was_set);

    const ttl_val = try conn.ttl("expire_test");
    try std.testing.expect(ttl_val > 0 and ttl_val <= 100);
}

test "hset/hget" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    _ = try conn.del(&.{"hash_hget"});

    const added = try conn.hset("hash_hget", "field1", "value1");
    try std.testing.expectEqual(1, added);

    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();

    const val = try conn.hgetAlloc(arena.allocator(), "hash_hget", "field1");
    try std.testing.expectEqualStrings("value1", val.?);

    const missing = try conn.hgetAlloc(arena.allocator(), "hash_hget", "nofield");
    try std.testing.expect(missing == null);
}

test "hmset" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    _ = try conn.del(&.{"hash_hmset"});

    const added = try conn.hmset("hash_hmset", &.{
        .{ .field = "f1", .value = "v1" },
        .{ .field = "f2", .value = "v2" },
    });
    try std.testing.expectEqual(2, added);

    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    try std.testing.expectEqualStrings("v1", (try conn.hgetAlloc(arena.allocator(), "hash_hmset", "f1")).?);
    try std.testing.expectEqualStrings("v2", (try conn.hgetAlloc(arena.allocator(), "hash_hmset", "f2")).?);
}

test "hdel" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    _ = try conn.del(&.{"hash_hdel"});
    _ = try conn.hmset("hash_hdel", &.{
        .{ .field = "f1", .value = "v1" },
        .{ .field = "f2", .value = "v2" },
    });

    const deleted = try conn.hdel("hash_hdel", &.{ "f1", "f2", "missing" });
    try std.testing.expectEqual(2, deleted);

    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    try std.testing.expect((try conn.hgetAlloc(arena.allocator(), "hash_hdel", "f1")) == null);
}

test "hexists" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    _ = try conn.del(&.{"hash_hexists"});
    _ = try conn.hset("hash_hexists", "field", "value");

    try std.testing.expect(try conn.hexists("hash_hexists", "field"));
    try std.testing.expect(!try conn.hexists("hash_hexists", "missing"));
}

test "hlen" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    _ = try conn.del(&.{"hash_hlen"});
    _ = try conn.hmset("hash_hlen", &.{
        .{ .field = "f1", .value = "v1" },
        .{ .field = "f2", .value = "v2" },
        .{ .field = "f3", .value = "v3" },
    });

    try std.testing.expectEqual(3, try conn.hlen("hash_hlen"));
}

test "hincrby" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    _ = try conn.del(&.{"hash_hincrby"});
    _ = try conn.hset("hash_hincrby", "counter", "10");

    try std.testing.expectEqual(15, try conn.hincrby("hash_hincrby", "counter", 5));
    try std.testing.expectEqual(12, try conn.hincrby("hash_hincrby", "counter", -3));
}

test "hgetall" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    _ = try conn.del(&.{"hash_hgetall"});
    _ = try conn.hmset("hash_hgetall", &.{
        .{ .field = "a", .value = "1" },
        .{ .field = "b", .value = "2" },
    });

    var it = try conn.hgetall("hash_hgetall");
    defer it.deinit();
    try std.testing.expectEqual(2, it.remaining());

    // The order isn't specified.
    var sum: i64 = 0;
    while (try it.next()) |pair| {
        const expected: []const u8 = if (std.mem.eql(u8, pair.field, "a")) "1" else "2";
        try std.testing.expectEqualStrings(expected, pair.value);
        sum += try std.fmt.parseInt(i64, pair.value, 10);
    }
    try std.testing.expectEqual(3, sum);
}

test "hgetall empty hash" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    _ = try conn.del(&.{"hash_hgetall_empty"});

    var it = try conn.hgetall("hash_hgetall_empty");
    defer it.deinit();
    try std.testing.expectEqual(null, try it.next());
}

test "hkeys/hvals" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    _ = try conn.del(&.{"hash_hkeys"});
    _ = try conn.hmset("hash_hkeys", &.{
        .{ .field = "f1", .value = "v1" },
        .{ .field = "f2", .value = "v2" },
    });

    {
        var keys = try conn.hkeys("hash_hkeys");
        defer keys.deinit();
        var count: usize = 0;
        while (try keys.next()) |k| : (count += 1) {
            try std.testing.expect(std.mem.eql(u8, k, "f1") or std.mem.eql(u8, k, "f2"));
        }
        try std.testing.expectEqual(2, count);
    }
    {
        var vals = try conn.hvals("hash_hkeys");
        defer vals.deinit();
        var count: usize = 0;
        while (try vals.next()) |v| : (count += 1) {
            try std.testing.expect(std.mem.eql(u8, v, "v1") or std.mem.eql(u8, v, "v2"));
        }
        try std.testing.expectEqual(2, count);
    }
}

test "hmget" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    _ = try conn.del(&.{"hash_hmget"});
    _ = try conn.hmset("hash_hmget", &.{
        .{ .field = "f1", .value = "v1" },
        .{ .field = "f2", .value = "v2" },
    });

    var it = try conn.hmget("hash_hmget", &.{ "f1", "missing", "f2" });
    defer it.deinit();
    try std.testing.expectEqualStrings("v1", (try it.next()).?.?);
    try std.testing.expectEqual(@as(?[]const u8, null), (try it.next()).?);
    try std.testing.expectEqualStrings("v2", (try it.next()).?.?);
    try std.testing.expectEqual(null, try it.next());
}

test "mget" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    try conn.set("mget_a", "1", .{});
    _ = try conn.del(&.{"mget_missing"});
    try conn.set("mget_b", "22", .{});

    {
        var it = try conn.mget(&.{ "mget_a", "mget_missing", "mget_b" });
        defer it.deinit();
        try std.testing.expectEqualStrings("1", (try it.next()).?.?);
        // Stop early. deinit skips the rest.
    }
    // A wrong type is a Redis error, and the connection stays usable.
    _ = try conn.del(&.{"mget_hash"});
    _ = try conn.hset("mget_hash", "f", "v");
    var it = try conn.mget(&.{ "mget_hash", "mget_b" });
    defer it.deinit();
    try std.testing.expectEqual(@as(?[]const u8, null), (try it.next()).?);
    try std.testing.expectEqualStrings("22", (try it.next()).?.?);
}

test "set NX (only if not exists)" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    // Delete first to ensure clean state
    _ = try conn.del(&.{"nx_test_key"});

    // First set with NX should succeed
    try conn.set("nx_test_key", "first", .{ .nx = true });

    var buf: [1024]u8 = undefined;
    const value = try conn.getBuf(&buf, "nx_test_key");
    try std.testing.expectEqualStrings("first", value.?);

    // Second set with NX should fail silently (Redis returns nil, but we don't check)
    // This is different from memcached - Redis SET NX doesn't error
    try conn.set("nx_test_key", "second", .{ .nx = true });

    // Value should still be "first"
    const value2 = try conn.getBuf(&buf, "nx_test_key");
    try std.testing.expectEqualStrings("first", value2.?);
}
