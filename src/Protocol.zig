//! RESP2 (Redis Serialization Protocol) encoder/decoder
//!
//! RESP2 data types:
//! - Simple Strings: +OK\r\n
//! - Errors: -ERR message\r\n
//! - Integers: :123\r\n
//! - Bulk Strings: $6\r\nfoobar\r\n (or $-1\r\n for nil)
//! - Arrays: *2\r\n$3\r\nfoo\r\n$3\r\nbar\r\n
//!
//! Commands are sent as arrays of bulk strings.
//!
//! If a reader fails with a resumable error (see `isResumable`), it has
//! consumed the whole reply, so the connection can be used for the next one.

const std = @import("std");

const Reply = @import("Reply.zig");

const Protocol = @This();

reader: *std.Io.Reader,
writer: *std.Io.Writer,

pub const Error = Reply.Error || std.Io.Writer.Error;

/// Returns true if the error leaves the connection usable: the whole reply
/// was consumed, so the next reply can be read.
pub fn isResumable(err: anyerror) bool {
    return switch (err) {
        error.RedisError, error.OutOfMemory => true,
        else => false,
    };
}

pub const FieldValue = struct { field: []const u8, value: []const u8 };

pub const Value = union(enum) {
    simple_string: []const u8,
    err: []const u8,
    integer: i64,
    bulk_string: ?[]const u8, // null represents nil
    array: []const Value,

    pub fn asSimpleString(self: Value) ![]const u8 {
        return switch (self) {
            .simple_string => |s| s,
            else => error.UnexpectedType,
        };
    }

    pub fn asInteger(self: Value) !i64 {
        return switch (self) {
            .integer => |i| i,
            else => error.UnexpectedType,
        };
    }

    pub fn asBulkString(self: Value) !?[]const u8 {
        return switch (self) {
            .bulk_string => |s| s,
            else => error.UnexpectedType,
        };
    }

    pub fn asArray(self: Value) ![]const Value {
        return switch (self) {
            .array => |a| a,
            else => error.UnexpectedType,
        };
    }
};

// --- Writing (Encoding) ---

/// Write a RESP command as an array of bulk strings without flushing
pub fn writeCommandNoFlush(self: Protocol, args: []const []const u8) Error!void {
    try self.writer.print("*{d}\r\n", .{args.len});
    for (args) |arg| try self.writeBulkString(arg);
}

/// Write a command given as its name and arguments, and flush
pub fn writeNamedCommand(self: Protocol, name: []const u8, args: []const []const u8) Error!void {
    try self.writer.print("*{d}\r\n", .{1 + args.len});
    try self.writeBulkString(name);
    for (args) |arg| try self.writeBulkString(arg);
    try self.writer.flush();
}

fn writeBulkString(self: Protocol, value: []const u8) Error!void {
    try self.writer.print("${d}\r\n", .{value.len});
    try self.writer.writeAll(value);
    try self.writer.writeAll("\r\n");
}

/// Write a RESP command as an array of bulk strings and flush
pub fn writeCommand(self: Protocol, args: []const []const u8) Error!void {
    try self.writeCommandNoFlush(args);
    try self.writer.flush();
}

// --- Reading (Decoding) ---
//
// Each reader reads one whole reply through a `Reply` cursor. On a resumable
// error the rest of the reply is skipped, so the next reply can be read.

/// Skip the rest of the reply after a resumable error.
fn abort(reply: *Reply, err: anytype) @TypeOf(err) {
    if (isResumable(err)) reply.finish() catch |finish_err| return finish_err;
    return err;
}

/// Read and discard one complete reply.
pub fn skipValue(self: Protocol) Error!void {
    var reply = Reply.init(self.reader);
    try reply.finish();
}

/// Read a RESP value. Caller owns returned memory.
pub fn readValue(self: Protocol, allocator: std.mem.Allocator) (Error || error{OutOfMemory})!Value {
    var reply = Reply.init(self.reader);
    return reply.readValue(allocator) catch |err| abort(&reply, err);
}

/// Free memory allocated by readValue
pub fn freeValue(allocator: std.mem.Allocator, value: Value) void {
    switch (value) {
        .simple_string => |s| allocator.free(s),
        .err => |s| allocator.free(s),
        .integer => {},
        .bulk_string => |s| if (s) |str| allocator.free(str),
        .array => |arr| {
            for (arr) |elem| {
                freeValue(allocator, elem);
            }
            allocator.free(arr);
        },
    }
}

/// Read a simple string response (expects +OK)
pub fn readSimpleStringResponse(self: Protocol) Error!void {
    var reply = Reply.init(self.reader);
    _ = reply.readStatus() catch |err| return abort(&reply, err);
}

/// Read an integer response
pub fn readIntegerResponse(self: Protocol) Error!i64 {
    var reply = Reply.init(self.reader);
    return reply.readInteger() catch |err| abort(&reply, err);
}

/// Read a bulk string response, allocating memory from the given allocator
/// Returns owned slice, or null for nil
pub fn readBulkStringResponseAlloc(self: Protocol, allocator: std.mem.Allocator) (Error || error{OutOfMemory})!?[]u8 {
    var reply = Reply.init(self.reader);
    return readBulk(&reply, allocator) catch |err| abort(&reply, err);
}

/// Read a bulk string for a typed command. Unlike the cursor's
/// `readStringAlloc`, a status reply is `error.UnexpectedType`: a command
/// such as GET answers `+QUEUED` inside MULTI, which is not the value.
fn readBulk(reply: *Reply, allocator: std.mem.Allocator) (Error || error{OutOfMemory})!?[]u8 {
    if (try reply.peekKind() == .simple_string) {
        _ = try reply.readStatus();
        return error.UnexpectedType;
    }
    return reply.readStringAlloc(allocator);
}

/// Read a response that may be +OK, nil, or a bulk string
/// The response value is discarded
pub fn readOkOrNilResponse(self: Protocol) Error!void {
    var reply = Reply.init(self.reader);
    readOkOrNil(&reply) catch |err| return abort(&reply, err);
}

fn readOkOrNil(reply: *Reply) Error!void {
    switch (try reply.peekKind()) {
        .simple_string, .err => _ = try reply.readStatus(),
        .bulk_string => try reply.skipValue(),
        else => return error.UnexpectedType,
    }
}

/// Read a RESP array of non-null bulk strings, allocating memory
pub fn readBulkStringArrayAlloc(self: Protocol, allocator: std.mem.Allocator) (Error || error{OutOfMemory})![][]u8 {
    var reply = Reply.init(self.reader);
    return readStrings(&reply, allocator) catch |err| abort(&reply, err);
}

fn readStrings(reply: *Reply, allocator: std.mem.Allocator) (Error || error{OutOfMemory})![][]u8 {
    const len = try reply.readArray() orelse return error.ProtocolError;
    const items = try allocator.alloc([]u8, len);
    var init: usize = 0;
    errdefer {
        for (items[0..init]) |item| allocator.free(item);
        allocator.free(items);
    }
    for (items) |*item| {
        item.* = try readBulk(reply, allocator) orelse return error.ProtocolError;
        init += 1;
    }
    return items;
}

/// Read a RESP array of optional bulk strings (elements may be nil), allocating memory
pub fn readOptBulkStringArrayAlloc(self: Protocol, allocator: std.mem.Allocator) (Error || error{OutOfMemory})![]?[]u8 {
    var reply = Reply.init(self.reader);
    return readOptStrings(&reply, allocator) catch |err| abort(&reply, err);
}

fn readOptStrings(reply: *Reply, allocator: std.mem.Allocator) (Error || error{OutOfMemory})![]?[]u8 {
    const len = try reply.readArray() orelse return error.ProtocolError;
    const items = try allocator.alloc(?[]u8, len);
    var init: usize = 0;
    errdefer {
        for (items[0..init]) |item| if (item) |s| allocator.free(s);
        allocator.free(items);
    }
    for (items) |*item| {
        item.* = try readBulk(reply, allocator);
        init += 1;
    }
    return items;
}

/// Read a RESP array of alternating field/value bulk strings directly into []FieldValue
pub fn readFieldPairsAlloc(self: Protocol, allocator: std.mem.Allocator) (Error || error{OutOfMemory})![]FieldValue {
    var reply = Reply.init(self.reader);
    return readFieldPairs(&reply, allocator) catch |err| abort(&reply, err);
}

fn readFieldPairs(reply: *Reply, allocator: std.mem.Allocator) (Error || error{OutOfMemory})![]FieldValue {
    const len = try reply.readArray() orelse return error.ProtocolError;
    if (len % 2 != 0) return error.ProtocolError;
    const pairs = try allocator.alloc(FieldValue, len / 2);
    var init: usize = 0;
    errdefer {
        for (pairs[0..init]) |fv| {
            allocator.free(fv.field);
            allocator.free(fv.value);
        }
        allocator.free(pairs);
    }
    for (pairs) |*fv| {
        const field = try readBulk(reply, allocator) orelse return error.ProtocolError;
        errdefer allocator.free(field);
        const value = try readBulk(reply, allocator) orelse return error.ProtocolError;
        fv.* = .{ .field = field, .value = value };
        init += 1;
    }
    return pairs;
}

// --- High-level command helpers ---

/// Execute a command and expect a simple string response (like "OK")
pub fn execSimpleString(self: Protocol, args: []const []const u8) Error!void {
    try self.writeCommand(args);
    return self.readSimpleStringResponse();
}

/// Execute a command and expect an integer response
pub fn execInteger(self: Protocol, args: []const []const u8) Error!i64 {
    try self.writeCommand(args);
    return self.readIntegerResponse();
}

/// Execute a command that may return +OK, nil, or a bulk string (like SET with NX/XX/GET)
/// The response is discarded - we only care about success/failure
pub fn execOkOrNil(self: Protocol, args: []const []const u8) Error!void {
    try self.writeCommand(args);
    return self.readOkOrNilResponse();
}

/// Execute a command and expect a bulk string response, allocating memory
pub fn execBulkStringAlloc(self: Protocol, allocator: std.mem.Allocator, args: []const []const u8) (Error || error{OutOfMemory})!?[]u8 {
    try self.writeCommand(args);
    return self.readBulkStringResponseAlloc(allocator);
}

/// Execute a command and read an array of non-null bulk strings
pub fn execBulkStringArrayAlloc(self: Protocol, allocator: std.mem.Allocator, args: []const []const u8) (Error || error{OutOfMemory})![][]u8 {
    try self.writeCommand(args);
    return self.readBulkStringArrayAlloc(allocator);
}

/// Execute a command and read an array of optional bulk strings
pub fn execOptBulkStringArrayAlloc(self: Protocol, allocator: std.mem.Allocator, args: []const []const u8) (Error || error{OutOfMemory})![]?[]u8 {
    try self.writeCommand(args);
    return self.readOptBulkStringArrayAlloc(allocator);
}

/// Execute a command and read alternating field/value pairs into []FieldValue
pub fn execFieldPairsAlloc(self: Protocol, allocator: std.mem.Allocator, args: []const []const u8) (Error || error{OutOfMemory})![]FieldValue {
    try self.writeCommand(args);
    return self.readFieldPairsAlloc(allocator);
}

test "readValue" {
    var reader: std.Io.Reader = .fixed("*5\r\n+OK\r\n-ERR no\r\n:42\r\n$3\r\nfoo\r\n*2\r\n$-1\r\n*0\r\n");
    var writer: std.Io.Writer = .failing;
    const protocol: Protocol = .{ .reader = &reader, .writer = &writer };

    const value = try protocol.readValue(std.testing.allocator);
    defer freeValue(std.testing.allocator, value);

    const items = try value.asArray();
    try std.testing.expectEqual(5, items.len);
    try std.testing.expectEqualStrings("OK", try items[0].asSimpleString());
    try std.testing.expectEqualStrings("ERR no", items[1].err);
    try std.testing.expectEqual(42, try items[2].asInteger());
    try std.testing.expectEqualStrings("foo", (try items[3].asBulkString()).?);
    const nested = try items[4].asArray();
    try std.testing.expectEqual(2, nested.len);
    try std.testing.expectEqual(null, try nested[0].asBulkString());
    try std.testing.expectEqual(0, (try nested[1].asArray()).len);
}

fn testProtocol(reader: *std.Io.Reader) Protocol {
    const S = struct {
        var writer: std.Io.Writer = .failing;
    };
    return .{ .reader = reader, .writer = &S.writer };
}

test "typed reads reject a status reply as a value" {
    // GET inside MULTI answers +QUEUED.
    var reader: std.Io.Reader = .fixed("+QUEUED\r\n");
    try std.testing.expectError(error.UnexpectedType, testProtocol(&reader).readBulkStringResponseAlloc(std.testing.allocator));

    reader = .fixed("*2\r\n$1\r\na\r\n+QUEUED\r\n");
    try std.testing.expectError(error.UnexpectedType, testProtocol(&reader).readOptBulkStringArrayAlloc(std.testing.allocator));
}

test "error inside array consumes the whole reply" {
    var reader: std.Io.Reader = .fixed("*3\r\n$1\r\na\r\n-ERR boom\r\n$1\r\nb\r\n:7\r\n");
    const protocol = testProtocol(&reader);

    try std.testing.expectError(error.RedisError, protocol.readOptBulkStringArrayAlloc(std.testing.allocator));
    try std.testing.expectEqual(7, try protocol.readIntegerResponse());
}

test "skipping a value checks its terminator" {
    // The value's terminator is "\r:" instead of "\r\n".
    var reader: std.Io.Reader = .fixed("*2\r\n$1\r\nx\r:7\r\n");
    try std.testing.expectError(error.ProtocolError, testProtocol(&reader).skipValue());

    // The same when an allocation fails and the reader skips the value.
    reader = .fixed("$1\r\nx\r:7\r\n");
    var failing: std.testing.FailingAllocator = .init(std.testing.allocator, .{ .fail_index = 0 });
    try std.testing.expectError(error.ProtocolError, testProtocol(&reader).readBulkStringResponseAlloc(failing.allocator()));
}

/// Fail each allocation in turn and check that the reply is always fully
/// consumed, so the next reply (`:7`) can still be read, and nothing leaks.
fn expectOutOfMemoryConsumesReply(
    comptime data: []const u8,
    comptime readFn: anytype,
    comptime freeFn: anytype,
) !void {
    var fail_index: usize = 0;
    while (true) : (fail_index += 1) {
        var reader: std.Io.Reader = .fixed(data ++ ":7\r\n");
        const protocol = testProtocol(&reader);
        var failing: std.testing.FailingAllocator = .init(std.testing.allocator, .{ .fail_index = fail_index });
        const allocator = failing.allocator();

        if (readFn(protocol, allocator)) |result| {
            freeFn(allocator, result);
            try std.testing.expectEqual(7, try protocol.readIntegerResponse());
            // No allocation failed, so every failure point has been tested.
            try std.testing.expect(fail_index > 0);
            return;
        } else |err| {
            try std.testing.expectEqual(error.OutOfMemory, err);
            try std.testing.expectEqual(7, try protocol.readIntegerResponse());
        }
    }
}

test "out of memory consumes the whole reply" {
    try expectOutOfMemoryConsumesReply("$5\r\nhello\r\n", readBulkStringResponseAlloc, struct {
        fn free(allocator: std.mem.Allocator, s: ?[]u8) void {
            if (s) |str| allocator.free(str);
        }
    }.free);

    try expectOutOfMemoryConsumesReply("*3\r\n$3\r\nfoo\r\n$-1\r\n$3\r\nbar\r\n", readOptBulkStringArrayAlloc, struct {
        fn free(allocator: std.mem.Allocator, items: []?[]u8) void {
            for (items) |item| if (item) |s| allocator.free(s);
            allocator.free(items);
        }
    }.free);

    try expectOutOfMemoryConsumesReply("*2\r\n$3\r\nfoo\r\n$3\r\nbar\r\n", readBulkStringArrayAlloc, struct {
        fn free(allocator: std.mem.Allocator, items: [][]u8) void {
            for (items) |item| allocator.free(item);
            allocator.free(items);
        }
    }.free);

    try expectOutOfMemoryConsumesReply("*4\r\n$1\r\na\r\n$1\r\n1\r\n$1\r\nb\r\n$1\r\n2\r\n", readFieldPairsAlloc, struct {
        fn free(allocator: std.mem.Allocator, pairs: []FieldValue) void {
            for (pairs) |fv| {
                allocator.free(fv.field);
                allocator.free(fv.value);
            }
            allocator.free(pairs);
        }
    }.free);

    try expectOutOfMemoryConsumesReply("*3\r\n+OK\r\n*2\r\n$3\r\nfoo\r\n-ERR x\r\n$3\r\nbar\r\n", readValue, freeValue);
}
