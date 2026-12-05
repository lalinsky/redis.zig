//! RESP2 (Redis Serialization Protocol): value types, command encoding and
//! the typed readers of the built-in commands.
//!
//! RESP2 data types:
//! - Simple Strings: +OK\r\n
//! - Errors: -ERR message\r\n
//! - Integers: :123\r\n
//! - Bulk Strings: $6\r\nfoobar\r\n (or $-1\r\n for nil)
//! - Arrays: *2\r\n$3\r\nfoo\r\n$3\r\nbar\r\n
//!
//! Commands are sent as arrays of bulk strings. Replies are read with a
//! `Reply` cursor, and the typed readers here turn them into the results of
//! the built-in commands.

const std = @import("std");
const Allocator = std.mem.Allocator;
const Writer = std.Io.Writer;
const Reply = @import("Reply.zig");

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

    /// Free a value read with `Reply.readValue` from `allocator`.
    pub fn deinit(self: Value, allocator: Allocator) void {
        switch (self) {
            .simple_string, .err => |s| allocator.free(s),
            .integer => {},
            .bulk_string => |s| if (s) |str| allocator.free(str),
            .array => |items| {
                for (items) |item| item.deinit(allocator);
                allocator.free(items);
            },
        }
    }
};

// --- Writing (Encoding) ---

/// Write a command as an array of bulk strings, without flushing.
pub fn writeCommand(writer: *Writer, args: []const []const u8) Writer.Error!void {
    try writer.print("*{d}\r\n", .{args.len});
    for (args) |arg| try writeBulkString(writer, arg);
}

/// Write a command given as its name and arguments, without flushing.
pub fn writeNamedCommand(writer: *Writer, name: []const u8, args: []const []const u8) Writer.Error!void {
    try writer.print("*{d}\r\n", .{1 + args.len});
    try writeBulkString(writer, name);
    for (args) |arg| try writeBulkString(writer, arg);
}

fn writeBulkString(writer: *Writer, value: []const u8) Writer.Error!void {
    try writer.print("${d}\r\n", .{value.len});
    try writer.writeAll(value);
    try writer.writeAll("\r\n");
}

// --- Reading (Decoding) ---
//
// Typed readers for the built-in commands. Unlike the cursor's own
// `readString*`, they treat a status reply as `error.UnexpectedType` where a
// value is expected: a command such as GET answers `+QUEUED` inside MULTI,
// which is not the value. On an error, the caller's `Reply.deinit` skips
// whatever is left of the reply.

/// Fail with `error.UnexpectedType` if the next value is a status reply,
/// consuming it.
fn rejectStatus(reply: *Reply) Reply.Error!void {
    if (try reply.peekKind() == .simple_string) {
        _ = try reply.readStatus();
        return error.UnexpectedType;
    }
}

/// A bulk string, copied into memory from `allocator`, or null for nil.
pub fn readBulk(reply: *Reply, allocator: Allocator) (Reply.Error || error{OutOfMemory})!?[]u8 {
    try rejectStatus(reply);
    return reply.readStringAlloc(allocator);
}

/// A bulk string, copied into `buf`, or null for nil.
pub fn readBulkBuf(reply: *Reply, buf: []u8) Reply.Error!?[]u8 {
    try rejectStatus(reply);
    return reply.readStringBuf(buf);
}

/// A status reply such as +OK. Its text is not needed.
pub fn readOk(reply: *Reply) Reply.Error!void {
    _ = try reply.readStatus();
}

/// +OK, nil, or a bulk string, all of which are success. Used by SET, whose
/// reply depends on its options.
pub fn readOkOrNil(reply: *Reply) Reply.Error!void {
    switch (try reply.peekKind()) {
        .simple_string, .err => _ = try reply.readStatus(),
        .bulk_string => try reply.skipValue(),
        else => return error.UnexpectedType,
    }
}

/// An array of bulk strings, none of them nil.
pub fn readStrings(reply: *Reply, allocator: Allocator) (Reply.Error || error{OutOfMemory})![][]u8 {
    const len = try reply.readArray() orelse return error.UnexpectedType;
    const items = try allocator.alloc([]u8, len);
    var count: usize = 0;
    errdefer {
        for (items[0..count]) |item| allocator.free(item);
        allocator.free(items);
    }
    for (items) |*item| {
        item.* = try readBulk(reply, allocator) orelse return error.UnexpectedType;
        count += 1;
    }
    return items;
}

/// An array of bulk strings, each of them possibly nil.
pub fn readOptStrings(reply: *Reply, allocator: Allocator) (Reply.Error || error{OutOfMemory})![]?[]u8 {
    const len = try reply.readArray() orelse return error.UnexpectedType;
    const items = try allocator.alloc(?[]u8, len);
    var count: usize = 0;
    errdefer {
        for (items[0..count]) |item| if (item) |s| allocator.free(s);
        allocator.free(items);
    }
    for (items) |*item| {
        item.* = try readBulk(reply, allocator);
        count += 1;
    }
    return items;
}

/// A flat array of field, value, field, value, ...
pub fn readFieldPairs(reply: *Reply, allocator: Allocator) (Reply.Error || error{OutOfMemory})![]FieldValue {
    const len = try reply.readArray() orelse return error.UnexpectedType;
    if (len % 2 != 0) return error.UnexpectedType;
    const pairs = try allocator.alloc(FieldValue, len / 2);
    var count: usize = 0;
    errdefer {
        for (pairs[0..count]) |fv| {
            allocator.free(fv.field);
            allocator.free(fv.value);
        }
        allocator.free(pairs);
    }
    for (pairs) |*fv| {
        const field = try readBulk(reply, allocator) orelse return error.UnexpectedType;
        errdefer allocator.free(field);
        const value = try readBulk(reply, allocator) orelse return error.UnexpectedType;
        fv.* = .{ .field = field, .value = value };
        count += 1;
    }
    return pairs;
}

test "writeCommand" {
    var buf: [64]u8 = undefined;
    var writer: Writer = .fixed(&buf);
    try writeCommand(&writer, &.{ "SET", "k", "" });
    try writeNamedCommand(&writer, "GET", &.{"k"});
    try std.testing.expectEqualStrings("*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$0\r\n\r\n*2\r\n$3\r\nGET\r\n$1\r\nk\r\n", writer.buffered());
}

test "a status reply is not a value" {
    // GET inside MULTI answers +QUEUED.
    var reader: std.Io.Reader = .fixed("+QUEUED\r\n*2\r\n$1\r\na\r\n+QUEUED\r\n:7\r\n");

    var reply = Reply.init(&reader);
    try std.testing.expectError(error.UnexpectedType, readBulk(&reply, std.testing.allocator));
    try reply.finish();

    reply = Reply.init(&reader);
    try std.testing.expectError(error.UnexpectedType, readOptStrings(&reply, std.testing.allocator));
    try reply.finish();

    reply = Reply.init(&reader);
    try std.testing.expectEqual(7, try reply.readInteger());
}

test "an error inside an array leaves the rest to skip" {
    var reader: std.Io.Reader = .fixed("*3\r\n$1\r\na\r\n-ERR boom\r\n$1\r\nb\r\n:7\r\n");

    var reply = Reply.init(&reader);
    try std.testing.expectError(error.RedisError, readOptStrings(&reply, std.testing.allocator));
    try reply.finish();

    reply = Reply.init(&reader);
    try std.testing.expectEqual(7, try reply.readInteger());
}

/// Fail each allocation in turn and check that nothing leaks, and that
/// finishing the reply after the error leaves the next reply (`:7`) readable.
fn expectOutOfMemoryKeepsStep(
    comptime data: []const u8,
    comptime readFn: anytype,
    comptime freeFn: anytype,
) !void {
    var fail_index: usize = 0;
    while (true) : (fail_index += 1) {
        var reader: std.Io.Reader = .fixed(data ++ ":7\r\n");
        var failing: std.testing.FailingAllocator = .init(std.testing.allocator, .{ .fail_index = fail_index });
        const allocator = failing.allocator();

        var reply = Reply.init(&reader);
        if (readFn(&reply, allocator)) |result| {
            freeFn(allocator, result);
            try reply.finish();
            var next = Reply.init(&reader);
            try std.testing.expectEqual(7, try next.readInteger());
            // No allocation failed, so every failure point has been tested.
            try std.testing.expect(fail_index > 0);
            return;
        } else |err| {
            try std.testing.expectEqual(error.OutOfMemory, err);
            try reply.finish();
            var next = Reply.init(&reader);
            try std.testing.expectEqual(7, try next.readInteger());
        }
    }
}

test "out of memory keeps the connection in step" {
    try expectOutOfMemoryKeepsStep("$5\r\nhello\r\n", readBulk, struct {
        fn free(allocator: Allocator, s: ?[]u8) void {
            if (s) |str| allocator.free(str);
        }
    }.free);

    try expectOutOfMemoryKeepsStep("*3\r\n$3\r\nfoo\r\n$-1\r\n$3\r\nbar\r\n", readOptStrings, struct {
        fn free(allocator: Allocator, items: []?[]u8) void {
            for (items) |item| if (item) |s| allocator.free(s);
            allocator.free(items);
        }
    }.free);

    try expectOutOfMemoryKeepsStep("*2\r\n$3\r\nfoo\r\n$3\r\nbar\r\n", readStrings, struct {
        fn free(allocator: Allocator, items: [][]u8) void {
            for (items) |item| allocator.free(item);
            allocator.free(items);
        }
    }.free);

    try expectOutOfMemoryKeepsStep("*4\r\n$1\r\na\r\n$1\r\n1\r\n$1\r\nb\r\n$1\r\n2\r\n", readFieldPairs, struct {
        fn free(allocator: Allocator, pairs: []FieldValue) void {
            for (pairs) |fv| {
                allocator.free(fv.field);
                allocator.free(fv.value);
            }
            allocator.free(pairs);
        }
    }.free);

    try expectOutOfMemoryKeepsStep("*3\r\n+OK\r\n*2\r\n$3\r\nfoo\r\n-ERR x\r\n$3\r\nbar\r\n", Reply.readValue, struct {
        fn free(allocator: Allocator, value: Value) void {
            value.deinit(allocator);
        }
    }.free);
}
