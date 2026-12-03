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
//! Readers that return variable-size data allocate it from the allocator
//! passed in; the caller owns the result. Every allocation has its final
//! size, so the readers work well with arenas and FixedBufferAllocator.
//!
//! If a reader fails with a resumable error (see `isResumable`), it has
//! consumed the whole reply, so the connection can be used for the next one.

const std = @import("std");
const Allocator = std.mem.Allocator;

const Protocol = @This();

reader: *std.Io.Reader,
writer: *std.Io.Writer,

pub const Error = error{
    RedisError,
    ProtocolError,
    UnexpectedType,
    InvalidCharacter,
    Overflow,
} || std.Io.Reader.Error || std.Io.Reader.DelimiterError || std.Io.Writer.Error;

pub const AllocError = Error || error{OutOfMemory};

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
    for (args) |arg| {
        try self.writer.print("${d}\r\n", .{arg.len});
        try self.writer.writeAll(arg);
        try self.writer.writeAll("\r\n");
    }
}

/// Write a RESP command as an array of bulk strings and flush
pub fn writeCommand(self: Protocol, args: []const []const u8) Error!void {
    try self.writeCommandNoFlush(args);
    try self.writer.flush();
}

// --- Low-level reading ---

const Line = struct { type_byte: u8, data: []const u8 };

/// Read a RESP header line, returning the type byte and the data without CRLF.
/// The data points into the reader's buffer and is only valid until the next read.
fn readLine(self: Protocol) Error!Line {
    const line = try self.reader.takeDelimiterInclusive('\n');
    if (line.len < 3 or line[line.len - 2] != '\r') return error.ProtocolError;
    return .{ .type_byte = line[0], .data = line[1 .. line.len - 2] };
}

/// Parse a bulk string or array length. Returns null for -1 (nil).
fn parseLength(data: []const u8) Error!?usize {
    const len = try std.fmt.parseInt(i64, data, 10);
    if (len == -1) return null;
    if (len < 0) return error.ProtocolError;
    return @intCast(len);
}

/// Consume and validate a CRLF sequence
fn consumeCRLF(self: Protocol) Error!void {
    const crlf = try self.reader.take(2);
    if (crlf[0] != '\r' or crlf[1] != '\n') return error.ProtocolError;
}

/// Read and discard one complete RESP value.
pub fn skipValue(self: Protocol) Error!void {
    const line = try self.readLine();
    switch (line.type_byte) {
        '+', '-', ':' => {},
        '$' => if (try parseLength(line.data)) |size| try self.reader.discardAll(size + 2),
        '*' => if (try parseLength(line.data)) |count| try self.skipValues(count),
        else => return error.ProtocolError,
    }
}

/// Read and discard `count` complete RESP values.
fn skipValues(self: Protocol, count: usize) Error!void {
    for (0..count) |_| try self.skipValue();
}

/// Read the body of a bulk string of the given size.
/// If the allocation fails, the body is discarded before returning the error.
fn readBulkStringBody(self: Protocol, allocator: Allocator, size: usize) AllocError![]u8 {
    const buf = allocator.alloc(u8, size) catch |err| {
        try self.reader.discardAll(size + 2);
        return err;
    };
    errdefer allocator.free(buf);

    try self.reader.readSliceAll(buf);
    try self.consumeCRLF();
    return buf;
}

/// Read an array header, returning the number of elements.
fn readArrayHeader(self: Protocol) Error!usize {
    const line = try self.readLine();
    return switch (line.type_byte) {
        '*' => try parseLength(line.data) orelse error.ProtocolError,
        '-' => error.RedisError,
        else => error.UnexpectedType,
    };
}

/// Called when reading an array element failed. If the error is resumable,
/// the failed element was consumed, so skip the `remaining` elements after it
/// to keep the connection usable.
fn abortArray(self: Protocol, err: AllocError, remaining: usize) AllocError {
    if (isResumable(err)) self.skipValues(remaining) catch |skip_err| return skip_err;
    return err;
}

// --- Generic values ---

/// Read any RESP value. A Redis error reply is returned as `.err`, not as
/// `error.RedisError`. Caller owns returned memory (see `freeValue`).
pub fn readValue(self: Protocol, allocator: Allocator) AllocError!Value {
    const line = try self.readLine();
    return switch (line.type_byte) {
        '+' => .{ .simple_string = try allocator.dupe(u8, line.data) },
        '-' => .{ .err = try allocator.dupe(u8, line.data) },
        ':' => .{ .integer = try std.fmt.parseInt(i64, line.data, 10) },
        '$' => .{
            .bulk_string = if (try parseLength(line.data)) |size|
                try self.readBulkStringBody(allocator, size)
            else
                null,
        },
        '*' => .{
            .array = if (try parseLength(line.data)) |count|
                try self.readArrayBody(allocator, count)
            else
                &.{}, // nil array
        },
        else => error.ProtocolError,
    };
}

fn readArrayBody(self: Protocol, allocator: Allocator, count: usize) AllocError![]Value {
    const items = allocator.alloc(Value, count) catch |err| return self.abortArray(err, count);
    var n: usize = 0;
    errdefer {
        for (items[0..n]) |item| freeValue(allocator, item);
        allocator.free(items);
    }
    while (n < count) : (n += 1) {
        items[n] = self.readValue(allocator) catch |err| return self.abortArray(err, count - n - 1);
    }
    return items;
}

/// Free memory allocated by readValue
pub fn freeValue(allocator: Allocator, value: Value) void {
    switch (value) {
        .simple_string => |s| allocator.free(s),
        .err => |s| allocator.free(s),
        .integer => {},
        .bulk_string => |s| if (s) |str| allocator.free(str),
        .array => |arr| {
            for (arr) |elem| freeValue(allocator, elem);
            allocator.free(arr);
        },
    }
}

// --- Typed replies ---

/// Read a simple string response (expects +OK)
pub fn readSimpleStringResponse(self: Protocol) Error!void {
    const line = try self.readLine();
    return switch (line.type_byte) {
        '+' => {},
        '-' => error.RedisError,
        else => error.UnexpectedType,
    };
}

/// Read an integer response
pub fn readIntegerResponse(self: Protocol) Error!i64 {
    const line = try self.readLine();
    return switch (line.type_byte) {
        ':' => try std.fmt.parseInt(i64, line.data, 10),
        '-' => error.RedisError,
        else => error.UnexpectedType,
    };
}

/// Read a response that may be +OK, nil, or a bulk string.
/// The response value is discarded.
pub fn readOkOrNilResponse(self: Protocol) Error!void {
    const line = try self.readLine();
    switch (line.type_byte) {
        '+' => {},
        '$' => if (try parseLength(line.data)) |size| try self.reader.discardAll(size + 2),
        '-' => return error.RedisError,
        else => return error.UnexpectedType,
    }
}

/// Read a bulk string response. Returns null for nil.
pub fn readBulkStringResponse(self: Protocol, allocator: Allocator) AllocError!?[]u8 {
    const line = try self.readLine();
    return switch (line.type_byte) {
        '$' => if (try parseLength(line.data)) |size|
            try self.readBulkStringBody(allocator, size)
        else
            null,
        '-' => error.RedisError,
        else => error.UnexpectedType,
    };
}

/// Read an array of non-nil bulk strings.
pub fn readBulkStringArrayResponse(self: Protocol, allocator: Allocator) AllocError![][]u8 {
    const count = try self.readArrayHeader();
    const items = allocator.alloc([]u8, count) catch |err| return self.abortArray(err, count);
    var n: usize = 0;
    errdefer {
        for (items[0..n]) |item| allocator.free(item);
        allocator.free(items);
    }
    while (n < count) : (n += 1) {
        const item = self.readBulkStringResponse(allocator) catch |err| return self.abortArray(err, count - n - 1);
        items[n] = item orelse return error.ProtocolError;
    }
    return items;
}

/// Read an array of bulk strings, where elements may be nil.
pub fn readOptBulkStringArrayResponse(self: Protocol, allocator: Allocator) AllocError![]?[]u8 {
    const count = try self.readArrayHeader();
    const items = allocator.alloc(?[]u8, count) catch |err| return self.abortArray(err, count);
    var n: usize = 0;
    errdefer {
        for (items[0..n]) |item| if (item) |s| allocator.free(s);
        allocator.free(items);
    }
    while (n < count) : (n += 1) {
        items[n] = self.readBulkStringResponse(allocator) catch |err| return self.abortArray(err, count - n - 1);
    }
    return items;
}

/// Read an array of alternating field/value bulk strings.
pub fn readFieldPairsResponse(self: Protocol, allocator: Allocator) AllocError![]FieldValue {
    const count = try self.readArrayHeader();
    if (count % 2 != 0) return error.ProtocolError;
    const pairs = allocator.alloc(FieldValue, count / 2) catch |err| return self.abortArray(err, count);
    var n: usize = 0;
    errdefer {
        for (pairs[0..n]) |fv| {
            allocator.free(fv.field);
            allocator.free(fv.value);
        }
        allocator.free(pairs);
    }
    while (n < pairs.len) : (n += 1) {
        const field = self.readBulkStringResponse(allocator) catch |err| return self.abortArray(err, count - 2 * n - 1);
        errdefer if (field) |s| allocator.free(s);
        const value = self.readBulkStringResponse(allocator) catch |err| return self.abortArray(err, count - 2 * n - 2);
        errdefer if (value) |s| allocator.free(s);
        pairs[n] = .{
            .field = field orelse return error.ProtocolError,
            .value = value orelse return error.ProtocolError,
        };
    }
    return pairs;
}

// --- Write a command and read its reply ---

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

/// Execute a command and expect a bulk string response
pub fn execBulkString(self: Protocol, allocator: Allocator, args: []const []const u8) AllocError!?[]u8 {
    try self.writeCommand(args);
    return self.readBulkStringResponse(allocator);
}

/// Execute a command and read an array of non-nil bulk strings
pub fn execBulkStringArray(self: Protocol, allocator: Allocator, args: []const []const u8) AllocError![][]u8 {
    try self.writeCommand(args);
    return self.readBulkStringArrayResponse(allocator);
}

/// Execute a command and read an array of bulk strings, where elements may be nil
pub fn execOptBulkStringArray(self: Protocol, allocator: Allocator, args: []const []const u8) AllocError![]?[]u8 {
    try self.writeCommand(args);
    return self.readOptBulkStringArrayResponse(allocator);
}

/// Execute a command and read alternating field/value pairs
pub fn execFieldPairs(self: Protocol, allocator: Allocator, args: []const []const u8) AllocError![]FieldValue {
    try self.writeCommand(args);
    return self.readFieldPairsResponse(allocator);
}

/// Execute any command and read its reply as a generic value
pub fn execValue(self: Protocol, allocator: Allocator, args: []const []const u8) AllocError!Value {
    try self.writeCommand(args);
    return self.readValue(allocator);
}

// --- Tests ---

fn testProtocol(reader: *std.Io.Reader) Protocol {
    const S = struct {
        var writer: std.Io.Writer = .failing;
    };
    return .{ .reader = reader, .writer = &S.writer };
}

test "readValue" {
    var reader: std.Io.Reader = .fixed("*5\r\n+OK\r\n-ERR no\r\n:42\r\n$3\r\nfoo\r\n*2\r\n$-1\r\n*0\r\n");
    const protocol = testProtocol(&reader);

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

test "readOptBulkStringArrayResponse" {
    var reader: std.Io.Reader = .fixed("*3\r\n$3\r\nfoo\r\n$-1\r\n$0\r\n\r\n");
    const protocol = testProtocol(&reader);

    const items = try protocol.readOptBulkStringArrayResponse(std.testing.allocator);
    defer {
        for (items) |item| if (item) |s| std.testing.allocator.free(s);
        std.testing.allocator.free(items);
    }

    try std.testing.expectEqual(3, items.len);
    try std.testing.expectEqualStrings("foo", items[0].?);
    try std.testing.expectEqual(null, items[1]);
    try std.testing.expectEqualStrings("", items[2].?);
}

test "readFieldPairsResponse" {
    var reader: std.Io.Reader = .fixed("*4\r\n$1\r\na\r\n$1\r\n1\r\n$1\r\nb\r\n$1\r\n2\r\n");
    const protocol = testProtocol(&reader);

    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();

    const pairs = try protocol.readFieldPairsResponse(arena.allocator());
    try std.testing.expectEqual(2, pairs.len);
    try std.testing.expectEqualStrings("a", pairs[0].field);
    try std.testing.expectEqualStrings("1", pairs[0].value);
    try std.testing.expectEqualStrings("b", pairs[1].field);
    try std.testing.expectEqualStrings("2", pairs[1].value);
}

test "error inside array consumes the whole reply" {
    var reader: std.Io.Reader = .fixed("*3\r\n$1\r\na\r\n-ERR boom\r\n$1\r\nb\r\n:7\r\n");
    const protocol = testProtocol(&reader);

    try std.testing.expectError(error.RedisError, protocol.readOptBulkStringArrayResponse(std.testing.allocator));
    try std.testing.expectEqual(7, try protocol.readIntegerResponse());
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
    try expectOutOfMemoryConsumesReply("$5\r\nhello\r\n", readBulkStringResponse, struct {
        fn free(allocator: Allocator, s: ?[]u8) void {
            if (s) |str| allocator.free(str);
        }
    }.free);

    try expectOutOfMemoryConsumesReply("*3\r\n$3\r\nfoo\r\n$-1\r\n$3\r\nbar\r\n", readOptBulkStringArrayResponse, struct {
        fn free(allocator: Allocator, items: []?[]u8) void {
            for (items) |item| if (item) |s| allocator.free(s);
            allocator.free(items);
        }
    }.free);

    try expectOutOfMemoryConsumesReply("*2\r\n$3\r\nfoo\r\n$3\r\nbar\r\n", readBulkStringArrayResponse, struct {
        fn free(allocator: Allocator, items: [][]u8) void {
            for (items) |item| allocator.free(item);
            allocator.free(items);
        }
    }.free);

    try expectOutOfMemoryConsumesReply("*4\r\n$1\r\na\r\n$1\r\n1\r\n$1\r\nb\r\n$1\r\n2\r\n", readFieldPairsResponse, struct {
        fn free(allocator: Allocator, pairs: []FieldValue) void {
            for (pairs) |fv| {
                allocator.free(fv.field);
                allocator.free(fv.value);
            }
            allocator.free(pairs);
        }
    }.free);

    try expectOutOfMemoryConsumesReply("*3\r\n+OK\r\n*2\r\n$3\r\nfoo\r\n-ERR x\r\n$3\r\nbar\r\n", readValue, freeValue);
}
