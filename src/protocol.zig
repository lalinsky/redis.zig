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

/// A member of a sorted set and its score.
pub const MemberScore = struct { member: []const u8, score: f64 };

/// The type of the value stored at a key, as reported by TYPE.
pub const KeyType = enum { none, string, list, set, zset, hash, stream, other };

/// A TYPE reply. Types this library doesn't know are `.other`.
pub fn readKeyType(reply: *Reply) Reply.Error!KeyType {
    return std.meta.stringToEnum(KeyType, try reply.readStatus()) orelse .other;
}

/// A key and a value, such as the list and the element popped by BLPOP.
pub const KeyValue = struct { key: []const u8, value: []const u8 };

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

/// Build the arguments of a command `name` followed by keys and values in
/// `buf`.
pub fn pairArgs(buf: [][]const u8, name: []const u8, pairs: []const KeyValue) error{TooManyKeys}![]const []const u8 {
    if (1 + 2 * pairs.len > buf.len) return error.TooManyKeys;
    buf[0] = name;
    for (pairs, 0..) |pair, i| {
        buf[1 + 2 * i] = pair.key;
        buf[2 + 2 * i] = pair.value;
    }
    return buf[0 .. 1 + 2 * pairs.len];
}

/// When a key set by SET or read by GETEX expires.
pub const Expiry = union(enum) {
    /// No timeout. An existing one is removed (GETEX sends PERSIST).
    none,
    /// Keep the key's existing timeout (KEEPTTL for SET).
    keep_ttl,
    /// Expire after a duration. Sent as EX if it's whole seconds, otherwise
    /// as PX, rounded up to milliseconds. Redis rejects one that isn't
    /// positive.
    in: std.Io.Duration,
    /// Expire at a point in time on the `.real` clock, measured from the Unix
    /// epoch. Sent as EXAT or PXAT, rounded like `in`. A time in the past
    /// deletes the key.
    at: std.Io.Timestamp,
};

/// Build the arguments of SET in `buf`, followed by `extra` options such as
/// NX or GET.
pub fn setArgs(buf: *[7][]const u8, num_buf: *[32]u8, key: []const u8, value: []const u8, expiry: Expiry, extra: []const []const u8) []const []const u8 {
    std.debug.assert(extra.len <= 2);
    buf[0..3].* = .{ "SET", key, value };
    var len: usize = 3;
    switch (expiry) {
        .none => {},
        .keep_ttl => {
            buf[len] = "KEEPTTL";
            len += 1;
        },
        .in => |duration| {
            buf[len..][0..2].* = expiryArgs(num_buf, "EX", "PX", duration.nanoseconds);
            len += 2;
        },
        .at => |timestamp| {
            buf[len..][0..2].* = atArgs(num_buf, timestamp);
            len += 2;
        },
    }
    @memcpy(buf[len..][0..extra.len], extra);
    return buf[0 .. len + extra.len];
}

/// Build the arguments of GETEX after its name in `buf`.
pub fn getexArgs(buf: *[3][]const u8, num_buf: *[32]u8, key: []const u8, expiry: Expiry) []const []const u8 {
    buf[0] = key;
    switch (expiry) {
        .none => {
            buf[1] = "PERSIST";
            return buf[0..2];
        },
        .keep_ttl => return buf[0..1],
        .in => |duration| buf[1..3].* = expiryArgs(num_buf, "EX", "PX", duration.nanoseconds),
        .at => |timestamp| buf[1..3].* = atArgs(num_buf, timestamp),
    }
    return buf[0..3];
}

/// EXAT or PXAT. Redis rejects times at or before the epoch, so those are
/// sent as the earliest time it accepts, which also deletes the key.
fn atArgs(buf: *[32]u8, timestamp: std.Io.Timestamp) [2][]const u8 {
    return expiryArgs(buf, "EXAT", "PXAT", @max(timestamp.nanoseconds, 1));
}

/// Options of COPY.
pub const CopyOpts = struct {
    /// Overwrite the destination if it exists.
    replace: bool = false,
};

/// An end of a list, for LMOVE.
pub const ListEnd = enum {
    left,
    right,

    pub fn arg(end: ListEnd) []const u8 {
        return switch (end) {
            .left => "LEFT",
            .right => "RIGHT",
        };
    }
};

/// Where LINSERT puts the element, relative to the pivot.
pub const InsertPosition = enum {
    before,
    after,

    pub fn arg(position: InsertPosition) []const u8 {
        return switch (position) {
            .before => "BEFORE",
            .after => "AFTER",
        };
    }
};

/// The option and value of a time in nanoseconds: whole seconds if exact,
/// otherwise milliseconds rounded up.
fn expiryArgs(buf: *[32]u8, seconds_name: []const u8, ms_name: []const u8, ns: i96) [2][]const u8 {
    if (@mod(ns, std.time.ns_per_s) == 0) {
        return .{ seconds_name, std.fmt.bufPrint(buf, "{d}", .{@divExact(ns, std.time.ns_per_s)}) catch unreachable };
    }
    const ms = @divFloor(ns, std.time.ns_per_ms) + @intFromBool(@mod(ns, std.time.ns_per_ms) != 0);
    return .{ ms_name, std.fmt.bufPrint(buf, "{d}", .{ms}) catch unreachable };
}

/// Options of the SCAN family.
pub const ScanOpts = struct {
    /// Only return elements matching this glob-style pattern.
    match: ?[]const u8 = null,
    /// A hint of how many elements to look at per call, at least 1.
    count: ?usize = null,
};

/// Build the arguments of a SCAN-family command after its name, in `buf`:
/// the key (except for SCAN), the cursor and the options.
pub fn scanArgs(buf: *[6][]const u8, num_bufs: *[2][20]u8, key: ?[]const u8, cursor: u64, opts: ScanOpts) []const []const u8 {
    var len: usize = 0;
    if (key) |k| {
        buf[len] = k;
        len += 1;
    }
    buf[len] = formatInt(&num_bufs[0], cursor);
    len += 1;
    if (opts.match) |pattern| {
        buf[len..][0..2].* = .{ "MATCH", pattern };
        len += 2;
    }
    if (opts.count) |count| {
        buf[len..][0..2].* = .{ "COUNT", formatInt(&num_bufs[1], count) };
        len += 2;
    }
    return buf[0..len];
}

/// Format an integer argument into `buf`.
pub fn formatInt(buf: *[20]u8, n: anytype) []const u8 {
    return std.fmt.bufPrint(buf, "{d}", .{n}) catch unreachable;
}

/// Format a float argument into `buf`, in scientific notation so any value
/// fits. Redis parses it like any other number.
pub fn formatFloat(buf: *[32]u8, x: f64) []const u8 {
    return std.fmt.bufPrint(buf, "{e}", .{x}) catch unreachable;
}

/// Format the timeout of a blocking command, in seconds. Null waits forever,
/// which Redis spells as 0. Any duration, including zero or a negative one,
/// is rounded up to whole milliseconds, at least one, so it never becomes 0.
pub fn formatTimeout(buf: *[32]u8, timeout: ?std.Io.Duration) []const u8 {
    const t = timeout orelse return "0";
    const ns_per_ms = std.time.ns_per_ms;
    const ns = @max(t.nanoseconds, 0);
    const rounded_up = @divFloor(ns, ns_per_ms) + @intFromBool(@mod(ns, ns_per_ms) != 0);
    const ms: u64 = @intCast(@min(@max(rounded_up, 1), std.math.maxInt(u64)));
    return std.fmt.bufPrint(buf, "{d}.{d:0>3}", .{ ms / 1000, ms % 1000 }) catch unreachable;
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

/// Check the type of a string reply: a status is `UnexpectedType`, and a nil
/// array, which blocking commands such as BLMOVE reply on timeout in place
/// of a nil string, returns true. Anything else is left to be read.
fn readNilOrRejectStatus(reply: *Reply) Reply.Error!bool {
    switch (try reply.peekKind()) {
        .simple_string => {
            _ = try reply.readStatus();
            return error.UnexpectedType;
        },
        .array => {
            if (try reply.readArray() != null) return error.UnexpectedType;
            return true;
        },
        else => return false,
    }
}

/// A bulk string, borrowed until the next call on `reply`, or null for nil.
pub fn readBulk(reply: *Reply) Reply.Error!?[]const u8 {
    if (try readNilOrRejectStatus(reply)) return null;
    return reply.readString();
}

/// A bulk string, copied into memory from `allocator`, or null for nil.
pub fn readBulkAlloc(reply: *Reply, allocator: Allocator) (Reply.Error || error{OutOfMemory})!?[]u8 {
    if (try readNilOrRejectStatus(reply)) return null;
    return reply.readStringAlloc(allocator);
}

/// A bulk string, copied into `buf`, or null for nil.
pub fn readBulkBuf(reply: *Reply, buf: []u8) Reply.Error!?[]u8 {
    if (try readNilOrRejectStatus(reply)) return null;
    return reply.readStringBuf(buf);
}

/// A float sent as a bulk string, such as the reply of INCRBYFLOAT. Redis
/// computes in long double, so a value beyond the f64 range is `Overflow`.
pub fn readFloat(reply: *Reply) Reply.Error!f64 {
    return parseFloat(try readBulk(reply) orelse return error.UnexpectedType);
}

/// A float that may be nil, such as the reply of ZSCORE.
pub fn readFloatOrNull(reply: *Reply) Reply.Error!?f64 {
    return try parseFloat(try readBulk(reply) orelse return null);
}

/// An integer that may be nil, such as the reply of ZRANK.
pub fn readIntegerOrNull(reply: *Reply) Reply.Error!?i64 {
    if (try reply.peekKind() == .bulk_string) {
        if (try readBulk(reply) != null) return error.UnexpectedType;
        return null;
    }
    return try reply.readInteger();
}

/// Parse a float sent by Redis. "inf" and "-inf" are infinite scores, but
/// digits beyond the f64 range are `Overflow`.
pub fn parseFloat(s: []const u8) Reply.Error!f64 {
    if (std.mem.eql(u8, s, "inf") or std.mem.eql(u8, s, "+inf")) return std.math.inf(f64);
    if (std.mem.eql(u8, s, "-inf")) return -std.math.inf(f64);
    const x = try std.fmt.parseFloat(f64, s);
    if (std.math.isInf(x)) return error.Overflow;
    return x;
}

/// Build the arguments of ZADD in `buf`, formatting the scores into
/// `score_bufs`.
pub fn zaddArgs(buf: [][]const u8, score_bufs: [][32]u8, key: []const u8, members: []const MemberScore) error{TooManyKeys}![]const []const u8 {
    if (2 + 2 * members.len > buf.len or members.len > score_bufs.len) return error.TooManyKeys;
    buf[0] = "ZADD";
    buf[1] = key;
    for (members, 0..) |m, i| {
        buf[2 + 2 * i] = formatFloat(&score_bufs[i], m.score);
        buf[3 + 2 * i] = m.member;
    }
    return buf[0 .. 2 + 2 * members.len];
}

/// A key and a value, both borrowed until the next call on `reply`, or null
/// for nil. BLPOP and BRPOP reply with these.
pub fn readKeyValue(reply: *Reply) Reply.Error!?KeyValue {
    const len = try reply.readArray() orelse return null;
    if (len != 2) return error.UnexpectedType;
    const key, const value = try reply.readStringPair();
    return .{ .key = key, .value = value };
}

/// A key and a value, copied into memory from `allocator`, or null for nil.
pub fn readKeyValueAlloc(reply: *Reply, allocator: Allocator) (Reply.Error || error{OutOfMemory})!?KeyValue {
    const len = try reply.readArray() orelse return null;
    if (len != 2) return error.UnexpectedType;
    const key, const value = try reply.readStringPairAlloc(allocator);
    return .{ .key = key, .value = value };
}

/// A status reply such as +OK. Its text is not needed.
pub fn readOk(reply: *Reply) Reply.Error!void {
    _ = try reply.readStatus();
}

/// The reply of SET with NX or XX: +OK if the value was set (true), nil if
/// not (false).
pub fn readOkOrNil(reply: *Reply) Reply.Error!bool {
    switch (try reply.peekKind()) {
        .simple_string, .err => {
            // Not QUEUED, which would mean the SET hasn't run yet.
            if (!std.mem.eql(u8, try reply.readStatus(), "OK")) return error.UnexpectedType;
            return true;
        },
        .bulk_string => {
            if (try readBulk(reply) != null) return error.UnexpectedType;
            return false;
        },
        else => return error.UnexpectedType,
    }
}

test "writeCommand" {
    var buf: [64]u8 = undefined;
    var writer: Writer = .fixed(&buf);
    try writeCommand(&writer, &.{ "SET", "k", "" });
    try writeNamedCommand(&writer, "GET", &.{"k"});
    try std.testing.expectEqualStrings("*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$0\r\n\r\n*2\r\n$3\r\nGET\r\n$1\r\nk\r\n", writer.buffered());
}

test "readOkOrNil" {
    var reader: std.Io.Reader = .fixed("+OK\r\n$-1\r\n+QUEUED\r\n");
    var reply = Reply.init(&reader);
    try std.testing.expect(try readOkOrNil(&reply));
    reply = Reply.init(&reader);
    try std.testing.expect(!try readOkOrNil(&reply));
    reply = Reply.init(&reader);
    try std.testing.expectError(error.UnexpectedType, readOkOrNil(&reply));
}

test "setArgs" {
    var buf: [7][]const u8 = undefined;
    var num_buf: [32]u8 = undefined;
    const check = struct {
        fn check(expected: []const []const u8, actual: []const []const u8) !void {
            try std.testing.expectEqual(expected.len, actual.len);
            for (expected, actual) |e, a| try std.testing.expectEqualStrings(e, a);
        }
    }.check;
    try check(&.{ "SET", "k", "v" }, setArgs(&buf, &num_buf, "k", "v", .none, &.{}));
    try check(&.{ "SET", "k", "v", "KEEPTTL", "NX" }, setArgs(&buf, &num_buf, "k", "v", .keep_ttl, &.{"NX"}));
    try check(&.{ "SET", "k", "v", "EX", "60" }, setArgs(&buf, &num_buf, "k", "v", .{ .in = .fromSeconds(60) }, &.{}));
    try check(&.{ "SET", "k", "v", "PX", "1500" }, setArgs(&buf, &num_buf, "k", "v", .{ .in = .fromMilliseconds(1500) }, &.{}));
    try check(&.{ "SET", "k", "v", "PX", "1" }, setArgs(&buf, &num_buf, "k", "v", .{ .in = .fromNanoseconds(1) }, &.{}));
    try check(&.{ "SET", "k", "v", "PX", "-1" }, setArgs(&buf, &num_buf, "k", "v", .{ .in = .fromNanoseconds(-1_500_000) }, &.{}));
    try check(&.{ "SET", "k", "v", "EXAT", "1700000000" }, setArgs(&buf, &num_buf, "k", "v", .{ .at = .fromNanoseconds(1_700_000_000 * std.time.ns_per_s) }, &.{}));
    try check(&.{ "SET", "k", "v", "PXAT", "1" }, setArgs(&buf, &num_buf, "k", "v", .{ .at = .zero }, &.{}));
    try check(&.{ "SET", "k", "v", "PXAT", "1" }, setArgs(&buf, &num_buf, "k", "v", .{ .at = .fromNanoseconds(-1_500_000) }, &.{}));
    try check(
        &.{ "SET", "k", "v", "PXAT", "39614081257132168796772", "XX", "GET" },
        setArgs(&buf, &num_buf, "k", "v", .{ .at = .fromNanoseconds(std.math.maxInt(i96)) }, &.{ "XX", "GET" }),
    );
}

test "scanArgs" {
    var buf: [6][]const u8 = undefined;
    var num_bufs: [2][20]u8 = undefined;
    const check = struct {
        fn check(expected: []const []const u8, actual: []const []const u8) !void {
            try std.testing.expectEqual(expected.len, actual.len);
            for (expected, actual) |e, a| try std.testing.expectEqualStrings(e, a);
        }
    }.check;
    try check(&.{"0"}, scanArgs(&buf, &num_bufs, null, 0, .{}));
    try check(
        &.{ "k", "18446744073709551615", "MATCH", "a*", "COUNT", "100" },
        scanArgs(&buf, &num_bufs, "k", std.math.maxInt(u64), .{ .match = "a*", .count = 100 }),
    );
}

test "getexArgs" {
    var buf: [3][]const u8 = undefined;
    var num_buf: [32]u8 = undefined;
    const check = struct {
        fn check(expected: []const []const u8, actual: []const []const u8) !void {
            try std.testing.expectEqual(expected.len, actual.len);
            for (expected, actual) |e, a| try std.testing.expectEqualStrings(e, a);
        }
    }.check;
    try check(&.{ "k", "PERSIST" }, getexArgs(&buf, &num_buf, "k", .none));
    try check(&.{"k"}, getexArgs(&buf, &num_buf, "k", .keep_ttl));
    try check(&.{ "k", "PX", "1500" }, getexArgs(&buf, &num_buf, "k", .{ .in = .fromMilliseconds(1500) }));
    try check(&.{ "k", "PXAT", "1" }, getexArgs(&buf, &num_buf, "k", .{ .at = .zero }));
}

test "formatFloat" {
    var buf: [32]u8 = undefined;
    for ([_]f64{ 1.5, 0.1, -3, 1e-7, -1.2345678901234567e-300, std.math.floatMax(f64), -std.math.floatMax(f64), std.math.floatMin(f64), std.math.floatTrueMin(f64) }) |x| {
        try std.testing.expectEqual(x, try std.fmt.parseFloat(f64, formatFloat(&buf, x)));
    }
    const neg_zero = try std.fmt.parseFloat(f64, formatFloat(&buf, -0.0));
    try std.testing.expect(neg_zero == 0 and std.math.signbit(neg_zero));
}

test "parseFloat" {
    try std.testing.expectEqual(std.math.inf(f64), try parseFloat("inf"));
    try std.testing.expectEqual(-std.math.inf(f64), try parseFloat("-inf"));
    try std.testing.expectEqual(2.5, try parseFloat("2.5"));
    try std.testing.expectError(error.Overflow, parseFloat("1e309"));
    try std.testing.expectError(error.InvalidCharacter, parseFloat("x"));
}

test "readIntegerOrNull" {
    var reader: std.Io.Reader = .fixed(":3\r\n$-1\r\n");
    var reply = Reply.init(&reader);
    try std.testing.expectEqual(3, try readIntegerOrNull(&reply));
    reply = Reply.init(&reader);
    try std.testing.expectEqual(null, try readIntegerOrNull(&reply));
}

test "readFloat" {
    var reader: std.Io.Reader = .fixed("$3\r\n1.5\r\n");
    var reply = Reply.init(&reader);
    try std.testing.expectEqual(1.5, try readFloat(&reply));
    var big_reader: std.Io.Reader = .fixed("$5\r\n1e309\r\n");
    var big = Reply.init(&big_reader);
    try std.testing.expectError(error.Overflow, readFloat(&big));
}

test "formatTimeout" {
    var buf: [32]u8 = undefined;
    try std.testing.expectEqualStrings("0", formatTimeout(&buf, null));
    try std.testing.expectEqualStrings("1.500", formatTimeout(&buf, .fromMilliseconds(1500)));
    try std.testing.expectEqualStrings("0.050", formatTimeout(&buf, .fromMilliseconds(50)));
    // Nothing that isn't null may become 0, which would wait forever.
    try std.testing.expectEqualStrings("0.001", formatTimeout(&buf, .zero));
    try std.testing.expectEqualStrings("0.001", formatTimeout(&buf, .fromNanoseconds(1)));
    try std.testing.expectEqualStrings("0.002", formatTimeout(&buf, .fromNanoseconds(1_000_001)));
    try std.testing.expectEqualStrings("0.001", formatTimeout(&buf, .fromSeconds(-1)));
    _ = formatTimeout(&buf, .{ .nanoseconds = std.math.maxInt(i96) });
}

test "a nil array is a null string" {
    var reader: std.Io.Reader = .fixed("*-1\r\n*-1\r\n*1\r\n$1\r\na\r\n:7\r\n");
    var reply = Reply.init(&reader);
    try std.testing.expectEqual(null, try readBulk(&reply));
    reply = Reply.init(&reader);
    var buf: [4]u8 = undefined;
    try std.testing.expectEqual(null, try readBulkBuf(&reply, &buf));
    reply = Reply.init(&reader);
    try std.testing.expectError(error.UnexpectedType, readBulkAlloc(&reply, std.testing.allocator));
    try reply.finish();
    reply = Reply.init(&reader);
    try std.testing.expectEqual(7, try reply.readInteger());
}

test "readKeyType" {
    var reader: std.Io.Reader = .fixed("+zset\r\n+vectorset\r\n");
    var reply = Reply.init(&reader);
    try std.testing.expectEqual(.zset, try readKeyType(&reply));
    reply = Reply.init(&reader);
    try std.testing.expectEqual(.other, try readKeyType(&reply));
}

test "readKeyValue" {
    var reader: std.Io.Reader = .fixed("*2\r\n$4\r\nlist\r\n$1\r\nx\r\n*-1\r\n*1\r\n$1\r\ny\r\n:7\r\n");
    var reply = Reply.init(&reader);
    const kv = (try readKeyValue(&reply)).?;
    try std.testing.expectEqualStrings("list", kv.key);
    try std.testing.expectEqualStrings("x", kv.value);
    try reply.finish();

    reply = Reply.init(&reader);
    try std.testing.expectEqual(null, try readKeyValue(&reply));

    reply = Reply.init(&reader);
    try std.testing.expectError(error.UnexpectedType, readKeyValue(&reply));
    try reply.finish();

    reply = Reply.init(&reader);
    try std.testing.expectEqual(7, try reply.readInteger());
}

test "a status reply is not a value" {
    // GET inside MULTI answers +QUEUED.
    var reader: std.Io.Reader = .fixed("+QUEUED\r\n:7\r\n");

    var reply = Reply.init(&reader);
    try std.testing.expectError(error.UnexpectedType, readBulkAlloc(&reply, std.testing.allocator));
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
    try expectOutOfMemoryKeepsStep("$5\r\nhello\r\n", readBulkAlloc, struct {
        fn free(allocator: Allocator, s: ?[]u8) void {
            if (s) |str| allocator.free(str);
        }
    }.free);

    try expectOutOfMemoryKeepsStep("*3\r\n+OK\r\n*2\r\n$3\r\nfoo\r\n-ERR x\r\n$3\r\nbar\r\n", Reply.readValue, struct {
        fn free(allocator: Allocator, value: Value) void {
            value.deinit(allocator);
        }
    }.free);
}
