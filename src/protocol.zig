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

/// One command being written, as an array of `count` bulk strings. Each
/// argument goes straight to the writer; nothing is flushed. Writing more or
/// fewer arguments than `count` would put the connection out of step with
/// the server, so it returns `error.WrongArgumentCount`, and the caller has
/// to treat the connection as broken, like after a failed write.
pub const Request = struct {
    writer: *Writer,
    remaining: usize,

    pub const Error = Writer.Error || error{WrongArgumentCount};

    pub fn begin(writer: *Writer, count: usize) Writer.Error!Request {
        try writer.print("*{d}\r\n", .{count});
        return .{ .writer = writer, .remaining = count };
    }

    pub fn arg(self: *Request, value: []const u8) Error!void {
        if (self.remaining == 0) return error.WrongArgumentCount;
        self.remaining -= 1;
        try writeBulkString(self.writer, value);
    }

    pub fn args(self: *Request, values: []const []const u8) Error!void {
        for (values) |value| try self.arg(value);
    }

    /// An integer, such as an index, a count or a cursor.
    pub fn int(self: *Request, value: anytype) Error!void {
        var buf: [40]u8 = undefined;
        try self.arg(std.fmt.bufPrint(&buf, "{d}", .{value}) catch unreachable);
    }

    pub fn float(self: *Request, value: f64) Error!void {
        var buf: [32]u8 = undefined;
        try self.arg(formatFloat(&buf, value));
    }

    /// The timeout of a blocking command; see `formatTimeout`.
    pub fn timeout(self: *Request, value: ?std.Io.Duration) Error!void {
        var buf: [32]u8 = undefined;
        try self.arg(formatTimeout(&buf, value));
    }

    /// Check that all `count` arguments were written.
    pub fn end(self: Request) error{WrongArgumentCount}!void {
        if (self.remaining != 0) return error.WrongArgumentCount;
    }
};

/// Write a command as an array of bulk strings, without flushing.
pub fn writeCommand(writer: *Writer, args: []const []const u8) Request.Error!void {
    var req: Request = try .begin(writer, args.len);
    try req.args(args);
    try req.end();
}

/// Write a command given as its name and arguments, without flushing.
pub fn writeNamedCommand(writer: *Writer, name: []const u8, args: []const []const u8) Request.Error!void {
    var req: Request = try .begin(writer, 1 + args.len);
    try req.arg(name);
    try req.args(args);
    try req.end();
}

/// Write a command `name` with a key followed by a list of items, such as
/// LPUSH, HDEL or SADD.
pub fn writeKeyCommand(writer: *Writer, name: []const u8, key: []const u8, items: []const []const u8) Request.Error!void {
    var req: Request = try .begin(writer, 2 + items.len);
    try req.arg(name);
    try req.arg(key);
    try req.args(items);
    try req.end();
}

/// Write MSET or MSETNX.
pub fn writePairs(writer: *Writer, name: []const u8, pairs: []const KeyValue) Request.Error!void {
    var req: Request = try .begin(writer, 1 + 2 * pairs.len);
    try req.arg(name);
    for (pairs) |pair| {
        try req.arg(pair.key);
        try req.arg(pair.value);
    }
    try req.end();
}

/// Write HSET with any number of fields.
pub fn writeHset(writer: *Writer, key: []const u8, fields: []const FieldValue) Request.Error!void {
    var req: Request = try .begin(writer, 2 + 2 * fields.len);
    try req.arg("HSET");
    try req.arg(key);
    for (fields) |fv| {
        try req.arg(fv.field);
        try req.arg(fv.value);
    }
    try req.end();
}

/// Write ZADD.
pub fn writeZadd(writer: *Writer, key: []const u8, members: []const MemberScore) Request.Error!void {
    var req: Request = try .begin(writer, 2 + 2 * members.len);
    try req.arg("ZADD");
    try req.arg(key);
    for (members) |m| {
        try req.float(m.score);
        try req.arg(m.member);
    }
    try req.end();
}

/// Write BLPOP or BRPOP.
pub fn writeBlockingPop(writer: *Writer, name: []const u8, keys: []const []const u8, timeout: ?std.Io.Duration) Request.Error!void {
    var req: Request = try .begin(writer, 2 + keys.len);
    try req.arg(name);
    try req.args(keys);
    try req.timeout(timeout);
    try req.end();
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

/// The time to live of a key, as PTTL reports it.
pub const Ttl = union(enum) {
    /// The key doesn't exist.
    missing,
    /// The key has no timeout.
    persistent,
    /// The key expires after this long, in whole milliseconds.
    in: std.Io.Duration,
};

/// When a key expires, as PEXPIRETIME reports it.
pub const ExpireTime = union(enum) {
    /// The key doesn't exist.
    missing,
    /// The key has no timeout.
    persistent,
    /// The key expires at this point in time on the `.real` clock, measured
    /// from the Unix epoch, in whole milliseconds.
    at: std.Io.Timestamp,
};

/// A PTTL reply: milliseconds, -1 for no timeout or -2 for a missing key.
pub fn readTtl(reply: *Reply) Reply.Error!Ttl {
    return switch (try reply.readInteger()) {
        -2 => .missing,
        -1 => .persistent,
        else => |ms| if (ms < 0) error.UnexpectedType else .{ .in = .fromMilliseconds(ms) },
    };
}

/// A PEXPIRETIME reply: Unix time in milliseconds, -1 for no timeout or -2
/// for a missing key.
pub fn readExpireTime(reply: *Reply) Reply.Error!ExpireTime {
    return switch (try reply.readInteger()) {
        -2 => .missing,
        -1 => .persistent,
        else => |ms| if (ms < 0) error.UnexpectedType else .{ .at = .fromNanoseconds(@as(i96, ms) * std.time.ns_per_ms) },
    };
}

/// Write EXPIRE, or PEXPIRE if `duration` isn't whole seconds; see
/// `Expiry.in`.
pub fn writeExpire(writer: *Writer, key: []const u8, duration: std.Io.Duration) Request.Error!void {
    try writeKeyTime(writer, "EXPIRE", "PEXPIRE", key, duration.nanoseconds);
}

/// Write EXPIREAT, or PEXPIREAT if `timestamp` isn't whole seconds; see
/// `Expiry.at`.
pub fn writeExpireat(writer: *Writer, key: []const u8, timestamp: std.Io.Timestamp) Request.Error!void {
    try writeKeyTime(writer, "EXPIREAT", "PEXPIREAT", key, @max(timestamp.nanoseconds, 1));
}

fn writeKeyTime(writer: *Writer, seconds_name: []const u8, ms_name: []const u8, key: []const u8, ns: i96) Request.Error!void {
    const time = splitTime(ns);
    var req: Request = try .begin(writer, 3);
    try req.args(&.{ if (time.seconds) seconds_name else ms_name, key });
    try req.int(time.value);
    try req.end();
}

/// Write SET, followed by `extra` options such as NX or GET.
pub fn writeSet(writer: *Writer, key: []const u8, value: []const u8, expiry: Expiry, extra: []const []const u8) Request.Error!void {
    const expiry_len: usize = switch (expiry) {
        .none => 0,
        .keep_ttl => 1,
        .in, .at => 2,
    };
    var req: Request = try .begin(writer, 3 + expiry_len + extra.len);
    try req.args(&.{ "SET", key, value });
    switch (expiry) {
        .none => {},
        .keep_ttl => try req.arg("KEEPTTL"),
        .in => |duration| try writeExpiry(&req, "EX", "PX", duration.nanoseconds),
        .at => |timestamp| try writeAt(&req, timestamp),
    }
    try req.args(extra);
    try req.end();
}

/// Write GETEX.
pub fn writeGetex(writer: *Writer, key: []const u8, expiry: Expiry) Request.Error!void {
    const expiry_len: usize = switch (expiry) {
        .none => 1,
        .keep_ttl => 0,
        .in, .at => 2,
    };
    var req: Request = try .begin(writer, 2 + expiry_len);
    try req.args(&.{ "GETEX", key });
    switch (expiry) {
        .none => try req.arg("PERSIST"),
        .keep_ttl => {},
        .in => |duration| try writeExpiry(&req, "EX", "PX", duration.nanoseconds),
        .at => |timestamp| try writeAt(&req, timestamp),
    }
    try req.end();
}

/// EXAT or PXAT. Redis rejects times at or before the epoch, so those are
/// sent as the earliest time it accepts, which also deletes the key.
fn writeAt(req: *Request, timestamp: std.Io.Timestamp) Request.Error!void {
    try writeExpiry(req, "EXAT", "PXAT", @max(timestamp.nanoseconds, 1));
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
fn writeExpiry(req: *Request, seconds_name: []const u8, ms_name: []const u8, ns: i96) Request.Error!void {
    const time = splitTime(ns);
    try req.arg(if (time.seconds) seconds_name else ms_name);
    try req.int(time.value);
}

/// A time in nanoseconds as whole seconds if exact, otherwise as
/// milliseconds rounded up.
fn splitTime(ns: i96) struct { seconds: bool, value: i96 } {
    if (@mod(ns, std.time.ns_per_s) == 0) return .{ .seconds = true, .value = @divExact(ns, std.time.ns_per_s) };
    return .{ .seconds = false, .value = @divFloor(ns, std.time.ns_per_ms) + @intFromBool(@mod(ns, std.time.ns_per_ms) != 0) };
}

/// Options of the SCAN family.
pub const ScanOpts = struct {
    /// Only return elements matching this glob-style pattern.
    match: ?[]const u8 = null,
    /// A hint of how many elements to look at per call, at least 1.
    count: ?usize = null,
};

/// Write a SCAN-family command `name`: the key (except for SCAN), the
/// cursor and the options.
pub fn writeScan(writer: *Writer, name: []const u8, key: ?[]const u8, cursor: u64, opts: ScanOpts) Request.Error!void {
    const count = 2 + @as(usize, @intFromBool(key != null)) + @as(usize, if (opts.match != null) 2 else 0) + @as(usize, if (opts.count != null) 2 else 0);
    var req: Request = try .begin(writer, count);
    try req.arg(name);
    if (key) |k| try req.arg(k);
    try req.int(cursor);
    if (opts.match) |pattern| try req.args(&.{ "MATCH", pattern });
    if (opts.count) |n| {
        try req.arg("COUNT");
        try req.int(n);
    }
    try req.end();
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

/// A key and a value, copied one after the other into `buf`, or null for
/// nil. If they don't fit together, returns `error.ValueTooLarge`.
pub fn readKeyValueBuf(reply: *Reply, buf: []u8) Reply.Error!?KeyValue {
    const len = try reply.readArray() orelse return null;
    if (len != 2) return error.UnexpectedType;
    const key = try reply.readStringBuf(buf) orelse return error.UnexpectedType;
    const value = try reply.readStringBuf(buf[key.len..]) orelse return error.UnexpectedType;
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

test "a wrong argument count is an error" {
    var buf: [64]u8 = undefined;
    var writer: Writer = .fixed(&buf);
    var req: Request = try .begin(&writer, 1);
    try req.arg("PING");
    try std.testing.expectError(error.WrongArgumentCount, req.arg("extra"));
    req = try .begin(&writer, 2);
    try req.arg("PING");
    try std.testing.expectError(error.WrongArgumentCount, req.end());
}

/// Check that `writeFn(writer, args...)` writes the command `expected`.
fn expectCommand(expected: []const []const u8, comptime writeFn: anytype, args: anytype) !void {
    var expected_buf: [256]u8 = undefined;
    var expected_writer: Writer = .fixed(&expected_buf);
    try writeCommand(&expected_writer, expected);
    var actual_buf: [256]u8 = undefined;
    var actual_writer: Writer = .fixed(&actual_buf);
    try @call(.auto, writeFn, .{&actual_writer} ++ args);
    try std.testing.expectEqualStrings(expected_writer.buffered(), actual_writer.buffered());
}

test "writeSet" {
    const no: []const []const u8 = &.{};
    try expectCommand(&.{ "SET", "k", "v" }, writeSet, .{ "k", "v", Expiry.none, no });
    try expectCommand(&.{ "SET", "k", "v", "KEEPTTL", "NX" }, writeSet, .{ "k", "v", Expiry.keep_ttl, &.{"NX"} });
    try expectCommand(&.{ "SET", "k", "v", "EX", "60" }, writeSet, .{ "k", "v", Expiry{ .in = .fromSeconds(60) }, no });
    try expectCommand(&.{ "SET", "k", "v", "PX", "1500" }, writeSet, .{ "k", "v", Expiry{ .in = .fromMilliseconds(1500) }, no });
    try expectCommand(&.{ "SET", "k", "v", "PX", "1" }, writeSet, .{ "k", "v", Expiry{ .in = .fromNanoseconds(1) }, no });
    try expectCommand(&.{ "SET", "k", "v", "PX", "-1" }, writeSet, .{ "k", "v", Expiry{ .in = .fromNanoseconds(-1_500_000) }, no });
    try expectCommand(&.{ "SET", "k", "v", "EXAT", "1700000000" }, writeSet, .{ "k", "v", Expiry{ .at = .fromNanoseconds(1_700_000_000 * std.time.ns_per_s) }, no });
    try expectCommand(&.{ "SET", "k", "v", "PXAT", "1" }, writeSet, .{ "k", "v", Expiry{ .at = .zero }, no });
    try expectCommand(&.{ "SET", "k", "v", "PXAT", "1" }, writeSet, .{ "k", "v", Expiry{ .at = .fromNanoseconds(-1_500_000) }, no });
    try expectCommand(
        &.{ "SET", "k", "v", "PXAT", "39614081257132168796772", "XX", "GET" },
        writeSet,
        .{ "k", "v", Expiry{ .at = .fromNanoseconds(std.math.maxInt(i96)) }, &.{ "XX", "GET" } },
    );
}

test "writeExpire and writeExpireat" {
    try expectCommand(&.{ "EXPIRE", "k", "60" }, writeExpire, .{ "k", std.Io.Duration.fromSeconds(60) });
    try expectCommand(&.{ "PEXPIRE", "k", "1500" }, writeExpire, .{ "k", std.Io.Duration.fromMilliseconds(1500) });
    try expectCommand(&.{ "EXPIRE", "k", "0" }, writeExpire, .{ "k", std.Io.Duration.zero });
    try expectCommand(&.{ "PEXPIRE", "k", "1" }, writeExpire, .{ "k", std.Io.Duration.fromNanoseconds(1) });
    try expectCommand(&.{ "PEXPIRE", "k", "0" }, writeExpire, .{ "k", std.Io.Duration.fromNanoseconds(-1) });
    try expectCommand(&.{ "PEXPIREAT", "k", "1700000000500" }, writeExpireat, .{ "k", std.Io.Timestamp.fromNanoseconds(1_700_000_000_500 * std.time.ns_per_ms) });
    try expectCommand(&.{ "EXPIREAT", "k", "1700000000" }, writeExpireat, .{ "k", std.Io.Timestamp.fromNanoseconds(1_700_000_000 * std.time.ns_per_s) });
    try expectCommand(&.{ "PEXPIREAT", "k", "1" }, writeExpireat, .{ "k", std.Io.Timestamp.zero });
}

test "readTtl and readExpireTime" {
    var reader: std.Io.Reader = .fixed(":-2\r\n:-1\r\n:1500\r\n:-3\r\n:-2\r\n:-1\r\n:1700000000123\r\n:-3\r\n");
    var reply: Reply = .init(&reader);
    try std.testing.expectEqual(Ttl.missing, try readTtl(&reply));
    reply = .init(&reader);
    try std.testing.expectEqual(Ttl.persistent, try readTtl(&reply));
    reply = .init(&reader);
    try std.testing.expectEqual(Ttl{ .in = .fromMilliseconds(1500) }, try readTtl(&reply));
    reply = .init(&reader);
    try std.testing.expectError(error.UnexpectedType, readTtl(&reply));
    reply = .init(&reader);
    try std.testing.expectEqual(ExpireTime.missing, try readExpireTime(&reply));
    reply = .init(&reader);
    try std.testing.expectEqual(ExpireTime.persistent, try readExpireTime(&reply));
    reply = .init(&reader);
    try std.testing.expectEqual(ExpireTime{ .at = .fromNanoseconds(1_700_000_000_123 * std.time.ns_per_ms) }, try readExpireTime(&reply));
    reply = .init(&reader);
    try std.testing.expectError(error.UnexpectedType, readExpireTime(&reply));
}

test "writeScan" {
    try expectCommand(&.{ "SCAN", "0" }, writeScan, .{ "SCAN", null, 0, ScanOpts{} });
    try expectCommand(
        &.{ "HSCAN", "k", "18446744073709551615", "MATCH", "a*", "COUNT", "100" },
        writeScan,
        .{ "HSCAN", "k", std.math.maxInt(u64), ScanOpts{ .match = "a*", .count = 100 } },
    );
}

test "writeGetex" {
    try expectCommand(&.{ "GETEX", "k", "PERSIST" }, writeGetex, .{ "k", Expiry.none });
    try expectCommand(&.{ "GETEX", "k" }, writeGetex, .{ "k", Expiry.keep_ttl });
    try expectCommand(&.{ "GETEX", "k", "PX", "1500" }, writeGetex, .{ "k", Expiry{ .in = .fromMilliseconds(1500) } });
    try expectCommand(&.{ "GETEX", "k", "PXAT", "1" }, writeGetex, .{ "k", Expiry{ .at = .zero } });
}

test "writers of commands with lists" {
    try expectCommand(&.{ "LPUSH", "k", "a", "b" }, writeKeyCommand, .{ "LPUSH", "k", &.{ "a", "b" } });
    try expectCommand(&.{ "MSET", "a", "1", "b", "2" }, writePairs, .{ "MSET", &[_]KeyValue{ .{ .key = "a", .value = "1" }, .{ .key = "b", .value = "2" } } });
    try expectCommand(&.{ "HSET", "h", "f", "v" }, writeHset, .{ "h", &[_]FieldValue{.{ .field = "f", .value = "v" }} });
    try expectCommand(&.{ "ZADD", "z", "1.5e0", "m" }, writeZadd, .{ "z", &[_]MemberScore{.{ .member = "m", .score = 1.5 }} });
    try expectCommand(&.{ "BLPOP", "a", "b", "0" }, writeBlockingPop, .{ "BLPOP", &.{ "a", "b" }, null });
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

test "readKeyValueBuf" {
    var reader: std.Io.Reader = .fixed("*2\r\n$4\r\nlist\r\n$1\r\nx\r\n*-1\r\n*2\r\n$4\r\nlist\r\n$2\r\nxy\r\n*2\r\n$4\r\nlist\r\n$1\r\nz\r\n:7\r\n");
    var buf: [6]u8 = undefined;
    var reply = Reply.init(&reader);
    const kv = (try readKeyValueBuf(&reply, &buf)).?;
    try std.testing.expectEqualStrings("list", kv.key);
    try std.testing.expectEqualStrings("x", kv.value);
    try reply.finish();

    reply = Reply.init(&reader);
    try std.testing.expectEqual(null, try readKeyValueBuf(&reply, &buf));

    // The key fits, but not the value after it.
    reply = Reply.init(&reader);
    try std.testing.expectError(error.ValueTooLarge, readKeyValueBuf(&reply, buf[0..5]));
    try reply.finish();

    // Not even the key fits.
    reply = Reply.init(&reader);
    try std.testing.expectError(error.ValueTooLarge, readKeyValueBuf(&reply, buf[0..3]));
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
