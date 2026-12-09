//! A cursor over one RESP reply, read straight from the connection.
//!
//! A reply is a tree: arrays contain values, which can be arrays again. The
//! cursor reads it value by value. Strings are borrowed from the connection's
//! read buffer and stay valid until the next call on the cursor, including
//! `peekKind`, which may have to refill the buffer. A borrowed string can be
//! at most as long as the read buffer. Use `readStringAlloc` or
//! `readStringBuf` for values that may be longer, or that need to be kept.
//!
//! The cursor counts the values it hasn't read yet. `finish` (called by
//! `deinit`) skips them, so the caller can stop reading at any point and the
//! connection stays in step with the server.
//!
//! Errors that leave the cursor in step with the reply (a Redis error, an
//! unexpected type, out of memory) consume the value that caused them.
//! Reading can continue with the next value. `error.ValueTooLarge` consumes
//! nothing, so the value can still be read with `readStringAlloc`.
//! `error.EndOfReply` changes nothing either. Any other error breaks the
//! connection.

const std = @import("std");
const Allocator = std.mem.Allocator;
const Connection = @import("Connection.zig");
const Pool = @import("Client.zig").Pool;
const Value = @import("protocol.zig").Value;
const stream_io = @import("stream.zig");
const ztls = @import("ztls");

const Reply = @This();

reader: *std.Io.Reader,
/// Values not read yet. A reply is one value; an array header of `n`
/// elements replaces one value with `n`.
remaining: usize = 1,
/// Bytes of the last bulk string body still to be discarded, followed by
/// its CRLF terminator. Reading the terminator is postponed so a borrowed
/// body stays valid until the next read.
pending: ?usize = null,
/// Set when an error left the reply in an unknown state.
broken: bool = false,
/// The message of the error reply read last; see `lastError`.
last_error: ?[]const u8 = null,
conn: ?*Connection = null,
pool: ?*Pool = null,

/// The error for an error reply, by the code its message starts with. The
/// message itself is in `lastError`, `peekError` or a pipeline's `.err`.
pub const ServerError = error{
    /// Any other error reply, such as a generic `ERR`.
    RedisError,
    /// WRONGTYPE: the key holds another kind of value, such as a list for
    /// a string command.
    WrongType,
    /// OOM: the server reached `maxmemory` and refuses commands that would
    /// use more.
    ServerOutOfMemory,
    /// READONLY: the server is a replica, which can't run writes, such as a
    /// primary demoted by a failover.
    ReadOnlyReplica,
    /// MISCONF: saving to disk is failing, and the server refuses writes
    /// until it works again.
    WritesDisabled,
    /// NOREPLICAS: fewer replicas are connected than `min-replicas-to-write`
    /// asks for.
    NotEnoughReplicas,
    /// NOAUTH: the server has a password, and the connection didn't send it.
    AuthenticationRequired,
    /// WRONGPASS: the username or password is wrong.
    AuthenticationFailed,
    /// NOPERM: the ACL user isn't allowed to run the command, or to use the
    /// key or channel.
    NoPermission,
    /// The server can't run commands for now: LOADING (loading its data),
    /// BUSY (running a long script or function), MASTERDOWN (a replica that
    /// lost its primary), TRYAGAIN or CLUSTERDOWN. `Client` retries all but
    /// BUSY before returning it, since a script may run for a long time.
    ServerBusy,
    /// UNBLOCKED: a blocking command, such as BLPOP, was ended because the
    /// server became a replica in a failover, by CLIENT UNBLOCK ... ERROR,
    /// or because the key it waited on changed type or was deleted.
    Unblocked,
    /// DENIED: the server is in protected mode, and takes commands only
    /// from its own machine until it has a password, or `protected-mode` or
    /// `bind` is changed. The server closes the connection after it.
    ProtectedMode,
};

/// The error for an error reply with `message`, such as
/// `WRONGTYPE Operation against a key holding the wrong kind of value`.
/// Pipeline results carry the message, and this tells what kind of error it
/// is.
pub fn errorFromMessage(message: []const u8) ServerError {
    const code = message[0 .. std.mem.indexOfScalar(u8, message, ' ') orelse message.len];
    const codes = [_]struct { []const u8, ServerError }{
        .{ "WRONGTYPE", error.WrongType },
        .{ "OOM", error.ServerOutOfMemory },
        .{ "READONLY", error.ReadOnlyReplica },
        .{ "MISCONF", error.WritesDisabled },
        .{ "NOREPLICAS", error.NotEnoughReplicas },
        .{ "NOAUTH", error.AuthenticationRequired },
        .{ "WRONGPASS", error.AuthenticationFailed },
        .{ "NOPERM", error.NoPermission },
        .{ "LOADING", error.ServerBusy },
        .{ "BUSY", error.ServerBusy },
        .{ "MASTERDOWN", error.ServerBusy },
        .{ "TRYAGAIN", error.ServerBusy },
        .{ "CLUSTERDOWN", error.ServerBusy },
        .{ "UNBLOCKED", error.Unblocked },
        .{ "DENIED", error.ProtectedMode },
    };
    for (codes) |entry| {
        if (std.mem.eql(u8, code, entry[0])) return entry[1];
    }
    return error.RedisError;
}

pub const Error = ServerError || error{
    ProtocolError,
    UnexpectedType,
    InvalidCharacter,
    Overflow,
    /// The next string is longer than the read buffer (`readString`) or the
    /// caller's buffer (`readStringBuf`). It is left unread.
    ValueTooLarge,
    /// All values of the reply were read.
    EndOfReply,
} || std.Io.Reader.Error || std.Io.Reader.DelimiterError || stream_io.Reader.Error || ztls.Connection.Reader.Error;

/// The type of the next value.
pub const Kind = enum { simple_string, err, integer, bulk_string, array };

/// The header of one value. A bulk string's body is left to be read.
const Header = union(enum) {
    simple_string: []const u8,
    err: []const u8,
    integer: i64,
    bulk_string: usize,
    nil_string,
    array: usize,
    nil_array,
};

pub fn init(reader: *std.Io.Reader) Reply {
    return .{ .reader = reader };
}

/// Skip the unread part of the reply and give the connection back.
///
/// If the reply couldn't be read to its end, the connection is marked
/// broken. For a reply from `Client.query`, the connection returns to the
/// pool, or is closed if it's broken. If the task is
/// canceled while the rest is skipped, the cancelation is re-armed, so the
/// caller still sees `error.Canceled` at its next cancelation point.
pub fn deinit(self: *Reply) void {
    self.finish() catch |err| {
        // deinit can't return the error. A cancelation is reported only
        // once, so re-arm it for the caller's next cancelation point.
        if (err == error.Canceled) {
            if (self.conn) |conn| conn.io.recancel();
        }
    };
    if (self.conn) |conn| {
        conn.reply_open = false;
        if (self.broken) conn.broken = true;
        if (self.pool) |pool| {
            if (conn.broken) pool.discard(conn) else pool.release(conn);
        }
    }
    self.* = undefined;
}

/// Read and discard the rest of the reply.
pub fn finish(self: *Reply) Error!void {
    if (self.broken) return error.ProtocolError;
    while (self.remaining > 0) _ = self.readHeader() catch |err| return self.fail(err);
    self.settle() catch |err| return self.fail(err);
}

/// True when every value of the reply was read.
pub fn done(self: *const Reply) bool {
    return self.remaining == 0;
}

/// Return the type of the next value without consuming it. A nil bulk
/// string is `.bulk_string` and a nil array is `.array`.
///
/// This may refill the read buffer, so it invalidates borrowed strings like
/// any other call on the cursor.
pub fn peekKind(self: *Reply) Error!Kind {
    self.last_error = null;
    if (self.broken) return error.ProtocolError;
    if (self.remaining == 0) return error.EndOfReply;
    self.settle() catch |err| return self.fail(err);
    const byte = self.reader.peekByte() catch |err| return self.fail(err);
    return switch (byte) {
        '+' => .simple_string,
        '-' => .err,
        ':' => .integer,
        '$' => .bulk_string,
        '*' => .array,
        else => self.fail(error.ProtocolError),
    };
}

/// The message of the next value if it's an error reply, such as
/// `ERR unknown command 'X'`, or null if it isn't one. Nothing is consumed,
/// so the value can still be read. The message is valid until the next call
/// on the cursor.
pub fn peekError(self: *Reply) Error!?[]const u8 {
    if (try self.peekKind() != .err) return null;
    const line = self.reader.peekDelimiterInclusive('\n') catch |err| return self.fail(err);
    if (line.len < 3 or line[line.len - 2] != '\r') return self.fail(error.ProtocolError);
    return line[1 .. line.len - 2];
}

/// The message of the error reply the last call returned as an error (see
/// `ServerError`), such as `readInteger` or `readString`, or null after
/// any other call. It's valid until the next call on the cursor. Pair reads
/// (`readStringPair`) and `readValue` don't set it; use `peekError` to see
/// an error before reading it.
pub fn lastError(self: *const Reply) ?[]const u8 {
    return self.last_error;
}

/// Read the header of an array and return the number of items that
/// follow, or null for a nil array. Read the items one by one after it.
pub fn readArray(self: *Reply) Error!?usize {
    return switch (try self.nextHeader()) {
        .array => |len| len,
        .nil_array => null,
        .err => |message| self.redisError(message),
        else => |header| self.unexpected(header),
    };
}

/// Read a string, borrowed until the next call on the cursor. Returns null
/// for nil.
///
/// A string longer than the read buffer can't be borrowed. It returns
/// `error.ValueTooLarge` and stays unread, so it can be read with
/// `readStringAlloc` instead, or skipped.
pub fn readString(self: *Reply) Error!?[]const u8 {
    try self.checkFits(self.reader.buffer.len);
    return switch (try self.nextHeader()) {
        .bulk_string => |len| try self.borrowBody(len),
        .simple_string => |s| s,
        .nil_string => null,
        .err => |message| self.redisError(message),
        else => |header| self.unexpected(header),
    };
}

/// Read two strings, both borrowed until the next call on the cursor, such
/// as a field and its value. Neither may be nil.
///
/// Both strings, with their headers, have to fit in the read buffer
/// together. If they don't, this returns `error.ValueTooLarge` and leaves
/// both unread, so they can be read with `readStringAlloc` instead. After
/// any other error that leaves the cursor in step, both are consumed.
pub fn readStringPair(self: *Reply) Error![2][]const u8 {
    // Skipping the rest of the pair may move the message.
    errdefer self.last_error = null;
    try self.checkPairFits();
    const first = self.readString() catch |err| return self.pairFailed(Error, err);
    const a = first orelse return self.pairFailed(Error, error.UnexpectedType);
    const b = try self.readString() orelse return error.UnexpectedType;
    return .{ a, b };
}

/// Read two strings into memory from `allocator`, such as a field and its
/// value. Neither may be nil. After an error that leaves the cursor in step,
/// both are consumed.
pub fn readStringPairAlloc(self: *Reply, allocator: Allocator) (Error || error{OutOfMemory})![2][]u8 {
    // Skipping the rest of the pair may move the message.
    errdefer self.last_error = null;
    const E = Error || error{OutOfMemory};
    const first = self.readStringAlloc(allocator) catch |err| return self.pairFailed(E, err);
    const a = first orelse return self.pairFailed(E, error.UnexpectedType);
    errdefer allocator.free(a);
    const b = try self.readStringAlloc(allocator) orelse return error.UnexpectedType;
    return .{ a, b };
}

/// After the first string of a pair failed, skip the second one too, so the
/// next pair starts at the right place.
fn pairFailed(self: *Reply, comptime E: type, err: E) E {
    // ValueTooLarge consumed nothing, so there is nothing to skip.
    if (err == error.ValueTooLarge) return err;
    if (!self.broken and self.remaining > 0) try self.skipValue();
    return err;
}

/// Read a string into `buf` and return the part of `buf` it fills. Returns
/// null for nil.
///
/// A string longer than `buf` returns `error.ValueTooLarge` and stays
/// unread, so it can be read with `readStringAlloc` instead, or skipped.
pub fn readStringBuf(self: *Reply, buf: []u8) Error!?[]u8 {
    try self.checkFits(buf.len);
    return switch (try self.nextHeader()) {
        .bulk_string => |len| {
            self.reader.readSliceAll(buf[0..len]) catch |err| return self.fail(err);
            self.pending = 0;
            self.settle() catch |err| return self.fail(err);
            return buf[0..len];
        },
        .simple_string => |s| {
            @memcpy(buf[0..s.len], s);
            return buf[0..s.len];
        },
        .nil_string => null,
        .err => |message| self.redisError(message),
        else => |header| self.unexpected(header),
    };
}

/// Read a string into memory from `allocator`. Returns null for nil. The
/// value can be longer than the read buffer.
pub fn readStringAlloc(self: *Reply, allocator: Allocator) (Error || error{OutOfMemory})!?[]u8 {
    return switch (try self.nextHeader()) {
        .simple_string => |s| try allocator.dupe(u8, s),
        .bulk_string => |len| {
            const buf = try allocator.alloc(u8, len);
            errdefer allocator.free(buf);
            self.reader.readSliceAll(buf) catch |err| return self.fail(err);
            self.pending = 0;
            self.settle() catch |err| return self.fail(err);
            return buf;
        },
        .nil_string => null,
        .err => |message| self.redisError(message),
        else => |header| self.unexpected(header),
    };
}

/// Read an integer.
pub fn readInteger(self: *Reply) Error!i64 {
    return switch (try self.nextHeader()) {
        .integer => |n| n,
        .err => |message| self.redisError(message),
        else => |header| self.unexpected(header),
    };
}

/// Read a status reply such as "OK", borrowed until the next read.
pub fn readStatus(self: *Reply) Error![]const u8 {
    return switch (try self.nextHeader()) {
        .simple_string => |s| s,
        .err => |message| self.redisError(message),
        else => |header| self.unexpected(header),
    };
}

/// Return the error for an error reply, keeping its message for
/// `lastError`.
fn redisError(self: *Reply, message: []const u8) Error {
    self.last_error = message;
    return errorFromMessage(message);
}

/// Skip the rest of a value of the wrong type, so the error consumes the
/// whole value: the elements of an array, the body of a bulk string.
fn unexpected(self: *Reply, header: Header) Error {
    switch (header) {
        .array => |n| try self.skipTo(self.remaining - n),
        else => {},
    }
    return error.UnexpectedType;
}

/// Skip one value, including all items of an array.
pub fn skipValue(self: *Reply) Error!void {
    self.last_error = null;
    if (self.remaining == 0) return error.EndOfReply;
    try self.skipTo(self.remaining - 1);
}

/// Read headers until only `target` values remain.
fn skipTo(self: *Reply, target: usize) Error!void {
    while (self.remaining > target) _ = try self.nextHeader();
    self.settle() catch |err| return self.fail(err);
}

/// Read one value, including all elements of an array, into memory from
/// `allocator`. Free it with `Value.deinit`.
///
/// If reading fails with an error that leaves the cursor in step, the rest
/// of the value is skipped.
pub fn readValue(self: *Reply, allocator: Allocator) (Error || error{OutOfMemory})!Value {
    if (self.remaining == 0) return error.EndOfReply;
    const target = self.remaining - 1;
    return self.readValueInner(allocator) catch |err| {
        if (!self.broken) try self.skipTo(target);
        return err;
    };
}

fn readValueInner(self: *Reply, allocator: Allocator) (Error || error{OutOfMemory})!Value {
    switch (try self.peekKind()) {
        .simple_string => return .{ .simple_string = try allocator.dupe(u8, try self.readStatus()) },
        .err => return .{ .err = try allocator.dupe(u8, (try self.nextHeader()).err) },
        .integer => return .{ .integer = try self.readInteger() },
        .bulk_string => return .{ .bulk_string = try self.readStringAlloc(allocator) },
        .array => {
            const len = try self.readArray() orelse return .{ .array = &.{} };
            const items = try allocator.alloc(Value, len);
            var count: usize = 0;
            errdefer {
                for (items[0..count]) |item| item.deinit(allocator);
                allocator.free(items);
            }
            for (items) |*item| {
                item.* = try self.readValueInner(allocator);
                count += 1;
            }
            return .{ .array = items };
        },
    }
}

/// Read the next header. A bulk string's body is marked to be discarded,
/// unless the caller reads it.
fn nextHeader(self: *Reply) Error!Header {
    self.last_error = null;
    if (self.broken) return error.ProtocolError;
    if (self.remaining == 0) return error.EndOfReply;
    return self.readHeader() catch |err| self.fail(err);
}

fn readHeader(self: *Reply) Error!Header {
    try self.settle();
    const line = try self.reader.takeDelimiterInclusive('\n');
    if (line.len < 3 or line[line.len - 2] != '\r') return error.ProtocolError;
    const data = line[1 .. line.len - 2];

    const result: Header = switch (line[0]) {
        '+' => .{ .simple_string = data },
        '-' => .{ .err = data },
        ':' => .{ .integer = try std.fmt.parseInt(i64, data, 10) },
        '$' => if (try parseLength(data)) |len| .{ .bulk_string = len } else .nil_string,
        '*' => if (try parseLength(data)) |n| .{ .array = n } else .nil_array,
        else => return error.ProtocolError,
    };

    self.remaining -= 1;
    switch (result) {
        .bulk_string => |len| self.pending = len,
        .array => |n| self.remaining = std.math.add(usize, self.remaining, n) catch return error.ProtocolError,
        else => {},
    }
    return result;
}

/// Parse the length of a bulk string or an array. Returns null for nil (-1).
fn parseLength(data: []const u8) Error!?usize {
    const len = try std.fmt.parseInt(i64, data, 10);
    if (len == -1) return null;
    if (len < 0) return error.ProtocolError;
    return std.math.cast(usize, len) orelse error.Overflow;
}

/// Return the body of the bulk string whose header was just read, without
/// copying it. Its terminator is read later, so the body stays in place.
fn borrowBody(self: *Reply, len: usize) Error![]const u8 {
    std.debug.assert(len <= self.reader.buffer.len); // checked by checkFits
    const body = self.reader.take(len) catch |err| return self.fail(err);
    self.pending = 0;
    return body;
}

/// Return `error.ValueTooLarge`, without consuming anything, if the next
/// value is a string longer than `max`. The header line is only peeked.
fn checkFits(self: *Reply, max: usize) Error!void {
    self.last_error = null;
    if (self.broken) return error.ProtocolError;
    if (self.remaining == 0) return error.EndOfReply;
    self.settle() catch |err| return self.fail(err);
    const line = self.reader.peekDelimiterInclusive('\n') catch |err| return self.fail(err);
    if (line.len < 3 or line[line.len - 2] != '\r') return;
    const len = switch (line[0]) {
        '+' => line.len - 3,
        // A malformed length is reported when the header is read.
        '$' => (parseLength(line[1 .. line.len - 2]) catch return) orelse return,
        else => return,
    };
    if (len > max) return error.ValueTooLarge;
}

/// Return `error.ValueTooLarge`, without consuming anything, if the next two
/// values don't fit in the read buffer together. Otherwise make sure both
/// are buffered, so reading the second can't move the first. Anything
/// malformed is left for the reads to report.
fn checkPairFits(self: *Reply) Error!void {
    self.last_error = null;
    if (self.broken) return error.ProtocolError;
    if (self.remaining < 2) return;
    self.settle() catch |err| return self.fail(err);
    const capacity = self.reader.buffer.len;
    // The end of what was checked so far, counted from the read position.
    var end: usize = 0;
    for (0..2) |_| {
        const line_end = try self.peekLine(end) orelse return error.ValueTooLarge;
        const line = self.reader.buffered()[end..line_end];
        end = line_end;
        if (line.len < 3 or line[line.len - 2] != '\r') return;
        if (line[0] == '$') {
            const len = (parseLength(line[1 .. line.len - 2]) catch return) orelse return;
            if (len > capacity) return error.ValueTooLarge;
            end += len + 2;
        }
        if (end > capacity) return error.ValueTooLarge;
    }
    _ = self.reader.peek(end) catch |err| return self.fail(err);
}

/// Return the end of the line that starts `start` bytes after the read
/// position, filling the buffer as needed, or null if it doesn't fit.
fn peekLine(self: *Reply, start: usize) Error!?usize {
    while (true) {
        const data = self.reader.buffered();
        if (start < data.len) {
            if (std.mem.indexOfScalarPos(u8, data, start, '\n')) |i| return i + 1;
        }
        if (data.len == self.reader.buffer.len) return null;
        self.reader.fillMore() catch |err| return self.fail(err);
    }
}

/// Discard the rest of the last bulk string and check its terminator.
fn settle(self: *Reply) Error!void {
    // Anything that reads on may refill the buffer the message is in.
    self.last_error = null;
    const len = self.pending orelse return;
    try self.reader.discardAll(len);
    const crlf = try self.reader.take(2);
    if (crlf[0] != '\r' or crlf[1] != '\n') return error.ProtocolError;
    self.pending = null;
}

/// Mark the reply as broken and return the error, replacing a generic read
/// failure with the connection's own error.
fn fail(self: *Reply, err: Error) Error {
    self.broken = true;
    if (self.conn) |conn| {
        if (err == error.ReadFailed) {
            if (conn.readError()) |e| return e;
        }
    }
    return err;
}

// --- Tests ---

test "read values borrowed" {
    var reader: std.Io.Reader = .fixed("*5\r\n$5\r\nhello\r\n:42\r\n$-1\r\n+OK\r\n*-1\r\n:7\r\n");
    var reply: Reply = .init(&reader);

    try std.testing.expectEqual(.array, try reply.peekKind());
    try std.testing.expectEqual(5, try reply.readArray());
    try std.testing.expectEqual(.bulk_string, try reply.peekKind());
    try std.testing.expectEqualStrings("hello", (try reply.readString()).?);
    try std.testing.expectEqual(42, try reply.readInteger());
    try std.testing.expectEqual(null, try reply.readString());
    try std.testing.expectEqualStrings("OK", try reply.readStatus());
    try std.testing.expectEqual(null, try reply.readArray());
    try std.testing.expect(reply.done());
    try reply.finish();

    // The next reply starts right after.
    var next_reply: Reply = .init(&reader);
    try std.testing.expectEqual(7, try next_reply.readInteger());
}

test "readValue" {
    var reader: std.Io.Reader = .fixed("*5\r\n+OK\r\n-ERR no\r\n:42\r\n$3\r\nfoo\r\n*2\r\n$-1\r\n*0\r\n");
    var reply: Reply = .init(&reader);

    const value = try reply.readValue(std.testing.allocator);
    defer value.deinit(std.testing.allocator);
    try std.testing.expect(reply.done());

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

test "readString accepts a status reply" {
    var reader: std.Io.Reader = .fixed("*2\r\n+PONG\r\n+OK\r\n");
    var reply: Reply = .init(&reader);

    _ = try reply.readArray();
    try std.testing.expectEqualStrings("PONG", (try reply.readString()).?);
    const owned = (try reply.readStringAlloc(std.testing.allocator)).?;
    defer std.testing.allocator.free(owned);
    try std.testing.expectEqualStrings("OK", owned);
}

test "borrowed values can fill the whole read buffer" {
    const value = "0123456789abcdef";
    var buffer: [value.len]u8 = undefined;
    var source: std.testing.Reader = .init(&buffer, &.{
        .{ .buffer = "*3\r\n$16\r\n" ++ value ++ "\r\n$16\r\n" ++ value ++ "\r\n$17\r\n" ++ value ++ "!\r\n:7\r\n" },
    });
    var reply: Reply = .init(&source.interface);

    try std.testing.expectEqual(3, try reply.readArray());
    try std.testing.expectEqualStrings(value, (try reply.readString()).?);
    try std.testing.expectEqualStrings(value, (try reply.readString()).?);

    // A value longer than the buffer can't be borrowed. It stays unread, so
    // it can be read another way.
    try std.testing.expectError(error.ValueTooLarge, reply.readString());
    try std.testing.expectError(error.ValueTooLarge, reply.readString());
    try std.testing.expect(!reply.broken);
    const owned = (try reply.readStringAlloc(std.testing.allocator)).?;
    defer std.testing.allocator.free(owned);
    try std.testing.expectEqualStrings(value ++ "!", owned);
    try std.testing.expect(reply.done());
    try reply.finish();

    var next_reply: Reply = .init(&source.interface);
    try std.testing.expectEqual(7, try next_reply.readInteger());
}

test "readStringBuf copies into a buffer and leaves values that don't fit" {
    var reader: std.Io.Reader = .fixed("*4\r\n$5\r\nhello\r\n+OK\r\n$-1\r\n$6\r\nworld!\r\n");
    var reply: Reply = .init(&reader);

    var buf: [5]u8 = undefined;
    _ = try reply.readArray();
    try std.testing.expectEqualStrings("hello", (try reply.readStringBuf(&buf)).?);
    try std.testing.expectEqualStrings("OK", (try reply.readStringBuf(&buf)).?);
    try std.testing.expectEqual(null, try reply.readStringBuf(&buf));
    try std.testing.expectError(error.ValueTooLarge, reply.readStringBuf(&buf));
    try std.testing.expect(!reply.broken);
    var big: [6]u8 = undefined;
    try std.testing.expectEqualStrings("world!", (try reply.readStringBuf(&big)).?);
    try std.testing.expect(reply.done());
}

test "readStringBuf leaves a status line that doesn't fit" {
    var reader: std.Io.Reader = .fixed("*3\r\n+TOOLONG\r\n$0\r\n\r\n$1\r\nx\r\n");
    var reply: Reply = .init(&reader);

    var buf: [4]u8 = undefined;
    _ = try reply.readArray();
    try std.testing.expectError(error.ValueTooLarge, reply.readStringBuf(&buf));
    try std.testing.expectEqualStrings("TOOLONG", try reply.readStatus());

    var empty: [0]u8 = .{};
    try std.testing.expectEqualStrings("", (try reply.readStringBuf(&empty)).?);
    try std.testing.expectError(error.ValueTooLarge, reply.readStringBuf(&empty));
    try std.testing.expectEqualStrings("x", (try reply.readStringBuf(&buf)).?);
    try std.testing.expect(reply.done());
}

test "finish skips a value too large to borrow" {
    var buffer: [8]u8 = undefined;
    var source: std.testing.Reader = .init(&buffer, &.{
        .{ .buffer = "*2\r\n$10\r\n0123456789\r\n$1\r\nx\r\n:7\r\n" },
    });
    var reply: Reply = .init(&source.interface);

    _ = try reply.readArray();
    try std.testing.expectError(error.ValueTooLarge, reply.readString());
    try reply.skipValue();
    try std.testing.expectEqualStrings("x", (try reply.readString()).?);
    try reply.finish();

    var next_reply: Reply = .init(&source.interface);
    try std.testing.expectEqual(7, try next_reply.readInteger());
}

test "finish skips what wasn't read" {
    var reader: std.Io.Reader = .fixed("*3\r\n$1\r\na\r\n*2\r\n$1\r\nb\r\n:1\r\n$1\r\nc\r\n:7\r\n");
    var reply: Reply = .init(&reader);

    _ = try reply.readArray();
    try std.testing.expectEqualStrings("a", (try reply.readString()).?);
    _ = try reply.readArray();
    try reply.finish();

    var next_reply: Reply = .init(&reader);
    try std.testing.expectEqual(7, try next_reply.readInteger());
}

test "skip a nested value" {
    var reader: std.Io.Reader = .fixed("*3\r\n*2\r\n:1\r\n$1\r\nx\r\n$1\r\ny\r\n:3\r\n");
    var reply: Reply = .init(&reader);

    _ = try reply.readArray();
    try reply.skipValue();
    try std.testing.expectEqualStrings("y", (try reply.readString()).?);
    try std.testing.expectEqual(3, try reply.readInteger());
    try std.testing.expect(reply.done());
    try std.testing.expectError(error.EndOfReply, reply.readInteger());
}

test "errors that consume the value keep the cursor in step" {
    var reader: std.Io.Reader = .fixed("*5\r\n-ERR x\r\n$3\r\nabc\r\n*2\r\n:2\r\n*1\r\n:3\r\n$3\r\ndef\r\n:1\r\n");
    var reply: Reply = .init(&reader);

    _ = try reply.readArray();
    // An error element, such as a failed command inside MULTI/EXEC.
    try std.testing.expectError(error.RedisError, reply.readInteger());
    try std.testing.expectError(error.UnexpectedType, reply.readInteger());
    // An unexpected array is skipped with all its elements.
    try std.testing.expectError(error.UnexpectedType, reply.readString());
    var failing: std.testing.FailingAllocator = .init(std.testing.allocator, .{ .fail_index = 0 });
    try std.testing.expectError(error.OutOfMemory, reply.readStringAlloc(failing.allocator()));
    try std.testing.expectEqual(1, try reply.readInteger());
    try std.testing.expect(reply.done());
}

test "readValue skips the rest of the value when out of memory" {
    var reader: std.Io.Reader = .fixed("*2\r\n*2\r\n$3\r\nfoo\r\n$3\r\nbar\r\n:1\r\n");
    var reply: Reply = .init(&reader);

    _ = try reply.readArray();
    var failing: std.testing.FailingAllocator = .init(std.testing.allocator, .{ .fail_index = 1 });
    try std.testing.expectError(error.OutOfMemory, reply.readValue(failing.allocator()));
    try std.testing.expectEqual(1, try reply.readInteger());
}

test "a broken terminator breaks the reply" {
    var reader: std.Io.Reader = .fixed("*2\r\n$1\r\nx\r:$1\r\ny\r\n");
    var reply: Reply = .init(&reader);

    _ = try reply.readArray();
    try std.testing.expectEqualStrings("x", (try reply.readString()).?);
    // The terminator is checked when the next value is read.
    try std.testing.expectError(error.ProtocolError, reply.readString());
    try std.testing.expect(reply.broken);
    try std.testing.expectError(error.ProtocolError, reply.finish());
}

test "readStringPair borrows both strings at once" {
    // Each pair is 20 bytes on the wire, exactly the size of the buffer, and
    // the data arrives 7 bytes at a time, so the buffer has to be refilled
    // and moved in the middle of each pair.
    var buffer: [20]u8 = undefined;
    const pair = "$4\r\nname\r\n$4\r\nbob!\r\n";
    var source: std.testing.Reader = .init(&buffer, &.{
        .{ .buffer = "*8\r\n" ++ pair ++ pair ++ pair ++ pair ++ ":7\r\n" },
    });
    source.artificial_limit = .limited(7);
    var reply: Reply = .init(&source.interface);

    try std.testing.expectEqual(8, try reply.readArray());
    for (0..4) |_| {
        const field, const value = try reply.readStringPair();
        try std.testing.expectEqualStrings("name", field);
        try std.testing.expectEqualStrings("bob!", value);
    }
    try std.testing.expect(reply.done());
    try reply.finish();

    var next_reply: Reply = .init(&source.interface);
    try std.testing.expectEqual(7, try next_reply.readInteger());
}

test "readStringPair leaves a pair that doesn't fit" {
    var buffer: [16]u8 = undefined;
    var source: std.testing.Reader = .init(&buffer, &.{
        .{ .buffer = "*4\r\n$3\r\nkey\r\n$9\r\n123456789\r\n$1\r\na\r\n$1\r\nb\r\n" },
    });
    var reply: Reply = .init(&source.interface);

    _ = try reply.readArray();
    // Each string fits on its own, but not both together.
    try std.testing.expectError(error.ValueTooLarge, reply.readStringPair());
    try std.testing.expect(!reply.broken);
    const field = (try reply.readStringAlloc(std.testing.allocator)).?;
    defer std.testing.allocator.free(field);
    const value = (try reply.readStringAlloc(std.testing.allocator)).?;
    defer std.testing.allocator.free(value);
    try std.testing.expectEqualStrings("key", field);
    try std.testing.expectEqualStrings("123456789", value);

    const a, const b = try reply.readStringPair();
    try std.testing.expectEqualStrings("a", a);
    try std.testing.expectEqualStrings("b", b);
    try std.testing.expect(reply.done());
}

test "readStringPair leaves a single value that doesn't fit" {
    var buffer: [8]u8 = undefined;
    var source: std.testing.Reader = .init(&buffer, &.{
        .{ .buffer = "*1\r\n$10\r\n0123456789\r\n" },
    });
    var reply: Reply = .init(&source.interface);

    _ = try reply.readArray();
    try std.testing.expectError(error.ValueTooLarge, reply.readStringPair());
    try std.testing.expect(!reply.done());
    const owned = (try reply.readStringAlloc(std.testing.allocator)).?;
    defer std.testing.allocator.free(owned);
    try std.testing.expectEqualStrings("0123456789", owned);
}

test "readStringPair consumes the whole pair after an error" {
    var reader: std.Io.Reader = .fixed("*8\r\n$-1\r\n$1\r\nx\r\n-ERR no\r\n$1\r\ny\r\n$1\r\nz\r\n:1\r\n$1\r\na\r\n$1\r\nb\r\n");
    var reply: Reply = .init(&reader);

    _ = try reply.readArray();
    try std.testing.expectError(error.UnexpectedType, reply.readStringPair());
    try std.testing.expectError(error.RedisError, reply.readStringPair());
    try std.testing.expectError(error.UnexpectedType, reply.readStringPair());
    const a, const b = try reply.readStringPair();
    try std.testing.expectEqualStrings("a", a);
    try std.testing.expectEqualStrings("b", b);
    try std.testing.expect(reply.done());
}

test "readStringPairAlloc consumes the whole pair after an error" {
    const data = "*6\r\n$-1\r\n$1\r\nx\r\n$3\r\nkey\r\n$5\r\nvalue\r\n$1\r\na\r\n$1\r\nb\r\n";
    var fail_index: usize = 0;
    while (true) : (fail_index += 1) {
        var reader: std.Io.Reader = .fixed(data);
        var failing: std.testing.FailingAllocator = .init(std.testing.allocator, .{ .fail_index = fail_index });
        var reply: Reply = .init(&reader);
        _ = try reply.readArray();
        try std.testing.expectError(error.UnexpectedType, reply.readStringPairAlloc(failing.allocator()));

        // The second pair may fail on either allocation; the third must
        // still be read in step.
        if (reply.readStringPairAlloc(failing.allocator())) |pair| {
            failing.allocator().free(pair[0]);
            failing.allocator().free(pair[1]);
            try std.testing.expect(fail_index >= 2);
            return;
        } else |err| try std.testing.expectEqual(error.OutOfMemory, err);
        const a, const b = try reply.readStringPair();
        try std.testing.expectEqualStrings("a", a);
        try std.testing.expectEqualStrings("b", b);
        try std.testing.expect(reply.done());
    }
}

test "a nil string and a nil array are different types" {
    var reader: std.Io.Reader = .fixed("*2\r\n$-1\r\n*-1\r\n");
    var reply: Reply = .init(&reader);

    _ = try reply.readArray();
    try std.testing.expectError(error.UnexpectedType, reply.readArray());
    try std.testing.expectError(error.UnexpectedType, reply.readString());
    try std.testing.expect(reply.done());
}

test "a length that doesn't fit in usize is an error" {
    var reader: std.Io.Reader = .fixed("$5000000000\r\n");
    var reply: Reply = .init(&reader);

    // On 64-bit targets the length fits, but the value can't be borrowed.
    const expected = if (@sizeOf(usize) >= 8) error.ValueTooLarge else error.Overflow;
    try std.testing.expectError(expected, reply.readString());
}

test "errorFromMessage" {
    const cases = [_]struct { []const u8, ServerError }{
        .{ "WRONGTYPE Operation against a key holding the wrong kind of value", error.WrongType },
        .{ "OOM command not allowed when used memory > 'maxmemory'.", error.ServerOutOfMemory },
        .{ "READONLY You can't write against a read only replica.", error.ReadOnlyReplica },
        .{ "MISCONF Redis is configured to save RDB snapshots, but it's currently unable to persist to disk.", error.WritesDisabled },
        .{ "NOREPLICAS Not enough good replicas to write.", error.NotEnoughReplicas },
        .{ "NOAUTH Authentication required.", error.AuthenticationRequired },
        .{ "WRONGPASS invalid username-password pair or user is disabled.", error.AuthenticationFailed },
        .{ "NOPERM User alice has no permissions to run the 'get' command", error.NoPermission },
        .{ "LOADING Redis is loading the dataset in memory", error.ServerBusy },
        .{ "BUSY Redis is busy running a script. You can only call SCRIPT KILL or SHUTDOWN NOSAVE.", error.ServerBusy },
        .{ "MASTERDOWN Link with MASTER is down and replica-serve-stale-data is set to 'no'.", error.ServerBusy },
        .{ "TRYAGAIN Multiple keys request during rehashing of slot", error.ServerBusy },
        .{ "CLUSTERDOWN The cluster is down", error.ServerBusy },
        .{ "UNBLOCKED client unblocked via CLIENT UNBLOCK", error.Unblocked },
        .{ "DENIED Redis is running in protected mode because protected mode is enabled and no password is set for the default user.", error.ProtectedMode },
        // A code without a message.
        .{ "TRYAGAIN", error.ServerBusy },
        // Generic errors, and codes that only start like known ones.
        .{ "ERR max number of clients reached", error.RedisError },
        .{ "ERR unknown command 'X'", error.RedisError },
        .{ "BUSYGROUP Consumer Group name already exists", error.RedisError },
        .{ "NOSCRIPT No matching script.", error.RedisError },
        .{ "", error.RedisError },
    };
    for (cases) |case| try std.testing.expectEqual(case[1], errorFromMessage(case[0]));
}

test "peekError" {
    var reader: std.Io.Reader = .fixed("-LOADING Redis is loading\r\n:7\r\n");
    var reply = Reply.init(&reader);
    try std.testing.expectEqualStrings("LOADING Redis is loading", (try reply.peekError()).?);
    try std.testing.expectError(error.ServerBusy, reply.readInteger());
    reply = Reply.init(&reader);
    try std.testing.expectEqual(null, try reply.peekError());
    try std.testing.expectEqual(7, try reply.readInteger());
}

test "lastError" {
    var reader: std.Io.Reader = .fixed("*7\r\n-WRONGTYPE wrong kind\r\n:1\r\n*1\r\n-ERR inner\r\n-ERR buf\r\n-ERR alloc\r\n*2\r\n:1\r\n-ERR nested\r\n-ERR last\r\n");
    var reply = Reply.init(&reader);
    _ = try reply.readArray();
    try std.testing.expectEqual(null, reply.lastError());
    try std.testing.expectError(error.WrongType, reply.readInteger());
    try std.testing.expectEqualStrings("WRONGTYPE wrong kind", reply.lastError().?);
    try std.testing.expectEqual(1, try reply.readInteger());
    try std.testing.expectEqual(null, reply.lastError());
    // An error skipped inside a value isn't reported.
    try std.testing.expectError(error.UnexpectedType, reply.readInteger());
    try std.testing.expectEqual(null, reply.lastError());
    var buf: [16]u8 = undefined;
    try std.testing.expectError(error.RedisError, reply.readStringBuf(&buf));
    try std.testing.expectEqualStrings("ERR buf", reply.lastError().?);
    try std.testing.expectEqual(.err, try reply.peekKind());
    try std.testing.expectEqual(null, reply.lastError());
    try std.testing.expectError(error.RedisError, reply.readStringAlloc(std.testing.allocator));
    try std.testing.expectEqualStrings("ERR alloc", reply.lastError().?);
    // readValue returns the error in the value instead.
    const value = try reply.readValue(std.testing.allocator);
    defer value.deinit(std.testing.allocator);
    try std.testing.expectEqual(null, reply.lastError());
    try std.testing.expectError(error.RedisError, reply.readString());
    try std.testing.expectEqualStrings("ERR last", reply.lastError().?);
    // A call that reads nothing clears it too.
    try std.testing.expectError(error.EndOfReply, reply.readString());
    try std.testing.expectEqual(null, reply.lastError());
    try std.testing.expect(reply.done());
}

test "lastError is cleared after a pair read" {
    var reader: std.Io.Reader = .fixed("*4\r\n-ERR first\r\n$1\r\nx\r\n$1\r\nx\r\n-ERR second\r\n");
    var reply = Reply.init(&reader);
    _ = try reply.readArray();
    try std.testing.expectError(error.RedisError, reply.readStringPair());
    try std.testing.expectEqual(null, reply.lastError());
    try std.testing.expectError(error.RedisError, reply.readStringPair());
    try std.testing.expectEqual(null, reply.lastError());
    try std.testing.expect(reply.done());
}

test "lastError after the buffer refills" {
    // The second message moves to the start of the buffer.
    var buffer: [16]u8 = undefined;
    var reader: std.testing.Reader = .init(&buffer, &.{
        .{ .buffer = "*2\r\n-ERR one\r\n" },
        .{ .buffer = "-ERR two\r\n" },
    });
    var reply = Reply.init(&reader.interface);
    _ = try reply.readArray();
    try std.testing.expectError(error.RedisError, reply.readInteger());
    try std.testing.expectEqualStrings("ERR one", reply.lastError().?);
    try std.testing.expectError(error.RedisError, reply.readInteger());
    try std.testing.expectEqualStrings("ERR two", reply.lastError().?);
}
