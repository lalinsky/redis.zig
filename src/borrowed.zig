//! Replies borrowed from the connection's read buffer, returned by commands
//! such as GET or BLPOP.
//!
//! A borrowed reply holds the connection until `deinit`, so its value stays
//! valid until then without being copied.

const std = @import("std");
const Reply = @import("Reply.zig");
const protocol = @import("protocol.zig");

/// A reply read with `readFn` into a `T` borrowed from the read buffer.
pub fn Borrowed(comptime T: type, comptime readFn: fn (*Reply) Reply.Error!T) type {
    return struct {
        reply: Reply,
        /// The value, borrowed until `deinit`.
        value: T,

        const Self = @This();

        /// Read the value in `reply`. On an error, `reply` is closed. A value
        /// that doesn't fit in the read buffer is `error.ValueTooLarge`.
        pub fn init(reply: Reply) !Self {
            var r = reply;
            errdefer r.deinit();
            const value = try readFn(&r);
            return .{ .reply = r, .value = value };
        }

        /// Give the connection back. The value is invalid after this.
        pub fn deinit(self: *Self) void {
            self.reply.deinit();
            self.* = undefined;
        }
    };
}

/// A string, null for a missing key or field (GET, HGET, LPOP).
pub const BorrowedString = Borrowed(?[]const u8, protocol.readBulk);

/// A key and a value, null on timeout (BLPOP, BRPOP).
pub const BorrowedKeyValue = Borrowed(?protocol.KeyValue, protocol.readKeyValue);

test "borrow a string" {
    var reader: std.Io.Reader = .fixed("$5\r\nhello\r\n$-1\r\n+QUEUED\r\n:7\r\n");

    var value: BorrowedString = try .init(.init(&reader));
    try std.testing.expectEqualStrings("hello", value.value.?);
    value.deinit();

    var missing: BorrowedString = try .init(.init(&reader));
    try std.testing.expectEqual(null, missing.value);
    missing.deinit();

    try std.testing.expectError(error.UnexpectedType, BorrowedString.init(.init(&reader)));
    var next_reply: Reply = .init(&reader);
    try std.testing.expectEqual(7, try next_reply.readInteger());
}

test "a string that doesn't fit is skipped" {
    var buffer: [8]u8 = undefined;
    var source: std.testing.Reader = .init(&buffer, &.{
        .{ .buffer = "$10\r\n0123456789\r\n:7\r\n" },
    });
    try std.testing.expectError(error.ValueTooLarge, BorrowedString.init(.init(&source.interface)));
    var next_reply: Reply = .init(&source.interface);
    try std.testing.expectEqual(7, try next_reply.readInteger());
}
