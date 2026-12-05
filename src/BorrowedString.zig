//! A string reply borrowed from the connection's read buffer, returned by
//! commands such as GET or HGET.
//!
//! It holds the connection until `deinit`, so the value stays valid until
//! then without being copied.

const std = @import("std");
const Reply = @import("Reply.zig");
const protocol = @import("protocol.zig");

const BorrowedString = @This();

reply: Reply,
/// The string, or null for a missing key or field.
value: ?[]const u8,

/// Read the string reply in `reply`. On an error, `reply` is closed. A
/// string that doesn't fit in the read buffer is `error.ValueTooLarge`.
pub fn init(reply: Reply) !BorrowedString {
    var r = reply;
    errdefer r.deinit();
    const value = try protocol.readBulk(&r);
    return .{ .reply = r, .value = value };
}

/// Give the connection back. The value is invalid after this.
pub fn deinit(self: *BorrowedString) void {
    self.reply.deinit();
    self.* = undefined;
}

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
