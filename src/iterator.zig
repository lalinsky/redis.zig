//! Iterators over the array replies of commands such as HGETALL or MGET.
//!
//! An iterator reads the reply straight from the connection, like `Reply`,
//! and holds the connection until `deinit`, which skips the items that
//! weren't read. `next` returns items borrowed from the read buffer until the
//! next call, and `nextAlloc` copies them into memory from an allocator.

const std = @import("std");
const Allocator = std.mem.Allocator;
const Reply = @import("Reply.zig");
const FieldValue = @import("protocol.zig").FieldValue;

/// An iterator over the items of an array reply. `Item` is the type `next`
/// returns:
/// - `[]const u8`: strings, none of them nil (HKEYS, HVALS, LRANGE, SMEMBERS, ...)
/// - `?[]const u8`: strings, null for a missing key or field (MGET, HMGET)
/// - `FieldValue`: pairs of field and value (HGETALL)
pub fn Iterator(comptime Item: type) type {
    return struct {
        reply: Reply,

        const Self = @This();

        /// The type `nextAlloc` returns: `Item` with the strings owned by
        /// the caller.
        pub const OwnedItem = switch (Item) {
            []const u8 => []u8,
            ?[]const u8 => ?[]u8,
            FieldValue => FieldValue,
            else => @compileError("redis: unsupported iterator item " ++ @typeName(Item)),
        };

        /// Read the header of the array in `reply`. A nil array has no
        /// items. On an error, `reply` is closed.
        pub fn init(reply: Reply) !Self {
            var self: Self = .{ .reply = reply };
            errdefer self.reply.deinit();
            const len = try self.reply.readArray() orelse 0;
            if (Item == FieldValue and len % 2 != 0) return error.UnexpectedType;
            return self;
        }

        /// Skip the items that weren't read and give the connection back.
        pub fn deinit(self: *Self) void {
            self.reply.deinit();
            self.* = undefined;
        }

        /// The number of items not read yet.
        pub fn remaining(self: *const Self) usize {
            const values = self.reply.remaining;
            return if (Item == FieldValue) values / 2 else values;
        }

        /// Return the next item, borrowed until the next call, or null after
        /// the last one.
        ///
        /// An item that doesn't fit in the read buffer as encoded on the
        /// wire (for a pair, the field and the value together, with their
        /// headers) returns `error.ValueTooLarge` and stays unread, so it
        /// can be read with `nextAlloc` instead.
        pub fn next(self: *Self) Reply.Error!?Item {
            if (self.reply.done()) return null;
            switch (Item) {
                []const u8 => return try self.reply.readString() orelse error.UnexpectedType,
                ?[]const u8 => return try self.reply.readString(),
                FieldValue => {
                    const field, const value = try self.reply.readStringPair();
                    return .{ .field = field, .value = value };
                },
                else => unreachable,
            }
        }

        /// Return the next item, copied into memory from `allocator`, or
        /// null after the last one. The item can be of any length.
        pub fn nextAlloc(self: *Self, allocator: Allocator) (Reply.Error || error{OutOfMemory})!?OwnedItem {
            if (self.reply.done()) return null;
            switch (Item) {
                []const u8 => return try self.reply.readStringAlloc(allocator) orelse error.UnexpectedType,
                ?[]const u8 => return try self.reply.readStringAlloc(allocator),
                FieldValue => {
                    const field, const value = try self.reply.readStringPairAlloc(allocator);
                    return .{ .field = field, .value = value };
                },
                else => unreachable,
            }
        }
    };
}

pub const StringIterator = Iterator([]const u8);
pub const NullableStringIterator = Iterator(?[]const u8);
pub const FieldValueIterator = Iterator(FieldValue);

test "iterate over strings" {
    var reader: std.Io.Reader = .fixed("*3\r\n$1\r\na\r\n$-1\r\n$2\r\nbc\r\n");
    var it: NullableStringIterator = try .init(.init(&reader));
    defer it.deinit();

    try std.testing.expectEqual(3, it.remaining());
    try std.testing.expectEqualStrings("a", (try it.next()).?.?);
    try std.testing.expectEqual(@as(?[]const u8, null), (try it.next()).?);
    const owned = (try it.nextAlloc(std.testing.allocator)).?.?;
    defer std.testing.allocator.free(owned);
    try std.testing.expectEqualStrings("bc", owned);
    try std.testing.expectEqual(null, try it.next());
}

test "a nil string where none is expected" {
    var reader: std.Io.Reader = .fixed("*2\r\n$-1\r\n$1\r\na\r\n");
    var it: StringIterator = try .init(.init(&reader));
    defer it.deinit();

    try std.testing.expectError(error.UnexpectedType, it.next());
    try std.testing.expectEqualStrings("a", (try it.next()).?);
    try std.testing.expectEqual(null, try it.next());
}

test "iterate over pairs" {
    var reader: std.Io.Reader = .fixed("*4\r\n$1\r\na\r\n$1\r\n1\r\n$1\r\nb\r\n$1\r\n2\r\n");
    var it: FieldValueIterator = try .init(.init(&reader));
    defer it.deinit();

    try std.testing.expectEqual(2, it.remaining());
    const first = (try it.next()).?;
    try std.testing.expectEqualStrings("a", first.field);
    try std.testing.expectEqualStrings("1", first.value);
    const second = (try it.nextAlloc(std.testing.allocator)).?;
    defer std.testing.allocator.free(second.field);
    defer std.testing.allocator.free(second.value);
    try std.testing.expectEqualStrings("b", second.field);
    try std.testing.expectEqualStrings("2", second.value);
    try std.testing.expectEqual(null, try it.next());
}

test "a nil array has no items, an odd one isn't pairs" {
    var reader: std.Io.Reader = .fixed("*-1\r\n");
    var it: StringIterator = try .init(.init(&reader));
    defer it.deinit();
    try std.testing.expectEqual(null, try it.next());

    reader = .fixed("*1\r\n$1\r\na\r\n:7\r\n");
    try std.testing.expectError(error.UnexpectedType, FieldValueIterator.init(.init(&reader)));
    // init closed the reply, which skipped the rest of it.
    var next_reply: Reply = .init(&reader);
    try std.testing.expectEqual(7, try next_reply.readInteger());
}
