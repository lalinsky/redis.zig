//! Iterators over the array replies of commands such as HGETALL or MGET.
//!
//! An iterator reads the reply straight from the connection, like `Reply`,
//! and holds the connection until `deinit`, which skips the items that
//! weren't read. `next` returns items borrowed from the read buffer until the
//! next call, and `nextAlloc` copies them into memory from an allocator.

const std = @import("std");
const Allocator = std.mem.Allocator;
const Reply = @import("Reply.zig");
const protocol = @import("protocol.zig");
const FieldValue = protocol.FieldValue;
const MemberScore = protocol.MemberScore;

/// An iterator over the items of an array reply. `Item` is the type `next`
/// returns:
/// - `[]const u8`: strings, none of them nil (HKEYS, HVALS, LRANGE, SMEMBERS, ...)
/// - `?[]const u8`: strings, null for a missing key or field (MGET, HMGET)
/// - `FieldValue`: pairs of field and value (HGETALL)
/// - `MemberScore`: pairs of member and score (ZRANGE ... WITHSCORES)
pub fn Iterator(comptime Item: type) type {
    return struct {
        reply: Reply,

        const Self = @This();
        const is_pair = Item == FieldValue or Item == MemberScore;

        /// The type `nextAlloc` returns: `Item` with the strings owned by
        /// the caller.
        pub const OwnedItem = switch (Item) {
            []const u8 => []u8,
            ?[]const u8 => ?[]u8,
            FieldValue => FieldValue,
            MemberScore => MemberScore,
            else => @compileError("redis: unsupported iterator item " ++ @typeName(Item)),
        };

        /// Read the header of the array in `reply`. A nil array has no
        /// items. On an error, `reply` is closed.
        pub fn init(reply: Reply) !Self {
            var self: Self = .{ .reply = reply };
            errdefer self.reply.deinit();
            const len = try self.reply.readArray() orelse 0;
            if (is_pair and len % 2 != 0) return error.UnexpectedType;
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
            return if (is_pair) values / 2 else values;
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
                MemberScore => {
                    const member, const score = try self.reply.readStringPair();
                    return .{ .member = member, .score = try protocol.parseFloat(score) };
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
                MemberScore => {
                    const member, const score = try self.reply.readStringPairAlloc(allocator);
                    defer allocator.free(score);
                    errdefer allocator.free(member);
                    return .{ .member = member, .score = try protocol.parseFloat(score) };
                },
                else => unreachable,
            }
        }

        /// Read the remaining items into a slice, copied into memory from
        /// `allocator`, which is best an arena: each string is allocated on
        /// its own. On an error, nothing stays allocated, and `deinit` skips
        /// the items not read yet.
        pub fn collectAlloc(self: *Self, allocator: Allocator) (Reply.Error || error{OutOfMemory})![]OwnedItem {
            const items = try allocator.alloc(OwnedItem, self.remaining());
            var done: usize = 0;
            errdefer {
                for (items[0..done]) |item| freeItem(allocator, item);
                allocator.free(items);
            }
            while (done < items.len) : (done += 1) {
                items[done] = (try self.nextAlloc(allocator)).?;
            }
            return items;
        }

        fn freeItem(allocator: Allocator, item: OwnedItem) void {
            switch (Item) {
                []const u8 => allocator.free(item),
                ?[]const u8 => if (item) |s| allocator.free(s),
                FieldValue => {
                    allocator.free(item.field);
                    allocator.free(item.value);
                },
                MemberScore => allocator.free(item.member),
                else => unreachable,
            }
        }
    };
}

/// One page of a SCAN-family reply: the cursor of the next page and an
/// iterator over the elements of this one. Pass `cursor` to the next call;
/// the scan is complete when it's 0. A page may have no elements even if
/// the scan isn't complete, and an element may be returned more than once.
pub fn ScanPage(comptime Item: type) type {
    return struct {
        /// The cursor of the next page, 0 if this is the last one.
        cursor: u64,
        items: Iterator(Item),

        const Self = @This();

        /// Read the cursor and the header of the elements. On an error,
        /// `reply` is closed.
        pub fn init(reply: Reply) !Self {
            var r = reply;
            const cursor = readCursor(&r) catch |err| {
                r.deinit();
                return err;
            };
            return .{ .cursor = cursor, .items = try .init(r) };
        }

        fn readCursor(r: *Reply) Reply.Error!u64 {
            if (try r.readArray() != 2) return error.UnexpectedType;
            const cursor = try r.readString() orelse return error.UnexpectedType;
            return std.fmt.parseInt(u64, cursor, 10);
        }

        /// Skip the elements that weren't read and give the connection back.
        pub fn deinit(self: *Self) void {
            self.items.deinit();
            self.* = undefined;
        }

        /// See `Iterator.remaining`.
        pub fn remaining(self: *const Self) usize {
            return self.items.remaining();
        }

        /// See `Iterator.next`.
        pub fn next(self: *Self) Reply.Error!?Item {
            return self.items.next();
        }

        /// See `Iterator.nextAlloc`.
        pub fn nextAlloc(self: *Self, allocator: Allocator) (Reply.Error || error{OutOfMemory})!?Iterator(Item).OwnedItem {
            return self.items.nextAlloc(allocator);
        }
    };
}

pub const StringIterator = Iterator([]const u8);
pub const NullableStringIterator = Iterator(?[]const u8);
pub const FieldValueIterator = Iterator(FieldValue);
pub const MemberScoreIterator = Iterator(MemberScore);
pub const StringScanPage = ScanPage([]const u8);
pub const FieldValueScanPage = ScanPage(FieldValue);
pub const MemberScoreScanPage = ScanPage(MemberScore);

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

test "iterate over members and scores" {
    var reader: std.Io.Reader = .fixed("*6\r\n$1\r\na\r\n$3\r\n1.5\r\n$1\r\nb\r\n$4\r\n-inf\r\n$1\r\nc\r\n$1\r\nx\r\n");
    var it: MemberScoreIterator = try .init(.init(&reader));
    defer it.deinit();

    try std.testing.expectEqual(3, it.remaining());
    const first = (try it.next()).?;
    try std.testing.expectEqualStrings("a", first.member);
    try std.testing.expectEqual(1.5, first.score);
    const second = (try it.nextAlloc(std.testing.allocator)).?;
    defer std.testing.allocator.free(second.member);
    try std.testing.expectEqualStrings("b", second.member);
    try std.testing.expectEqual(-std.math.inf(f64), second.score);
    try std.testing.expectError(error.InvalidCharacter, it.nextAlloc(std.testing.allocator));
    try std.testing.expectEqual(null, try it.next());
}

test "collect the items" {
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    var reader: std.Io.Reader = .fixed("*3\r\n$1\r\na\r\n$-1\r\n$2\r\nbc\r\n*4\r\n$1\r\na\r\n$1\r\n1\r\n$1\r\nb\r\n$1\r\n2\r\n*0\r\n");
    {
        var it: NullableStringIterator = try .init(.init(&reader));
        defer it.deinit();
        _ = try it.next();
        const items = try it.collectAlloc(arena.allocator());
        try std.testing.expectEqual(2, items.len);
        try std.testing.expectEqual(null, items[0]);
        try std.testing.expectEqualStrings("bc", items[1].?);
    }
    {
        var it: FieldValueIterator = try .init(.init(&reader));
        defer it.deinit();
        const items = try it.collectAlloc(arena.allocator());
        try std.testing.expectEqual(2, items.len);
        try std.testing.expectEqualStrings("b", items[1].field);
        try std.testing.expectEqualStrings("2", items[1].value);
    }
    {
        var it: StringIterator = try .init(.init(&reader));
        defer it.deinit();
        const items = try it.collectAlloc(arena.allocator());
        try std.testing.expectEqual(0, items.len);
    }
}

test "collecting frees everything after an error and stays in step" {
    const data = "*4\r\n$1\r\na\r\n$1\r\n1\r\n$1\r\nb\r\n$1\r\n2\r\n:7\r\n";
    var fail_index: usize = 0;
    while (true) : (fail_index += 1) {
        var reader: std.Io.Reader = .fixed(data);
        var failing: std.testing.FailingAllocator = .init(std.testing.allocator, .{ .fail_index = fail_index });
        var it: FieldValueIterator = try .init(.init(&reader));
        const result = it.collectAlloc(failing.allocator());
        it.deinit();
        // The next reply is read in step either way.
        var next_reply: Reply = .init(&reader);
        try std.testing.expectEqual(7, try next_reply.readInteger());
        const items = result catch |err| {
            try std.testing.expectEqual(error.OutOfMemory, err);
            continue;
        };
        for (items) |item| {
            failing.allocator().free(item.field);
            failing.allocator().free(item.value);
        }
        failing.allocator().free(items);
        break;
    }
    // Every allocation was tried, and failed once, before collecting worked.
    try std.testing.expectEqual(5, fail_index);
}

test "scan page" {
    var reader: std.Io.Reader = .fixed("*2\r\n$2\r\n17\r\n*2\r\n$1\r\na\r\n$1\r\nb\r\n:7\r\n");
    var page: StringScanPage = try .init(.init(&reader));
    try std.testing.expectEqual(17, page.cursor);
    try std.testing.expectEqual(2, page.remaining());
    try std.testing.expectEqualStrings("a", (try page.next()).?);
    page.deinit();
    // deinit skipped the rest of the page.
    var next_reply: Reply = .init(&reader);
    try std.testing.expectEqual(7, try next_reply.readInteger());
}

test "a scan page that isn't [cursor, elements]" {
    var reader: std.Io.Reader = .fixed("*3\r\n$1\r\n0\r\n*0\r\n:1\r\n:7\r\n");
    try std.testing.expectError(error.UnexpectedType, StringScanPage.init(.init(&reader)));
    var next_reply: Reply = .init(&reader);
    try std.testing.expectEqual(7, try next_reply.readInteger());

    const cases = [_]struct { []const u8, anyerror }{
        .{ "*2\r\n$1\r\nx\r\n*0\r\n", error.InvalidCharacter },
        .{ "*2\r\n$-1\r\n*0\r\n", error.UnexpectedType },
        .{ "*-1\r\n", error.UnexpectedType },
        .{ "-ERR nope\r\n", error.RedisError },
        .{ "*2\r\n$1\r\n0\r\n*1\r\n$1\r\nf\r\n", error.UnexpectedType },
    };
    for (cases) |case| {
        const bytes, const expected = case;
        var buf: [64]u8 = undefined;
        reader = .fixed(try std.fmt.bufPrint(&buf, "{s}:7\r\n", .{bytes}));
        try std.testing.expectError(expected, FieldValueScanPage.init(.init(&reader)));
        next_reply = .init(&reader);
        try std.testing.expectEqual(7, try next_reply.readInteger());
    }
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
