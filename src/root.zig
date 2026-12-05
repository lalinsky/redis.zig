const std = @import("std");
const Allocator = std.mem.Allocator;

pub const Client = @import("Client.zig");
pub const Connection = @import("Connection.zig");
pub const Pipeline = @import("Pipeline.zig");
pub const Pool = @import("Pool.zig");
pub const Reply = @import("Reply.zig");

// Re-export types
pub const SetOpts = Connection.SetOpts;
pub const Error = Connection.Error;
pub const FieldValue = Connection.FieldValue;
pub const Value = @import("protocol.zig").Value;
pub const BorrowedString = @import("BorrowedString.zig");
pub const Iterator = @import("iterator.zig").Iterator;
pub const StringIterator = @import("iterator.zig").StringIterator;
pub const NullableStringIterator = @import("iterator.zig").NullableStringIterator;
pub const FieldValueIterator = @import("iterator.zig").FieldValueIterator;

/// Connect to a single Redis server with default options.
pub fn connect(gpa: Allocator, io: std.Io, server: []const u8) !Client {
    return Client.init(gpa, io, server, .{});
}

test {
    _ = Client;
    _ = Connection;
    _ = Pipeline;
    _ = Pool;
    _ = Reply;
    _ = @import("protocol.zig");
    _ = @import("iterator.zig");
    _ = BorrowedString;
    _ = @import("testing.zig");
}
