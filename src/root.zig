const std = @import("std");
const Allocator = std.mem.Allocator;

pub const Client = @import("Client.zig");
pub const Connection = @import("Connection.zig");
pub const Pipeline = @import("Pipeline.zig");
pub const Reply = @import("Reply.zig");

pub const TlsContext = Connection.TlsContext;

/// A timeout that waits forever; see `Client.no_timeout`.
pub const no_timeout = Client.no_timeout;

/// The TLS library, ztls. `tls.enabled` tells whether redis.zig was built
/// with TLS.
pub const tls = @import("ztls");

// Re-export types
pub const Expiry = Connection.Expiry;
pub const Ttl = Connection.Ttl;
pub const ExpireTime = Connection.ExpireTime;
pub const Error = Connection.Error;
pub const ServerError = Reply.ServerError;
pub const FieldValue = Connection.FieldValue;
pub const MemberScore = Connection.MemberScore;
pub const Value = @import("protocol.zig").Value;
pub const Borrowed = @import("borrowed.zig").Borrowed;
pub const BorrowedString = @import("borrowed.zig").BorrowedString;
pub const BorrowedKeyValue = @import("borrowed.zig").BorrowedKeyValue;
pub const KeyValue = @import("protocol.zig").KeyValue;
pub const KeyType = @import("protocol.zig").KeyType;
pub const Iterator = @import("iterator.zig").Iterator;
pub const StringIterator = @import("iterator.zig").StringIterator;
pub const NullableStringIterator = @import("iterator.zig").NullableStringIterator;
pub const FieldValueIterator = @import("iterator.zig").FieldValueIterator;
pub const MemberScoreIterator = @import("iterator.zig").MemberScoreIterator;
pub const ScanPage = @import("iterator.zig").ScanPage;
pub const StringScanPage = @import("iterator.zig").StringScanPage;
pub const FieldValueScanPage = @import("iterator.zig").FieldValueScanPage;
pub const MemberScoreScanPage = @import("iterator.zig").MemberScoreScanPage;
pub const ScanOpts = Connection.ScanOpts;
pub const ListEnd = Connection.ListEnd;
pub const InsertPosition = Connection.InsertPosition;
pub const CopyOpts = Connection.CopyOpts;

/// Connect to a single Redis server with default options.
pub fn connect(gpa: Allocator, io: std.Io, server: []const u8) !Client {
    return Client.init(gpa, io, server, .{});
}

test {
    // Compile every public declaration, including wrappers no test calls.
    std.testing.refAllDecls(Client);
    std.testing.refAllDecls(Connection);
    std.testing.refAllDecls(Pipeline);
    std.testing.refAllDecls(Reply);
    _ = Client;
    _ = Connection;
    _ = Pipeline;
    _ = Reply;
    _ = @import("protocol.zig");
    _ = @import("iterator.zig");
    _ = @import("borrowed.zig");
    _ = @import("stream.zig");
    _ = @import("resource_pool.zig");
    _ = @import("testing.zig");
}
