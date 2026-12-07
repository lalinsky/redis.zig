const std = @import("std");
const Allocator = std.mem.Allocator;
const Connection = @import("Connection.zig");

const log = std.log.scoped(.redis);

/// A host and a port, formatted as `host:port`, with an IPv6 address in
/// brackets.
pub const Server = struct {
    host: []const u8,
    port: u16,

    pub fn format(self: Server, writer: *std.Io.Writer) std.Io.Writer.Error!void {
        if (std.mem.indexOfScalar(u8, self.host, ':') != null) {
            try writer.print("[{s}]:{d}", .{ self.host, self.port });
        } else {
            try writer.print("{s}:{d}", .{ self.host, self.port });
        }
    }
};

const Pool = @This();

gpa: Allocator,
io: std.Io,
host: []const u8,
port: u16,
idle: std.SinglyLinkedList = .{},
idle_count: usize = 0,
max_idle: usize,
connection_options: Connection.Options,
mutex: std.Io.Mutex = .init,

pub const Options = struct {
    max_idle: usize = 2,
    read_buffer_size: usize = 4096,
    write_buffer_size: usize = 4096,
    connect_timeout: std.Io.Timeout = .none,
    /// See `Connection.Options.read_timeout`. It has to be longer than the
    /// timeout of blocking commands such as BLPOP, or they break their
    /// connection with `error.Timeout`.
    read_timeout: ?std.Io.Duration = null,
    /// See `Connection.Options.write_timeout`.
    write_timeout: ?std.Io.Duration = null,
    username: ?[]const u8 = null,
    password: ?[]const u8 = null,
};

pub fn init(gpa: Allocator, io: std.Io, host: []const u8, port: u16, options: Options) Pool {
    return .{
        .gpa = gpa,
        .io = io,
        .host = host,
        .port = port,
        .max_idle = options.max_idle,
        .connection_options = .{
            .read_buffer_size = options.read_buffer_size,
            .write_buffer_size = options.write_buffer_size,
            .connect_timeout = options.connect_timeout,
            .read_timeout = options.read_timeout,
            .write_timeout = options.write_timeout,
            .username = options.username,
            .password = options.password,
        },
    };
}

fn address(self: *const Pool) Server {
    return .{ .host = self.host, .port = self.port };
}

pub fn deinit(self: *Pool) void {
    while (self.idle.popFirst()) |node| {
        const conn: *Connection = @alignCast(@fieldParentPtr("node", node));
        conn.close();
        self.gpa.destroy(conn);
    }
}

pub fn acquire(self: *Pool) !*Connection {
    try self.mutex.lock(self.io);

    // Try to get an idle connection
    if (self.idle.popFirst()) |node| {
        self.idle_count -= 1;
        self.mutex.unlock(self.io);
        log.debug("pool {f} reusing connection (idle: {d})", .{ self.address(), self.idle_count });
        return @alignCast(@fieldParentPtr("node", node));
    }

    self.mutex.unlock(self.io);

    // Create a new connection (outside of lock)
    log.debug("pool {f} creating new connection", .{self.address()});
    const conn = try self.gpa.create(Connection);
    errdefer self.gpa.destroy(conn);

    try conn.connect(self.gpa, self.io, self.host, self.port, self.connection_options);
    return conn;
}

pub fn isEmpty(self: *Pool) bool {
    self.mutex.lockUncancelable(self.io);
    defer self.mutex.unlock(self.io);
    return self.idle_count == 0;
}

pub fn release(self: *Pool, conn: *Connection, ok: bool) void {
    // If error occurred, close the connection
    if (!ok) {
        log.debug("pool {f} closing connection (error)", .{self.address()});
        conn.close();
        self.gpa.destroy(conn);
        return;
    }

    self.mutex.lockUncancelable(self.io);

    // If pool is full, close the connection
    if (self.idle_count >= self.max_idle) {
        self.mutex.unlock(self.io);
        log.debug("pool {f} closing connection (pool full)", .{self.address()});
        conn.close();
        self.gpa.destroy(conn);
        return;
    }

    // Return to pool
    self.idle.prepend(&conn.node);
    self.idle_count += 1;
    log.debug("pool {f} released connection (idle: {d})", .{ self.address(), self.idle_count });
    self.mutex.unlock(self.io);
}

test "Server format" {
    var buf: [64]u8 = undefined;
    try std.testing.expectEqualStrings("localhost:6379", try std.fmt.bufPrint(&buf, "{f}", .{Server{ .host = "localhost", .port = 6379 }}));
    try std.testing.expectEqualStrings("[::1]:6379", try std.fmt.bufPrint(&buf, "{f}", .{Server{ .host = "::1", .port = 6379 }}));
}
