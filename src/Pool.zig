const std = @import("std");
const Allocator = std.mem.Allocator;
const Connection = @import("Connection.zig");
const resource_pool = @import("resource_pool.zig");
const ResourcePool = resource_pool.ResourcePool;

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

/// Opens and closes the pool's connections.
const Connector = struct {
    gpa: Allocator,
    io: std.Io,
    host: []const u8,
    port: u16,
    options: Connection.Options,

    pub fn open(self: *Connector) !*Connection {
        const server: Server = .{ .host = self.host, .port = self.port };
        log.debug("pool {f} opening a connection", .{server});
        const conn = try self.gpa.create(Connection);
        errdefer self.gpa.destroy(conn);
        conn.connect(self.gpa, self.io, self.host, self.port, self.options) catch |err| {
            log.debug("pool {f} failed to connect: {}", .{ server, err });
            return err;
        };
        return conn;
    }

    pub fn close(self: *Connector, conn: *Connection) void {
        log.debug("pool {f} closing a connection", .{Server{ .host = self.host, .port = self.port }});
        conn.close();
        self.gpa.destroy(conn);
    }
};

const Inner = ResourcePool(Connection, Connector);

inner: Inner,

pub const Stats = resource_pool.Stats;

pub const Options = struct {
    /// The most connections open at once: idle, in use or being opened.
    max_size: usize = 16,
    /// The most idle connections kept for reuse. Null keeps up to
    /// `max_size`.
    max_idle: ?usize = null,
    /// How long `acquire` waits for a connection when `max_size` are open,
    /// or null to wait as long as it takes; then `error.PoolTimeout`. It
    /// doesn't limit connecting; see `connect_timeout`.
    acquire_timeout: ?std.Io.Duration = .fromSeconds(10),
    /// Idle connections older than this are closed instead of reused, or
    /// null to keep them.
    max_idle_time: ?std.Io.Duration = null,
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

pub fn init(gpa: Allocator, io: std.Io, host: []const u8, port: u16, options: Options) Allocator.Error!Pool {
    const connector: Connector = .{
        .gpa = gpa,
        .io = io,
        .host = host,
        .port = port,
        .options = .{
            .read_buffer_size = options.read_buffer_size,
            .write_buffer_size = options.write_buffer_size,
            .connect_timeout = options.connect_timeout,
            .read_timeout = options.read_timeout,
            .write_timeout = options.write_timeout,
            .username = options.username,
            .password = options.password,
        },
    };
    return .{ .inner = try .init(gpa, io, connector, .{
        .max_size = options.max_size,
        .max_idle = options.max_idle,
        .acquire_timeout = options.acquire_timeout,
        .max_idle_time = options.max_idle_time,
    }) };
}

/// Close the idle connections. Every connection has to be released.
pub fn deinit(self: *Pool) void {
    self.inner.deinit();
}

/// Take an idle connection or open a new one. When `max_size` are open,
/// wait for one, in order with the other waiting tasks.
pub fn acquire(self: *Pool) Inner.AcquireError!*Connection {
    return self.inner.acquire();
}

/// Give a connection back. One that isn't `ok`, such as a broken one, is
/// closed.
pub fn release(self: *Pool, conn: *Connection, ok: bool) void {
    if (ok) self.inner.release(conn) else self.inner.discard(conn);
}

pub fn stats(self: *Pool) Stats {
    return self.inner.stats();
}

test "Server format" {
    var buf: [64]u8 = undefined;
    try std.testing.expectEqualStrings("localhost:6379", try std.fmt.bufPrint(&buf, "{f}", .{Server{ .host = "localhost", .port = 6379 }}));
    try std.testing.expectEqualStrings("[::1]:6379", try std.fmt.bufPrint(&buf, "{f}", .{Server{ .host = "::1", .port = 6379 }}));
}
