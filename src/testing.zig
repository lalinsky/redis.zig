const std = @import("std");

/// The port of the Redis server in docker-compose.test.yml.
pub const node1: u16 = 26379;

/// The port of the Redis server that requires a password: "secret" for the
/// default user, and "wonderland" for the user "alice".
pub const node_auth: u16 = 26380;

/// The port of the Redis server that speaks only TLS, with the certificates
/// in testdata/tls. It requires a client certificate.
pub const node_tls: u16 = 26381;

pub fn runDockerComposeCapture(allocator: std.mem.Allocator, io: std.Io, compose_args: []const []const u8) !std.process.RunResult {
    var args: std.ArrayListUnmanaged([]const u8) = .empty;
    defer args.deinit(allocator);

    try args.appendSlice(allocator, &.{ "docker", "compose", "-f", "docker-compose.test.yml", "-p", "redis-zig-test" });
    try args.appendSlice(allocator, compose_args);

    return try std.process.run(allocator, io, .{
        .argv = args.items,
    });
}

pub fn runDockerCompose(allocator: std.mem.Allocator, io: std.Io, compose_args: []const []const u8) !void {
    const result = try runDockerComposeCapture(allocator, io, compose_args);
    defer allocator.free(result.stderr);
    defer allocator.free(result.stdout);
}

pub fn waitForServices(io: std.Io, timeout: std.Io.Duration) !void {
    try waitForNode(io, node1, timeout);
    try waitForNode(io, node_auth, timeout);
    try waitForNode(io, node_tls, timeout);
}

pub fn waitForNode(io: std.Io, port: u16, timeout: std.Io.Duration) !void {
    const deadline = std.Io.Clock.Timestamp.now(io, .awake).addDuration(.{ .raw = timeout, .clock = .awake });
    while (true) {
        if (try tryConnect(io, port)) {
            try io.sleep(.fromMilliseconds(500), .awake);
            return;
        }
        if (!std.Io.Clock.Timestamp.now(io, .awake).compare(.lt, deadline)) {
            return error.ServiceNotHealthy;
        }
        try io.sleep(.fromMilliseconds(100), .awake);
    }
}

fn tryConnect(io: std.Io, port: u16) std.Io.Cancelable!bool {
    const addr = std.Io.net.IpAddress.parse("127.0.0.1", port) catch return false;
    const stream = addr.connect(io, .{ .mode = .stream }) catch |err| {
        if (err == error.Canceled) return error.Canceled;
        return false;
    };
    stream.close(io);
    return true;
}

// --- Test lifecycle hooks ---

test "tests:beforeAll" {
    const io = std.testing.io;
    try runDockerCompose(std.testing.allocator, io, &.{ "up", "-d" });
    errdefer runDockerCompose(std.testing.allocator, io, &.{"down"}) catch {};

    try waitForServices(io, .fromSeconds(30));
}

test "tests:afterAll" {
    try runDockerCompose(std.testing.allocator, std.testing.io, &.{"down"});
}

/// A local server that stands in for Redis in tests of what the client does
/// when the server misbehaves.
pub const FakeServer = struct {
    server: std.Io.net.Server,

    pub fn init(io: std.Io) !FakeServer {
        const address: std.Io.net.IpAddress = .{ .ip4 = .loopback(0) };
        return .{ .server = try address.listen(io, .{}) };
    }

    pub fn deinit(self: *FakeServer, io: std.Io) void {
        self.server.deinit(io);
    }

    pub fn port(self: *const FakeServer) u16 {
        return self.server.socket.address.getPort();
    }

    pub const After = enum {
        /// Keep the connection open, sending nothing, until the client
        /// closes it.
        hold,
        /// Close the connection.
        close,
    };

    /// Accept a connection and answer each command it sends with the next
    /// of `replies`, as raw bytes, then do what `after` says. An empty reply
    /// answers nothing.
    pub fn serve(self: *FakeServer, io: std.Io, replies: []const []const u8, after: After) !void {
        const stream = try self.server.accept(io);
        defer stream.close(io);
        var read_buffer: [4096]u8 = undefined;
        var reader = stream.reader(io, &read_buffer);
        var writer = stream.writer(io, &.{});
        for (replies) |reply| {
            try readCommand(&reader.interface);
            try writer.interface.writeAll(reply);
        }
        switch (after) {
            .hold => _ = reader.interface.discardRemaining() catch {},
            .close => {},
        }
    }

    /// Read one command, an array of bulk strings.
    fn readCommand(reader: *std.Io.Reader) !void {
        const count = try parseHeader(try reader.takeDelimiterInclusive('\n'), '*');
        for (0..count) |_| {
            const len = try parseHeader(try reader.takeDelimiterInclusive('\n'), '$');
            try reader.discardAll(len + 2);
        }
    }

    fn parseHeader(line: []const u8, prefix: u8) !usize {
        if (line.len < 3 or line[0] != prefix) return error.ProtocolError;
        return std.fmt.parseInt(usize, line[1 .. line.len - 2], 10);
    }
};
