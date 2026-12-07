const std = @import("std");
const Allocator = std.mem.Allocator;
const Connection = @import("Connection.zig");
const Pipeline = @import("Pipeline.zig");
const resource_pool = @import("resource_pool.zig");
const Reply = @import("Reply.zig");
const iterator = @import("iterator.zig");
const protocol = @import("protocol.zig");
const borrowed = @import("borrowed.zig");
const BorrowedString = borrowed.BorrowedString;
const BorrowedKeyValue = borrowed.BorrowedKeyValue;

const log = std.log.scoped(.redis);

const tls = @import("ztls");

const Client = @This();

/// The pool of connections a client runs its commands on.
pub const Pool = resource_pool.ResourcePool(Connection, Connector);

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

/// Opens and closes the pool's connections.
pub const Connector = struct {
    gpa: Allocator,
    io: std.Io,
    server: Server,
    options: Connection.Options,

    pub fn open(self: *Connector) !*Connection {
        log.debug("{f} opening a connection", .{self.server});
        const conn = try self.gpa.create(Connection);
        errdefer self.gpa.destroy(conn);
        conn.connect(self.gpa, self.io, self.server.host, self.server.port, self.options) catch |err| {
            log.debug("{f} failed to connect: {}", .{ self.server, err });
            return err;
        };
        return conn;
    }

    pub fn close(self: *Connector, conn: *Connection) void {
        log.debug("{f} closing a connection", .{self.server});
        conn.close();
        self.gpa.destroy(conn);
    }
};

gpa: Allocator,
io: std.Io,
host: []const u8,
port: u16,
pool: Pool,
/// Loaded from `Options.tls`, and shared by the pool's connections.
tls_context: ?*Connection.TlsContext,
retry_attempts: usize,
retry_interval: std.Io.Duration,

pub const Options = struct {
    /// The most connections open at once: idle, in use or being opened. At
    /// least 1, or `init` returns `error.InvalidPoolSize`. A command that
    /// finds them all in use waits for one, in order with the others. A task
    /// that holds a connection, such as with an open iterator, and runs
    /// another command needs a second one, so it can wait for itself until
    /// `acquire_timeout`, or forever without one.
    max_size: usize = 16,
    /// The most idle connections kept for reuse. Null keeps up to
    /// `max_size`.
    max_idle: ?usize = null,
    /// How long a command waits for a connection when `max_size` are in use,
    /// or null to wait as long as it takes. Then it returns
    /// `error.PoolTimeout`, which isn't retried. Connecting, once there's room
    /// for a new connection, is limited by `connect_timeout` instead.
    acquire_timeout: ?std.Io.Duration = .fromSeconds(10),
    /// Idle connections older than this are closed instead of reused, or
    /// null to keep them. Set it below the server's `timeout` setting, if it
    /// has one, to avoid reusing connections the server closed.
    max_idle_time: ?std.Io.Duration = null,
    /// At least `Connection.min_read_buffer_size`, or `init` returns
    /// `error.ReadBufferTooSmall`.
    read_buffer_size: usize = 4096,
    write_buffer_size: usize = 4096,
    connect_timeout: std.Io.Timeout = .none,
    /// See `Connection.Options.read_timeout`. It has to be longer than the
    /// timeout of blocking commands such as BLPOP, or they break their
    /// connection with `error.Timeout`.
    read_timeout: ?std.Io.Duration = null,
    /// See `Connection.Options.write_timeout`.
    write_timeout: ?std.Io.Duration = null,
    /// The ACL user to authenticate as; see `password`. Null authenticates
    /// as the default user, which is what `requirepass` protects.
    username: ?[]const u8 = null,
    /// If set, each connection sends AUTH right after connecting. Any error
    /// reply to it, such as a wrong password or a server without one, is
    /// `error.AuthenticationFailed`, which isn't retried. `username` is only
    /// sent with a password. The client keeps a reference to `username` and `password`,
    /// so they have to stay valid until `deinit`.
    password: ?[]const u8 = null,
    /// Connect over TLS. `init` loads the certificates once, and all
    /// connections share them; see `Connection.TlsContext.Options`.
    tls: ?Connection.TlsContext.Options = null,
    /// How many times a command is sent again on a new connection after its
    /// connection broke (an error while reading or writing, other than a
    /// cancelation). The command may already have run when the error
    /// happens, so a retry can apply it twice, such as an INCR or an LPUSH.
    /// Set it to 0 if that is not acceptable.
    retry_attempts: usize = 2,
    retry_interval: std.Io.Duration = .{ .nanoseconds = 0 },
};

// Re-export types for convenience
pub const Expiry = Connection.Expiry;
pub const ScanOpts = Connection.ScanOpts;
pub const ListEnd = Connection.ListEnd;
pub const InsertPosition = Connection.InsertPosition;
pub const CopyOpts = Connection.CopyOpts;
pub const Error = Connection.Error;
pub const FieldValue = Connection.FieldValue;
pub const MemberScore = Connection.MemberScore;
pub const KeyValue = Connection.KeyValue;
pub const KeyType = Connection.KeyType;

/// Create a client for the Redis server at `server`, given as `host:port`.
/// The host is a host name or an IP address, with an IPv6 address in
/// brackets: `localhost:6379`, `127.0.0.1:6379` or `[::1]:6379`. Connections
/// are made when commands need them.
pub fn init(gpa: Allocator, io: std.Io, server: []const u8, options: Options) !Client {
    const host, const port = parseServer(server) orelse return error.InvalidServer;
    if (options.read_buffer_size < Connection.min_read_buffer_size) return error.ReadBufferTooSmall;
    if (options.max_size == 0) return error.InvalidPoolSize;

    // The connector points to it, so it can't move with the client.
    const tls_context: ?*Connection.TlsContext = if (options.tls) |tls_options| blk: {
        const ctx = try gpa.create(Connection.TlsContext);
        errdefer gpa.destroy(ctx);
        ctx.* = try .init(gpa, io, tls_options);
        break :blk ctx;
    } else null;
    errdefer if (tls_context) |ctx| {
        ctx.deinit(gpa);
        gpa.destroy(ctx);
    };

    const connector: Connector = .{
        .gpa = gpa,
        .io = io,
        .server = .{ .host = host, .port = port },
        .options = .{
            .read_buffer_size = options.read_buffer_size,
            .write_buffer_size = options.write_buffer_size,
            .connect_timeout = options.connect_timeout,
            .read_timeout = options.read_timeout,
            .write_timeout = options.write_timeout,
            .username = options.username,
            .password = options.password,
            .tls = tls_context,
        },
    };

    return .{
        .gpa = gpa,
        .io = io,
        .host = host,
        .port = port,
        .pool = try .init(gpa, io, connector, .{
            .max_size = options.max_size,
            .max_idle = options.max_idle,
            .acquire_timeout = options.acquire_timeout,
            .max_idle_time = options.max_idle_time,
        }),
        .tls_context = tls_context,
        .retry_attempts = options.retry_attempts,
        .retry_interval = options.retry_interval,
    };
}

pub fn deinit(self: *Client) void {
    self.pool.deinit();
    if (self.tls_context) |ctx| {
        ctx.deinit(self.gpa);
        self.gpa.destroy(ctx);
    }
}

pub fn pipeline(self: *Client) !Pipeline {
    const conn = try self.pool.acquire();
    return Pipeline.init(conn, &self.pool);
}

/// Commands that change the state of the connection they run on. Pooled
/// connections are shared, so these need a dedicated `Connection`. The list
/// can't be complete; the rule is what matters.
const stateful_commands = [_][]const u8{
    "MULTI",        "EXEC",      "DISCARD",    "WATCH",       "UNWATCH",
    "SELECT",       "SUBSCRIBE", "PSUBSCRIBE", "SSUBSCRIBE",  "MONITOR",
    "HELLO",        "AUTH",      "RESET",      "CLIENT",      "QUIT",
    "SYNC",         "PSYNC",     "REPLCONF",   "UNSUBSCRIBE", "PUNSUBSCRIBE",
    "SUNSUBSCRIBE",
};

/// Send a command and return a cursor over its reply.
///
/// The cursor holds a connection from the pool until `Reply.deinit`, which
/// skips whatever wasn't read and returns the connection. Strings read with
/// `Reply.readString` are borrowed from the connection's read buffer, so
/// they can be at most `Options.read_buffer_size` bytes long. Use
/// `Reply.readStringAlloc` or `Reply.readStringBuf` for longer ones.
///
/// The command name has to be known at compile time. Commands that change
/// the connection's state (MULTI, SELECT, SUBSCRIBE and others) would leave
/// that state on a connection the pool hands out again, so they are a
/// compile error here. `SCRIPT DEBUG`, whose subcommand is only known at
/// runtime, returns `error.StatefulCommand`. Run these, or commands whose
/// name is only known at runtime, on a dedicated `Connection`.
///
/// The command is retried like any other until its reply starts arriving,
/// so it may run twice; see `Options.retry_attempts`. Errors while reading
/// the reply are returned by the cursor.
pub fn query(self: *Client, comptime name: []const u8, args: []const []const u8) !Reply {
    comptime for (stateful_commands) |command| {
        if (std.ascii.eqlIgnoreCase(name, command)) {
            @compileError("redis: " ++ name ++ " changes the connection's state, so it can't run on a pooled connection. Use a dedicated Connection.");
        }
    };
    // SCRIPT LOAD and the like are fine, but SCRIPT DEBUG puts the
    // connection into debug mode. The subcommand is only known at runtime.
    if (comptime std.ascii.eqlIgnoreCase(name, "SCRIPT")) {
        if (args.len > 0 and std.ascii.eqlIgnoreCase(args[0], "DEBUG")) return error.StatefulCommand;
    }
    return self.queryPooled(name, args);
}

fn queryPooled(self: *Client, name: []const u8, args: []const []const u8) !Reply {
    var attempts: usize = 0;
    while (true) {
        const conn = self.pool.acquire() catch |err| {
            if (try self.retry(&attempts, "acquire", err)) continue;
            return err;
        };

        if (startQuery(conn, name, args)) |reply| {
            var result = reply;
            result.pool = &self.pool;
            return result;
        } else |err| {
            self.pool.discard(conn);
            if (try self.retry(&attempts, "query", err)) continue;
            return err;
        }
    }
}

/// Send the command and wait for its reply to start, so a stale connection
/// is noticed while the command can still be retried.
fn startQuery(conn: *Connection, name: []const u8, args: []const []const u8) !Reply {
    var reply = try conn.query(name, args);
    errdefer conn.reply_open = false;
    _ = try reply.peekKind();
    return reply;
}

fn withConnection(self: *Client, comptime func: anytype, args: anytype) !ReturnType(func) {
    var attempts: usize = 0;
    while (true) {
        log.debug("{f} attempt {d}", .{ self.address(), attempts });
        const conn = self.pool.acquire() catch |err| {
            if (try self.retry(&attempts, "acquire", err)) continue;
            return err;
        };
        var ok = false;
        defer if (ok) self.pool.release(conn) else self.pool.discard(conn);

        log.debug("{f} calling operation", .{self.address()});
        const result = @call(.auto, func, .{conn} ++ args) catch |err| {
            log.debug("{f} operation error: {}", .{ self.address(), err });
            // An error that left the connection in step with the server
            // (a Redis error, out of memory, a value of the wrong type) is
            // the command's answer. Only a broken connection is retried.
            ok = !conn.broken;
            if (!ok and try self.retry(&attempts, "operation", err)) continue;
            return err;
        };
        log.debug("{f} operation success", .{self.address()});
        ok = true;
        return result;
    }
}

fn address(self: *const Client) Server {
    return .{ .host = self.host, .port = self.port };
}

/// Decide whether to try again after `err`, and if so, count the attempt and
/// wait. A canceled task is never retried: `error.Canceled` is reported only
/// once, so retrying would lose the cancelation. Neither is a rejected
/// password, which would only be rejected again, nor a timeout waiting for
/// a connection from the pool, which would only wait again, nor a TLS error,
/// such as a rejected certificate or an alert from the server.
fn retry(self: *Client, attempts: *usize, what: []const u8, err: anyerror) std.Io.Cancelable!bool {
    switch (err) {
        error.Canceled, error.AuthenticationFailed, error.PoolTimeout, error.TlsNotEnabled => return false,
        else => {},
    }
    if (isTlsError(err)) return false;
    if (attempts.* >= self.retry_attempts) return false;
    attempts.* += 1;
    log.debug("{f} {s} failed: {}, retry {d}/{d}", .{
        self.address(),
        what,
        err,
        attempts.*,
        self.retry_attempts,
    });
    try self.io.sleep(self.retry_interval, .awake);
    return true;
}

fn ReturnType(comptime func: anytype) type {
    const Return = @typeInfo(@TypeOf(func)).@"fn".return_type.?;
    return @typeInfo(Return).error_union.payload;
}

/// Split `host:port`. An IPv6 address is written in brackets, as in
/// `[::1]:6379`, and is returned without them. A host that can't be
/// connected to, such as a malformed host name, is rejected.
fn parseServer(server: []const u8) ?struct { []const u8, u16 } {
    const colon_pos = std.mem.lastIndexOfScalar(u8, server, ':') orelse return null;
    const host = server[0..colon_pos];
    const port_text = server[colon_pos + 1 ..];
    // Only digits: parseInt would also take a sign or underscores.
    if (port_text.len == 0 or !allDigits(port_text)) return null;
    const port = std.fmt.parseInt(u16, port_text, 10) catch return null;
    if (port == 0) return null;
    if (host.len >= 2 and host[0] == '[' and host[host.len - 1] == ']') {
        const ip6 = host[1 .. host.len - 1];
        // An interface, as in `fe80::1%eth0`, is checked when connecting.
        _ = std.Io.net.IpAddress.parseIp6(ip6, port) catch |err| switch (err) {
            error.UnresolvedScope => {},
            else => return null,
        };
        return .{ ip6, port };
    }
    // A host name or an IPv4 address. An IPv6 address without brackets is
    // rejected here too, since its port is ambiguous.
    std.Io.net.HostName.validate(host) catch return null;
    return .{ host, port };
}

fn allDigits(s: []const u8) bool {
    for (s) |c| if (!std.ascii.isDigit(c)) return false;
    return true;
}

// --- String commands ---

/// See `Connection.get`. The result holds a pooled connection until
/// `deinit`.
pub fn get(self: *Client, key: []const u8) !BorrowedString {
    return .init(try self.queryPooled("GET", &.{key}));
}

pub fn getAlloc(self: *Client, allocator: Allocator, key: []const u8) !?[]u8 {
    return self.withConnection(Connection.getAlloc, .{ allocator, key });
}

pub fn getBuf(self: *Client, buf: []u8, key: []const u8) !?[]u8 {
    return self.withConnection(Connection.getBuf, .{ buf, key });
}

pub fn set(self: *Client, key: []const u8, value: []const u8, expiry: Expiry) !void {
    return self.withConnection(Connection.set, .{ key, value, expiry });
}

pub fn setnx(self: *Client, key: []const u8, value: []const u8, expiry: Expiry) !bool {
    return self.withConnection(Connection.setnx, .{ key, value, expiry });
}

pub fn setxx(self: *Client, key: []const u8, value: []const u8, expiry: Expiry) !bool {
    return self.withConnection(Connection.setxx, .{ key, value, expiry });
}

/// See `Connection.setget`. The result holds a pooled connection until
/// `deinit`.
pub fn setget(self: *Client, key: []const u8, value: []const u8, expiry: Expiry) !BorrowedString {
    var args_buf: [7][]const u8 = undefined;
    var num_buf: [32]u8 = undefined;
    const args = protocol.setArgs(&args_buf, &num_buf, key, value, expiry, &.{"GET"});
    return .init(try self.queryPooled("SET", args[1..]));
}

pub fn setgetAlloc(self: *Client, allocator: Allocator, key: []const u8, value: []const u8, expiry: Expiry) !?[]u8 {
    return self.withConnection(Connection.setgetAlloc, .{ allocator, key, value, expiry });
}

pub fn setgetBuf(self: *Client, buf: []u8, key: []const u8, value: []const u8, expiry: Expiry) !?[]u8 {
    return self.withConnection(Connection.setgetBuf, .{ buf, key, value, expiry });
}

/// See `Connection.mget`. The iterator holds a pooled connection until
/// `deinit`.
pub fn mget(self: *Client, keys: []const []const u8) !iterator.NullableStringIterator {
    return .init(try self.queryPooled("MGET", keys));
}

pub fn mset(self: *Client, pairs: []const KeyValue) !void {
    return self.withConnection(Connection.mset, .{pairs});
}

pub fn msetnx(self: *Client, pairs: []const KeyValue) !bool {
    return self.withConnection(Connection.msetnx, .{pairs});
}

pub fn append(self: *Client, key: []const u8, value: []const u8) !i64 {
    return self.withConnection(Connection.append, .{ key, value });
}

pub fn strlen(self: *Client, key: []const u8) !i64 {
    return self.withConnection(Connection.strlen, .{key});
}

/// See `Connection.getdel`. The result holds a pooled connection until
/// `deinit`.
pub fn getdel(self: *Client, key: []const u8) !BorrowedString {
    return .init(try self.queryPooled("GETDEL", &.{key}));
}

pub fn getdelAlloc(self: *Client, allocator: Allocator, key: []const u8) !?[]u8 {
    return self.withConnection(Connection.getdelAlloc, .{ allocator, key });
}

pub fn getdelBuf(self: *Client, buf: []u8, key: []const u8) !?[]u8 {
    return self.withConnection(Connection.getdelBuf, .{ buf, key });
}

pub fn incrbyfloat(self: *Client, key: []const u8, delta: f64) !f64 {
    return self.withConnection(Connection.incrbyfloat, .{ key, delta });
}

/// See `Connection.getex`. The result holds a pooled connection until
/// `deinit`.
pub fn getex(self: *Client, key: []const u8, expiry: Expiry) !BorrowedString {
    var args_buf: [3][]const u8 = undefined;
    var num_buf: [32]u8 = undefined;
    return .init(try self.queryPooled("GETEX", protocol.getexArgs(&args_buf, &num_buf, key, expiry)));
}

pub fn getexAlloc(self: *Client, allocator: Allocator, key: []const u8, expiry: Expiry) !?[]u8 {
    return self.withConnection(Connection.getexAlloc, .{ allocator, key, expiry });
}

pub fn getexBuf(self: *Client, buf: []u8, key: []const u8, expiry: Expiry) !?[]u8 {
    return self.withConnection(Connection.getexBuf, .{ buf, key, expiry });
}

/// See `Connection.getrange`. The result holds a pooled connection until
/// `deinit`.
pub fn getrange(self: *Client, key: []const u8, start: i64, end: i64) !BorrowedString {
    var start_buf: [20]u8 = undefined;
    var end_buf: [20]u8 = undefined;
    return .init(try self.queryPooled("GETRANGE", &.{ key, protocol.formatInt(&start_buf, start), protocol.formatInt(&end_buf, end) }));
}

pub fn getrangeAlloc(self: *Client, allocator: Allocator, key: []const u8, start: i64, end: i64) ![]u8 {
    return self.withConnection(Connection.getrangeAlloc, .{ allocator, key, start, end });
}

pub fn getrangeBuf(self: *Client, buf: []u8, key: []const u8, start: i64, end: i64) ![]u8 {
    return self.withConnection(Connection.getrangeBuf, .{ buf, key, start, end });
}

pub fn setrange(self: *Client, key: []const u8, offset: usize, value: []const u8) !i64 {
    return self.withConnection(Connection.setrange, .{ key, offset, value });
}

pub fn del(self: *Client, keys: []const []const u8) !i64 {
    return self.withConnection(Connection.del, .{keys});
}

pub fn incr(self: *Client, key: []const u8) !i64 {
    return self.withConnection(Connection.incr, .{key});
}

pub fn incrby(self: *Client, key: []const u8, delta: i64) !i64 {
    return self.withConnection(Connection.incrby, .{ key, delta });
}

pub fn decr(self: *Client, key: []const u8) !i64 {
    return self.withConnection(Connection.decr, .{key});
}

pub fn decrby(self: *Client, key: []const u8, delta: i64) !i64 {
    return self.withConnection(Connection.decrby, .{ key, delta });
}

pub fn expire(self: *Client, key: []const u8, seconds: u32) !bool {
    return self.withConnection(Connection.expire, .{ key, seconds });
}

pub fn ttl(self: *Client, key: []const u8) !i64 {
    return self.withConnection(Connection.ttl, .{key});
}

pub fn exists(self: *Client, keys: []const []const u8) !i64 {
    return self.withConnection(Connection.exists, .{keys});
}

pub fn unlink(self: *Client, keys: []const []const u8) !i64 {
    return self.withConnection(Connection.unlink, .{keys});
}

pub fn pexpire(self: *Client, key: []const u8, milliseconds: i64) !bool {
    return self.withConnection(Connection.pexpire, .{ key, milliseconds });
}

pub fn expireat(self: *Client, key: []const u8, unix_seconds: i64) !bool {
    return self.withConnection(Connection.expireat, .{ key, unix_seconds });
}

pub fn persist(self: *Client, key: []const u8) !bool {
    return self.withConnection(Connection.persist, .{key});
}

pub fn pttl(self: *Client, key: []const u8) !i64 {
    return self.withConnection(Connection.pttl, .{key});
}

pub fn rename(self: *Client, key: []const u8, new_key: []const u8) !void {
    return self.withConnection(Connection.rename, .{ key, new_key });
}

pub fn renamenx(self: *Client, key: []const u8, new_key: []const u8) !bool {
    return self.withConnection(Connection.renamenx, .{ key, new_key });
}

pub fn copy(self: *Client, source: []const u8, destination: []const u8, opts: CopyOpts) !bool {
    return self.withConnection(Connection.copy, .{ source, destination, opts });
}

pub fn expiretime(self: *Client, key: []const u8) !i64 {
    return self.withConnection(Connection.expiretime, .{key});
}

pub fn pexpiretime(self: *Client, key: []const u8) !i64 {
    return self.withConnection(Connection.pexpiretime, .{key});
}

pub fn keyType(self: *Client, key: []const u8) !KeyType {
    return self.withConnection(Connection.keyType, .{key});
}

// --- Hash commands ---

/// See `Connection.hget`. The result holds a pooled connection until
/// `deinit`.
pub fn hget(self: *Client, key: []const u8, field: []const u8) !BorrowedString {
    return .init(try self.queryPooled("HGET", &.{ key, field }));
}

pub fn hgetAlloc(self: *Client, allocator: Allocator, key: []const u8, field: []const u8) !?[]u8 {
    return self.withConnection(Connection.hgetAlloc, .{ allocator, key, field });
}

pub fn hgetBuf(self: *Client, buf: []u8, key: []const u8, field: []const u8) !?[]u8 {
    return self.withConnection(Connection.hgetBuf, .{ buf, key, field });
}

pub fn hset(self: *Client, key: []const u8, field: []const u8, value: []const u8) !i64 {
    return self.withConnection(Connection.hset, .{ key, field, value });
}

pub fn hmset(self: *Client, key: []const u8, fields: []const FieldValue) !i64 {
    return self.withConnection(Connection.hmset, .{ key, fields });
}

pub fn hdel(self: *Client, key: []const u8, fields: []const []const u8) !i64 {
    return self.withConnection(Connection.hdel, .{ key, fields });
}

pub fn hexists(self: *Client, key: []const u8, field: []const u8) !bool {
    return self.withConnection(Connection.hexists, .{ key, field });
}

pub fn hlen(self: *Client, key: []const u8) !i64 {
    return self.withConnection(Connection.hlen, .{key});
}

pub fn hincrby(self: *Client, key: []const u8, field: []const u8, delta: i64) !i64 {
    return self.withConnection(Connection.hincrby, .{ key, field, delta });
}

pub fn hincrbyfloat(self: *Client, key: []const u8, field: []const u8, delta: f64) !f64 {
    return self.withConnection(Connection.hincrbyfloat, .{ key, field, delta });
}

pub fn hsetnx(self: *Client, key: []const u8, field: []const u8, value: []const u8) !bool {
    return self.withConnection(Connection.hsetnx, .{ key, field, value });
}

/// See `Connection.hgetall`. The iterator holds a pooled connection until
/// `deinit`.
pub fn hgetall(self: *Client, key: []const u8) !iterator.FieldValueIterator {
    return .init(try self.queryPooled("HGETALL", &.{key}));
}

/// See `Connection.hkeys`. The iterator holds a pooled connection until
/// `deinit`.
pub fn hkeys(self: *Client, key: []const u8) !iterator.StringIterator {
    return .init(try self.queryPooled("HKEYS", &.{key}));
}

/// See `Connection.hvals`. The iterator holds a pooled connection until
/// `deinit`.
pub fn hvals(self: *Client, key: []const u8) !iterator.StringIterator {
    return .init(try self.queryPooled("HVALS", &.{key}));
}

/// See `Connection.hmget`. The iterator holds a pooled connection until
/// `deinit`.
pub fn hmget(self: *Client, key: []const u8, fields: []const []const u8) !iterator.NullableStringIterator {
    if (fields.len > Connection.max_keys) return error.TooManyKeys;
    var args_buf: [Connection.max_keys + 1][]const u8 = undefined;
    args_buf[0] = key;
    @memcpy(args_buf[1 .. 1 + fields.len], fields);
    return .init(try self.queryPooled("HMGET", args_buf[0 .. 1 + fields.len]));
}

// --- List commands ---

pub fn lpush(self: *Client, key: []const u8, elements: []const []const u8) !i64 {
    return self.withConnection(Connection.lpush, .{ key, elements });
}

pub fn rpush(self: *Client, key: []const u8, elements: []const []const u8) !i64 {
    return self.withConnection(Connection.rpush, .{ key, elements });
}

/// See `Connection.lpop`. The result holds a pooled connection until
/// `deinit`.
pub fn lpop(self: *Client, key: []const u8) !BorrowedString {
    return .init(try self.queryPooled("LPOP", &.{key}));
}

pub fn lpopAlloc(self: *Client, allocator: Allocator, key: []const u8) !?[]u8 {
    return self.withConnection(Connection.lpopAlloc, .{ allocator, key });
}

pub fn lpopBuf(self: *Client, buf: []u8, key: []const u8) !?[]u8 {
    return self.withConnection(Connection.lpopBuf, .{ buf, key });
}

/// See `Connection.rpop`. The result holds a pooled connection until
/// `deinit`.
pub fn rpop(self: *Client, key: []const u8) !BorrowedString {
    return .init(try self.queryPooled("RPOP", &.{key}));
}

pub fn rpopAlloc(self: *Client, allocator: Allocator, key: []const u8) !?[]u8 {
    return self.withConnection(Connection.rpopAlloc, .{ allocator, key });
}

pub fn rpopBuf(self: *Client, buf: []u8, key: []const u8) !?[]u8 {
    return self.withConnection(Connection.rpopBuf, .{ buf, key });
}

/// See `Connection.lpopCount`. The iterator holds a pooled connection until
/// `deinit`.
pub fn lpopCount(self: *Client, key: []const u8, count: usize) !iterator.StringIterator {
    var count_buf: [20]u8 = undefined;
    return .init(try self.queryPooled("LPOP", &.{ key, protocol.formatInt(&count_buf, count) }));
}

/// See `Connection.rpopCount`. The iterator holds a pooled connection until
/// `deinit`.
pub fn rpopCount(self: *Client, key: []const u8, count: usize) !iterator.StringIterator {
    var count_buf: [20]u8 = undefined;
    return .init(try self.queryPooled("RPOP", &.{ key, protocol.formatInt(&count_buf, count) }));
}

/// See `Connection.blpop`. The result holds a pooled connection until
/// `deinit`, and so does the wait. If the connection breaks while waiting,
/// the command is retried and its timeout starts again.
pub fn blpop(self: *Client, keys: []const []const u8, timeout: ?std.Io.Duration) !BorrowedKeyValue {
    return self.blockingPop("BLPOP", keys, timeout);
}

/// See `Connection.brpop`. The result holds a pooled connection until
/// `deinit`.
pub fn brpop(self: *Client, keys: []const []const u8, timeout: ?std.Io.Duration) !BorrowedKeyValue {
    return self.blockingPop("BRPOP", keys, timeout);
}

fn blockingPop(self: *Client, name: []const u8, keys: []const []const u8, timeout: ?std.Io.Duration) !BorrowedKeyValue {
    if (keys.len > Connection.max_keys) return error.TooManyKeys;
    var args_buf: [Connection.max_keys + 1][]const u8 = undefined;
    var timeout_buf: [32]u8 = undefined;
    @memcpy(args_buf[0..keys.len], keys);
    args_buf[keys.len] = protocol.formatTimeout(&timeout_buf, timeout);
    return .init(try self.queryPooled(name, args_buf[0 .. keys.len + 1]));
}

pub fn blpopAlloc(self: *Client, allocator: Allocator, keys: []const []const u8, timeout: ?std.Io.Duration) !?KeyValue {
    return self.withConnection(Connection.blpopAlloc, .{ allocator, keys, timeout });
}

pub fn brpopAlloc(self: *Client, allocator: Allocator, keys: []const []const u8, timeout: ?std.Io.Duration) !?KeyValue {
    return self.withConnection(Connection.brpopAlloc, .{ allocator, keys, timeout });
}

/// See `Connection.lmove`. The result holds a pooled connection until
/// `deinit`.
pub fn lmove(self: *Client, source: []const u8, destination: []const u8, from: ListEnd, to: ListEnd) !BorrowedString {
    return .init(try self.queryPooled("LMOVE", &.{ source, destination, from.arg(), to.arg() }));
}

pub fn lmoveAlloc(self: *Client, allocator: Allocator, source: []const u8, destination: []const u8, from: ListEnd, to: ListEnd) !?[]u8 {
    return self.withConnection(Connection.lmoveAlloc, .{ allocator, source, destination, from, to });
}

pub fn lmoveBuf(self: *Client, buf: []u8, source: []const u8, destination: []const u8, from: ListEnd, to: ListEnd) !?[]u8 {
    return self.withConnection(Connection.lmoveBuf, .{ buf, source, destination, from, to });
}

/// See `Connection.blmove`. The result holds a pooled connection until
/// `deinit`, and so does the wait. If the connection breaks while waiting,
/// the command is retried and its timeout starts again.
pub fn blmove(self: *Client, source: []const u8, destination: []const u8, from: ListEnd, to: ListEnd, timeout: ?std.Io.Duration) !BorrowedString {
    var timeout_buf: [32]u8 = undefined;
    return .init(try self.queryPooled("BLMOVE", &.{ source, destination, from.arg(), to.arg(), protocol.formatTimeout(&timeout_buf, timeout) }));
}

pub fn blmoveAlloc(self: *Client, allocator: Allocator, source: []const u8, destination: []const u8, from: ListEnd, to: ListEnd, timeout: ?std.Io.Duration) !?[]u8 {
    return self.withConnection(Connection.blmoveAlloc, .{ allocator, source, destination, from, to, timeout });
}

pub fn linsert(self: *Client, key: []const u8, position: InsertPosition, pivot: []const u8, element: []const u8) !i64 {
    return self.withConnection(Connection.linsert, .{ key, position, pivot, element });
}

pub fn lpos(self: *Client, key: []const u8, element: []const u8) !?i64 {
    return self.withConnection(Connection.lpos, .{ key, element });
}

pub fn llen(self: *Client, key: []const u8) !i64 {
    return self.withConnection(Connection.llen, .{key});
}

/// See `Connection.lrange`. The iterator holds a pooled connection until
/// `deinit`.
pub fn lrange(self: *Client, key: []const u8, start: i64, stop: i64) !iterator.StringIterator {
    var start_buf: [20]u8 = undefined;
    var stop_buf: [20]u8 = undefined;
    return .init(try self.queryPooled("LRANGE", &.{ key, protocol.formatInt(&start_buf, start), protocol.formatInt(&stop_buf, stop) }));
}

/// See `Connection.lindex`. The result holds a pooled connection until
/// `deinit`.
pub fn lindex(self: *Client, key: []const u8, index: i64) !BorrowedString {
    var index_buf: [20]u8 = undefined;
    return .init(try self.queryPooled("LINDEX", &.{ key, protocol.formatInt(&index_buf, index) }));
}

pub fn lindexAlloc(self: *Client, allocator: Allocator, key: []const u8, index: i64) !?[]u8 {
    return self.withConnection(Connection.lindexAlloc, .{ allocator, key, index });
}

pub fn lindexBuf(self: *Client, buf: []u8, key: []const u8, index: i64) !?[]u8 {
    return self.withConnection(Connection.lindexBuf, .{ buf, key, index });
}

pub fn lset(self: *Client, key: []const u8, index: i64, element: []const u8) !void {
    return self.withConnection(Connection.lset, .{ key, index, element });
}

pub fn lrem(self: *Client, key: []const u8, count: i64, element: []const u8) !i64 {
    return self.withConnection(Connection.lrem, .{ key, count, element });
}

pub fn ltrim(self: *Client, key: []const u8, start: i64, stop: i64) !void {
    return self.withConnection(Connection.ltrim, .{ key, start, stop });
}

// --- Set commands ---

pub fn sadd(self: *Client, key: []const u8, members: []const []const u8) !i64 {
    return self.withConnection(Connection.sadd, .{ key, members });
}

pub fn srem(self: *Client, key: []const u8, members: []const []const u8) !i64 {
    return self.withConnection(Connection.srem, .{ key, members });
}

pub fn scard(self: *Client, key: []const u8) !i64 {
    return self.withConnection(Connection.scard, .{key});
}

pub fn sismember(self: *Client, key: []const u8, member: []const u8) !bool {
    return self.withConnection(Connection.sismember, .{ key, member });
}

/// See `Connection.smembers`. The iterator holds a pooled connection until
/// `deinit`.
pub fn smembers(self: *Client, key: []const u8) !iterator.StringIterator {
    return .init(try self.queryPooled("SMEMBERS", &.{key}));
}

/// See `Connection.sinter`. The iterator holds a pooled connection until
/// `deinit`.
pub fn sinter(self: *Client, keys: []const []const u8) !iterator.StringIterator {
    return .init(try self.queryPooled("SINTER", keys));
}

/// See `Connection.sunion`. The iterator holds a pooled connection until
/// `deinit`.
pub fn sunion(self: *Client, keys: []const []const u8) !iterator.StringIterator {
    return .init(try self.queryPooled("SUNION", keys));
}

/// See `Connection.sdiff`. The iterator holds a pooled connection until
/// `deinit`.
pub fn sdiff(self: *Client, keys: []const []const u8) !iterator.StringIterator {
    return .init(try self.queryPooled("SDIFF", keys));
}

pub fn smove(self: *Client, source: []const u8, destination: []const u8, member: []const u8) !bool {
    return self.withConnection(Connection.smove, .{ source, destination, member });
}

/// See `Connection.srandmember`. The result holds a pooled connection until
/// `deinit`.
pub fn srandmember(self: *Client, key: []const u8) !BorrowedString {
    return .init(try self.queryPooled("SRANDMEMBER", &.{key}));
}

pub fn srandmemberAlloc(self: *Client, allocator: Allocator, key: []const u8) !?[]u8 {
    return self.withConnection(Connection.srandmemberAlloc, .{ allocator, key });
}

pub fn srandmemberBuf(self: *Client, buf: []u8, key: []const u8) !?[]u8 {
    return self.withConnection(Connection.srandmemberBuf, .{ buf, key });
}

/// See `Connection.srandmemberCount`. The iterator holds a pooled
/// connection until `deinit`.
pub fn srandmemberCount(self: *Client, key: []const u8, count: i64) !iterator.StringIterator {
    var count_buf: [20]u8 = undefined;
    return .init(try self.queryPooled("SRANDMEMBER", &.{ key, protocol.formatInt(&count_buf, count) }));
}

/// See `Connection.spop`. The result holds a pooled connection until
/// `deinit`.
pub fn spop(self: *Client, key: []const u8) !BorrowedString {
    return .init(try self.queryPooled("SPOP", &.{key}));
}

pub fn spopAlloc(self: *Client, allocator: Allocator, key: []const u8) !?[]u8 {
    return self.withConnection(Connection.spopAlloc, .{ allocator, key });
}

pub fn spopBuf(self: *Client, buf: []u8, key: []const u8) !?[]u8 {
    return self.withConnection(Connection.spopBuf, .{ buf, key });
}

// --- Sorted set commands ---

pub fn zadd(self: *Client, key: []const u8, members: []const MemberScore) !i64 {
    return self.withConnection(Connection.zadd, .{ key, members });
}

pub fn zrem(self: *Client, key: []const u8, members: []const []const u8) !i64 {
    return self.withConnection(Connection.zrem, .{ key, members });
}

pub fn zscore(self: *Client, key: []const u8, member: []const u8) !?f64 {
    return self.withConnection(Connection.zscore, .{ key, member });
}

pub fn zincrby(self: *Client, key: []const u8, member: []const u8, delta: f64) !f64 {
    return self.withConnection(Connection.zincrby, .{ key, member, delta });
}

pub fn zcard(self: *Client, key: []const u8) !i64 {
    return self.withConnection(Connection.zcard, .{key});
}

pub fn zcount(self: *Client, key: []const u8, min: f64, max: f64) !i64 {
    return self.withConnection(Connection.zcount, .{ key, min, max });
}

pub fn zrank(self: *Client, key: []const u8, member: []const u8) !?i64 {
    return self.withConnection(Connection.zrank, .{ key, member });
}

pub fn zrevrank(self: *Client, key: []const u8, member: []const u8) !?i64 {
    return self.withConnection(Connection.zrevrank, .{ key, member });
}

/// See `Connection.zrange`. The iterator holds a pooled connection until
/// `deinit`.
pub fn zrange(self: *Client, key: []const u8, start: i64, stop: i64) !iterator.StringIterator {
    var start_buf: [20]u8 = undefined;
    var stop_buf: [20]u8 = undefined;
    return .init(try self.queryPooled("ZRANGE", &.{ key, protocol.formatInt(&start_buf, start), protocol.formatInt(&stop_buf, stop) }));
}

/// See `Connection.zrangeWithScores`. The iterator holds a pooled connection until
/// `deinit`.
pub fn zrangeWithScores(self: *Client, key: []const u8, start: i64, stop: i64) !iterator.MemberScoreIterator {
    var start_buf: [20]u8 = undefined;
    var stop_buf: [20]u8 = undefined;
    return .init(try self.queryPooled("ZRANGE", &.{ key, protocol.formatInt(&start_buf, start), protocol.formatInt(&stop_buf, stop), "WITHSCORES" }));
}

/// See `Connection.zrevrange`. The iterator holds a pooled connection until
/// `deinit`.
pub fn zrevrange(self: *Client, key: []const u8, start: i64, stop: i64) !iterator.StringIterator {
    var start_buf: [20]u8 = undefined;
    var stop_buf: [20]u8 = undefined;
    return .init(try self.queryPooled("ZREVRANGE", &.{ key, protocol.formatInt(&start_buf, start), protocol.formatInt(&stop_buf, stop) }));
}

/// See `Connection.zrevrangeWithScores`. The iterator holds a pooled connection until
/// `deinit`.
pub fn zrevrangeWithScores(self: *Client, key: []const u8, start: i64, stop: i64) !iterator.MemberScoreIterator {
    var start_buf: [20]u8 = undefined;
    var stop_buf: [20]u8 = undefined;
    return .init(try self.queryPooled("ZREVRANGE", &.{ key, protocol.formatInt(&start_buf, start), protocol.formatInt(&stop_buf, stop), "WITHSCORES" }));
}

/// See `Connection.zrangebyscore`. The iterator holds a pooled connection until
/// `deinit`.
pub fn zrangebyscore(self: *Client, key: []const u8, min: f64, max: f64) !iterator.StringIterator {
    var min_buf: [32]u8 = undefined;
    var max_buf: [32]u8 = undefined;
    return .init(try self.queryPooled("ZRANGEBYSCORE", &.{ key, protocol.formatFloat(&min_buf, min), protocol.formatFloat(&max_buf, max) }));
}

/// See `Connection.zrangebyscoreWithScores`. The iterator holds a pooled connection until
/// `deinit`.
pub fn zrangebyscoreWithScores(self: *Client, key: []const u8, min: f64, max: f64) !iterator.MemberScoreIterator {
    var min_buf: [32]u8 = undefined;
    var max_buf: [32]u8 = undefined;
    return .init(try self.queryPooled("ZRANGEBYSCORE", &.{ key, protocol.formatFloat(&min_buf, min), protocol.formatFloat(&max_buf, max), "WITHSCORES" }));
}

/// See `Connection.zpopmin`. The iterator holds a pooled connection until
/// `deinit`.
pub fn zpopmin(self: *Client, key: []const u8, count: usize) !iterator.MemberScoreIterator {
    var count_buf: [20]u8 = undefined;
    return .init(try self.queryPooled("ZPOPMIN", &.{ key, protocol.formatInt(&count_buf, count) }));
}

/// See `Connection.zpopmax`. The iterator holds a pooled connection until
/// `deinit`.
pub fn zpopmax(self: *Client, key: []const u8, count: usize) !iterator.MemberScoreIterator {
    var count_buf: [20]u8 = undefined;
    return .init(try self.queryPooled("ZPOPMAX", &.{ key, protocol.formatInt(&count_buf, count) }));
}

// --- Scan commands ---

/// See `Connection.scan`. Each page holds a pooled connection until
/// `deinit`, and the next page may use another one.
pub fn scan(self: *Client, cursor: u64, opts: ScanOpts) !iterator.StringScanPage {
    var args_buf: [6][]const u8 = undefined;
    var num_bufs: [2][20]u8 = undefined;
    return .init(try self.queryPooled("SCAN", protocol.scanArgs(&args_buf, &num_bufs, null, cursor, opts)));
}

/// See `Connection.hscan`. Each page holds a pooled connection until
/// `deinit`.
pub fn hscan(self: *Client, key: []const u8, cursor: u64, opts: ScanOpts) !iterator.FieldValueScanPage {
    var args_buf: [6][]const u8 = undefined;
    var num_bufs: [2][20]u8 = undefined;
    return .init(try self.queryPooled("HSCAN", protocol.scanArgs(&args_buf, &num_bufs, key, cursor, opts)));
}

/// See `Connection.sscan`. Each page holds a pooled connection until
/// `deinit`.
pub fn sscan(self: *Client, key: []const u8, cursor: u64, opts: ScanOpts) !iterator.StringScanPage {
    var args_buf: [6][]const u8 = undefined;
    var num_bufs: [2][20]u8 = undefined;
    return .init(try self.queryPooled("SSCAN", protocol.scanArgs(&args_buf, &num_bufs, key, cursor, opts)));
}

/// See `Connection.zscan`. Each page holds a pooled connection until
/// `deinit`.
pub fn zscan(self: *Client, key: []const u8, cursor: u64, opts: ScanOpts) !iterator.MemberScoreScanPage {
    var args_buf: [6][]const u8 = undefined;
    var num_bufs: [2][20]u8 = undefined;
    return .init(try self.queryPooled("ZSCAN", protocol.scanArgs(&args_buf, &num_bufs, key, cursor, opts)));
}

// --- Server commands ---

pub fn ping(self: *Client) !void {
    return self.withConnection(Connection.ping, .{});
}

pub fn flushdb(self: *Client) !void {
    return self.withConnection(Connection.flushdb, .{});
}

pub fn dbsize(self: *Client) !i64 {
    return self.withConnection(Connection.dbsize, .{});
}

/// Whether `err` is one of ztls's own errors, rather than the socket's, which
/// a new connection would most likely get again.
fn isTlsError(err: anyerror) bool {
    inline for (@typeInfo(tls.Error).error_set.error_names.?) |name| {
        const transport = comptime for ([_][]const u8{ "ReadFailed", "WriteFailed", "EndOfStream", "OutOfMemory", "Canceled" }) |t| {
            if (std.mem.eql(u8, name, t)) break true;
        } else false;
        if (!transport and err == @field(anyerror, name)) return true;
    }
    return false;
}

// --- Tests ---

test "Server format" {
    var buf: [64]u8 = undefined;
    try std.testing.expectEqualStrings("localhost:6379", try std.fmt.bufPrint(&buf, "{f}", .{Server{ .host = "localhost", .port = 6379 }}));
    try std.testing.expectEqualStrings("[::1]:6379", try std.fmt.bufPrint(&buf, "{f}", .{Server{ .host = "::1", .port = 6379 }}));
}

test "parseServer" {
    const cases = [_]struct { []const u8, ?[]const u8, u16 }{
        .{ "localhost:6379", "localhost", 6379 },
        .{ "127.0.0.1:6379", "127.0.0.1", 6379 },
        .{ "[::1]:6379", "::1", 6379 },
        .{ "[fe80::1%eth0]:6380", "fe80::1%eth0", 6380 },
        .{ "invalid", null, 0 },
        .{ ":6379", null, 0 },
        .{ "[]:6379", null, 0 },
        .{ "localhost:", null, 0 },
        .{ "localhost:0", null, 0 },
        .{ "localhost:65536", null, 0 },
        .{ "localhost:+6379", null, 0 },
        .{ "localhost:6_379", null, 0 },
        .{ "foo_bar:6379", null, 0 },
        .{ "[localhost]:6379", null, 0 },
        .{ "[127.0.0.1]:6379", null, 0 },
        .{ "[[::1]]:6379", null, 0 },
        // The port of an IPv6 address without brackets is ambiguous.
        .{ "::1:6379", null, 0 },
        .{ "[::1:6379", null, 0 },
    };
    for (cases) |case| {
        const server, const host, const port = case;
        const result = parseServer(server);
        if (host) |h| {
            try std.testing.expectEqualStrings(h, result.?[0]);
            try std.testing.expectEqual(port, result.?[1]);
        } else {
            try std.testing.expectEqual(null, result);
        }
    }
}

test "Client connects to an IPv6 address" {
    var client = try Client.init(std.testing.allocator, std.testing.io, "[::1]:26379", .{});
    defer client.deinit();
    try client.ping();
}

const testing = @import("testing.zig");

test "Client over TLS" {
    if (!tls.enabled) return error.SkipZigTest;
    const gpa = std.testing.allocator;
    const io = std.testing.io;

    try std.testing.expectError(error.FileNotFound, Client.init(gpa, io, "localhost:26381", .{
        .tls = .{ .ca = .{ .file = "testdata/tls/missing.pem" } },
    }));

    var client = try Client.init(gpa, io, "localhost:26381", .{ .tls = .{
        .ca = .{ .file = "testdata/tls/ca.pem" },
        .client_cert = .{ .cert_file = "testdata/tls/client.pem", .key_file = "testdata/tls/client-key.pem" },
    } });
    defer client.deinit();

    try client.set("client_tls_key", "value", .none);
    const value = (try client.getAlloc(gpa, "client_tls_key")).?;
    defer gpa.free(value);
    try std.testing.expectEqualStrings("value", value);
    _ = try client.del(&.{"client_tls_key"});
}

test "Client get/set" {
    var client = try Client.init(std.testing.allocator, std.testing.io, "127.0.0.1:26379", .{});
    defer client.deinit();

    try client.set("client_test_key", "client_test_value", .none);

    const value = try client.getAlloc(std.testing.allocator, "client_test_key");
    defer if (value) |v| std.testing.allocator.free(v);

    try std.testing.expect(value != null);
    try std.testing.expectEqualStrings("client_test_value", value.?);
}

test "Client auth" {
    const io = std.testing.io;
    var client = try Client.init(std.testing.allocator, io, "127.0.0.1:26380", .{ .username = "alice", .password = "wonderland" });
    defer client.deinit();

    try client.set("client_auth_key", "v", .none);
    {
        // Through query, which takes the other path to a pooled connection.
        var value = try client.get("client_auth_key");
        defer value.deinit();
        try std.testing.expectEqualStrings("v", value.value.?);
    }

    // A rejected password isn't retried: with a retry, this would wait.
    var rejected = try Client.init(std.testing.allocator, io, "127.0.0.1:26380", .{ .password = "wrong", .retry_interval = .fromSeconds(5) });
    defer rejected.deinit();
    const start = std.Io.Clock.awake.now(io);
    try std.testing.expectError(error.AuthenticationFailed, rejected.ping());
    try std.testing.expectError(error.AuthenticationFailed, rejected.get("client_auth_key"));
    try std.testing.expect(start.durationTo(std.Io.Clock.awake.now(io)).toMilliseconds() < 1000);
}

test "Client get holds the connection until deinit" {
    var client = try Client.init(std.testing.allocator, std.testing.io, "127.0.0.1:26379", .{ .max_idle = 1 });
    defer client.deinit();

    try client.set("client_borrowed", "value", .none);
    {
        var value = try client.get("client_borrowed");
        defer value.deinit();
        try std.testing.expect(client.pool.stats().idle == 0);
        try std.testing.expectEqualStrings("value", value.value.?);
    }
    try std.testing.expect(client.pool.stats().idle > 0);

    // An error reply releases the connection too.
    _ = try client.del(&.{"client_borrowed_list"});
    {
        var reply = try client.query("RPUSH", &.{ "client_borrowed_list", "x" });
        reply.deinit();
    }
    try std.testing.expectError(error.RedisError, client.get("client_borrowed_list"));
    try std.testing.expect(client.pool.stats().idle > 0);
}

test "Client get non-existent returns null" {
    var client = try Client.init(std.testing.allocator, std.testing.io, "127.0.0.1:26379", .{});
    defer client.deinit();

    var buf: [1024]u8 = undefined;
    const value = try client.getBuf(&buf, "non_existent_client_key");

    try std.testing.expect(value == null);
}

test "Client incr/decr" {
    var client = try Client.init(std.testing.allocator, std.testing.io, "127.0.0.1:26379", .{});
    defer client.deinit();

    try client.set("client_counter", "100", .none);

    const val1 = try client.incrby("client_counter", 10);
    try std.testing.expectEqual(110, val1);

    const val2 = try client.decrby("client_counter", 5);
    try std.testing.expectEqual(105, val2);
}

test "Client del" {
    var client = try Client.init(std.testing.allocator, std.testing.io, "127.0.0.1:26379", .{});
    defer client.deinit();

    try client.set("client_delete_key", "to_delete", .none);
    const deleted = try client.del(&.{"client_delete_key"});
    try std.testing.expectEqual(1, deleted);

    var buf: [1024]u8 = undefined;
    const value = try client.getBuf(&buf, "client_delete_key");
    try std.testing.expect(value == null);
}

test "Client del/exists with too many keys" {
    var client = try Client.init(std.testing.allocator, std.testing.io, "127.0.0.1:26379", .{ .max_idle = 1 });
    defer client.deinit();
    try client.ping();

    // Create array with 65 keys (exceeds the limit of 64)
    var keys: [65][]const u8 = undefined;
    for (&keys, 0..) |*k, i| {
        k.* = if (i == 0) "key0" else "key1";
    }

    // Should return TooManyKeys error
    const del_result = client.del(&keys);
    try std.testing.expectError(error.TooManyKeys, del_result);

    const exists_result = client.exists(&keys);
    try std.testing.expectError(error.TooManyKeys, exists_result);

    // Nothing was sent, so the connection went back to the pool.
    try std.testing.expect(client.pool.stats().idle > 0);
}

test "Client closes the connection of a pipeline dropped with queued commands" {
    var client = try Client.init(std.testing.allocator, std.testing.io, "127.0.0.1:26379", .{ .max_idle = 1 });
    defer client.deinit();
    try client.set("client_pipe_drop", "1", .none);
    try std.testing.expect(client.pool.stats().idle > 0);

    {
        var pipe = try client.pipeline();
        defer pipe.deinit();
        try pipe.incr("client_pipe_drop");
        // Not executed.
    }

    // The queued command was never sent, but its bytes were in the
    // connection's buffer, so the connection was closed.
    try std.testing.expect(client.pool.stats().idle == 0);
    var buf: [16]u8 = undefined;
    try std.testing.expectEqualStrings("1", (try client.getBuf(&buf, "client_pipe_drop")).?);

    {
        var pipe = try client.pipeline();
        defer pipe.deinit();
        try pipe.incr("client_pipe_drop");
        var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
        defer arena.deinit();
        const results = try pipe.exec(arena.allocator());
        try std.testing.expectEqual(2, results[0].integer);
    }
    // An executed pipeline gives the connection back.
    try std.testing.expect(client.pool.stats().idle > 0);
}

test "Client connection reused after RedisError" {
    var client = try Client.init(std.testing.allocator, std.testing.io, "127.0.0.1:26379", .{ .max_idle = 1 });
    defer client.deinit();

    // Set a string value
    try client.set("error_test_key", "not_a_number", .none);

    // Try to increment it - should error but connection should be reused
    _ = client.incr("error_test_key") catch {};

    // Connection should still work
    var buf: [1024]u8 = undefined;
    const value = try client.getBuf(&buf, "error_test_key");
    try std.testing.expectEqualStrings("not_a_number", value.?);

    // Verify connection was reused
    try std.testing.expect(client.pool.stats().idle > 0);
}

test "Client scan returns each page's connection to the pool" {
    var client = try Client.init(std.testing.allocator, std.testing.io, "127.0.0.1:26379", .{ .max_idle = 1 });
    defer client.deinit();

    var name_buf: [32]u8 = undefined;
    for (0..20) |i| {
        try client.set(try std.fmt.bufPrint(&name_buf, "client_scan:{d}", .{i}), "x", .none);
    }
    var count: usize = 0;
    var cursor: u64 = 0;
    while (true) {
        var page = try client.scan(cursor, .{ .match = "client_scan:*", .count = 5 });
        defer page.deinit();
        while (try page.next()) |_| count += 1;
        cursor = page.cursor;
        if (cursor == 0) break;
    }
    try std.testing.expect(count >= 20);
    try std.testing.expect(client.pool.stats().idle > 0);
    for (0..20) |i| _ = try client.del(&.{try std.fmt.bufPrint(&name_buf, "client_scan:{d}", .{i})});
}

test "Client keeps the connection when getBuf runs out of space" {
    var client = try Client.init(std.testing.allocator, std.testing.io, "127.0.0.1:26379", .{ .max_idle = 1 });
    defer client.deinit();

    try client.set("client_getbuf_key", "0123456789", .none);

    var buf: [4]u8 = undefined;
    try std.testing.expectError(error.ValueTooLarge, client.getBuf(&buf, "client_getbuf_key"));

    // The value was skipped, so the connection went back to the pool.
    try std.testing.expect(client.pool.stats().idle > 0);
    try client.ping();
}

test "Client query returns the connection when the reply is closed early" {
    var client = try Client.init(std.testing.allocator, std.testing.io, "127.0.0.1:26379", .{ .max_idle = 1 });
    defer client.deinit();

    try client.set("client_query_a", "1", .none);
    try client.set("client_query_b", "2", .none);

    {
        var reply = try client.query("MGET", &.{ "client_query_a", "client_query_missing", "client_query_b" });
        defer reply.deinit();

        try std.testing.expect(client.pool.stats().idle == 0);
        try std.testing.expectEqual(3, try reply.readArray());
        try std.testing.expectEqualStrings("1", (try reply.readString()).?);
        // Stop here. deinit skips the rest.
    }

    try std.testing.expect(client.pool.stats().idle > 0);
    var buf: [16]u8 = undefined;
    try std.testing.expectEqualStrings("2", (try client.getBuf(&buf, "client_query_b")).?);

    try std.testing.expectError(error.StatefulCommand, client.query("SCRIPT", &.{ "debug", "yes" }));
}

test "Client query keeps the connection after a value too large to borrow" {
    var client = try Client.init(std.testing.allocator, std.testing.io, "127.0.0.1:26379", .{
        .max_idle = 1,
        .read_buffer_size = Connection.min_read_buffer_size,
    });
    defer client.deinit();

    const value: []const u8 = &@as([1000]u8, @splat('x'));
    try client.set("client_query_big", value, .none);
    try client.set("client_query_small", "small", .none);

    const S = struct {
        fn read(c: *Client) !void {
            var reply = try c.query("MGET", &.{ "client_query_small", "client_query_big", "client_query_big" });
            defer reply.deinit();
            _ = try reply.readArray();
            try std.testing.expectEqualStrings("small", (try reply.readString()).?);
            try std.testing.expectError(error.ValueTooLarge, reply.readString());
            const owned = (try reply.readStringAlloc(std.testing.allocator)).?;
            defer std.testing.allocator.free(owned);
            try std.testing.expectEqual(1000, owned.len);
            // Left for deinit to skip.
            _ = try reply.readString();
        }
    };
    try std.testing.expectError(error.ValueTooLarge, S.read(&client));

    try std.testing.expect(client.pool.stats().idle > 0);
    try client.ping();
}

test "Client iterators hold the connection until deinit" {
    var client = try Client.init(std.testing.allocator, std.testing.io, "127.0.0.1:26379", .{ .max_idle = 1 });
    defer client.deinit();

    _ = try client.del(&.{"client_iter_hash"});
    _ = try client.hmset("client_iter_hash", &.{
        .{ .field = "a", .value = "1" },
        .{ .field = "b", .value = "2" },
    });

    {
        var it = try client.hgetall("client_iter_hash");
        defer it.deinit();
        try std.testing.expect(client.pool.stats().idle == 0);

        // Another command meanwhile runs on another connection.
        try std.testing.expectEqual(2, try client.hlen("client_iter_hash"));

        var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
        defer arena.deinit();
        const pair = (try it.nextAlloc(arena.allocator())).?;
        try std.testing.expect(pair.field.len == 1);
        // Stop early. deinit skips the rest.
    }
    try std.testing.expect(client.pool.stats().idle > 0);

    var values = try client.mget(&.{ "client_iter_missing", "client_iter_missing" });
    defer values.deinit();
    while (try values.next()) |value| try std.testing.expectEqual(null, value);
}

test "Client blpop waits for a push" {
    const io = std.testing.io;
    var client = try Client.init(std.testing.allocator, io, "127.0.0.1:26379", .{});
    defer client.deinit();
    _ = try client.del(&.{"client_blpop"});

    const S = struct {
        fn push(c: *Client, _io: std.Io) !void {
            try _io.sleep(.fromMilliseconds(100), .awake);
            _ = try c.rpush("client_blpop", &.{"job"});
        }
    };
    var future = try io.concurrent(S.push, .{ &client, io });
    defer future.cancel(io) catch {};

    var popped = try client.blpop(&.{"client_blpop"}, .fromSeconds(5));
    defer popped.deinit();
    try std.testing.expectEqualStrings("job", popped.value.?.value);
    try future.await(io);
}

test "canceling a query isn't retried" {
    const io = std.testing.io;
    var client = try Client.init(std.testing.allocator, io, "127.0.0.1:26379", .{ .retry_attempts = 2 });
    defer client.deinit();
    _ = try client.del(&.{"client_cancel_list"});

    const S = struct {
        fn run(c: *Client) !?usize {
            // Blocks for up to 2 seconds, since the list is empty.
            var reply = try c.query("BLPOP", &.{ "client_cancel_list", "2" });
            defer reply.deinit();
            return reply.readArray();
        }
    };
    const start = std.Io.Clock.awake.now(io);
    var future = try io.concurrent(S.run, .{&client});
    try io.sleep(.fromMilliseconds(100), .awake);
    try std.testing.expectError(error.Canceled, future.cancel(io));
    // A retry would have waited for the BLPOP timeout.
    try std.testing.expect(start.durationTo(std.Io.Clock.awake.now(io)).toMilliseconds() < 1000);
}

test "Client waits for a connection when max_size are in use" {
    var client = try Client.init(std.testing.allocator, std.testing.io, "127.0.0.1:26379", .{
        .max_size = 1,
        .acquire_timeout = .fromMilliseconds(50),
    });
    defer client.deinit();

    _ = try client.del(&.{"client_pool_list"});
    _ = try client.rpush("client_pool_list", &.{ "a", "b" });
    {
        // The iterator holds the only connection, so a command run meanwhile
        // can't get one.
        var it = try client.lrange("client_pool_list", 0, -1);
        defer it.deinit();
        try std.testing.expectError(error.PoolTimeout, client.ping());
        try std.testing.expectEqualStrings("a", (try it.next()).?);
    }
    try client.ping();
    try std.testing.expectEqual(resource_pool.Stats{ .open = 1, .idle = 1, .waiting = 0 }, client.pool.stats());
}

test "a canceled operation, a rejected password or a pool timeout isn't retried" {
    var client = try Client.init(std.testing.allocator, std.testing.io, "127.0.0.1:26379", .{ .retry_attempts = 2 });
    defer client.deinit();

    var attempts: usize = 0;
    try std.testing.expect(!try client.retry(&attempts, "operation", error.Canceled));
    try std.testing.expectEqual(0, attempts);
    try std.testing.expect(!try client.retry(&attempts, "acquire", error.AuthenticationFailed));
    try std.testing.expect(!try client.retry(&attempts, "acquire", error.PoolTimeout));
    try std.testing.expect(!try client.retry(&attempts, "acquire", error.TlsNotEnabled));
    try std.testing.expect(!try client.retry(&attempts, "acquire", error.CertificateIssuerNotFound));
    try std.testing.expect(!try client.retry(&attempts, "operation", error.TlsAlertCertificateRequired));
    try std.testing.expectEqual(0, attempts);
    try std.testing.expect(try client.retry(&attempts, "operation", error.ConnectionResetByPeer));
    try std.testing.expectEqual(1, attempts);
}

test "retry after server restart" {
    const io = std.testing.io;
    var client = try Client.init(std.testing.allocator, io, "127.0.0.1:26379", .{
        .retry_attempts = 5,
        .retry_interval = .fromMilliseconds(500),
    });
    defer client.deinit();

    // Set a key
    try client.set("retry_test_key", "before_restart", .none);

    // Verify it's there
    var buf: [1024]u8 = undefined;
    const value1 = try client.getBuf(&buf, "retry_test_key");
    try std.testing.expectEqualStrings("before_restart", value1.?);

    // Stop immediately (no grace period)
    try testing.runDockerCompose(std.testing.allocator, io, &.{ "stop", "-t", "0", "redis" });

    // Start in background - will take time to be ready
    var start_thread = try std.Thread.spawn(.{}, struct {
        fn run(_io: std.Io) void {
            testing.runDockerCompose(std.testing.allocator, _io, &.{ "start", "redis" }) catch {};
        }
    }.run, .{io});

    // Try immediately with stale connection - should fail and retry
    try client.set("retry_test_key", "after_restart", .none);

    start_thread.join();

    const value2 = try client.getBuf(&buf, "retry_test_key");
    try std.testing.expectEqualStrings("after_restart", value2.?);
}
