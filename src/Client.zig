const std = @import("std");
const Allocator = std.mem.Allocator;
const Connection = @import("Connection.zig");
const Pipeline = @import("Pipeline.zig");
const resource_pool = @import("resource_pool.zig");
const Reply = @import("Reply.zig");
const iterator = @import("iterator.zig");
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
/// Shared by the copies `withOptions` makes, and owned by the client
/// `init` returned.
pool: *Pool,
/// Loaded from `Options.tls`, and shared by the pool's connections.
tls_context: ?*Connection.TlsContext,
/// False for a copy made by `withOptions`, which mustn't be `deinit`ed.
owner: bool,
// The settings `withOptions` can change; see `Options`.
acquire_timeout: ?std.Io.Duration,
read_timeout: ?std.Io.Duration,
write_timeout: ?std.Io.Duration,
retry_attempts: usize,
min_retry_backoff: std.Io.Duration,
max_retry_backoff: std.Io.Duration,
retry_read_timeouts: bool,
log_error_replies: bool,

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
    /// null to keep them. A connection the server closed is found and
    /// replaced before a command is sent on it, on Linux, macOS and the BSDs.
    /// Elsewhere, such as on Windows, set this below the server's `timeout`
    /// setting, if it has one.
    max_idle_time: ?std.Io.Duration = null,
    /// At least `Connection.min_read_buffer_size`, or `init` returns
    /// `error.ReadBufferTooSmall`.
    read_buffer_size: usize = 4096,
    write_buffer_size: usize = 4096,
    /// See `Connection.Options.connect_timeout`.
    connect_timeout: ?std.Io.Duration = null,
    /// See `Connection.Options.read_timeout`. A command whose reply doesn't
    /// start to arrive in time isn't retried, unless `retry_read_timeouts`
    /// is set.
    read_timeout: ?std.Io.Duration = .fromSeconds(5),
    /// See `Connection.Options.write_timeout`.
    write_timeout: ?std.Io.Duration = .fromSeconds(5),
    /// The ACL user to authenticate as; see `password`. Null authenticates
    /// as the default user, which is what `requirepass` protects.
    username: ?[]const u8 = null,
    /// If set, each connection sends AUTH right after connecting. A rejected
    /// password or username, or a server without a password, is
    /// `error.AuthenticationFailed`, which isn't retried. `username` is only
    /// sent with a password. The client keeps a reference to `username` and `password`,
    /// so they have to stay valid until `deinit`.
    password: ?[]const u8 = null,
    /// The database to use. Each connection sends SELECT right after
    /// connecting (and AUTH). An index the server rejects, such as one past
    /// its `databases` setting, is `error.InvalidDatabase`, which isn't
    /// retried.
    database: u32 = 0,
    /// Connect over TLS. `init` loads the certificates once, and all
    /// connections share them; see `Connection.TlsContext.Options`.
    tls: ?Connection.TlsContext.Options = null,
    /// How many times a command is sent again when it fails before the
    /// server could have run it, or when the server couldn't run it for now:
    ///
    /// - Connecting failed. Nothing was sent.
    /// - The connection broke while the command was being written, or while
    ///   waiting for its reply. The server may have run the command before
    ///   the connection broke, so a retry can apply it twice, such as an
    ///   INCR or an LPUSH. Set this to 0 if that is not acceptable.
    /// - The reply is an error that says the server can't run commands for
    ///   a while, such as LOADING, READONLY after a failover, or too many
    ///   clients.
    ///
    /// Once the reply starts to arrive, the command has run, so a broken
    /// connection isn't retried then. Neither is a canceled task, a rejected
    /// password or database, `error.PoolTimeout` or a TLS error.
    retry_attempts: usize = 3,
    /// How long to wait before the first retry. Each next one waits twice
    /// as long, up to `max_retry_backoff`, less a random part of up to a
    /// half, so clients that failed together don't retry together.
    min_retry_backoff: std.Io.Duration = .fromMilliseconds(10),
    max_retry_backoff: std.Io.Duration = .fromSeconds(1),
    /// Retry a command whose reply didn't start to arrive within
    /// `read_timeout`. A slow server may still be running it, and gets it
    /// again, so this is off by default. Blocking commands such as BLPOP
    /// are never retried after a read timeout.
    retry_read_timeouts: bool = false,
    /// See `Connection.Options.log_error_replies`. A reply that is retried,
    /// such as LOADING, is logged each time.
    log_error_replies: bool = false,
};

/// A timeout that waits forever. In `CommandOptions`, where a plain null
/// keeps the current timeout, this turns the timeout off.
pub const no_timeout: ?std.Io.Duration = null;

/// The settings `withOptions` can change, for the commands run through the
/// copy it returns. A field left null keeps the current value; see the field
/// of the same name in `Options`. For a timeout, null means no change, so
/// to wait forever, pass `no_timeout`. Opening a new connection, with its
/// TLS handshake, AUTH and SELECT, uses the client's own settings.
pub const CommandOptions = struct {
    acquire_timeout: ??std.Io.Duration = null,
    read_timeout: ??std.Io.Duration = null,
    write_timeout: ??std.Io.Duration = null,
    retry_attempts: ?usize = null,
    min_retry_backoff: ?std.Io.Duration = null,
    max_retry_backoff: ?std.Io.Duration = null,
    retry_read_timeouts: ?bool = null,
    log_error_replies: ?bool = null,
};

// Re-export types for convenience
pub const Expiry = Connection.Expiry;
pub const Ttl = Connection.Ttl;
pub const ExpireTime = Connection.ExpireTime;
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
            .database = options.database,
            .tls = tls_context,
            .log_error_replies = options.log_error_replies,
        },
    };

    // Copies of the client share it, and results point to it.
    const pool = try gpa.create(Pool);
    errdefer gpa.destroy(pool);
    pool.* = try .init(gpa, io, connector, .{
        .max_size = options.max_size,
        .max_idle = options.max_idle,
        .acquire_timeout = options.acquire_timeout,
        .max_idle_time = options.max_idle_time,
    });

    return .{
        .gpa = gpa,
        .io = io,
        .host = host,
        .port = port,
        .pool = pool,
        .tls_context = tls_context,
        .owner = true,
        .acquire_timeout = options.acquire_timeout,
        .read_timeout = options.read_timeout,
        .write_timeout = options.write_timeout,
        .retry_attempts = options.retry_attempts,
        .min_retry_backoff = options.min_retry_backoff,
        .max_retry_backoff = options.max_retry_backoff,
        .retry_read_timeouts = options.retry_read_timeouts,
        .log_error_replies = options.log_error_replies,
    };
}

/// Close the connections and free the client. Only for the client `init`
/// returned, not for a copy from `withOptions`, and after the copies are no
/// longer used.
pub fn deinit(self: *Client) void {
    std.debug.assert(self.owner); // a copy from withOptions doesn't own the pool
    self.pool.deinit();
    self.gpa.destroy(self.pool);
    if (self.tls_context) |ctx| {
        ctx.deinit(self.gpa);
        self.gpa.destroy(ctx);
    }
    self.* = undefined;
}

/// Return a copy of the client whose commands use the settings in
/// `options`, and the current ones for the fields left null. The copy shares
/// the connection pool, so it costs nothing to make, one per call or one to
/// keep. It's valid until the client from `init` is `deinit`ed, and isn't
/// `deinit`ed itself.
///
/// ```
/// _ = try client.withOptions(.{ .retry_attempts = 0 }).incr("counter");
/// ```
pub fn withOptions(self: *const Client, options: CommandOptions) Client {
    var client = self.*;
    client.owner = false;
    if (options.acquire_timeout) |v| client.acquire_timeout = v;
    if (options.read_timeout) |v| client.read_timeout = v;
    if (options.write_timeout) |v| client.write_timeout = v;
    if (options.retry_attempts) |v| client.retry_attempts = v;
    if (options.min_retry_backoff) |v| client.min_retry_backoff = v;
    if (options.max_retry_backoff) |v| client.max_retry_backoff = v;
    if (options.retry_read_timeouts) |v| client.retry_read_timeouts = v;
    if (options.log_error_replies) |v| client.log_error_replies = v;
    return client;
}

pub fn pipeline(self: *const Client) !Pipeline {
    var attempts: usize = 0;
    return Pipeline.init(try self.acquire(&attempts), self.pool);
}

/// Take a connection out of the pool, for commands that change its state,
/// such as MULTI/EXEC, WATCH, SELECT or CLIENT SETNAME. It's an idle one, or
/// a new one opened with the client's settings, like for a command, with
/// the timeouts and logging of this copy of the client. It no longer counts
/// toward `Options.max_size`, so the pool can open another in its place.
///
/// Give it to `closeConnection` when done, before the client is
/// `deinit`ed. It's never put back in the pool, since its state may have
/// changed.
///
/// ```
/// const conn = try client.takeConnection();
/// defer client.closeConnection(conn);
/// ```
pub fn takeConnection(self: *const Client) !*Connection {
    var attempts: usize = 0;
    const conn = try self.acquire(&attempts);
    self.pool.detach(conn);
    return conn;
}

/// Close a connection from `takeConnection`, and free it.
pub fn closeConnection(self: *const Client, conn: *Connection) void {
    self.pool.context.close(conn);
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
/// name is only known at runtime, on a dedicated `Connection`, such as one
/// from `takeConnection`.
///
/// The command is retried like any other until its reply starts arriving,
/// so it may run twice; see `Options.retry_attempts`. Errors while reading
/// the reply are returned by the cursor.
pub fn query(self: *const Client, comptime name: []const u8, args: []const []const u8) !Reply {
    comptime for (stateful_commands) |command| {
        if (std.ascii.eqlIgnoreCase(name, command)) {
            @compileError("redis: " ++ name ++ " changes the connection's state, so it can't run on a pooled connection. Use a dedicated Connection, such as from takeConnection.");
        }
    };
    // SCRIPT LOAD and the like are fine, but SCRIPT DEBUG puts the
    // connection into debug mode. The subcommand is only known at runtime.
    if (comptime std.ascii.eqlIgnoreCase(name, "SCRIPT")) {
        if (args.len > 0 and std.ascii.eqlIgnoreCase(args[0], "DEBUG")) return error.StatefulCommand;
    }
    return self.run(Connection.query, .{ name, args });
}

/// Run `func(conn, args...)`, a `Connection` method, on a pooled
/// connection, and retry it as `Options.retry_attempts` describes.
///
/// An error that leaves the connection in step with the server, such as a
/// Redis error reply, is returned and the connection goes back to the pool.
/// A result that holds the connection, such as an iterator, gives it back to
/// the pool in its `deinit`.
fn run(self: *const Client, comptime func: anytype, args: anytype) !ReturnType(func) {
    var attempts: usize = 0;
    while (true) {
        const conn = try self.acquire(&attempts);
        var result = @call(.auto, func, .{conn} ++ args) catch |err| {
            if (!conn.broken) {
                const error_reply = conn.error_reply;
                if (error_reply == .reconnect) self.pool.discard(conn) else self.pool.release(conn);
                // An error reply that says to try again.
                if (error_reply != .none and try self.retry(&attempts, "command", err)) continue;
                return err;
            }
            const phase = conn.phase;
            const blocking = conn.blocking;
            self.pool.discard(conn);
            if (!self.canResend(phase, blocking, err)) return err;
            if (try self.retry(&attempts, "command", err)) continue;
            return err;
        };
        if (heldReply(ReturnType(func), &result)) |reply| {
            reply.pool = self.pool;
            // A cursor from `query` whose reply is an error that says to try
            // again, which the other commands would have returned above.
            if (conn.error_reply == .reconnect) conn.broken = true;
            if (conn.error_reply != .none and attempts < self.retry_attempts) {
                // The error line is buffered, so this doesn't read.
                const message = (reply.peekError() catch null) orelse "";
                const err = Reply.errorFromMessage(message);
                reply.deinit();
                _ = try self.retry(&attempts, "command", err);
                continue;
            }
        } else {
            self.pool.release(conn);
        }
        return result;
    }
}

/// Whether a command whose connection broke with `err` in `phase` may be
/// sent again.
fn canResend(self: *const Client, phase: Connection.Phase, blocking: bool, err: anyerror) bool {
    return switch (phase) {
        // The server didn't get the whole command.
        .writing => true,
        // A read timeout here most likely means a slow server, which may
        // still be running the command.
        .waiting => err != error.Timeout or (self.retry_read_timeouts and !blocking),
        // The server ran the command.
        .reading => false,
    };
}

/// Take a connection from the pool, opening one if needed, and retry if
/// that fails.
fn acquire(self: *const Client, attempts: *usize) !*Connection {
    while (true) {
        const conn = self.pool.acquireTimeout(self.acquire_timeout) catch |err| {
            if (try self.retry(attempts, "connect", err)) continue;
            return err;
        };
        // The server closes idle connections after its `timeout`, and all of
        // them when it restarts. Nothing was sent on this one yet, so taking
        // another doesn't count as a retry. A new connection isn't checked,
        // so this ends once the idle ones run out.
        if (conn.used and conn.closedWhileIdle()) {
            log.debug("{f} idle connection was closed, taking another", .{self.address()});
            self.pool.discard(conn);
            continue;
        }
        // The settings of this copy of the client, which the last command
        // on the connection may have run with others.
        conn.setTimeouts(self.read_timeout, self.write_timeout);
        conn.log_error_replies = self.log_error_replies;
        return conn;
    }
}

/// The reply in a result that holds its connection until `deinit`, such as
/// a `Reply`, a borrowed value, an iterator or a scan page.
fn heldReply(comptime T: type, result: *T) ?*Reply {
    if (T == Reply) return result;
    if (@typeInfo(T) != .@"struct") return null;
    if (@hasField(T, "reply")) return &result.reply;
    if (@hasField(T, "items")) return heldReply(@FieldType(T, "items"), &result.items);
    return null;
}

fn address(self: *const Client) Server {
    return .{ .host = self.host, .port = self.port };
}

/// Decide whether to try again after `err`, and if so, count the attempt and
/// wait; see `Options.min_retry_backoff`.
fn retry(self: *const Client, attempts: *usize, what: []const u8, err: anyerror) std.Io.Cancelable!bool {
    if (!retryable(err)) return false;
    if (attempts.* >= self.retry_attempts) return false;
    attempts.* += 1;
    const delay = self.backoff(attempts.*);
    log.debug("{f} {s} failed: {}, retry {d}/{d} in {d} ms", .{
        self.address(),
        what,
        err,
        attempts.*,
        self.retry_attempts,
        delay.toMilliseconds(),
    });
    try self.io.sleep(delay, .awake);
    return true;
}

/// Whether `err` may go away on another attempt. A canceled task is never
/// retried: `error.Canceled` is reported only once, so retrying would lose
/// the cancelation. Neither is a rejected password or database, or a server
/// in protected mode, which would only be rejected again, nor a timeout
/// waiting for a connection from the pool, which would only wait again, nor
/// a TLS error, such as a rejected certificate or an alert from the server.
fn retryable(err: anyerror) bool {
    return switch (err) {
        error.Canceled, error.AuthenticationFailed, error.InvalidDatabase, error.ProtectedMode, error.PoolTimeout, error.TlsNotEnabled => false,
        // A bug in the command, which would only happen again.
        error.WrongArgumentCount => false,
        else => !isTlsError(err),
    };
}

/// How long to wait before retry number `attempt`, counted from 1.
fn backoff(self: *const Client, attempt: usize) std.Io.Duration {
    const min = @max(self.min_retry_backoff.nanoseconds, 0);
    const max = @max(self.max_retry_backoff.nanoseconds, min);
    const shift: u7 = @intCast(@min(attempt - 1, 64));
    const full = @min(min <<| shift, max);
    const half = @divFloor(full, 2);
    var bytes: [8]u8 = undefined;
    self.io.random(&bytes);
    const random: i96 = std.mem.readInt(u64, &bytes, .little);
    return .{ .nanoseconds = half + @mod(random, full - half + 1) };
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
pub fn get(self: *const Client, key: []const u8) !BorrowedString {
    return self.run(Connection.get, .{key});
}

pub fn getAlloc(self: *const Client, allocator: Allocator, key: []const u8) !?[]u8 {
    return self.run(Connection.getAlloc, .{ allocator, key });
}

pub fn getBuf(self: *const Client, buf: []u8, key: []const u8) !?[]u8 {
    return self.run(Connection.getBuf, .{ buf, key });
}

pub fn set(self: *const Client, key: []const u8, value: []const u8, expiry: Expiry) !void {
    return self.run(Connection.set, .{ key, value, expiry });
}

pub fn setnx(self: *const Client, key: []const u8, value: []const u8, expiry: Expiry) !bool {
    return self.run(Connection.setnx, .{ key, value, expiry });
}

pub fn setxx(self: *const Client, key: []const u8, value: []const u8, expiry: Expiry) !bool {
    return self.run(Connection.setxx, .{ key, value, expiry });
}

/// See `Connection.setget`. The result holds a pooled connection until
/// `deinit`.
pub fn setget(self: *const Client, key: []const u8, value: []const u8, expiry: Expiry) !BorrowedString {
    return self.run(Connection.setget, .{ key, value, expiry });
}

pub fn setgetAlloc(self: *const Client, allocator: Allocator, key: []const u8, value: []const u8, expiry: Expiry) !?[]u8 {
    return self.run(Connection.setgetAlloc, .{ allocator, key, value, expiry });
}

pub fn setgetBuf(self: *const Client, buf: []u8, key: []const u8, value: []const u8, expiry: Expiry) !?[]u8 {
    return self.run(Connection.setgetBuf, .{ buf, key, value, expiry });
}

/// See `Connection.mget`. The iterator holds a pooled connection until
/// `deinit`.
pub fn mget(self: *const Client, keys: []const []const u8) !iterator.NullableStringIterator {
    return self.run(Connection.mget, .{keys});
}

pub fn mgetAlloc(self: *const Client, allocator: Allocator, keys: []const []const u8) ![]?[]u8 {
    return self.run(Connection.mgetAlloc, .{ allocator, keys });
}

pub fn mset(self: *const Client, pairs: []const KeyValue) !void {
    return self.run(Connection.mset, .{pairs});
}

pub fn msetnx(self: *const Client, pairs: []const KeyValue) !bool {
    return self.run(Connection.msetnx, .{pairs});
}

pub fn append(self: *const Client, key: []const u8, value: []const u8) !i64 {
    return self.run(Connection.append, .{ key, value });
}

pub fn strlen(self: *const Client, key: []const u8) !i64 {
    return self.run(Connection.strlen, .{key});
}

/// See `Connection.getdel`. The result holds a pooled connection until
/// `deinit`.
pub fn getdel(self: *const Client, key: []const u8) !BorrowedString {
    return self.run(Connection.getdel, .{key});
}

pub fn getdelAlloc(self: *const Client, allocator: Allocator, key: []const u8) !?[]u8 {
    return self.run(Connection.getdelAlloc, .{ allocator, key });
}

pub fn getdelBuf(self: *const Client, buf: []u8, key: []const u8) !?[]u8 {
    return self.run(Connection.getdelBuf, .{ buf, key });
}

pub fn incrbyfloat(self: *const Client, key: []const u8, delta: f64) !f64 {
    return self.run(Connection.incrbyfloat, .{ key, delta });
}

/// See `Connection.getex`. The result holds a pooled connection until
/// `deinit`.
pub fn getex(self: *const Client, key: []const u8, expiry: Expiry) !BorrowedString {
    return self.run(Connection.getex, .{ key, expiry });
}

pub fn getexAlloc(self: *const Client, allocator: Allocator, key: []const u8, expiry: Expiry) !?[]u8 {
    return self.run(Connection.getexAlloc, .{ allocator, key, expiry });
}

pub fn getexBuf(self: *const Client, buf: []u8, key: []const u8, expiry: Expiry) !?[]u8 {
    return self.run(Connection.getexBuf, .{ buf, key, expiry });
}

/// See `Connection.getrange`. The result holds a pooled connection until
/// `deinit`.
pub fn getrange(self: *const Client, key: []const u8, start: i64, end: i64) !BorrowedString {
    return self.run(Connection.getrange, .{ key, start, end });
}

pub fn getrangeAlloc(self: *const Client, allocator: Allocator, key: []const u8, start: i64, end: i64) ![]u8 {
    return self.run(Connection.getrangeAlloc, .{ allocator, key, start, end });
}

pub fn getrangeBuf(self: *const Client, buf: []u8, key: []const u8, start: i64, end: i64) ![]u8 {
    return self.run(Connection.getrangeBuf, .{ buf, key, start, end });
}

pub fn setrange(self: *const Client, key: []const u8, offset: usize, value: []const u8) !i64 {
    return self.run(Connection.setrange, .{ key, offset, value });
}

pub fn del(self: *const Client, keys: []const []const u8) !i64 {
    return self.run(Connection.del, .{keys});
}

pub fn incr(self: *const Client, key: []const u8) !i64 {
    return self.run(Connection.incr, .{key});
}

pub fn incrby(self: *const Client, key: []const u8, delta: i64) !i64 {
    return self.run(Connection.incrby, .{ key, delta });
}

pub fn decr(self: *const Client, key: []const u8) !i64 {
    return self.run(Connection.decr, .{key});
}

pub fn decrby(self: *const Client, key: []const u8, delta: i64) !i64 {
    return self.run(Connection.decrby, .{ key, delta });
}

pub fn expire(self: *const Client, key: []const u8, duration: std.Io.Duration) !bool {
    return self.run(Connection.expire, .{ key, duration });
}

pub fn ttl(self: *const Client, key: []const u8) !Ttl {
    return self.run(Connection.ttl, .{key});
}

pub fn exists(self: *const Client, keys: []const []const u8) !i64 {
    return self.run(Connection.exists, .{keys});
}

pub fn unlink(self: *const Client, keys: []const []const u8) !i64 {
    return self.run(Connection.unlink, .{keys});
}

pub fn expireat(self: *const Client, key: []const u8, timestamp: std.Io.Timestamp) !bool {
    return self.run(Connection.expireat, .{ key, timestamp });
}

pub fn persist(self: *const Client, key: []const u8) !bool {
    return self.run(Connection.persist, .{key});
}

pub fn rename(self: *const Client, key: []const u8, new_key: []const u8) !void {
    return self.run(Connection.rename, .{ key, new_key });
}

pub fn renamenx(self: *const Client, key: []const u8, new_key: []const u8) !bool {
    return self.run(Connection.renamenx, .{ key, new_key });
}

pub fn copy(self: *const Client, source: []const u8, destination: []const u8, opts: CopyOpts) !bool {
    return self.run(Connection.copy, .{ source, destination, opts });
}

pub fn expiretime(self: *const Client, key: []const u8) !ExpireTime {
    return self.run(Connection.expiretime, .{key});
}

pub fn keyType(self: *const Client, key: []const u8) !KeyType {
    return self.run(Connection.keyType, .{key});
}

// --- Hash commands ---

/// See `Connection.hget`. The result holds a pooled connection until
/// `deinit`.
pub fn hget(self: *const Client, key: []const u8, field: []const u8) !BorrowedString {
    return self.run(Connection.hget, .{ key, field });
}

pub fn hgetAlloc(self: *const Client, allocator: Allocator, key: []const u8, field: []const u8) !?[]u8 {
    return self.run(Connection.hgetAlloc, .{ allocator, key, field });
}

pub fn hgetBuf(self: *const Client, buf: []u8, key: []const u8, field: []const u8) !?[]u8 {
    return self.run(Connection.hgetBuf, .{ buf, key, field });
}

pub fn hset(self: *const Client, key: []const u8, field: []const u8, value: []const u8) !i64 {
    return self.run(Connection.hset, .{ key, field, value });
}

pub fn hmset(self: *const Client, key: []const u8, fields: []const FieldValue) !i64 {
    return self.run(Connection.hmset, .{ key, fields });
}

pub fn hdel(self: *const Client, key: []const u8, fields: []const []const u8) !i64 {
    return self.run(Connection.hdel, .{ key, fields });
}

pub fn hexists(self: *const Client, key: []const u8, field: []const u8) !bool {
    return self.run(Connection.hexists, .{ key, field });
}

pub fn hlen(self: *const Client, key: []const u8) !i64 {
    return self.run(Connection.hlen, .{key});
}

pub fn hincrby(self: *const Client, key: []const u8, field: []const u8, delta: i64) !i64 {
    return self.run(Connection.hincrby, .{ key, field, delta });
}

pub fn hincrbyfloat(self: *const Client, key: []const u8, field: []const u8, delta: f64) !f64 {
    return self.run(Connection.hincrbyfloat, .{ key, field, delta });
}

pub fn hsetnx(self: *const Client, key: []const u8, field: []const u8, value: []const u8) !bool {
    return self.run(Connection.hsetnx, .{ key, field, value });
}

/// See `Connection.hgetall`. The iterator holds a pooled connection until
/// `deinit`.
pub fn hgetall(self: *const Client, key: []const u8) !iterator.FieldValueIterator {
    return self.run(Connection.hgetall, .{key});
}

pub fn hgetallAlloc(self: *const Client, allocator: Allocator, key: []const u8) ![]FieldValue {
    return self.run(Connection.hgetallAlloc, .{ allocator, key });
}

/// See `Connection.hkeys`. The iterator holds a pooled connection until
/// `deinit`.
pub fn hkeys(self: *const Client, key: []const u8) !iterator.StringIterator {
    return self.run(Connection.hkeys, .{key});
}

pub fn hkeysAlloc(self: *const Client, allocator: Allocator, key: []const u8) ![][]u8 {
    return self.run(Connection.hkeysAlloc, .{ allocator, key });
}

/// See `Connection.hvals`. The iterator holds a pooled connection until
/// `deinit`.
pub fn hvals(self: *const Client, key: []const u8) !iterator.StringIterator {
    return self.run(Connection.hvals, .{key});
}

pub fn hvalsAlloc(self: *const Client, allocator: Allocator, key: []const u8) ![][]u8 {
    return self.run(Connection.hvalsAlloc, .{ allocator, key });
}

/// See `Connection.hmget`. The iterator holds a pooled connection until
/// `deinit`.
pub fn hmget(self: *const Client, key: []const u8, fields: []const []const u8) !iterator.NullableStringIterator {
    return self.run(Connection.hmget, .{ key, fields });
}

pub fn hmgetAlloc(self: *const Client, allocator: Allocator, key: []const u8, fields: []const []const u8) ![]?[]u8 {
    return self.run(Connection.hmgetAlloc, .{ allocator, key, fields });
}

// --- List commands ---

pub fn lpush(self: *const Client, key: []const u8, elements: []const []const u8) !i64 {
    return self.run(Connection.lpush, .{ key, elements });
}

pub fn rpush(self: *const Client, key: []const u8, elements: []const []const u8) !i64 {
    return self.run(Connection.rpush, .{ key, elements });
}

/// See `Connection.lpop`. The result holds a pooled connection until
/// `deinit`.
pub fn lpop(self: *const Client, key: []const u8) !BorrowedString {
    return self.run(Connection.lpop, .{key});
}

pub fn lpopAlloc(self: *const Client, allocator: Allocator, key: []const u8) !?[]u8 {
    return self.run(Connection.lpopAlloc, .{ allocator, key });
}

pub fn lpopBuf(self: *const Client, buf: []u8, key: []const u8) !?[]u8 {
    return self.run(Connection.lpopBuf, .{ buf, key });
}

/// See `Connection.rpop`. The result holds a pooled connection until
/// `deinit`.
pub fn rpop(self: *const Client, key: []const u8) !BorrowedString {
    return self.run(Connection.rpop, .{key});
}

pub fn rpopAlloc(self: *const Client, allocator: Allocator, key: []const u8) !?[]u8 {
    return self.run(Connection.rpopAlloc, .{ allocator, key });
}

pub fn rpopBuf(self: *const Client, buf: []u8, key: []const u8) !?[]u8 {
    return self.run(Connection.rpopBuf, .{ buf, key });
}

/// See `Connection.lpopCount`. The iterator holds a pooled connection until
/// `deinit`.
pub fn lpopCount(self: *const Client, key: []const u8, count: usize) !iterator.StringIterator {
    return self.run(Connection.lpopCount, .{ key, count });
}

pub fn lpopCountAlloc(self: *const Client, allocator: Allocator, key: []const u8, count: usize) ![][]u8 {
    return self.run(Connection.lpopCountAlloc, .{ allocator, key, count });
}

/// See `Connection.rpopCount`. The iterator holds a pooled connection until
/// `deinit`.
pub fn rpopCount(self: *const Client, key: []const u8, count: usize) !iterator.StringIterator {
    return self.run(Connection.rpopCount, .{ key, count });
}

pub fn rpopCountAlloc(self: *const Client, allocator: Allocator, key: []const u8, count: usize) ![][]u8 {
    return self.run(Connection.rpopCountAlloc, .{ allocator, key, count });
}

/// See `Connection.blpop`. The result holds a pooled connection until
/// `deinit`, and so does the wait. If the connection breaks while waiting,
/// the command is retried and its timeout starts again.
pub fn blpop(self: *const Client, keys: []const []const u8, timeout: ?std.Io.Duration) !BorrowedKeyValue {
    return self.run(Connection.blpop, .{ keys, timeout });
}

/// See `Connection.brpop`. The result holds a pooled connection until
/// `deinit`.
pub fn brpop(self: *const Client, keys: []const []const u8, timeout: ?std.Io.Duration) !BorrowedKeyValue {
    return self.run(Connection.brpop, .{ keys, timeout });
}

pub fn blpopAlloc(self: *const Client, allocator: Allocator, keys: []const []const u8, timeout: ?std.Io.Duration) !?KeyValue {
    return self.run(Connection.blpopAlloc, .{ allocator, keys, timeout });
}

pub fn brpopAlloc(self: *const Client, allocator: Allocator, keys: []const []const u8, timeout: ?std.Io.Duration) !?KeyValue {
    return self.run(Connection.brpopAlloc, .{ allocator, keys, timeout });
}

pub fn blpopBuf(self: *const Client, buf: []u8, keys: []const []const u8, timeout: ?std.Io.Duration) !?KeyValue {
    return self.run(Connection.blpopBuf, .{ buf, keys, timeout });
}

pub fn brpopBuf(self: *const Client, buf: []u8, keys: []const []const u8, timeout: ?std.Io.Duration) !?KeyValue {
    return self.run(Connection.brpopBuf, .{ buf, keys, timeout });
}

/// See `Connection.lmove`. The result holds a pooled connection until
/// `deinit`.
pub fn lmove(self: *const Client, source: []const u8, destination: []const u8, from: ListEnd, to: ListEnd) !BorrowedString {
    return self.run(Connection.lmove, .{ source, destination, from, to });
}

pub fn lmoveAlloc(self: *const Client, allocator: Allocator, source: []const u8, destination: []const u8, from: ListEnd, to: ListEnd) !?[]u8 {
    return self.run(Connection.lmoveAlloc, .{ allocator, source, destination, from, to });
}

pub fn lmoveBuf(self: *const Client, buf: []u8, source: []const u8, destination: []const u8, from: ListEnd, to: ListEnd) !?[]u8 {
    return self.run(Connection.lmoveBuf, .{ buf, source, destination, from, to });
}

/// See `Connection.blmove`. The result holds a pooled connection until
/// `deinit`, and so does the wait. If the connection breaks while waiting,
/// the command is retried and its timeout starts again.
pub fn blmove(self: *const Client, source: []const u8, destination: []const u8, from: ListEnd, to: ListEnd, timeout: ?std.Io.Duration) !BorrowedString {
    return self.run(Connection.blmove, .{ source, destination, from, to, timeout });
}

pub fn blmoveAlloc(self: *const Client, allocator: Allocator, source: []const u8, destination: []const u8, from: ListEnd, to: ListEnd, timeout: ?std.Io.Duration) !?[]u8 {
    return self.run(Connection.blmoveAlloc, .{ allocator, source, destination, from, to, timeout });
}

pub fn blmoveBuf(self: *const Client, buf: []u8, source: []const u8, destination: []const u8, from: ListEnd, to: ListEnd, timeout: ?std.Io.Duration) !?[]u8 {
    return self.run(Connection.blmoveBuf, .{ buf, source, destination, from, to, timeout });
}

pub fn linsert(self: *const Client, key: []const u8, position: InsertPosition, pivot: []const u8, element: []const u8) !i64 {
    return self.run(Connection.linsert, .{ key, position, pivot, element });
}

pub fn lpos(self: *const Client, key: []const u8, element: []const u8) !?i64 {
    return self.run(Connection.lpos, .{ key, element });
}

pub fn llen(self: *const Client, key: []const u8) !i64 {
    return self.run(Connection.llen, .{key});
}

/// See `Connection.lrange`. The iterator holds a pooled connection until
/// `deinit`.
pub fn lrange(self: *const Client, key: []const u8, start: i64, stop: i64) !iterator.StringIterator {
    return self.run(Connection.lrange, .{ key, start, stop });
}

pub fn lrangeAlloc(self: *const Client, allocator: Allocator, key: []const u8, start: i64, stop: i64) ![][]u8 {
    return self.run(Connection.lrangeAlloc, .{ allocator, key, start, stop });
}

/// See `Connection.lindex`. The result holds a pooled connection until
/// `deinit`.
pub fn lindex(self: *const Client, key: []const u8, index: i64) !BorrowedString {
    return self.run(Connection.lindex, .{ key, index });
}

pub fn lindexAlloc(self: *const Client, allocator: Allocator, key: []const u8, index: i64) !?[]u8 {
    return self.run(Connection.lindexAlloc, .{ allocator, key, index });
}

pub fn lindexBuf(self: *const Client, buf: []u8, key: []const u8, index: i64) !?[]u8 {
    return self.run(Connection.lindexBuf, .{ buf, key, index });
}

pub fn lset(self: *const Client, key: []const u8, index: i64, element: []const u8) !void {
    return self.run(Connection.lset, .{ key, index, element });
}

pub fn lrem(self: *const Client, key: []const u8, count: i64, element: []const u8) !i64 {
    return self.run(Connection.lrem, .{ key, count, element });
}

pub fn ltrim(self: *const Client, key: []const u8, start: i64, stop: i64) !void {
    return self.run(Connection.ltrim, .{ key, start, stop });
}

// --- Set commands ---

pub fn sadd(self: *const Client, key: []const u8, members: []const []const u8) !i64 {
    return self.run(Connection.sadd, .{ key, members });
}

pub fn srem(self: *const Client, key: []const u8, members: []const []const u8) !i64 {
    return self.run(Connection.srem, .{ key, members });
}

pub fn scard(self: *const Client, key: []const u8) !i64 {
    return self.run(Connection.scard, .{key});
}

pub fn sismember(self: *const Client, key: []const u8, member: []const u8) !bool {
    return self.run(Connection.sismember, .{ key, member });
}

/// See `Connection.smembers`. The iterator holds a pooled connection until
/// `deinit`.
pub fn smembers(self: *const Client, key: []const u8) !iterator.StringIterator {
    return self.run(Connection.smembers, .{key});
}

pub fn smembersAlloc(self: *const Client, allocator: Allocator, key: []const u8) ![][]u8 {
    return self.run(Connection.smembersAlloc, .{ allocator, key });
}

/// See `Connection.sinter`. The iterator holds a pooled connection until
/// `deinit`.
pub fn sinter(self: *const Client, keys: []const []const u8) !iterator.StringIterator {
    return self.run(Connection.sinter, .{keys});
}

pub fn sinterAlloc(self: *const Client, allocator: Allocator, keys: []const []const u8) ![][]u8 {
    return self.run(Connection.sinterAlloc, .{ allocator, keys });
}

/// See `Connection.sunion`. The iterator holds a pooled connection until
/// `deinit`.
pub fn sunion(self: *const Client, keys: []const []const u8) !iterator.StringIterator {
    return self.run(Connection.sunion, .{keys});
}

pub fn sunionAlloc(self: *const Client, allocator: Allocator, keys: []const []const u8) ![][]u8 {
    return self.run(Connection.sunionAlloc, .{ allocator, keys });
}

/// See `Connection.sdiff`. The iterator holds a pooled connection until
/// `deinit`.
pub fn sdiff(self: *const Client, keys: []const []const u8) !iterator.StringIterator {
    return self.run(Connection.sdiff, .{keys});
}

pub fn sdiffAlloc(self: *const Client, allocator: Allocator, keys: []const []const u8) ![][]u8 {
    return self.run(Connection.sdiffAlloc, .{ allocator, keys });
}

pub fn smove(self: *const Client, source: []const u8, destination: []const u8, member: []const u8) !bool {
    return self.run(Connection.smove, .{ source, destination, member });
}

/// See `Connection.srandmember`. The result holds a pooled connection until
/// `deinit`.
pub fn srandmember(self: *const Client, key: []const u8) !BorrowedString {
    return self.run(Connection.srandmember, .{key});
}

pub fn srandmemberAlloc(self: *const Client, allocator: Allocator, key: []const u8) !?[]u8 {
    return self.run(Connection.srandmemberAlloc, .{ allocator, key });
}

pub fn srandmemberBuf(self: *const Client, buf: []u8, key: []const u8) !?[]u8 {
    return self.run(Connection.srandmemberBuf, .{ buf, key });
}

/// See `Connection.srandmemberCount`. The iterator holds a pooled
/// connection until `deinit`.
pub fn srandmemberCount(self: *const Client, key: []const u8, count: i64) !iterator.StringIterator {
    return self.run(Connection.srandmemberCount, .{ key, count });
}

pub fn srandmemberCountAlloc(self: *const Client, allocator: Allocator, key: []const u8, count: i64) ![][]u8 {
    return self.run(Connection.srandmemberCountAlloc, .{ allocator, key, count });
}

/// See `Connection.spop`. The result holds a pooled connection until
/// `deinit`.
pub fn spop(self: *const Client, key: []const u8) !BorrowedString {
    return self.run(Connection.spop, .{key});
}

pub fn spopAlloc(self: *const Client, allocator: Allocator, key: []const u8) !?[]u8 {
    return self.run(Connection.spopAlloc, .{ allocator, key });
}

pub fn spopBuf(self: *const Client, buf: []u8, key: []const u8) !?[]u8 {
    return self.run(Connection.spopBuf, .{ buf, key });
}

// --- Sorted set commands ---

pub fn zadd(self: *const Client, key: []const u8, members: []const MemberScore) !i64 {
    return self.run(Connection.zadd, .{ key, members });
}

pub fn zrem(self: *const Client, key: []const u8, members: []const []const u8) !i64 {
    return self.run(Connection.zrem, .{ key, members });
}

pub fn zscore(self: *const Client, key: []const u8, member: []const u8) !?f64 {
    return self.run(Connection.zscore, .{ key, member });
}

pub fn zincrby(self: *const Client, key: []const u8, member: []const u8, delta: f64) !f64 {
    return self.run(Connection.zincrby, .{ key, member, delta });
}

pub fn zcard(self: *const Client, key: []const u8) !i64 {
    return self.run(Connection.zcard, .{key});
}

pub fn zcount(self: *const Client, key: []const u8, min: f64, max: f64) !i64 {
    return self.run(Connection.zcount, .{ key, min, max });
}

pub fn zrank(self: *const Client, key: []const u8, member: []const u8) !?i64 {
    return self.run(Connection.zrank, .{ key, member });
}

pub fn zrevrank(self: *const Client, key: []const u8, member: []const u8) !?i64 {
    return self.run(Connection.zrevrank, .{ key, member });
}

/// See `Connection.zrange`. The iterator holds a pooled connection until
/// `deinit`.
pub fn zrange(self: *const Client, key: []const u8, start: i64, stop: i64) !iterator.StringIterator {
    return self.run(Connection.zrange, .{ key, start, stop });
}

pub fn zrangeAlloc(self: *const Client, allocator: Allocator, key: []const u8, start: i64, stop: i64) ![][]u8 {
    return self.run(Connection.zrangeAlloc, .{ allocator, key, start, stop });
}

/// See `Connection.zrangeWithScores`. The iterator holds a pooled connection until
/// `deinit`.
pub fn zrangeWithScores(self: *const Client, key: []const u8, start: i64, stop: i64) !iterator.MemberScoreIterator {
    return self.run(Connection.zrangeWithScores, .{ key, start, stop });
}

pub fn zrangeWithScoresAlloc(self: *const Client, allocator: Allocator, key: []const u8, start: i64, stop: i64) ![]MemberScore {
    return self.run(Connection.zrangeWithScoresAlloc, .{ allocator, key, start, stop });
}

/// See `Connection.zrevrange`. The iterator holds a pooled connection until
/// `deinit`.
pub fn zrevrange(self: *const Client, key: []const u8, start: i64, stop: i64) !iterator.StringIterator {
    return self.run(Connection.zrevrange, .{ key, start, stop });
}

pub fn zrevrangeAlloc(self: *const Client, allocator: Allocator, key: []const u8, start: i64, stop: i64) ![][]u8 {
    return self.run(Connection.zrevrangeAlloc, .{ allocator, key, start, stop });
}

/// See `Connection.zrevrangeWithScores`. The iterator holds a pooled connection until
/// `deinit`.
pub fn zrevrangeWithScores(self: *const Client, key: []const u8, start: i64, stop: i64) !iterator.MemberScoreIterator {
    return self.run(Connection.zrevrangeWithScores, .{ key, start, stop });
}

pub fn zrevrangeWithScoresAlloc(self: *const Client, allocator: Allocator, key: []const u8, start: i64, stop: i64) ![]MemberScore {
    return self.run(Connection.zrevrangeWithScoresAlloc, .{ allocator, key, start, stop });
}

/// See `Connection.zrangebyscore`. The iterator holds a pooled connection until
/// `deinit`.
pub fn zrangebyscore(self: *const Client, key: []const u8, min: f64, max: f64) !iterator.StringIterator {
    return self.run(Connection.zrangebyscore, .{ key, min, max });
}

pub fn zrangebyscoreAlloc(self: *const Client, allocator: Allocator, key: []const u8, min: f64, max: f64) ![][]u8 {
    return self.run(Connection.zrangebyscoreAlloc, .{ allocator, key, min, max });
}

/// See `Connection.zrangebyscoreWithScores`. The iterator holds a pooled connection until
/// `deinit`.
pub fn zrangebyscoreWithScores(self: *const Client, key: []const u8, min: f64, max: f64) !iterator.MemberScoreIterator {
    return self.run(Connection.zrangebyscoreWithScores, .{ key, min, max });
}

pub fn zrangebyscoreWithScoresAlloc(self: *const Client, allocator: Allocator, key: []const u8, min: f64, max: f64) ![]MemberScore {
    return self.run(Connection.zrangebyscoreWithScoresAlloc, .{ allocator, key, min, max });
}

/// See `Connection.zpopmin`. The iterator holds a pooled connection until
/// `deinit`.
pub fn zpopmin(self: *const Client, key: []const u8, count: usize) !iterator.MemberScoreIterator {
    return self.run(Connection.zpopmin, .{ key, count });
}

pub fn zpopminAlloc(self: *const Client, allocator: Allocator, key: []const u8, count: usize) ![]MemberScore {
    return self.run(Connection.zpopminAlloc, .{ allocator, key, count });
}

/// See `Connection.zpopmax`. The iterator holds a pooled connection until
/// `deinit`.
pub fn zpopmax(self: *const Client, key: []const u8, count: usize) !iterator.MemberScoreIterator {
    return self.run(Connection.zpopmax, .{ key, count });
}

pub fn zpopmaxAlloc(self: *const Client, allocator: Allocator, key: []const u8, count: usize) ![]MemberScore {
    return self.run(Connection.zpopmaxAlloc, .{ allocator, key, count });
}

// --- Scan commands ---

/// See `Connection.scan`. Each page holds a pooled connection until
/// `deinit`, and the next page may use another one.
pub fn scan(self: *const Client, cursor: u64, opts: ScanOpts) !iterator.StringScanPage {
    return self.run(Connection.scan, .{ cursor, opts });
}

/// See `Connection.hscan`. Each page holds a pooled connection until
/// `deinit`.
pub fn hscan(self: *const Client, key: []const u8, cursor: u64, opts: ScanOpts) !iterator.FieldValueScanPage {
    return self.run(Connection.hscan, .{ key, cursor, opts });
}

/// See `Connection.sscan`. Each page holds a pooled connection until
/// `deinit`.
pub fn sscan(self: *const Client, key: []const u8, cursor: u64, opts: ScanOpts) !iterator.StringScanPage {
    return self.run(Connection.sscan, .{ key, cursor, opts });
}

/// See `Connection.zscan`. Each page holds a pooled connection until
/// `deinit`.
pub fn zscan(self: *const Client, key: []const u8, cursor: u64, opts: ScanOpts) !iterator.MemberScoreScanPage {
    return self.run(Connection.zscan, .{ key, cursor, opts });
}

// --- Server commands ---

pub fn ping(self: *const Client) !void {
    return self.run(Connection.ping, .{});
}

pub fn flushdb(self: *const Client) !void {
    return self.run(Connection.flushdb, .{});
}

pub fn dbsize(self: *const Client) !i64 {
    return self.run(Connection.dbsize, .{});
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

    try client.set("client_tls_key", "value", .persist);
    const value = (try client.getAlloc(gpa, "client_tls_key")).?;
    defer gpa.free(value);
    try std.testing.expectEqualStrings("value", value);
    _ = try client.del(&.{"client_tls_key"});
}

test "Client replaces a TLS connection the server closed while idle" {
    if (!tls.enabled) return error.SkipZigTest;
    const io = std.testing.io;
    var client = try Client.init(std.testing.allocator, io, "localhost:26381", .{
        // Replaced before the command is sent, so without a retry.
        .retry_attempts = 0,
        .tls = .{
            .ca = .{ .file = "testdata/tls/ca.pem" },
            .client_cert = .{ .cert_file = "testdata/tls/client.pem", .key_file = "testdata/tls/client-key.pem" },
        },
    });
    defer client.deinit();

    const S = struct {
        fn setTimeout(c: *Client, seconds: []const u8) !void {
            var reply = try c.query("CONFIG", &.{ "SET", "timeout", seconds });
            defer reply.deinit();
            try std.testing.expectEqualStrings("OK", (try reply.readString()).?);
        }
    };
    try S.setTimeout(&client, "1");
    defer S.setTimeout(&client, "0") catch |err| std.debug.panic("resetting the timeout failed: {}", .{err});
    try client.ping();
    try io.sleep(.fromMilliseconds(2500), .awake);
    try client.ping();
}

test "Client get/set" {
    var client = try Client.init(std.testing.allocator, std.testing.io, "127.0.0.1:26379", .{});
    defer client.deinit();

    try client.set("client_test_key", "client_test_value", .persist);

    const value = try client.getAlloc(std.testing.allocator, "client_test_key");
    defer if (value) |v| std.testing.allocator.free(v);

    try std.testing.expect(value != null);
    try std.testing.expectEqualStrings("client_test_value", value.?);
}

test "Client auth" {
    const io = std.testing.io;
    var client = try Client.init(std.testing.allocator, io, "127.0.0.1:26380", .{ .username = "alice", .password = "wonderland" });
    defer client.deinit();

    try client.set("client_auth_key", "v", .persist);
    {
        // Through query, which takes the other path to a pooled connection.
        var value = try client.get("client_auth_key");
        defer value.deinit();
        try std.testing.expectEqualStrings("v", value.value.?);
    }

    // A rejected password isn't retried: with a retry, this would wait.
    var rejected = try Client.init(std.testing.allocator, io, "127.0.0.1:26380", .{ .password = "wrong", .min_retry_backoff = .fromSeconds(5) });
    defer rejected.deinit();
    const start = std.Io.Clock.awake.now(io);
    try std.testing.expectError(error.AuthenticationFailed, rejected.ping());
    try std.testing.expectError(error.AuthenticationFailed, rejected.get("client_auth_key"));
    try std.testing.expect(start.durationTo(std.Io.Clock.awake.now(io)).toMilliseconds() < 1000);
}

test "Client database" {
    const io = std.testing.io;
    var db0 = try Client.init(std.testing.allocator, io, "127.0.0.1:26379", .{});
    defer db0.deinit();
    var db2 = try Client.init(std.testing.allocator, io, "127.0.0.1:26379", .{ .database = 2 });
    defer db2.deinit();

    _ = try db0.del(&.{"client_database_key"});
    try db2.set("client_database_key", "v", .persist);
    try std.testing.expectEqual(0, try db0.exists(&.{"client_database_key"}));
    {
        // A result that holds its connection.
        var value = try db2.get("client_database_key");
        defer value.deinit();
        try std.testing.expectEqualStrings("v", value.value.?);
    }
    _ = try db2.del(&.{"client_database_key"});

    // A rejected database isn't retried: with a retry, this would wait.
    var rejected = try Client.init(std.testing.allocator, io, "127.0.0.1:26379", .{ .database = 1000, .min_retry_backoff = .fromSeconds(5) });
    defer rejected.deinit();
    const start = std.Io.Clock.awake.now(io);
    try std.testing.expectError(error.InvalidDatabase, rejected.ping());
    try std.testing.expect(start.durationTo(std.Io.Clock.awake.now(io)).toMilliseconds() < 1000);
}

test "Client get holds the connection until deinit" {
    var client = try Client.init(std.testing.allocator, std.testing.io, "127.0.0.1:26379", .{ .max_idle = 1 });
    defer client.deinit();

    try client.set("client_borrowed", "value", .persist);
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
    try std.testing.expectError(error.WrongType, client.get("client_borrowed_list"));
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

    try client.set("client_counter", "100", .persist);

    const val1 = try client.incrby("client_counter", 10);
    try std.testing.expectEqual(110, val1);

    const val2 = try client.decrby("client_counter", 5);
    try std.testing.expectEqual(105, val2);
}

test "Client del" {
    var client = try Client.init(std.testing.allocator, std.testing.io, "127.0.0.1:26379", .{});
    defer client.deinit();

    try client.set("client_delete_key", "to_delete", .persist);
    const deleted = try client.del(&.{"client_delete_key"});
    try std.testing.expectEqual(1, deleted);

    var buf: [1024]u8 = undefined;
    const value = try client.getBuf(&buf, "client_delete_key");
    try std.testing.expect(value == null);
}

test "Client commands with many keys" {
    const gpa = std.testing.allocator;
    var client = try Client.init(gpa, std.testing.io, "127.0.0.1:26379", .{ .max_idle = 1 });
    defer client.deinit();

    // More arguments than fit in the write buffer at once.
    var names: [1000][16]u8 = undefined;
    var keys: [1000][]const u8 = undefined;
    var pairs: [1000]KeyValue = undefined;
    for (&names, &keys, &pairs, 0..) |*name, *key, *pair, i| {
        key.* = try std.fmt.bufPrint(name, "client_many:{d}", .{i});
        pair.* = .{ .key = key.*, .value = "x" };
    }
    _ = try client.del(&keys);
    try client.mset(&pairs);
    try std.testing.expectEqual(1000, try client.exists(&keys));
    {
        var values = try client.mget(&keys);
        defer values.deinit();
        try std.testing.expectEqual(1000, values.remaining());
    }
    {
        // A one-shot copy gives the connection back at once.
        var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
        defer arena.deinit();
        const values = try client.mgetAlloc(arena.allocator(), &keys);
        try std.testing.expectEqual(1000, values.len);
        try std.testing.expect(client.pool.stats().idle > 0);

        // So does an error reply.
        try std.testing.expectError(error.WrongType, client.lrangeAlloc(arena.allocator(), keys[0], 0, -1));
        try std.testing.expect(client.pool.stats().idle > 0);
    }
    try std.testing.expectEqual(1000, try client.del(&keys));
    try std.testing.expect(client.pool.stats().idle > 0);
}

test "Client closes the connection of a pipeline dropped with queued commands" {
    var client = try Client.init(std.testing.allocator, std.testing.io, "127.0.0.1:26379", .{ .max_idle = 1 });
    defer client.deinit();
    try client.set("client_pipe_drop", "1", .persist);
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
    try client.set("error_test_key", "not_a_number", .persist);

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
        try client.set(try std.fmt.bufPrint(&name_buf, "client_scan:{d}", .{i}), "x", .persist);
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

    try client.set("client_getbuf_key", "0123456789", .persist);

    var buf: [4]u8 = undefined;
    try std.testing.expectError(error.ValueTooLarge, client.getBuf(&buf, "client_getbuf_key"));

    // The value was skipped, so the connection went back to the pool.
    try std.testing.expect(client.pool.stats().idle > 0);
    try client.ping();
}

test "Client query returns the connection when the reply is closed early" {
    var client = try Client.init(std.testing.allocator, std.testing.io, "127.0.0.1:26379", .{ .max_idle = 1 });
    defer client.deinit();

    try client.set("client_query_a", "1", .persist);
    try client.set("client_query_b", "2", .persist);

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
    try client.set("client_query_big", value, .persist);
    try client.set("client_query_small", "small", .persist);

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

test "takeConnection" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    var client = try Client.init(gpa, io, "127.0.0.1:26379", .{ .max_size = 1, .database = 1, .acquire_timeout = .fromMilliseconds(100) });
    defer client.deinit();

    _ = try client.del(&.{"take_connection_key"});
    // The idle connection is taken out of the pool.
    try std.testing.expectEqual(1, client.pool.stats().idle);
    const conn = try client.withOptions(.{ .read_timeout = .fromSeconds(60) }).takeConnection();
    defer client.closeConnection(conn);
    try std.testing.expectEqual(resource_pool.Stats{ .open = 0, .idle = 0, .waiting = 0 }, client.pool.stats());
    try std.testing.expectEqual(std.Io.Timeout{ .duration = .{ .raw = .fromSeconds(60), .clock = .awake } }, conn.read_timeout);

    // It's in the client's database, and runs commands that change its
    // state, while the pool opens another connection for the client.
    {
        var reply = try conn.query("MULTI", &.{});
        defer reply.deinit();
        try std.testing.expectEqualStrings("OK", try reply.readStatus());
    }
    {
        var reply = try conn.query("SET", &.{ "take_connection_key", "a" });
        defer reply.deinit();
        try std.testing.expectEqualStrings("QUEUED", try reply.readStatus());
    }
    try std.testing.expect(try client.setnx("take_connection_key", "b", .persist));
    {
        var reply = try conn.query("EXEC", &.{});
        defer reply.deinit();
        try std.testing.expectEqual(1, try reply.readArray());
        try std.testing.expectEqualStrings("OK", try reply.readStatus());
    }
    var buf: [8]u8 = undefined;
    try std.testing.expectEqualStrings("a", (try client.getBuf(&buf, "take_connection_key")).?);
    _ = try client.del(&.{"take_connection_key"});
}

test "withOptions" {
    const io = std.testing.io;
    var client = try Client.init(std.testing.allocator, io, "127.0.0.1:26379", .{ .max_size = 1, .acquire_timeout = .fromSeconds(10) });
    defer client.deinit();

    // The copy's settings apply to its commands, and the client's own to the
    // next command on the same connection.
    const slow = client.withOptions(.{
        .read_timeout = .fromSeconds(60),
        .write_timeout = no_timeout,
        .log_error_replies = true,
    });
    var attempts: usize = 0;
    var conn = try slow.acquire(&attempts);
    try std.testing.expectEqual(std.Io.Timeout{ .duration = .{ .raw = .fromSeconds(60), .clock = .awake } }, conn.read_timeout);
    try std.testing.expectEqual(conn.read_timeout, conn.stream_reader.timeout);
    try std.testing.expectEqual(std.Io.Timeout.none, conn.stream_writer.timeout);
    try std.testing.expect(conn.log_error_replies);
    client.pool.release(conn);

    conn = try client.acquire(&attempts);
    try std.testing.expectEqual(std.Io.Timeout{ .duration = .{ .raw = .fromSeconds(5), .clock = .awake } }, conn.read_timeout);
    try std.testing.expectEqual(std.Io.Timeout{ .duration = .{ .raw = .fromSeconds(5), .clock = .awake } }, conn.stream_writer.timeout);
    try std.testing.expect(!conn.log_error_replies);
    client.pool.release(conn);

    // Fields left null keep the current value.
    const once = slow.withOptions(.{ .retry_attempts = 0 });
    try std.testing.expectEqual(0, once.retry_attempts);
    try std.testing.expectEqual(slow.read_timeout, once.read_timeout);
    try std.testing.expectEqual(client.min_retry_backoff, once.min_retry_backoff);

    // The copy waits for a connection only as long as it says, where the
    // client would wait 10 seconds.
    _ = try client.del(&.{"with_options_list"});
    _ = try client.rpush("with_options_list", &.{"a"});
    {
        var it = try client.lrange("with_options_list", 0, -1);
        defer it.deinit();
        const start = std.Io.Clock.awake.now(io);
        try std.testing.expectError(error.PoolTimeout, client.withOptions(.{ .acquire_timeout = .fromMilliseconds(20) }).ping());
        try std.testing.expect(start.durationTo(std.Io.Clock.awake.now(io)).toMilliseconds() < 1000);
    }
    _ = try client.del(&.{"with_options_list"});
}

test "withOptions turns off retries" {
    const io = std.testing.io;
    var server: testing.FakeServer = try .init(io);
    defer server.deinit(io);
    const S = struct {
        fn serve(srv: *testing.FakeServer, _io: std.Io) !void {
            // The first connection closes without answering, and the second
            // answers, which a retry would reach.
            try srv.serve(_io, &.{""}, .close);
            try srv.serve(_io, &.{"+PONG\r\n"}, .hold);
        }
    };
    var serving = try io.concurrent(S.serve, .{ &server, io });
    defer serving.cancel(io) catch {};

    var buf: [32]u8 = undefined;
    var client = try initFake(&server, &buf, .{});
    defer client.deinit();
    try std.testing.expectError(error.EndOfStream, client.withOptions(.{ .retry_attempts = 0 }).ping());
    try client.ping();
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
    try std.testing.expect(!try client.retry(&attempts, "acquire", error.InvalidDatabase));
    try std.testing.expect(!try client.retry(&attempts, "acquire", error.PoolTimeout));
    try std.testing.expect(!try client.retry(&attempts, "acquire", error.TlsNotEnabled));
    try std.testing.expect(!try client.retry(&attempts, "acquire", error.CertificateIssuerNotFound));
    try std.testing.expect(!try client.retry(&attempts, "operation", error.TlsAlertCertificateRequired));
    try std.testing.expectEqual(0, attempts);
    try std.testing.expect(try client.retry(&attempts, "operation", error.ConnectionResetByPeer));
    try std.testing.expectEqual(1, attempts);
}

test "a command is retried until its reply starts" {
    const io = std.testing.io;
    var server: testing.FakeServer = try .init(io);
    defer server.deinit(io);
    const S = struct {
        fn serve(srv: *testing.FakeServer, _io: std.Io) !void {
            // The first connection closes without answering PING. The
            // second answers it, and closes in the middle of the reply to
            // GET.
            try srv.serve(_io, &.{""}, .close);
            try srv.serve(_io, &.{ "+PONG\r\n", "$5\r\nab" }, .close);
        }
    };
    var serving = try io.concurrent(S.serve, .{ &server, io });
    defer serving.cancel(io) catch {};

    var buf: [32]u8 = undefined;
    const server_name = try std.fmt.bufPrint(&buf, "127.0.0.1:{d}", .{server.port()});
    // A retry of GET would wait for a reply that never comes.
    var client = try Client.init(std.testing.allocator, io, server_name, .{ .read_timeout = .fromSeconds(2) });
    defer client.deinit();

    try client.ping();
    var value_buf: [8]u8 = undefined;
    try std.testing.expectError(error.EndOfStream, client.getBuf(&value_buf, "k"));
}

/// A client for `server` that waits at most 2 seconds for a reply, so a
/// test fails instead of hanging.
fn initFake(server: *testing.FakeServer, buf: *[32]u8, options: Options) !Client {
    var opts = options;
    opts.read_timeout = opts.read_timeout orelse .fromSeconds(2);
    return Client.init(std.testing.allocator, std.testing.io, try std.fmt.bufPrint(buf, "127.0.0.1:{d}", .{server.port()}), opts);
}

test "SELECT rejected with BUSY is retried" {
    const io = std.testing.io;
    var server: testing.FakeServer = try .init(io);
    defer server.deinit(io);
    const S = struct {
        fn serve(srv: *testing.FakeServer, _io: std.Io) !void {
            // A script is running on the first connection, and has ended by
            // the second.
            try srv.serve(_io, &.{"-BUSY Redis is busy running a script. You can only call SCRIPT KILL or SHUTDOWN NOSAVE.\r\n"}, .close);
            try srv.serve(_io, &.{ "+OK\r\n", "+PONG\r\n" }, .hold);
        }
    };
    var serving = try io.concurrent(S.serve, .{ &server, io });
    defer serving.cancel(io) catch {};

    var buf: [32]u8 = undefined;
    var client = try initFake(&server, &buf, .{ .database = 1 });
    defer client.deinit();
    try client.ping();
}

test "a read timeout isn't retried" {
    const io = std.testing.io;
    var server: testing.FakeServer = try .init(io);
    defer server.deinit(io);
    var serving = try io.concurrent(testing.FakeServer.serve, .{ &server, io, &.{""}, .hold });
    defer serving.cancel(io) catch {};

    var buf: [32]u8 = undefined;
    var client = try initFake(&server, &buf, .{ .read_timeout = .fromMilliseconds(100) });
    defer client.deinit();
    // A retry would connect again, and wait for a reply that never comes.
    const start = std.Io.Clock.awake.now(io);
    try std.testing.expectError(error.Timeout, client.ping());
    try std.testing.expect(start.durationTo(std.Io.Clock.awake.now(io)).toMilliseconds() < 190);
}

test "temporary error replies are retried" {
    const io = std.testing.io;
    var server: testing.FakeServer = try .init(io);
    defer server.deinit(io);
    const S = struct {
        fn serve(srv: *testing.FakeServer, _io: std.Io) !void {
            try srv.serve(_io, &.{
                "-LOADING Redis is loading the dataset in memory\r\n",
                "+PONG\r\n",
                "-TRYAGAIN\r\n",
                "+PONG\r\n",
                "-READONLY You can't write against a read only replica.\r\n",
            }, .hold);
            // After READONLY, the client connects again.
            try srv.serve(_io, &.{ "+OK\r\n", "-ERR unknown command\r\n" }, .hold);
        }
    };
    var serving = try io.concurrent(S.serve, .{ &server, io });
    defer serving.cancel(io) catch {};

    var buf: [32]u8 = undefined;
    var client = try initFake(&server, &buf, .{});
    defer client.deinit();
    try client.ping();
    {
        var reply = try client.query("PING", &.{});
        defer reply.deinit();
        try std.testing.expectEqualStrings("PONG", (try reply.readString()).?);
    }
    try client.set("k", "v", .persist);
    try std.testing.expectError(error.RedisError, client.ping());
}

test "a temporary error reply is returned once retries run out" {
    const io = std.testing.io;
    var server: testing.FakeServer = try .init(io);
    defer server.deinit(io);
    var serving = try io.concurrent(testing.FakeServer.serve, .{ &server, io, &.{
        "-LOADING Redis is loading the dataset in memory\r\n",
        "-LOADING Redis is loading the dataset in memory\r\n",
        "+PONG\r\n",
    }, .hold });
    defer serving.cancel(io) catch {};

    var buf: [32]u8 = undefined;
    var client = try initFake(&server, &buf, .{});
    defer client.deinit();
    const once = client.withOptions(.{ .retry_attempts = 1 });
    try std.testing.expectError(error.ServerBusy, once.ping());
    // The retry used the second reply.
    try client.withOptions(.{ .retry_attempts = 0 }).ping();
}

test "a healthy idle connection is reused" {
    const io = std.testing.io;
    var server: testing.FakeServer = try .init(io);
    defer server.deinit(io);
    // Both replies on one connection. A new one would get no reply and time
    // out, which isn't retried.
    var serving = try io.concurrent(testing.FakeServer.serve, .{ &server, io, &.{ "+PONG\r\n", "+PONG\r\n" }, .hold });
    defer serving.cancel(io) catch {};

    var buf: [32]u8 = undefined;
    var client = try initFake(&server, &buf, .{ .read_timeout = .fromSeconds(1) });
    defer client.deinit();
    try client.ping();
    try io.sleep(.fromMilliseconds(50), .awake);
    try client.ping();
}

test "an idle connection the server closed is replaced" {
    const io = std.testing.io;
    var server: testing.FakeServer = try .init(io);
    defer server.deinit(io);
    const S = struct {
        fn serve(srv: *testing.FakeServer, _io: std.Io) !void {
            try srv.serve(_io, &.{"+PONG\r\n"}, .close);
            try srv.serve(_io, &.{"+PONG\r\n"}, .hold);
        }
    };
    var serving = try io.concurrent(S.serve, .{ &server, io });
    defer serving.cancel(io) catch {};

    var buf: [32]u8 = undefined;
    // Replaced before the command is sent, so without a retry.
    var client = try initFake(&server, &buf, .{ .retry_attempts = 0 });
    defer client.deinit();
    try client.ping();
    try io.sleep(.fromMilliseconds(50), .awake);
    try client.ping();
}

test "a long error line breaks the connection without a retry" {
    const io = std.testing.io;
    var server: testing.FakeServer = try .init(io);
    defer server.deinit(io);
    const long_error = "-ERR " ++ @as([400]u8, @splat('x')) ++ "\r\n";
    var serving = try io.concurrent(testing.FakeServer.serve, .{ &server, io, &.{ "+PONG\r\n", long_error }, .hold });
    defer serving.cancel(io) catch {};

    var buf: [32]u8 = undefined;
    // A retry would wait for a reply that never comes.
    var client = try initFake(&server, &buf, .{ .read_buffer_size = Connection.min_read_buffer_size });
    defer client.deinit();
    try client.ping();
    try std.testing.expectError(error.StreamTooLong, client.ping());
}

test "too many clients while connecting is retried" {
    const io = std.testing.io;
    var server: testing.FakeServer = try .init(io);
    defer server.deinit(io);
    const S = struct {
        fn serve(srv: *testing.FakeServer, _io: std.Io) !void {
            try srv.serve(_io, &.{"-ERR max number of clients reached\r\n"}, .close);
            try srv.serve(_io, &.{ "+OK\r\n", "+PONG\r\n" }, .hold);
        }
    };
    var serving = try io.concurrent(S.serve, .{ &server, io });
    defer serving.cancel(io) catch {};

    var buf: [32]u8 = undefined;
    var client = try initFake(&server, &buf, .{ .password = "secret" });
    defer client.deinit();
    try client.ping();
}

test "backoff" {
    var client = try Client.init(std.testing.allocator, std.testing.io, "127.0.0.1:26379", .{
        .min_retry_backoff = .fromMilliseconds(10),
        .max_retry_backoff = .fromMilliseconds(30),
    });
    defer client.deinit();
    for (0..20) |_| {
        const first = client.backoff(1).toMilliseconds();
        try std.testing.expect(first >= 5 and first <= 10);
        const second = client.backoff(2).toMilliseconds();
        try std.testing.expect(second >= 10 and second <= 20);
        const capped = client.backoff(100).toMilliseconds();
        try std.testing.expect(capped >= 15 and capped <= 30);
    }
}

test "retry after server restart" {
    const io = std.testing.io;
    var client = try Client.init(std.testing.allocator, io, "127.0.0.1:26379", .{
        .retry_attempts = 5,
        .min_retry_backoff = .fromMilliseconds(100),
    });
    defer client.deinit();

    // Set a key
    try client.set("retry_test_key", "before_restart", .persist);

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
    try client.set("retry_test_key", "after_restart", .persist);

    start_thread.join();

    const value2 = try client.getBuf(&buf, "retry_test_key");
    try std.testing.expectEqualStrings("after_restart", value2.?);
}
