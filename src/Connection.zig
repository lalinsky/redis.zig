const std = @import("std");
const builtin = @import("builtin");
const Allocator = std.mem.Allocator;
const protocol = @import("protocol.zig");
const Pipeline = @import("Pipeline.zig");
const Reply = @import("Reply.zig");
const iterator = @import("iterator.zig");
const borrowed = @import("borrowed.zig");
const stream_io = @import("stream.zig");
const ztls = @import("ztls");
const BorrowedString = borrowed.BorrowedString;
const BorrowedKeyValue = borrowed.BorrowedKeyValue;

const Connection = @This();

const log = std.log.scoped(.redis);

/// The smallest `Options.read_buffer_size`. Status and error lines, such as
/// the reply to a rejected AUTH, have to fit in the read buffer.
pub const min_read_buffer_size = 256;

pub const FieldValue = protocol.FieldValue;
pub const MemberScore = protocol.MemberScore;
pub const KeyValue = protocol.KeyValue;
pub const KeyType = protocol.KeyType;
pub const Expiry = protocol.Expiry;
pub const Ttl = protocol.Ttl;
pub const ExpireTime = protocol.ExpireTime;
pub const ScanOpts = protocol.ScanOpts;
pub const ListEnd = protocol.ListEnd;
pub const InsertPosition = protocol.InsertPosition;
pub const CopyOpts = protocol.CopyOpts;

gpa: Allocator,
io: std.Io,
stream: std.Io.net.Stream,
/// The socket's reader and writer. Without TLS, commands are written to and
/// replies read from them. With TLS, they carry the encrypted records.
stream_reader: stream_io.Reader,
stream_writer: stream_io.Writer,
/// Set on a TLS connection.
tls: ?*Tls = null,
read_buffer: []u8,
write_buffer: []u8,
/// Set while a `Reply` is reading from the connection.
reply_open: bool = false,
/// Commands written by a `Pipeline` whose replies haven't been read yet.
pipelined: usize = 0,
/// Set when an error left the connection out of step with the server, such
/// as a failed read or write. Commands then return `error.ConnectionBroken`.
broken: bool = false,
/// How far the last command got. After an error that broke the connection,
/// it tells whether the server may have run the command.
phase: Phase = .writing,
/// Whether the last command was a blocking one, such as BLPOP, which waits
/// for its reply longer than `read_timeout`.
blocking: bool = false,
/// What an error reply to the last command says about sending it again.
error_reply: ErrorReply = .none,
/// Set once a command got a reply, not counting AUTH while connecting. A
/// connection that was used and then sat idle may have been closed by the
/// server in the meantime.
used: bool = false,
/// How long a read waits for the server, from `Options.read_timeout` or
/// `setTimeouts`.
read_timeout: std.Io.Timeout,
/// From `Options.log_error_replies`.
log_error_replies: bool = false,

pub const Phase = enum {
    /// The command is being written. The server hasn't received all of it,
    /// so it didn't run it.
    writing,
    /// The command was sent, and its reply hasn't started to arrive. The
    /// server may or may not have run it.
    waiting,
    /// The reply started to arrive, so the server ran the command.
    reading,
};

pub const ErrorReply = enum {
    /// No error reply, or one that sending the command again would only
    /// repeat.
    none,
    /// The server can't run the command for a while, such as LOADING while
    /// it loads its data, or TRYAGAIN. It didn't run it, so it can be sent
    /// again later.
    temporary,
    /// The server can't run the command on this connection, but a new one
    /// may: it became a replica after a failover (READONLY), or it has too
    /// many clients and closes the connection.
    reconnect,
};

pub const Options = struct {
    /// At least `min_read_buffer_size`, or `connect` returns
    /// `error.ReadBufferTooSmall`.
    read_buffer_size: usize = 4096,
    write_buffer_size: usize = 4096,
    /// How long opening the connection may take, or null to wait as long as
    /// it takes. It fails with `error.Timeout`. Set it where the `Io`
    /// supports it, such as zio; `Io.Threaded` doesn't yet, and panics.
    connect_timeout: ?std.Io.Duration = null,
    /// The longest each read from the server may wait, or null to wait
    /// forever. A read that runs out of time breaks the connection with
    /// `error.Timeout`. Blocking commands such as BLPOP wait for their reply
    /// up to their own timeout plus 10 seconds instead. Commands that take
    /// longer on the server, such as KEYS or a slow script, need a longer
    /// one. Timeouts need an `Io` that runs network operations in a batch,
    /// such as `Io.Threaded` or zio.
    read_timeout: ?std.Io.Duration = .fromSeconds(5),
    /// The longest each write to the server may wait, or null to wait
    /// forever. A write that runs out of time breaks the connection with
    /// `error.Timeout`.
    write_timeout: ?std.Io.Duration = .fromSeconds(5),
    /// The ACL user to authenticate as. It's only sent with `password`. Null
    /// authenticates as the default user, which is what `requirepass`
    /// protects.
    username: ?[]const u8 = null,
    /// If set, the connection sends AUTH right after connecting. A rejected
    /// password or username, or a server without a password, is
    /// `error.AuthenticationFailed`. Other errors keep their own, such as
    /// `error.ProtectedMode`, and too many clients is `error.RedisError`.
    password: ?[]const u8 = null,
    /// The database to use, selected with SELECT right after connecting
    /// (and AUTH). A rejected SELECT, such as an index past the server's
    /// `databases` setting (16 by default), or anything but 0 in cluster
    /// mode, is `error.InvalidDatabase`. Other errors keep their own, such
    /// as `error.ServerBusy` while a long script runs, or
    /// `error.AuthenticationRequired` without a password.
    database: u32 = 0,
    /// Connect over TLS, with what the context loaded. It has to stay valid
    /// until `connect` returns.
    tls: ?*const TlsContext = null,
    /// Log the message of each command whose reply is an error, such as
    /// `WRONGTYPE Operation against a key holding the wrong kind of value`,
    /// as a warning in the `.redis` scope. Commands return only an error
    /// (see `Reply.ServerError`), so this is how to see what the server
    /// said. It covers commands, `query` and AUTH while connecting, but not
    /// errors inside an array reply or `Pipeline` replies, which carry the
    /// message in `.err`.
    log_error_replies: bool = false,
};

/// The certificates TLS connections use, loaded once and shared by any
/// number of connections.
pub const TlsContext = struct {
    /// What the server's certificate must chain to. Null with
    /// `insecure_skip_verify`.
    trust: ?ztls.TrustStore,
    cert: ?ztls.CertKeyPair,
    server_name: ?[]const u8,
    insecure_skip_verify: bool,

    pub const Options = struct {
        /// The certificate authorities the server's certificate must chain
        /// to.
        ca: Ca = .system,
        /// A client certificate, for a server that requires one, which
        /// Redis does by default (`tls-auth-clients yes`).
        client_cert: ?ClientCert = null,
        /// The name sent as SNI and checked against the server's
        /// certificate. Null is the host connected to. An IP address is
        /// checked against the certificate's IP addresses.
        server_name: ?[]const u8 = null,
        /// Accept any certificate, checking nothing. For tests only.
        insecure_skip_verify: bool = false,
    };

    pub const Ca = union(enum) {
        /// The system's certificate authorities.
        system,
        /// A PEM file with one or more certificates.
        file: []const u8,
    };

    /// PEM files with the certificate chain, leaf first, and its private
    /// key.
    pub const ClientCert = struct {
        cert_file: []const u8,
        key_file: []const u8,
    };

    /// Load the certificates. Without TLS in the build, this fails with
    /// `error.TlsNotEnabled`, unless there's nothing to load. The context
    /// keeps a reference to `server_name`.
    pub fn init(gpa: Allocator, io: std.Io, options: TlsContext.Options) !TlsContext {
        var trust: ?ztls.TrustStore = null;
        errdefer if (trust) |*t| t.deinit();
        if (!options.insecure_skip_verify) {
            trust = try ztls.TrustStore.init();
            switch (options.ca) {
                .system => try trust.?.addSystemBundle(gpa, io),
                .file => |path| try trust.?.addPemFile(gpa, io, .cwd(), path),
            }
        }
        const cert: ?ztls.CertKeyPair = if (options.client_cert) |c|
            try ztls.CertKeyPair.fromFilePath(gpa, io, .cwd(), c.cert_file, c.key_file)
        else
            null;
        return .{
            .trust = trust,
            .cert = cert,
            .server_name = options.server_name,
            .insecure_skip_verify = options.insecure_skip_verify,
        };
    }

    pub fn deinit(self: *TlsContext, gpa: Allocator) void {
        if (self.trust) |*t| t.deinit();
        if (self.cert) |*c| c.deinit(gpa);
        self.* = undefined;
    }
};

/// A TLS connection's state, allocated in one block with the buffers of
/// `stream_reader` and `stream_writer` after it, which have to fit a whole
/// record.
const Tls = struct {
    conn: ztls.Connection,
    /// Where commands are written to and replies read from, with
    /// `read_buffer` and `write_buffer`.
    reader: ztls.Connection.Reader,
    writer: ztls.Connection.Writer,

    const block_len = @sizeOf(Tls) + ztls.input_buffer_len + ztls.output_buffer_len;

    fn create(gpa: Allocator) Allocator.Error!*Tls {
        const bytes = try gpa.alignedAlloc(u8, .of(Tls), block_len);
        return @ptrCast(bytes.ptr);
    }

    fn destroy(self: *Tls, gpa: Allocator) void {
        gpa.free(self.block());
    }

    fn block(self: *Tls) []align(@alignOf(Tls)) u8 {
        const ptr: [*]align(@alignOf(Tls)) u8 = @ptrCast(self);
        return ptr[0..block_len];
    }

    fn inputBuffer(self: *Tls) []u8 {
        return self.block()[@sizeOf(Tls)..][0..ztls.input_buffer_len];
    }

    fn outputBuffer(self: *Tls) []u8 {
        return self.block()[@sizeOf(Tls) + ztls.input_buffer_len ..];
    }
};

pub const Error = Reply.Error || protocol.Request.Error || stream_io.Writer.Error || ztls.Connection.Writer.Error || error{ConnectionBroken};

/// Connect to a Redis server. `host` is an IP address, such as `127.0.0.1`,
/// `::1` or `fe80::1%eth0` (IPv6 without brackets), or a host name to look up.
///
/// A TLS connection must not move until `close`. `read_timeout`, not
/// `connect_timeout`, limits the handshake.
pub fn connect(self: *Connection, gpa: Allocator, io: std.Io, host: []const u8, port: u16, options: Options) !void {
    if (options.read_buffer_size < min_read_buffer_size) return error.ReadBufferTooSmall;
    if (options.tls != null and !ztls.enabled) return error.TlsNotEnabled;

    const connect_options: std.Io.net.IpAddress.ConnectOptions = .{
        .mode = .stream,
        .timeout = ioTimeout(options.connect_timeout),
    };
    const stream = if (std.Io.net.IpAddress.resolve(io, host, port)) |address|
        try address.connect(io, connect_options)
    else |err| switch (err) {
        // Not an IP address, so a host name.
        error.ParseFailed => try (try std.Io.net.HostName.init(host)).connect(io, port, connect_options),
        // An IPv6 address whose interface, as in `fe80::1%eth0`, can't be used.
        else => |e| return e,
    };
    errdefer stream.close(io);

    const read_buffer = try gpa.alloc(u8, options.read_buffer_size);
    errdefer gpa.free(read_buffer);

    const write_buffer = try gpa.alloc(u8, options.write_buffer_size);
    errdefer gpa.free(write_buffer);

    // With TLS, the socket's reader and writer get buffers that fit a whole
    // record, and the read and write buffers go to ztls's reader and writer.
    const tls: ?*Tls = if (options.tls != null) try Tls.create(gpa) else null;
    errdefer if (tls) |t| t.destroy(gpa);
    const stream_read_buffer = if (tls) |t| t.inputBuffer() else read_buffer;
    const stream_write_buffer = if (tls) |t| t.outputBuffer() else write_buffer;

    self.* = .{
        .gpa = gpa,
        .io = io,
        .stream = stream,
        .stream_reader = .init(stream, io, stream_read_buffer, ioTimeout(options.read_timeout)),
        .stream_writer = .init(stream, io, stream_write_buffer, ioTimeout(options.write_timeout)),
        .read_buffer = read_buffer,
        .write_buffer = write_buffer,
        .read_timeout = ioTimeout(options.read_timeout),
        .log_error_replies = options.log_error_replies,
    };

    if (tls) |t| {
        const ctx = options.tls.?;
        t.conn = ztls.client(&self.stream_reader.interface, &self.stream_writer.interface, .{
            .io = io,
            .gpa = gpa,
            // The zone of an IPv6 address, as in `fe80::1%eth0`, is the
            // local interface, not part of the server's identity.
            .host = ctx.server_name orelse host[0 .. std.mem.indexOfScalar(u8, host, '%') orelse host.len],
            .root_ca = if (ctx.trust) |*trust| trust else null,
            .auth = if (ctx.cert) |*cert| cert else null,
            .insecure_skip_verify = ctx.insecure_skip_verify,
        }) catch |err| return switch (err) {
            // ztls only sees the socket fail; return the socket's error.
            error.ReadFailed => self.stream_reader.err orelse error.ReadFailed,
            error.WriteFailed => self.stream_writer.err orelse error.WriteFailed,
            else => |e| e,
        };
        t.reader = t.conn.reader(read_buffer);
        t.writer = t.conn.writer(write_buffer);
        self.tls = t;
    }
    errdefer if (self.tls) |t| t.conn.deinit();

    if (options.password) |password| {
        try self.auth(options.username, password);
        self.used = false;
    }
    if (options.database != 0) {
        try self.select(options.database);
        self.used = false;
    }
}

/// Change how long each read and write may wait, like
/// `Options.read_timeout` and `Options.write_timeout`, for the commands
/// sent from now on.
pub fn setTimeouts(self: *Connection, read: ?std.Io.Duration, write: ?std.Io.Duration) void {
    self.read_timeout = ioTimeout(read);
    self.stream_reader.timeout = self.read_timeout;
    self.stream_writer.timeout = ioTimeout(write);
}

/// What replies are read from: ztls's reader on a TLS connection, or the
/// socket's.
pub fn reader(self: *Connection) *std.Io.Reader {
    if (self.tls) |t| return &t.reader.interface;
    return &self.stream_reader.interface;
}

/// What commands are written to: ztls's writer on a TLS connection, or the
/// socket's.
pub fn writer(self: *Connection) *std.Io.Writer {
    if (self.tls) |t| return &t.writer.interface;
    return &self.stream_writer.interface;
}

/// The cause of the last failed read, which the reader reports as
/// `error.ReadFailed` (used by `Reply`).
pub fn readError(self: *const Connection) ?Reply.Error {
    if (self.tls) |t| {
        const err = t.reader.err orelse return null;
        // ztls only saw the socket fail.
        if (err == error.ReadFailed) return self.stream_reader.err;
        return err;
    }
    return self.stream_reader.err;
}

/// The cause of the last failed write, which the writer reports as
/// `error.WriteFailed`.
fn writeError(self: *const Connection) ?Error {
    if (self.tls) |t| {
        const err = t.writer.err orelse return null;
        if (err == error.WriteFailed) return self.stream_writer.err;
        return err;
    }
    return self.stream_writer.err;
}

/// AUTH [username] password - Authenticate the connection. A WRONGPASS or
/// generic ERR reply, such as from a server without a password, is
/// `error.AuthenticationFailed`. Any other is its own error (see
/// `Reply.ServerError`), such as `error.ProtectedMode`, or
/// `error.RedisError` when the server can't take more clients.
fn auth(self: *Connection, username: ?[]const u8, password: []const u8) !void {
    const args: []const []const u8 = if (username) |user| &.{ "AUTH", user, password } else &.{ "AUTH", password };
    var r = try self.send(args);
    defer r.deinit();
    if (try r.peekError()) |message| {
        if (isGenericError(message)) return error.AuthenticationFailed;
    }
    try protocol.readOk(&r);
}

/// SELECT index - Switch the connection to another database. A generic ERR
/// reply, such as for an index out of range, is `error.InvalidDatabase`.
/// Any other is its own error (see `Reply.ServerError`), such as
/// `error.ServerBusy` for BUSY, which a server running a long script sends
/// until the script ends, or `error.AuthenticationRequired`.
fn select(self: *Connection, database: u32) !void {
    var index_buf: [20]u8 = undefined;
    var r = try self.send(&.{ "SELECT", protocol.formatInt(&index_buf, database) });
    defer r.deinit();
    if (try r.peekError()) |message| {
        if (isGenericError(message)) return error.InvalidDatabase;
    }
    try protocol.readOk(&r);
}

/// Whether an error reply is a generic ERR about the command itself, not
/// one with its own code or one saying the server can't take more clients.
fn isGenericError(message: []const u8) bool {
    const generic = std.mem.eql(u8, message, "ERR") or std.mem.startsWith(u8, message, "ERR ");
    return generic and classifyErrorReply(message) == .none;
}

/// What an error reply says about sending the command again; see
/// `ErrorReply`.
fn classifyErrorReply(message: []const u8) ErrorReply {
    const code = message[0 .. std.mem.indexOfScalar(u8, message, ' ') orelse message.len];
    const temporary = [_][]const u8{ "LOADING", "MASTERDOWN", "CLUSTERDOWN", "TRYAGAIN", "NOREPLICAS" };
    for (temporary) |t| {
        if (std.mem.eql(u8, code, t)) return .temporary;
    }
    if (std.mem.eql(u8, code, "READONLY")) return .reconnect;
    if (std.mem.startsWith(u8, message, "ERR max number of clients reached")) return .reconnect;
    return .none;
}

/// How long to wait for the reply of a blocking command with `timeout`:
/// 10 seconds more, so a slow network doesn't break the connection, or
/// forever with no timeout.
fn blockingWait(timeout: ?std.Io.Duration) std.Io.Timeout {
    const t = timeout orelse return .none;
    return ioTimeout(.{ .nanoseconds = @max(t.nanoseconds, 0) +| 10 * std.time.ns_per_s });
}

fn ioTimeout(duration: ?std.Io.Duration) std.Io.Timeout {
    const d = duration orelse return .none;
    return .{ .duration = .{ .raw = d, .clock = .awake } };
}

/// Whether the server may have closed the connection, or sent something
/// that wasn't asked for, while it was idle. It polls the socket, without
/// waiting, reading or sending anything. Where that isn't supported, such as
/// on Windows, it returns false.
pub fn closedWhileIdle(self: *Connection) bool {
    // TODO: Use `std.Io` instead of the raw syscall once it can poll a socket
    // without waiting.
    if (!can_poll) return false;
    const posix = std.posix;
    var fds = [1]posix.pollfd{.{ .fd = self.stream.socket.handle, .events = posix.POLL.IN, .revents = 0 }};
    while (true) {
        const rc = posix.system.poll(&fds, fds.len, 0);
        switch (posix.errno(rc)) {
            // Readable means the end of the stream, or bytes nobody asked
            // for. A reset reports an error or a hangup.
            .SUCCESS => return rc != 0,
            .INTR => continue,
            else => return true,
        }
    }
}

const can_poll = switch (builtin.os.tag) {
    .linux, .illumos => true,
    else => builtin.os.tag.isBSD(),
};

pub fn close(self: *Connection) void {
    if (self.tls) |t| {
        t.conn.deinit();
        t.destroy(self.gpa);
    }
    self.stream.close(self.io);
    self.gpa.free(self.read_buffer);
    self.gpa.free(self.write_buffer);
}

pub fn pipeline(self: *Connection) Pipeline {
    std.debug.assert(!self.reply_open); // the last reply from query() wasn't closed
    return Pipeline.init(self, null);
}

/// Send a command and return a cursor over its reply.
///
/// Strings read with `Reply.readString` are borrowed from the connection's
/// read buffer; use `Reply.readStringAlloc` or `Reply.readStringBuf` for
/// longer ones. The connection can't send other commands until the reply is
/// closed with `Reply.deinit`, which skips whatever wasn't read.
///
/// Unlike `Client.query`, commands that change the connection's state, such
/// as MULTI, WATCH or SELECT, can be sent here.
///
/// A `Reply` reads exactly one reply. Commands that make the server send
/// more than one, or keep sending (the SUBSCRIBE family, MONITOR, SYNC),
/// return `error.UnsupportedCommand` without being sent.
pub fn query(self: *Connection, name: []const u8, args: []const []const u8) !Reply {
    for (multi_reply_commands) |command_name| {
        if (std.ascii.eqlIgnoreCase(name, command_name)) return error.UnsupportedCommand;
    }
    // Their timeout is somewhere in the arguments, so wait as long as it
    // takes.
    const wait: ?std.Io.Timeout = if (isBlocking(name, args)) .none else null;
    return self.sendWaiting(protocol.writeNamedCommand, .{ name, args }, wait);
}

/// Whether a command can wait on the server for longer than
/// `read_timeout`, so `query` waits for its reply as long as it takes.
fn isBlocking(name: []const u8, args: []const []const u8) bool {
    const blocking_commands = [_][]const u8{
        "BLPOP",    "BRPOP",    "BLMOVE", "BRPOPLPUSH", "BLMPOP",
        "BZPOPMIN", "BZPOPMAX", "BZMPOP", "WAIT",       "WAITAOF",
    };
    for (blocking_commands) |command_name| {
        if (std.ascii.eqlIgnoreCase(name, command_name)) return true;
    }
    // XREAD and XREADGROUP block only with the BLOCK option, which comes
    // before STREAMS. The options' values, such as a group named BLOCK,
    // are skipped.
    if (std.ascii.eqlIgnoreCase(name, "XREAD") or std.ascii.eqlIgnoreCase(name, "XREADGROUP")) {
        var i: usize = 0;
        while (i < args.len) {
            const option = args[i];
            if (std.ascii.eqlIgnoreCase(option, "BLOCK")) return true;
            if (std.ascii.eqlIgnoreCase(option, "STREAMS")) return false;
            i += if (std.ascii.eqlIgnoreCase(option, "GROUP")) 3 else if (std.ascii.eqlIgnoreCase(option, "COUNT")) 2 else 1;
        }
    }
    return false;
}

/// Commands after which the server sends more than one reply, or keeps
/// sending, so a single `Reply` would leave data on the connection.
const multi_reply_commands = [_][]const u8{
    "SUBSCRIBE",   "PSUBSCRIBE",   "SSUBSCRIBE",
    "UNSUBSCRIBE", "PUNSUBSCRIBE", "SUNSUBSCRIBE",
    "MONITOR",     "SYNC",         "PSYNC",
};

/// Check that a command can be sent now.
fn begin(self: *Connection) error{ConnectionBroken}!void {
    std.debug.assert(!self.reply_open); // the last Reply wasn't closed with deinit
    std.debug.assert(self.pipelined == 0); // a Pipeline has commands that weren't executed
    if (self.broken) return error.ConnectionBroken;
    self.phase = .writing;
    self.blocking = false;
    self.error_reply = .none;
}

/// Send a command given as a list of arguments and return a cursor over its
/// reply.
fn send(self: *Connection, args: []const []const u8) Error!Reply {
    return self.sendWith(protocol.writeCommand, .{args});
}

/// Send a command written by `writeFn(writer, write_args...)`, such as
/// `protocol.writeSet`, wait for its reply to start, and return a cursor
/// over it. Any error while writing breaks the connection, since part of the
/// command may be sent.
pub fn sendWith(self: *Connection, comptime writeFn: anytype, write_args: anytype) Error!Reply {
    return self.sendWaiting(writeFn, write_args, null);
}

/// Like `sendWith`. For a blocking command, `wait` is how long to wait for
/// the reply to start, in place of `read_timeout`.
fn sendWaiting(self: *Connection, comptime writeFn: anytype, write_args: anytype, wait: ?std.Io.Timeout) Error!Reply {
    try self.begin();
    @call(.auto, writeFn, .{self.writer()} ++ write_args) catch |err| return self.writeFailed(err);
    self.writer().flush() catch |err| return self.writeFailed(err);
    self.phase = .waiting;
    self.blocking = wait != null;
    var reply = self.openReply();
    errdefer reply.deinit();
    if (wait) |t| self.stream_reader.timeout = t;
    defer self.stream_reader.timeout = self.read_timeout;
    _ = reply.peekKind() catch |err| {
        // A byte that doesn't start a value still means the reply started.
        if (err == error.ProtocolError) self.phase = .reading;
        return err;
    };
    self.phase = .reading;
    self.used = true;
    const message = try reply.peekError();
    self.error_reply = if (message) |m| classifyErrorReply(m) else .none;
    if (self.log_error_replies) {
        if (message) |m| log.warn("error reply: {s}", .{m});
    }
    return reply;
}

/// A cursor over the next reply on the connection, for a command that was
/// already sent (used by `Pipeline`). `Reply.deinit` marks the connection
/// broken if the reply couldn't be read to its end.
pub fn openReply(self: *Connection) Reply {
    self.reply_open = true;
    return .{ .reader = self.reader(), .conn = self };
}

/// Mark the connection broken after a failed write, which may have sent
/// part of a command, and return the connection's own error (used by
/// `Pipeline`).
pub fn writeFailed(self: *Connection, err: protocol.Request.Error) Error {
    self.broken = true;
    // Queued pipeline commands won't get their replies read.
    self.pipelined = 0;
    return switch (err) {
        error.WriteFailed => self.writeError() orelse error.WriteFailed,
        error.WrongArgumentCount => error.WrongArgumentCount,
    };
}

/// Send a command given as a list of arguments and read its reply with
/// `readFn(reply, extra...)`. The rest of the reply is skipped, also after
/// an error.
fn command(self: *Connection, args: []const []const u8, comptime readFn: anytype, extra: anytype) !Payload(@TypeOf(readFn)) {
    return self.commandWith(protocol.writeCommand, .{args}, readFn, extra);
}

/// Like `command`, for a command written by `writeFn(writer, write_args...)`.
fn commandWith(self: *Connection, comptime writeFn: anytype, write_args: anytype, comptime readFn: anytype, extra: anytype) !Payload(@TypeOf(readFn)) {
    return self.commandWaiting(writeFn, write_args, null, readFn, extra);
}

/// Like `commandWith`, waiting for the reply like `sendWaiting`.
fn commandWaiting(self: *Connection, comptime writeFn: anytype, write_args: anytype, wait: ?std.Io.Timeout, comptime readFn: anytype, extra: anytype) !Payload(@TypeOf(readFn)) {
    var r = try self.sendWaiting(writeFn, write_args, wait);
    defer r.deinit();
    return @call(.auto, readFn, .{&r} ++ extra);
}

fn Payload(comptime F: type) type {
    const Return = @typeInfo(F).@"fn".return_type.?;
    return @typeInfo(Return).error_union.payload;
}

// --- String commands ---

/// GET key - Get the value of a key, borrowed from the read buffer
///
/// The result holds the connection until `deinit`. A value that doesn't fit
/// in the read buffer returns `error.ValueTooLarge`; use `getAlloc` for it.
pub fn get(self: *Connection, key: []const u8) !BorrowedString {
    return .init(try self.send(&.{ "GET", key }));
}

/// GET key - Get the value of a key, copied into memory from `allocator`
pub fn getAlloc(self: *Connection, allocator: Allocator, key: []const u8) !?[]u8 {
    return self.command(&.{ "GET", key }, protocol.readBulkAlloc, .{allocator});
}

/// GET key - Get the value of a key into `buf`
///
/// Returns `error.ValueTooLarge` if the value doesn't fit. The value is
/// skipped, so the connection stays usable.
pub fn getBuf(self: *Connection, buf: []u8, key: []const u8) !?[]u8 {
    return self.command(&.{ "GET", key }, protocol.readBulkBuf, .{buf});
}

/// SET key value - Set the string value of a key
pub fn set(self: *Connection, key: []const u8, value: []const u8, expiry: Expiry) !void {
    try self.commandWith(protocol.writeSet, .{ key, value, expiry, &.{} }, protocol.readOk, .{});
}

/// SET key value NX - Set the value of a key, only if it doesn't exist.
/// Returns false if it does, and then nothing is set.
pub fn setnx(self: *Connection, key: []const u8, value: []const u8, expiry: Expiry) !bool {
    return self.commandWith(protocol.writeSet, .{ key, value, expiry, &.{"NX"} }, protocol.readOkOrNil, .{});
}

/// SET key value XX - Set the value of a key, only if it exists. Returns
/// false if it doesn't, and then nothing is set.
pub fn setxx(self: *Connection, key: []const u8, value: []const u8, expiry: Expiry) !bool {
    return self.commandWith(protocol.writeSet, .{ key, value, expiry, &.{"XX"} }, protocol.readOkOrNil, .{});
}

/// SET key value GET - Set the value of a key and return the old value,
/// borrowed from the read buffer, null if the key didn't exist
///
/// The result holds the connection until `deinit`. The old value is
/// replaced before it's read, so one larger than the read buffer
/// (`ValueTooLarge`) is lost. Use `setgetAlloc` for values that may not fit.
pub fn setget(self: *Connection, key: []const u8, value: []const u8, expiry: Expiry) !BorrowedString {
    return .init(try self.sendWith(protocol.writeSet, .{ key, value, expiry, &.{"GET"} }));
}

/// SET key value GET - Set the value of a key and return the old value,
/// copied into memory from `allocator`. If the allocation fails, the old
/// value is lost.
pub fn setgetAlloc(self: *Connection, allocator: Allocator, key: []const u8, value: []const u8, expiry: Expiry) !?[]u8 {
    return self.commandWith(protocol.writeSet, .{ key, value, expiry, &.{"GET"} }, protocol.readBulkAlloc, .{allocator});
}

/// SET key value GET - Set the value of a key and return the old value,
/// copied into `buf`. An old value that doesn't fit in `buf` is lost.
pub fn setgetBuf(self: *Connection, buf: []u8, key: []const u8, value: []const u8, expiry: Expiry) !?[]u8 {
    return self.commandWith(protocol.writeSet, .{ key, value, expiry, &.{"GET"} }, protocol.readBulkBuf, .{buf});
}

/// MGET key [key ...] - Iterate over the values of keys, null for a
/// missing key
///
/// The iterator holds the connection until `deinit`.
pub fn mget(self: *Connection, keys: []const []const u8) !iterator.NullableStringIterator {
    return .init(try self.sendWith(protocol.writeNamedCommand, .{ "MGET", keys }));
}

/// MGET key [key ...] - Like `mget`, with the items copied into a slice
/// from `allocator`, best an arena.
pub fn mgetAlloc(self: *Connection, allocator: Allocator, keys: []const []const u8) ![]?[]u8 {
    var it = try self.mget(keys);
    defer it.deinit();
    return it.collectAlloc(allocator);
}

/// MSET key value [key value ...] - Set the values of keys
pub fn mset(self: *Connection, pairs: []const KeyValue) !void {
    try self.commandWith(protocol.writePairs, .{ "MSET", pairs }, protocol.readOk, .{});
}

/// MSETNX key value [key value ...] - Set the values of keys, only if none
/// of them exists. Returns false if any did, and then nothing is set.
pub fn msetnx(self: *Connection, pairs: []const KeyValue) !bool {
    return try self.commandWith(protocol.writePairs, .{ "MSETNX", pairs }, Reply.readInteger, .{}) == 1;
}

/// APPEND key value - Append a value to a key, returns the new length
pub fn append(self: *Connection, key: []const u8, value: []const u8) !i64 {
    return self.command(&.{ "APPEND", key, value }, Reply.readInteger, .{});
}

/// STRLEN key - Get the length of the value of a key, 0 if it doesn't exist
pub fn strlen(self: *Connection, key: []const u8) !i64 {
    return self.command(&.{ "STRLEN", key }, Reply.readInteger, .{});
}

/// GETDEL key - Get the value of a key and delete it, borrowed from the
/// read buffer, null if it doesn't exist
///
/// The result holds the connection until `deinit`. The key is deleted
/// before the value is read, so a value larger than the read buffer
/// (`ValueTooLarge`) is lost. Use `getdelAlloc` for values that may not fit.
pub fn getdel(self: *Connection, key: []const u8) !BorrowedString {
    return .init(try self.send(&.{ "GETDEL", key }));
}

/// GETDEL key - Get the value of a key and delete it, copied into memory
/// from `allocator`. If the allocation fails, the value is lost.
pub fn getdelAlloc(self: *Connection, allocator: Allocator, key: []const u8) !?[]u8 {
    return self.command(&.{ "GETDEL", key }, protocol.readBulkAlloc, .{allocator});
}

/// GETDEL key - Get the value of a key and delete it, copied into `buf`.
/// A value that doesn't fit in `buf` is deleted but not returned.
pub fn getdelBuf(self: *Connection, buf: []u8, key: []const u8) !?[]u8 {
    return self.command(&.{ "GETDEL", key }, protocol.readBulkBuf, .{buf});
}

/// INCRBYFLOAT key increment - Increment the float value of a key, returns
/// the new value
pub fn incrbyfloat(self: *Connection, key: []const u8, delta: f64) !f64 {
    var delta_buf: [32]u8 = undefined;
    return self.command(&.{ "INCRBYFLOAT", key, protocol.formatFloat(&delta_buf, delta) }, protocol.readFloat, .{});
}

/// GETEX key - Get the value of a key and set its expiry, borrowed from the
/// read buffer, null if it doesn't exist. `.keep` leaves the timeout
/// as it is and `.persist` removes it.
///
/// The result holds the connection until `deinit`.
pub fn getex(self: *Connection, key: []const u8, expiry: Expiry) !BorrowedString {
    return .init(try self.sendWith(protocol.writeGetex, .{ key, expiry }));
}

/// GETEX key - Get the value of a key and set its expiry, copied into
/// memory from `allocator`
pub fn getexAlloc(self: *Connection, allocator: Allocator, key: []const u8, expiry: Expiry) !?[]u8 {
    return self.commandWith(protocol.writeGetex, .{ key, expiry }, protocol.readBulkAlloc, .{allocator});
}

/// GETEX key - Get the value of a key and set its expiry, copied into `buf`
pub fn getexBuf(self: *Connection, buf: []u8, key: []const u8, expiry: Expiry) !?[]u8 {
    return self.commandWith(protocol.writeGetex, .{ key, expiry }, protocol.readBulkBuf, .{buf});
}

/// GETRANGE key start end - Get the bytes of a value from `start` to `end`,
/// inclusive, borrowed from the read buffer. Negative offsets count from
/// the end. A missing key is an empty string.
///
/// The result holds the connection until `deinit`.
pub fn getrange(self: *Connection, key: []const u8, start: i64, end: i64) !BorrowedString {
    var start_buf: [20]u8 = undefined;
    var end_buf: [20]u8 = undefined;
    return .init(try self.send(&.{ "GETRANGE", key, protocol.formatInt(&start_buf, start), protocol.formatInt(&end_buf, end) }));
}

/// GETRANGE key start end - Get part of a value, copied into memory from
/// `allocator`
pub fn getrangeAlloc(self: *Connection, allocator: Allocator, key: []const u8, start: i64, end: i64) ![]u8 {
    var start_buf: [20]u8 = undefined;
    var end_buf: [20]u8 = undefined;
    return try self.command(&.{ "GETRANGE", key, protocol.formatInt(&start_buf, start), protocol.formatInt(&end_buf, end) }, protocol.readBulkAlloc, .{allocator}) orelse error.UnexpectedType;
}

/// GETRANGE key start end - Get part of a value, copied into `buf`
pub fn getrangeBuf(self: *Connection, buf: []u8, key: []const u8, start: i64, end: i64) ![]u8 {
    var start_buf: [20]u8 = undefined;
    var end_buf: [20]u8 = undefined;
    return try self.command(&.{ "GETRANGE", key, protocol.formatInt(&start_buf, start), protocol.formatInt(&end_buf, end) }, protocol.readBulkBuf, .{buf}) orelse error.UnexpectedType;
}

/// SETRANGE key offset value - Overwrite part of a value from `offset`,
/// padding with zero bytes if needed. Returns the new length.
pub fn setrange(self: *Connection, key: []const u8, offset: usize, value: []const u8) !i64 {
    var offset_buf: [20]u8 = undefined;
    return self.command(&.{ "SETRANGE", key, protocol.formatInt(&offset_buf, offset), value }, Reply.readInteger, .{});
}

/// DEL key [key ...] - Delete one or more keys
pub fn del(self: *Connection, keys: []const []const u8) !i64 {
    return self.keysCommand("DEL", keys);
}

/// UNLINK key [key ...] - Delete keys, freeing their memory in the
/// background. Returns how many were removed.
pub fn unlink(self: *Connection, keys: []const []const u8) !i64 {
    return self.keysCommand("UNLINK", keys);
}

/// A command whose arguments are a list of keys, returning an integer.
fn keysCommand(self: *Connection, name: []const u8, keys: []const []const u8) !i64 {
    return self.commandWith(protocol.writeNamedCommand, .{ name, keys }, Reply.readInteger, .{});
}

/// INCR key - Increment the integer value of a key by one
pub fn incr(self: *Connection, key: []const u8) !i64 {
    return self.command(&.{ "INCR", key }, Reply.readInteger, .{});
}

/// INCRBY key increment - Increment the integer value of a key by the given amount
pub fn incrby(self: *Connection, key: []const u8, delta: i64) !i64 {
    var delta_buf: [32]u8 = undefined;
    const delta_str = std.fmt.bufPrint(&delta_buf, "{d}", .{delta}) catch unreachable;
    return self.command(&.{ "INCRBY", key, delta_str }, Reply.readInteger, .{});
}

/// DECR key - Decrement the integer value of a key by one
pub fn decr(self: *Connection, key: []const u8) !i64 {
    return self.command(&.{ "DECR", key }, Reply.readInteger, .{});
}

/// DECRBY key decrement - Decrement the integer value of a key by the given amount
pub fn decrby(self: *Connection, key: []const u8, delta: i64) !i64 {
    var delta_buf: [32]u8 = undefined;
    const delta_str = std.fmt.bufPrint(&delta_buf, "{d}", .{delta}) catch unreachable;
    return self.command(&.{ "DECRBY", key, delta_str }, Reply.readInteger, .{});
}

/// EXPIRE/PEXPIRE key timeout - Set a timeout on a key. Sent as EXPIRE if
/// `duration` is whole seconds, otherwise as PEXPIRE, rounded up to
/// milliseconds. One that isn't positive deletes the key. Returns false if
/// the key doesn't exist.
pub fn expire(self: *Connection, key: []const u8, duration: std.Io.Duration) !bool {
    return try self.commandWith(protocol.writeExpire, .{ key, duration }, Reply.readInteger, .{}) == 1;
}

/// PTTL key - Get the time to live of a key, in whole milliseconds, or
/// whether it has no timeout or doesn't exist
pub fn ttl(self: *Connection, key: []const u8) !Ttl {
    return self.command(&.{ "PTTL", key }, protocol.readTtl, .{});
}

/// EXISTS key [key ...] - Determine if keys exist
pub fn exists(self: *Connection, keys: []const []const u8) !i64 {
    return self.keysCommand("EXISTS", keys);
}

/// EXPIREAT/PEXPIREAT key time - Set the time at which a key expires,
/// on the `.real` clock. Sent as EXPIREAT if `timestamp` is whole seconds,
/// otherwise as PEXPIREAT, rounded up to milliseconds. A time in the past
/// deletes the key. Returns false if the key doesn't exist.
pub fn expireat(self: *Connection, key: []const u8, timestamp: std.Io.Timestamp) !bool {
    return try self.commandWith(protocol.writeExpireat, .{ key, timestamp }, Reply.readInteger, .{}) == 1;
}

/// PERSIST key - Remove the timeout of a key. Returns false if the key
/// doesn't exist or has no timeout.
pub fn persist(self: *Connection, key: []const u8) !bool {
    return try self.command(&.{ "PERSIST", key }, Reply.readInteger, .{}) == 1;
}

/// RENAME key newkey - Rename a key, replacing `new_key` if it exists
pub fn rename(self: *Connection, key: []const u8, new_key: []const u8) !void {
    try self.command(&.{ "RENAME", key, new_key }, protocol.readOk, .{});
}

/// RENAMENX key newkey - Rename a key, unless `new_key` exists. Returns
/// false if it does.
pub fn renamenx(self: *Connection, key: []const u8, new_key: []const u8) !bool {
    return try self.command(&.{ "RENAMENX", key, new_key }, Reply.readInteger, .{}) == 1;
}

/// COPY source destination [REPLACE] - Copy the value of a key. Returns
/// false if `destination` exists, unless `opts.replace` is set.
pub fn copy(self: *Connection, source: []const u8, destination: []const u8, opts: CopyOpts) !bool {
    const args: []const []const u8 = if (opts.replace) &.{ "COPY", source, destination, "REPLACE" } else &.{ "COPY", source, destination };
    return try self.command(args, Reply.readInteger, .{}) == 1;
}

/// PEXPIRETIME key - Get the time at which a key expires, on the `.real`
/// clock, in whole milliseconds, or whether it has no timeout or doesn't
/// exist
pub fn expiretime(self: *Connection, key: []const u8) !ExpireTime {
    return self.command(&.{ "PEXPIRETIME", key }, protocol.readExpireTime, .{});
}

/// TYPE key - Get the type of the value stored at a key, `.none` if it
/// doesn't exist
pub fn keyType(self: *Connection, key: []const u8) !KeyType {
    return self.command(&.{ "TYPE", key }, protocol.readKeyType, .{});
}

// --- Hash commands ---

/// HGET key field - Get the value of a hash field, borrowed from the read
/// buffer
///
/// The result holds the connection until `deinit`. A value that doesn't fit
/// in the read buffer returns `error.ValueTooLarge`; use `hgetAlloc` for it.
pub fn hget(self: *Connection, key: []const u8, field: []const u8) !BorrowedString {
    return .init(try self.send(&.{ "HGET", key, field }));
}

/// HGET key field - Get the value of a hash field, copied into memory from
/// `allocator`
pub fn hgetAlloc(self: *Connection, allocator: Allocator, key: []const u8, field: []const u8) !?[]u8 {
    return self.command(&.{ "HGET", key, field }, protocol.readBulkAlloc, .{allocator});
}

/// HGET key field - Get the value of a hash field into `buf`
///
/// Returns `error.ValueTooLarge` if the value doesn't fit. The value is
/// skipped, so the connection stays usable.
pub fn hgetBuf(self: *Connection, buf: []u8, key: []const u8, field: []const u8) !?[]u8 {
    return self.command(&.{ "HGET", key, field }, protocol.readBulkBuf, .{buf});
}

/// HSET key field value - Set a hash field, returns number of new fields added
pub fn hset(self: *Connection, key: []const u8, field: []const u8, value: []const u8) !i64 {
    return self.command(&.{ "HSET", key, field, value }, Reply.readInteger, .{});
}

/// HSET key field value [field value ...] - Set multiple hash fields
pub fn hmset(self: *Connection, key: []const u8, fields: []const FieldValue) !i64 {
    return self.commandWith(protocol.writeHset, .{ key, fields }, Reply.readInteger, .{});
}

/// HDEL key field [field ...] - Delete one or more hash fields
pub fn hdel(self: *Connection, key: []const u8, fields: []const []const u8) !i64 {
    return self.keyListCommand("HDEL", key, fields);
}

/// HEXISTS key field - Determine if a hash field exists
pub fn hexists(self: *Connection, key: []const u8, field: []const u8) !bool {
    const result = try self.command(&.{ "HEXISTS", key, field }, Reply.readInteger, .{});
    return result == 1;
}

/// HLEN key - Get the number of fields in a hash
pub fn hlen(self: *Connection, key: []const u8) !i64 {
    return self.command(&.{ "HLEN", key }, Reply.readInteger, .{});
}

/// HINCRBY key field increment - Increment the integer value of a hash field
pub fn hincrby(self: *Connection, key: []const u8, field: []const u8, delta: i64) !i64 {
    var delta_buf: [32]u8 = undefined;
    const delta_str = std.fmt.bufPrint(&delta_buf, "{d}", .{delta}) catch unreachable;
    return self.command(&.{ "HINCRBY", key, field, delta_str }, Reply.readInteger, .{});
}

/// HINCRBYFLOAT key field increment - Increment the float value of a hash
/// field, returns the new value
pub fn hincrbyfloat(self: *Connection, key: []const u8, field: []const u8, delta: f64) !f64 {
    var delta_buf: [32]u8 = undefined;
    return self.command(&.{ "HINCRBYFLOAT", key, field, protocol.formatFloat(&delta_buf, delta) }, protocol.readFloat, .{});
}

/// HSETNX key field value - Set a hash field, only if it doesn't exist.
/// Returns false if it did.
pub fn hsetnx(self: *Connection, key: []const u8, field: []const u8, value: []const u8) !bool {
    return try self.command(&.{ "HSETNX", key, field, value }, Reply.readInteger, .{}) == 1;
}

/// HGETALL key - Iterate over the fields and values of a hash
///
/// The iterator holds the connection until `deinit`.
pub fn hgetall(self: *Connection, key: []const u8) !iterator.FieldValueIterator {
    return .init(try self.send(&.{ "HGETALL", key }));
}

/// HGETALL key - Like `hgetall`, with the items copied into a slice from
/// `allocator`, best an arena.
pub fn hgetallAlloc(self: *Connection, allocator: Allocator, key: []const u8) ![]FieldValue {
    var it = try self.hgetall(key);
    defer it.deinit();
    return it.collectAlloc(allocator);
}

/// HKEYS key - Iterate over the field names of a hash
///
/// The iterator holds the connection until `deinit`.
pub fn hkeys(self: *Connection, key: []const u8) !iterator.StringIterator {
    return .init(try self.send(&.{ "HKEYS", key }));
}

/// HKEYS key - Like `hkeys`, with the items copied into a slice from
/// `allocator`, best an arena.
pub fn hkeysAlloc(self: *Connection, allocator: Allocator, key: []const u8) ![][]u8 {
    var it = try self.hkeys(key);
    defer it.deinit();
    return it.collectAlloc(allocator);
}

/// HVALS key - Iterate over the values of a hash
///
/// The iterator holds the connection until `deinit`.
pub fn hvals(self: *Connection, key: []const u8) !iterator.StringIterator {
    return .init(try self.send(&.{ "HVALS", key }));
}

/// HVALS key - Like `hvals`, with the items copied into a slice from
/// `allocator`, best an arena.
pub fn hvalsAlloc(self: *Connection, allocator: Allocator, key: []const u8) ![][]u8 {
    var it = try self.hvals(key);
    defer it.deinit();
    return it.collectAlloc(allocator);
}

/// HMGET key field [field ...] - Iterate over the values of hash fields,
/// null for a missing field
///
/// The iterator holds the connection until `deinit`.
pub fn hmget(self: *Connection, key: []const u8, fields: []const []const u8) !iterator.NullableStringIterator {
    return .init(try self.sendWith(protocol.writeKeyCommand, .{ "HMGET", key, fields }));
}

/// HMGET key field [field ...] - Like `hmget`, with the items copied into a
/// slice from `allocator`, best an arena.
pub fn hmgetAlloc(self: *Connection, allocator: Allocator, key: []const u8, fields: []const []const u8) ![]?[]u8 {
    var it = try self.hmget(key, fields);
    defer it.deinit();
    return it.collectAlloc(allocator);
}

// --- List commands ---

/// LPUSH key element [element ...] - Prepend elements to a list, returns its
/// new length
pub fn lpush(self: *Connection, key: []const u8, elements: []const []const u8) !i64 {
    return self.keyListCommand("LPUSH", key, elements);
}

/// RPUSH key element [element ...] - Append elements to a list, returns its
/// new length
pub fn rpush(self: *Connection, key: []const u8, elements: []const []const u8) !i64 {
    return self.keyListCommand("RPUSH", key, elements);
}

/// A command whose arguments are a key and a list of items, returning an
/// integer.
fn keyListCommand(self: *Connection, name: []const u8, key: []const u8, items: []const []const u8) !i64 {
    return self.commandWith(protocol.writeKeyCommand, .{ name, key, items }, Reply.readInteger, .{});
}

/// LPOP key - Remove and return the first element of a list, borrowed from
/// the read buffer, null if the list is empty
///
/// The result holds the connection until `deinit`. Pops remove the element
/// before it's read, so an element that can't be read is lost: with
/// `error.ValueTooLarge` here, `error.OutOfMemory` in `lpopAlloc`, or a
/// broken connection. Use `lpopAlloc` if elements can be larger than the
/// read buffer.
pub fn lpop(self: *Connection, key: []const u8) !BorrowedString {
    return .init(try self.send(&.{ "LPOP", key }));
}

/// LPOP key - Remove and return the first element of a list, copied into
/// memory from `allocator`
pub fn lpopAlloc(self: *Connection, allocator: Allocator, key: []const u8) !?[]u8 {
    return self.command(&.{ "LPOP", key }, protocol.readBulkAlloc, .{allocator});
}

/// LPOP key - Remove and return the first element of a list, copied into
/// `buf`
///
/// An element that doesn't fit is removed from the list but not returned:
/// `error.ValueTooLarge`.
pub fn lpopBuf(self: *Connection, buf: []u8, key: []const u8) !?[]u8 {
    return self.command(&.{ "LPOP", key }, protocol.readBulkBuf, .{buf});
}

/// RPOP key - Remove and return the last element of a list, borrowed from
/// the read buffer; see `lpop`
pub fn rpop(self: *Connection, key: []const u8) !BorrowedString {
    return .init(try self.send(&.{ "RPOP", key }));
}

/// RPOP key - Remove and return the last element of a list, copied into
/// memory from `allocator`
pub fn rpopAlloc(self: *Connection, allocator: Allocator, key: []const u8) !?[]u8 {
    return self.command(&.{ "RPOP", key }, protocol.readBulkAlloc, .{allocator});
}

/// RPOP key - Remove and return the last element of a list, copied into
/// `buf`; see `lpopBuf`
pub fn rpopBuf(self: *Connection, buf: []u8, key: []const u8) !?[]u8 {
    return self.command(&.{ "RPOP", key }, protocol.readBulkBuf, .{buf});
}

/// LPOP key count - Remove and iterate over up to `count` elements from the
/// start of a list
///
/// The iterator holds the connection until `deinit`. The elements are
/// removed even if they aren't read.
pub fn lpopCount(self: *Connection, key: []const u8, count: usize) !iterator.StringIterator {
    var count_buf: [20]u8 = undefined;
    return .init(try self.send(&.{ "LPOP", key, protocol.formatInt(&count_buf, count) }));
}

/// LPOP key count - Like `lpopCount`, with the items copied into a slice
/// from `allocator`, best an arena. If the allocation fails, the popped
/// items are lost.
pub fn lpopCountAlloc(self: *Connection, allocator: Allocator, key: []const u8, count: usize) ![][]u8 {
    var it = try self.lpopCount(key, count);
    defer it.deinit();
    return it.collectAlloc(allocator);
}

/// RPOP key count - Remove and iterate over up to `count` elements from the
/// end of a list; see `lpopCount`
pub fn rpopCount(self: *Connection, key: []const u8, count: usize) !iterator.StringIterator {
    var count_buf: [20]u8 = undefined;
    return .init(try self.send(&.{ "RPOP", key, protocol.formatInt(&count_buf, count) }));
}

/// RPOP key count - Like `rpopCount`, with the items copied into a slice
/// from `allocator`, best an arena. If the allocation fails, the popped
/// items are lost.
pub fn rpopCountAlloc(self: *Connection, allocator: Allocator, key: []const u8, count: usize) ![][]u8 {
    var it = try self.rpopCount(key, count);
    defer it.deinit();
    return it.collectAlloc(allocator);
}

/// BLPOP key [key ...] timeout - Remove and return the first element of the
/// first non-empty list, waiting up to `timeout`, or forever if it's null
///
/// Returns the list's key and the element, borrowed from the read buffer,
/// or null on timeout. A zero timeout waits 1 ms, the shortest Redis allows.
/// The result holds the connection until `deinit`. The reply is waited for
/// up to `timeout` plus 10 seconds, whatever the `read_timeout`.
///
/// The key and the element together, with their headers, have to fit in
/// the read buffer. As with `lpop`, one that doesn't is lost; use
/// `blpopAlloc` if they can be larger.
pub fn blpop(self: *Connection, keys: []const []const u8, timeout: ?std.Io.Duration) !BorrowedKeyValue {
    return self.blockingPop("BLPOP", keys, timeout);
}

/// BRPOP key [key ...] timeout - Remove and return the last element of the
/// first non-empty list; see `blpop`
pub fn brpop(self: *Connection, keys: []const []const u8, timeout: ?std.Io.Duration) !BorrowedKeyValue {
    return self.blockingPop("BRPOP", keys, timeout);
}

fn blockingPop(self: *Connection, name: []const u8, keys: []const []const u8, timeout: ?std.Io.Duration) !BorrowedKeyValue {
    return .init(try self.sendWaiting(protocol.writeBlockingPop, .{ name, keys, timeout }, blockingWait(timeout)));
}

/// BLPOP key [key ...] timeout - Like `blpop`, but the key and the element
/// are copied into memory from `allocator`
pub fn blpopAlloc(self: *Connection, allocator: Allocator, keys: []const []const u8, timeout: ?std.Io.Duration) !?KeyValue {
    return self.blockingPopAlloc("BLPOP", allocator, keys, timeout);
}

/// BRPOP key [key ...] timeout - Like `brpop`, but the key and the element
/// are copied into memory from `allocator`
pub fn brpopAlloc(self: *Connection, allocator: Allocator, keys: []const []const u8, timeout: ?std.Io.Duration) !?KeyValue {
    return self.blockingPopAlloc("BRPOP", allocator, keys, timeout);
}

fn blockingPopAlloc(self: *Connection, name: []const u8, allocator: Allocator, keys: []const []const u8, timeout: ?std.Io.Duration) !?KeyValue {
    return self.commandWaiting(protocol.writeBlockingPop, .{ name, keys, timeout }, blockingWait(timeout), protocol.readKeyValueAlloc, .{allocator});
}

/// BLPOP key [key ...] timeout - Like `blpop`, but the key and the element
/// are copied into `buf`, one after the other
///
/// Returns `error.ValueTooLarge` if they don't fit together. As with `blpop`,
/// the element is lost then.
pub fn blpopBuf(self: *Connection, buf: []u8, keys: []const []const u8, timeout: ?std.Io.Duration) !?KeyValue {
    return self.blockingPopBuf("BLPOP", buf, keys, timeout);
}

/// BRPOP key [key ...] timeout - Like `brpop`, but the key and the element
/// are copied into `buf`; see `blpopBuf`
pub fn brpopBuf(self: *Connection, buf: []u8, keys: []const []const u8, timeout: ?std.Io.Duration) !?KeyValue {
    return self.blockingPopBuf("BRPOP", buf, keys, timeout);
}

fn blockingPopBuf(self: *Connection, name: []const u8, buf: []u8, keys: []const []const u8, timeout: ?std.Io.Duration) !?KeyValue {
    return self.commandWaiting(protocol.writeBlockingPop, .{ name, keys, timeout }, blockingWait(timeout), protocol.readKeyValueBuf, .{buf});
}

/// LMOVE source destination LEFT|RIGHT LEFT|RIGHT - Move an element from
/// one end of `source` to an end of `destination`, and return it borrowed
/// from the read buffer, null if `source` is empty
///
/// The result holds the connection until `deinit`. An element that can't
/// be read is still moved.
pub fn lmove(self: *Connection, source: []const u8, destination: []const u8, from: ListEnd, to: ListEnd) !BorrowedString {
    return .init(try self.send(&.{ "LMOVE", source, destination, from.arg(), to.arg() }));
}

/// LMOVE - Like `lmove`, with the element copied into memory from
/// `allocator`
pub fn lmoveAlloc(self: *Connection, allocator: Allocator, source: []const u8, destination: []const u8, from: ListEnd, to: ListEnd) !?[]u8 {
    return self.command(&.{ "LMOVE", source, destination, from.arg(), to.arg() }, protocol.readBulkAlloc, .{allocator});
}

/// LMOVE - Like `lmove`, with the element copied into `buf`
pub fn lmoveBuf(self: *Connection, buf: []u8, source: []const u8, destination: []const u8, from: ListEnd, to: ListEnd) !?[]u8 {
    return self.command(&.{ "LMOVE", source, destination, from.arg(), to.arg() }, protocol.readBulkBuf, .{buf});
}

/// BLMOVE source destination LEFT|RIGHT LEFT|RIGHT timeout - Like `lmove`,
/// waiting up to `timeout` for `source` to have an element, or forever if
/// it's null. Returns null on timeout. See `blpop` about timeouts.
pub fn blmove(self: *Connection, source: []const u8, destination: []const u8, from: ListEnd, to: ListEnd, timeout: ?std.Io.Duration) !BorrowedString {
    var timeout_buf: [32]u8 = undefined;
    const args: []const []const u8 = &.{ "BLMOVE", source, destination, from.arg(), to.arg(), protocol.formatTimeout(&timeout_buf, timeout) };
    return .init(try self.sendWaiting(protocol.writeCommand, .{args}, blockingWait(timeout)));
}

/// BLMOVE - Like `blmove`, with the element copied into memory from
/// `allocator`
pub fn blmoveAlloc(self: *Connection, allocator: Allocator, source: []const u8, destination: []const u8, from: ListEnd, to: ListEnd, timeout: ?std.Io.Duration) !?[]u8 {
    var timeout_buf: [32]u8 = undefined;
    const args: []const []const u8 = &.{ "BLMOVE", source, destination, from.arg(), to.arg(), protocol.formatTimeout(&timeout_buf, timeout) };
    return self.commandWaiting(protocol.writeCommand, .{args}, blockingWait(timeout), protocol.readBulkAlloc, .{allocator});
}

/// BLMOVE - Like `blmove`, with the element copied into `buf`
pub fn blmoveBuf(self: *Connection, buf: []u8, source: []const u8, destination: []const u8, from: ListEnd, to: ListEnd, timeout: ?std.Io.Duration) !?[]u8 {
    var timeout_buf: [32]u8 = undefined;
    const args: []const []const u8 = &.{ "BLMOVE", source, destination, from.arg(), to.arg(), protocol.formatTimeout(&timeout_buf, timeout) };
    return self.commandWaiting(protocol.writeCommand, .{args}, blockingWait(timeout), protocol.readBulkBuf, .{buf});
}

/// LINSERT key BEFORE|AFTER pivot element - Insert an element before or
/// after the first `pivot`. Returns the new length, -1 if `pivot` wasn't
/// found, or 0 if the list doesn't exist.
pub fn linsert(self: *Connection, key: []const u8, position: InsertPosition, pivot: []const u8, element: []const u8) !i64 {
    return self.command(&.{ "LINSERT", key, position.arg(), pivot, element }, Reply.readInteger, .{});
}

/// LPOS key element - Get the index of the first occurrence of an element,
/// null if it isn't in the list
pub fn lpos(self: *Connection, key: []const u8, element: []const u8) !?i64 {
    return self.command(&.{ "LPOS", key, element }, protocol.readIntegerOrNull, .{});
}

/// LLEN key - Get the length of a list
pub fn llen(self: *Connection, key: []const u8) !i64 {
    return self.command(&.{ "LLEN", key }, Reply.readInteger, .{});
}

/// LRANGE key start stop - Iterate over a range of elements of a list.
/// Negative indexes count from the end, and `stop` is inclusive.
///
/// The iterator holds the connection until `deinit`.
pub fn lrange(self: *Connection, key: []const u8, start: i64, stop: i64) !iterator.StringIterator {
    var start_buf: [20]u8 = undefined;
    var stop_buf: [20]u8 = undefined;
    return .init(try self.send(&.{ "LRANGE", key, protocol.formatInt(&start_buf, start), protocol.formatInt(&stop_buf, stop) }));
}

/// LRANGE key start stop - Like `lrange`, with the items copied into a
/// slice from `allocator`, best an arena.
pub fn lrangeAlloc(self: *Connection, allocator: Allocator, key: []const u8, start: i64, stop: i64) ![][]u8 {
    var it = try self.lrange(key, start, stop);
    defer it.deinit();
    return it.collectAlloc(allocator);
}

/// LINDEX key index - Get an element of a list by its index, borrowed from
/// the read buffer, null if out of range
///
/// The result holds the connection until `deinit`.
pub fn lindex(self: *Connection, key: []const u8, index: i64) !BorrowedString {
    var index_buf: [20]u8 = undefined;
    return .init(try self.send(&.{ "LINDEX", key, protocol.formatInt(&index_buf, index) }));
}

/// LINDEX key index - Get an element of a list, copied into memory from
/// `allocator`
pub fn lindexAlloc(self: *Connection, allocator: Allocator, key: []const u8, index: i64) !?[]u8 {
    var index_buf: [20]u8 = undefined;
    return self.command(&.{ "LINDEX", key, protocol.formatInt(&index_buf, index) }, protocol.readBulkAlloc, .{allocator});
}

/// LINDEX key index - Get an element of a list, copied into `buf`
pub fn lindexBuf(self: *Connection, buf: []u8, key: []const u8, index: i64) !?[]u8 {
    var index_buf: [20]u8 = undefined;
    return self.command(&.{ "LINDEX", key, protocol.formatInt(&index_buf, index) }, protocol.readBulkBuf, .{buf});
}

/// LSET key index element - Set an element of a list by its index
pub fn lset(self: *Connection, key: []const u8, index: i64, element: []const u8) !void {
    var index_buf: [20]u8 = undefined;
    try self.command(&.{ "LSET", key, protocol.formatInt(&index_buf, index), element }, protocol.readOk, .{});
}

/// LREM key count element - Remove elements equal to `element`: the first
/// `count` from the start (count > 0), from the end (count < 0), or all
/// (count = 0). Returns how many were removed.
pub fn lrem(self: *Connection, key: []const u8, count: i64, element: []const u8) !i64 {
    var count_buf: [20]u8 = undefined;
    return self.command(&.{ "LREM", key, protocol.formatInt(&count_buf, count), element }, Reply.readInteger, .{});
}

/// LTRIM key start stop - Keep only the given range of a list
pub fn ltrim(self: *Connection, key: []const u8, start: i64, stop: i64) !void {
    var start_buf: [20]u8 = undefined;
    var stop_buf: [20]u8 = undefined;
    try self.command(&.{ "LTRIM", key, protocol.formatInt(&start_buf, start), protocol.formatInt(&stop_buf, stop) }, protocol.readOk, .{});
}

// --- Set commands ---

/// SADD key member [member ...] - Add members to a set, returns how many
/// were new
pub fn sadd(self: *Connection, key: []const u8, members: []const []const u8) !i64 {
    return self.keyListCommand("SADD", key, members);
}

/// SREM key member [member ...] - Remove members from a set, returns how
/// many were removed
pub fn srem(self: *Connection, key: []const u8, members: []const []const u8) !i64 {
    return self.keyListCommand("SREM", key, members);
}

/// SCARD key - Get the number of members of a set
pub fn scard(self: *Connection, key: []const u8) !i64 {
    return self.command(&.{ "SCARD", key }, Reply.readInteger, .{});
}

/// SISMEMBER key member - Determine if a value is a member of a set
pub fn sismember(self: *Connection, key: []const u8, member: []const u8) !bool {
    return try self.command(&.{ "SISMEMBER", key, member }, Reply.readInteger, .{}) == 1;
}

/// SMEMBERS key - Iterate over the members of a set
///
/// The iterator holds the connection until `deinit`.
pub fn smembers(self: *Connection, key: []const u8) !iterator.StringIterator {
    return .init(try self.send(&.{ "SMEMBERS", key }));
}

/// SMEMBERS key - Like `smembers`, with the items copied into a slice from
/// `allocator`, best an arena.
pub fn smembersAlloc(self: *Connection, allocator: Allocator, key: []const u8) ![][]u8 {
    var it = try self.smembers(key);
    defer it.deinit();
    return it.collectAlloc(allocator);
}

/// SINTER key [key ...] - Iterate over the members of the intersection of
/// sets
///
/// The iterator holds the connection until `deinit`.
pub fn sinter(self: *Connection, keys: []const []const u8) !iterator.StringIterator {
    return .init(try self.sendWith(protocol.writeNamedCommand, .{ "SINTER", keys }));
}

/// SINTER key [key ...] - Like `sinter`, with the items copied into a slice
/// from `allocator`, best an arena.
pub fn sinterAlloc(self: *Connection, allocator: Allocator, keys: []const []const u8) ![][]u8 {
    var it = try self.sinter(keys);
    defer it.deinit();
    return it.collectAlloc(allocator);
}

/// SUNION key [key ...] - Iterate over the members of the union of sets
///
/// The iterator holds the connection until `deinit`.
pub fn sunion(self: *Connection, keys: []const []const u8) !iterator.StringIterator {
    return .init(try self.sendWith(protocol.writeNamedCommand, .{ "SUNION", keys }));
}

/// SUNION key [key ...] - Like `sunion`, with the items copied into a slice
/// from `allocator`, best an arena.
pub fn sunionAlloc(self: *Connection, allocator: Allocator, keys: []const []const u8) ![][]u8 {
    var it = try self.sunion(keys);
    defer it.deinit();
    return it.collectAlloc(allocator);
}

/// SDIFF key [key ...] - Iterate over the members of the first set that
/// aren't in the others
///
/// The iterator holds the connection until `deinit`.
pub fn sdiff(self: *Connection, keys: []const []const u8) !iterator.StringIterator {
    return .init(try self.sendWith(protocol.writeNamedCommand, .{ "SDIFF", keys }));
}

/// SDIFF key [key ...] - Like `sdiff`, with the items copied into a slice
/// from `allocator`, best an arena.
pub fn sdiffAlloc(self: *Connection, allocator: Allocator, keys: []const []const u8) ![][]u8 {
    var it = try self.sdiff(keys);
    defer it.deinit();
    return it.collectAlloc(allocator);
}

/// SMOVE source destination member - Move a member from one set to another.
/// Returns false if it isn't in `source`.
pub fn smove(self: *Connection, source: []const u8, destination: []const u8, member: []const u8) !bool {
    return try self.command(&.{ "SMOVE", source, destination, member }, Reply.readInteger, .{}) == 1;
}

/// SRANDMEMBER key - Get a random member of a set, borrowed from the read
/// buffer, null if the set is empty
///
/// The result holds the connection until `deinit`.
pub fn srandmember(self: *Connection, key: []const u8) !BorrowedString {
    return .init(try self.send(&.{ "SRANDMEMBER", key }));
}

/// SRANDMEMBER key - Get a random member of a set, copied into memory from
/// `allocator`
pub fn srandmemberAlloc(self: *Connection, allocator: Allocator, key: []const u8) !?[]u8 {
    return self.command(&.{ "SRANDMEMBER", key }, protocol.readBulkAlloc, .{allocator});
}

/// SRANDMEMBER key - Get a random member of a set, copied into `buf`
pub fn srandmemberBuf(self: *Connection, buf: []u8, key: []const u8) !?[]u8 {
    return self.command(&.{ "SRANDMEMBER", key }, protocol.readBulkBuf, .{buf});
}

/// SRANDMEMBER key count - Iterate over up to `count` distinct random
/// members, or exactly `-count` members that may repeat if `count` is
/// negative
///
/// The iterator holds the connection until `deinit`.
pub fn srandmemberCount(self: *Connection, key: []const u8, count: i64) !iterator.StringIterator {
    var count_buf: [20]u8 = undefined;
    return .init(try self.send(&.{ "SRANDMEMBER", key, protocol.formatInt(&count_buf, count) }));
}

/// SRANDMEMBER key count - Like `srandmemberCount`, with the items copied
/// into a slice from `allocator`, best an arena.
pub fn srandmemberCountAlloc(self: *Connection, allocator: Allocator, key: []const u8, count: i64) ![][]u8 {
    var it = try self.srandmemberCount(key, count);
    defer it.deinit();
    return it.collectAlloc(allocator);
}

/// SPOP key - Remove and return a random member of a set, borrowed from the
/// read buffer, null if the set is empty
///
/// The result holds the connection until `deinit`. Like `lpop`, the member
/// is removed before it's read, so one that can't be read is lost.
pub fn spop(self: *Connection, key: []const u8) !BorrowedString {
    return .init(try self.send(&.{ "SPOP", key }));
}

/// SPOP key - Remove and return a random member of a set, copied into
/// memory from `allocator`
pub fn spopAlloc(self: *Connection, allocator: Allocator, key: []const u8) !?[]u8 {
    return self.command(&.{ "SPOP", key }, protocol.readBulkAlloc, .{allocator});
}

/// SPOP key - Remove and return a random member of a set, copied into
/// `buf`
pub fn spopBuf(self: *Connection, buf: []u8, key: []const u8) !?[]u8 {
    return self.command(&.{ "SPOP", key }, protocol.readBulkBuf, .{buf});
}

// --- Sorted set commands ---

/// ZADD key score member [score member ...] - Add members to a sorted set,
/// or update their scores. Returns how many were new.
pub fn zadd(self: *Connection, key: []const u8, members: []const MemberScore) !i64 {
    return self.commandWith(protocol.writeZadd, .{ key, members }, Reply.readInteger, .{});
}

/// ZREM key member [member ...] - Remove members from a sorted set, returns
/// how many were removed
pub fn zrem(self: *Connection, key: []const u8, members: []const []const u8) !i64 {
    return self.keyListCommand("ZREM", key, members);
}

/// ZSCORE key member - Get the score of a member, null if it isn't in the
/// sorted set
pub fn zscore(self: *Connection, key: []const u8, member: []const u8) !?f64 {
    return self.command(&.{ "ZSCORE", key, member }, protocol.readFloatOrNull, .{});
}

/// ZINCRBY key increment member - Increment the score of a member, adding
/// it if needed. Returns the new score.
pub fn zincrby(self: *Connection, key: []const u8, member: []const u8, delta: f64) !f64 {
    var delta_buf: [32]u8 = undefined;
    return self.command(&.{ "ZINCRBY", key, protocol.formatFloat(&delta_buf, delta), member }, protocol.readFloat, .{});
}

/// ZCARD key - Get the number of members of a sorted set
pub fn zcard(self: *Connection, key: []const u8) !i64 {
    return self.command(&.{ "ZCARD", key }, Reply.readInteger, .{});
}

/// ZCOUNT key min max - Count the members with a score between `min` and
/// `max`, inclusive. Use `std.math.inf(f64)` for an open end.
pub fn zcount(self: *Connection, key: []const u8, min: f64, max: f64) !i64 {
    var min_buf: [32]u8 = undefined;
    var max_buf: [32]u8 = undefined;
    return self.command(&.{ "ZCOUNT", key, protocol.formatFloat(&min_buf, min), protocol.formatFloat(&max_buf, max) }, Reply.readInteger, .{});
}

/// ZRANK key member - Get the index of a member, ordered from the lowest
/// score, null if it isn't in the sorted set
pub fn zrank(self: *Connection, key: []const u8, member: []const u8) !?i64 {
    return self.command(&.{ "ZRANK", key, member }, protocol.readIntegerOrNull, .{});
}

/// ZREVRANK key member - Get the index of a member, ordered from the
/// highest score, null if it isn't in the sorted set
pub fn zrevrank(self: *Connection, key: []const u8, member: []const u8) !?i64 {
    return self.command(&.{ "ZREVRANK", key, member }, protocol.readIntegerOrNull, .{});
}

/// ZRANGE key start stop - Iterate over the members from index `start` to
/// `stop`, inclusive, ordered from the lowest score. Negative indexes count
/// from the end.
///
/// The iterator holds the connection until `deinit`.
pub fn zrange(self: *Connection, key: []const u8, start: i64, stop: i64) !iterator.StringIterator {
    var start_buf: [20]u8 = undefined;
    var stop_buf: [20]u8 = undefined;
    return .init(try self.send(&.{ "ZRANGE", key, protocol.formatInt(&start_buf, start), protocol.formatInt(&stop_buf, stop) }));
}

/// ZRANGE key start stop - Like `zrange`, with the items copied into a
/// slice from `allocator`, best an arena.
pub fn zrangeAlloc(self: *Connection, allocator: Allocator, key: []const u8, start: i64, stop: i64) ![][]u8 {
    var it = try self.zrange(key, start, stop);
    defer it.deinit();
    return it.collectAlloc(allocator);
}

/// ZRANGE key start stop WITHSCORES - Like `zrange`, with the scores
pub fn zrangeWithScores(self: *Connection, key: []const u8, start: i64, stop: i64) !iterator.MemberScoreIterator {
    var start_buf: [20]u8 = undefined;
    var stop_buf: [20]u8 = undefined;
    return .init(try self.send(&.{ "ZRANGE", key, protocol.formatInt(&start_buf, start), protocol.formatInt(&stop_buf, stop), "WITHSCORES" }));
}

/// ZRANGE key start stop WITHSCORES - Like `zrangeWithScores`, with the
/// items copied into a slice from `allocator`, best an arena.
pub fn zrangeWithScoresAlloc(self: *Connection, allocator: Allocator, key: []const u8, start: i64, stop: i64) ![]MemberScore {
    var it = try self.zrangeWithScores(key, start, stop);
    defer it.deinit();
    return it.collectAlloc(allocator);
}

/// ZREVRANGE key start stop - Like `zrange`, ordered from the highest score
pub fn zrevrange(self: *Connection, key: []const u8, start: i64, stop: i64) !iterator.StringIterator {
    var start_buf: [20]u8 = undefined;
    var stop_buf: [20]u8 = undefined;
    return .init(try self.send(&.{ "ZREVRANGE", key, protocol.formatInt(&start_buf, start), protocol.formatInt(&stop_buf, stop) }));
}

/// ZREVRANGE key start stop - Like `zrevrange`, with the items copied into
/// a slice from `allocator`, best an arena.
pub fn zrevrangeAlloc(self: *Connection, allocator: Allocator, key: []const u8, start: i64, stop: i64) ![][]u8 {
    var it = try self.zrevrange(key, start, stop);
    defer it.deinit();
    return it.collectAlloc(allocator);
}

/// ZREVRANGE key start stop WITHSCORES - Like `zrevrange`, with the scores
pub fn zrevrangeWithScores(self: *Connection, key: []const u8, start: i64, stop: i64) !iterator.MemberScoreIterator {
    var start_buf: [20]u8 = undefined;
    var stop_buf: [20]u8 = undefined;
    return .init(try self.send(&.{ "ZREVRANGE", key, protocol.formatInt(&start_buf, start), protocol.formatInt(&stop_buf, stop), "WITHSCORES" }));
}

/// ZREVRANGE key start stop WITHSCORES - Like `zrevrangeWithScores`, with
/// the items copied into a slice from `allocator`, best an arena.
pub fn zrevrangeWithScoresAlloc(self: *Connection, allocator: Allocator, key: []const u8, start: i64, stop: i64) ![]MemberScore {
    var it = try self.zrevrangeWithScores(key, start, stop);
    defer it.deinit();
    return it.collectAlloc(allocator);
}

/// ZRANGEBYSCORE key min max - Iterate over the members with a score
/// between `min` and `max`, inclusive, ordered from the lowest score
///
/// The iterator holds the connection until `deinit`.
pub fn zrangebyscore(self: *Connection, key: []const u8, min: f64, max: f64) !iterator.StringIterator {
    var min_buf: [32]u8 = undefined;
    var max_buf: [32]u8 = undefined;
    return .init(try self.send(&.{ "ZRANGEBYSCORE", key, protocol.formatFloat(&min_buf, min), protocol.formatFloat(&max_buf, max) }));
}

/// ZRANGEBYSCORE key min max - Like `zrangebyscore`, with the items copied
/// into a slice from `allocator`, best an arena.
pub fn zrangebyscoreAlloc(self: *Connection, allocator: Allocator, key: []const u8, min: f64, max: f64) ![][]u8 {
    var it = try self.zrangebyscore(key, min, max);
    defer it.deinit();
    return it.collectAlloc(allocator);
}

/// ZRANGEBYSCORE key min max WITHSCORES - Like `zrangebyscore`, with the
/// scores
pub fn zrangebyscoreWithScores(self: *Connection, key: []const u8, min: f64, max: f64) !iterator.MemberScoreIterator {
    var min_buf: [32]u8 = undefined;
    var max_buf: [32]u8 = undefined;
    return .init(try self.send(&.{ "ZRANGEBYSCORE", key, protocol.formatFloat(&min_buf, min), protocol.formatFloat(&max_buf, max), "WITHSCORES" }));
}

/// ZRANGEBYSCORE key min max WITHSCORES - Like `zrangebyscoreWithScores`,
/// with the items copied into a slice from `allocator`, best an arena.
pub fn zrangebyscoreWithScoresAlloc(self: *Connection, allocator: Allocator, key: []const u8, min: f64, max: f64) ![]MemberScore {
    var it = try self.zrangebyscoreWithScores(key, min, max);
    defer it.deinit();
    return it.collectAlloc(allocator);
}

/// ZPOPMIN key count - Remove and iterate over up to `count` members with
/// the lowest scores
///
/// The iterator holds the connection until `deinit`. Like `lpop`, the
/// members are removed before they're read, so any that aren't read are
/// lost.
pub fn zpopmin(self: *Connection, key: []const u8, count: usize) !iterator.MemberScoreIterator {
    var count_buf: [20]u8 = undefined;
    return .init(try self.send(&.{ "ZPOPMIN", key, protocol.formatInt(&count_buf, count) }));
}

/// ZPOPMIN key count - Like `zpopmin`, with the items copied into a slice
/// from `allocator`, best an arena. If the allocation fails, the popped
/// items are lost.
pub fn zpopminAlloc(self: *Connection, allocator: Allocator, key: []const u8, count: usize) ![]MemberScore {
    var it = try self.zpopmin(key, count);
    defer it.deinit();
    return it.collectAlloc(allocator);
}

/// ZPOPMAX key count - Remove and iterate over up to `count` members with
/// the highest scores. See `zpopmin`.
pub fn zpopmax(self: *Connection, key: []const u8, count: usize) !iterator.MemberScoreIterator {
    var count_buf: [20]u8 = undefined;
    return .init(try self.send(&.{ "ZPOPMAX", key, protocol.formatInt(&count_buf, count) }));
}

/// ZPOPMAX key count - Like `zpopmax`, with the items copied into a slice
/// from `allocator`, best an arena. If the allocation fails, the popped
/// items are lost.
pub fn zpopmaxAlloc(self: *Connection, allocator: Allocator, key: []const u8, count: usize) ![]MemberScore {
    var it = try self.zpopmax(key, count);
    defer it.deinit();
    return it.collectAlloc(allocator);
}

// --- Scan commands ---

/// SCAN cursor [MATCH pattern] [COUNT count] - Iterate over one page of the
/// keys in the database. Start with cursor 0 and pass the page's `cursor`
/// to the next call, until it's 0.
///
/// The page holds the connection until `deinit`.
pub fn scan(self: *Connection, cursor: u64, opts: ScanOpts) !iterator.StringScanPage {
    return .init(try self.sendWith(protocol.writeScan, .{ "SCAN", null, cursor, opts }));
}

/// HSCAN key cursor [MATCH pattern] [COUNT count] - Iterate over one page of the fields and values of a
/// hash. See `scan`.
pub fn hscan(self: *Connection, key: []const u8, cursor: u64, opts: ScanOpts) !iterator.FieldValueScanPage {
    return .init(try self.sendWith(protocol.writeScan, .{ "HSCAN", key, cursor, opts }));
}

/// SSCAN key cursor [MATCH pattern] [COUNT count] - Iterate over one page of the members of a set. See
/// `scan`.
pub fn sscan(self: *Connection, key: []const u8, cursor: u64, opts: ScanOpts) !iterator.StringScanPage {
    return .init(try self.sendWith(protocol.writeScan, .{ "SSCAN", key, cursor, opts }));
}

/// ZSCAN key cursor [MATCH pattern] [COUNT count] - Iterate over one page of the members and scores of a
/// sorted set. See `scan`.
pub fn zscan(self: *Connection, key: []const u8, cursor: u64, opts: ScanOpts) !iterator.MemberScoreScanPage {
    return .init(try self.sendWith(protocol.writeScan, .{ "ZSCAN", key, cursor, opts }));
}

// --- Server commands ---

/// PING - Ping the server
pub fn ping(self: *Connection) !void {
    try self.command(&.{"PING"}, protocol.readOk, .{});
}

/// FLUSHDB - Remove all keys from the current database
pub fn flushdb(self: *Connection) !void {
    try self.command(&.{"FLUSHDB"}, protocol.readOk, .{});
}

/// DBSIZE - Return the number of keys in the current database
pub fn dbsize(self: *Connection) !i64 {
    return self.command(&.{"DBSIZE"}, Reply.readInteger, .{});
}

// --- Tests ---

const testing = @import("testing.zig");

test "connect to an IPv6 address" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    for ([_][]const u8{ "::1", "::1%lo" }) |host| {
        var conn: Connection = undefined;
        try conn.connect(gpa, io, host, testing.node1, .{});
        defer conn.close();
        try conn.ping();
    }
    var conn: Connection = undefined;
    try std.testing.expectError(error.InterfaceNotFound, conn.connect(gpa, io, "::1%nosuchinterface", testing.node1, .{}));
}

test "simple get/set" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    try conn.set("test_key", "test_value", .persist);

    const value = try conn.getAlloc(std.testing.allocator, "test_key");
    defer if (value) |v| std.testing.allocator.free(v);

    try std.testing.expect(value != null);
    try std.testing.expectEqualStrings("test_value", value.?);
}

test "log_error_replies" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{ .log_error_replies = true });
    defer conn.close();

    // Logs a warning, and returns the error as usual.
    try conn.set("log_error_replies", "x", .persist);
    try std.testing.expectError(error.WrongType, conn.llen("log_error_replies"));
    try std.testing.expectEqual(.none, conn.error_reply);

    var reply = try conn.query("LLEN", &.{"log_error_replies"});
    defer reply.deinit();
    try std.testing.expectError(error.WrongType, reply.readInteger());
    try std.testing.expect(std.mem.startsWith(u8, reply.lastError().?, "WRONGTYPE "));
}

test "auth" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;

    // The default user, protected by requirepass.
    {
        var conn: Connection = undefined;
        try conn.connect(gpa, io, "127.0.0.1", testing.node_auth, .{ .password = "secret" });
        defer conn.close();
        try conn.ping();
    }
    // An ACL user.
    {
        var conn: Connection = undefined;
        try conn.connect(gpa, io, "127.0.0.1", testing.node_auth, .{ .username = "alice", .password = "wonderland" });
        defer conn.close();
        try conn.ping();
    }
    // Rejected credentials fail the connect, without leaking anything.
    var conn: Connection = undefined;
    try std.testing.expectError(error.AuthenticationFailed, conn.connect(gpa, io, "127.0.0.1", testing.node_auth, .{ .password = "wrong" }));
    try std.testing.expectError(error.AuthenticationFailed, conn.connect(gpa, io, "127.0.0.1", testing.node_auth, .{ .username = "alice", .password = "secret" }));
    // Without a password, the server rejects commands.
    try conn.connect(gpa, io, "127.0.0.1", testing.node_auth, .{});
    defer conn.close();
    try std.testing.expectError(error.AuthenticationRequired, conn.ping());
}

test "database" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;

    var db0: Connection = undefined;
    try db0.connect(gpa, io, "127.0.0.1", testing.node1, .{});
    defer db0.close();
    var db1: Connection = undefined;
    try db1.connect(gpa, io, "127.0.0.1", testing.node1, .{ .database = 1 });
    defer db1.close();

    _ = try db0.del(&.{"database_key"});
    try db1.set("database_key", "v", .persist);
    try std.testing.expectEqual(0, try db0.exists(&.{"database_key"}));
    try std.testing.expectEqual(1, try db1.exists(&.{"database_key"}));
    _ = try db1.del(&.{"database_key"});

    // After AUTH.
    {
        var conn: Connection = undefined;
        try conn.connect(gpa, io, "127.0.0.1", testing.node_auth, .{ .password = "secret", .database = 1 });
        defer conn.close();
        try conn.ping();
    }
    // An index past the server's `databases` fails the connect, without
    // leaking anything.
    var conn: Connection = undefined;
    try std.testing.expectError(error.InvalidDatabase, conn.connect(gpa, io, "127.0.0.1", testing.node1, .{ .database = 1000 }));
}

test "protected mode while connecting" {
    const io = std.testing.io;
    var server: testing.FakeServer = try .init(io);
    defer server.deinit(io);
    const S = struct {
        fn serve(srv: *testing.FakeServer, _io: std.Io) !void {
            // In reply to AUTH, then to SELECT.
            try srv.serve(_io, &.{"-DENIED Redis is running in protected mode\r\n"}, .close);
            try srv.serve(_io, &.{"-DENIED Redis is running in protected mode\r\n"}, .close);
            // An unknown code in reply to SELECT isn't an invalid database.
            try srv.serve(_io, &.{"-NOTDB something else\r\n"}, .close);
        }
    };
    var serving = try io.concurrent(S.serve, .{ &server, io });
    defer serving.cancel(io) catch {};

    const gpa = std.testing.allocator;
    var conn: Connection = undefined;
    try std.testing.expectError(error.ProtectedMode, conn.connect(gpa, io, "127.0.0.1", server.port(), .{ .password = "secret" }));
    try std.testing.expectError(error.ProtectedMode, conn.connect(gpa, io, "127.0.0.1", server.port(), .{ .database = 1 }));
    try std.testing.expectError(error.RedisError, conn.connect(gpa, io, "127.0.0.1", server.port(), .{ .database = 1 }));
}

test "commands with long lists" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    var names: [200][8]u8 = undefined;
    var items: [200][]const u8 = undefined;
    var fields: [200]FieldValue = undefined;
    var members: [200]MemberScore = undefined;
    for (&names, &items, &fields, &members, 0..) |*name, *item, *field, *member, i| {
        item.* = try std.fmt.bufPrint(name, "i{d}", .{i});
        field.* = .{ .field = item.*, .value = "v" };
        member.* = .{ .member = item.*, .score = @floatFromInt(i) };
    }
    _ = try conn.del(&.{ "long_hash", "long_list", "long_set", "long_zset" });

    try std.testing.expectEqual(200, try conn.hmset("long_hash", &fields));
    {
        var values = try conn.hmget("long_hash", &items);
        defer values.deinit();
        try std.testing.expectEqual(200, values.remaining());
    }
    try std.testing.expectEqual(200, try conn.hdel("long_hash", &items));
    try std.testing.expectEqual(200, try conn.lpush("long_list", &items));
    try std.testing.expectEqual(200, try conn.sadd("long_set", &items));
    try std.testing.expectEqual(200, try conn.zadd("long_zset", &members));
    {
        // The keys that don't exist are skipped.
        var popped = try conn.blpop(&items ++ [_][]const u8{"long_list"}, .fromSeconds(1));
        defer popped.deinit();
        try std.testing.expectEqualStrings("long_list", popped.value.?.key);
    }
    _ = try conn.del(&.{ "long_list", "long_set", "long_zset" });
}

test "isBlocking" {
    try std.testing.expect(isBlocking("blpop", &.{ "k", "0" }));
    try std.testing.expect(isBlocking("XREAD", &.{ "BLOCK", "0", "STREAMS", "s", "$" }));
    try std.testing.expect(!isBlocking("XREAD", &.{ "STREAMS", "s", "0" }));
    try std.testing.expect(!isBlocking("XREAD", &.{ "COUNT", "1", "STREAMS", "BLOCK", "0" }));
    try std.testing.expect(isBlocking("XREADGROUP", &.{ "GROUP", "g", "c", "COUNT", "1", "BLOCK", "0", "STREAMS", "s", ">" }));
    try std.testing.expect(!isBlocking("XREADGROUP", &.{ "GROUP", "BLOCK", "BLOCK", "STREAMS", "s", ">" }));
    try std.testing.expect(!isBlocking("GET", &.{"k"}));
}

test "classifyErrorReply" {
    try std.testing.expectEqual(.temporary, classifyErrorReply("LOADING Redis is loading the dataset in memory"));
    try std.testing.expectEqual(.temporary, classifyErrorReply("TRYAGAIN"));
    try std.testing.expectEqual(.reconnect, classifyErrorReply("READONLY You can't write against a read only replica."));
    try std.testing.expectEqual(.reconnect, classifyErrorReply("ERR max number of clients reached"));
    try std.testing.expectEqual(.none, classifyErrorReply("ERR unknown command 'X'"));
    try std.testing.expectEqual(.none, classifyErrorReply("LOADINGX"));
}

test "a read buffer below the minimum is rejected" {
    var conn: Connection = undefined;
    try std.testing.expectError(error.ReadBufferTooSmall, conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{ .read_buffer_size = min_read_buffer_size - 1 }));
}

test "get borrows the value" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{ .read_buffer_size = min_read_buffer_size });
    defer conn.close();

    try conn.set("borrowed_key", "borrowed", .persist);
    _ = try conn.del(&.{"borrowed_missing"});
    {
        var value = try conn.get("borrowed_key");
        defer value.deinit();
        try std.testing.expectEqualStrings("borrowed", value.value.?);
    }
    {
        var value = try conn.get("borrowed_missing");
        defer value.deinit();
        try std.testing.expectEqual(null, value.value);
    }

    // A value longer than the read buffer is skipped.
    const big: []const u8 = &@as([1000]u8, @splat('x'));
    try conn.set("borrowed_big", big, .persist);
    try std.testing.expectError(error.ValueTooLarge, conn.get("borrowed_big"));
    const owned = (try conn.getAlloc(std.testing.allocator, "borrowed_big")).?;
    defer std.testing.allocator.free(owned);
    try std.testing.expectEqualStrings(big, owned);

    // HGET in all three forms.
    _ = try conn.hset("borrowed_hash", "f", "v");
    {
        var value = try conn.hget("borrowed_hash", "f");
        defer value.deinit();
        try std.testing.expectEqualStrings("v", value.value.?);
    }
    var buf: [8]u8 = undefined;
    try std.testing.expectEqualStrings("v", (try conn.hgetBuf(&buf, "borrowed_hash", "f")).?);
    try std.testing.expectEqual(null, try conn.hgetBuf(&buf, "borrowed_hash", "missing"));
}

test "getBuf" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    try conn.set("getbuf_key", "0123456789", .persist);

    var buf: [10]u8 = undefined;
    try std.testing.expectEqualStrings("0123456789", (try conn.getBuf(&buf, "getbuf_key")).?);

    // A value that doesn't fit is skipped and the connection stays usable.
    var small: [9]u8 = undefined;
    try std.testing.expectError(error.ValueTooLarge, conn.getBuf(&small, "getbuf_key"));
    try conn.ping();
}

test "query" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    try conn.set("query_a", "1", .persist);
    try conn.set("query_b", "two", .persist);

    {
        var reply = try conn.query("MGET", &.{ "query_a", "query_missing", "query_b" });
        defer reply.deinit();

        try std.testing.expectEqual(3, try reply.readArray());
        try std.testing.expectEqualStrings("1", (try reply.readString()).?);
        try std.testing.expectEqual(null, try reply.readString());
        try std.testing.expectEqualStrings("two", (try reply.readString()).?);
        try std.testing.expect(reply.done());
    }

    {
        // A Redis error reply is read like any other value.
        var reply = try conn.query("INCR", &.{"query_b"});
        defer reply.deinit();
        try std.testing.expectError(error.RedisError, reply.readInteger());
    }

    // Commands with more than one reply aren't sent.
    try std.testing.expectError(error.UnsupportedCommand, conn.query("subscribe", &.{ "a", "b" }));
    try conn.ping();
}

test "canceling while a reply is skipped re-arms the cancelation" {
    const io = std.testing.io;
    var server: testing.FakeServer = try .init(io);
    defer server.deinit(io);
    // The reply starts, and the rest never arrives.
    var serving = try io.concurrent(testing.FakeServer.serve, .{ &server, io, &.{"*2\r\n$1\r\na\r\n"}, .hold });
    defer serving.cancel(io) catch {};

    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, io, "127.0.0.1", server.port(), .{});
    defer conn.close();

    const S = struct {
        fn run(c: *Connection, _io: std.Io, in_deinit: *std.atomic.Value(bool)) !void {
            // Signal even if query fails, so the test fails instead of waiting.
            var signaled = false;
            defer if (!signaled) in_deinit.store(true, .release);
            var reply = try c.query("MGET", &.{ "a", "b" });
            signaled = true;
            in_deinit.store(true, .release);
            // Blocks while it skips the rest of the reply.
            reply.deinit();
            // The cancelation that interrupted deinit has to reach this.
            try _io.sleep(.fromSeconds(10), .awake);
        }
    };
    var in_deinit: std.atomic.Value(bool) = .init(false);
    const start = std.Io.Clock.awake.now(io);
    var future = try io.concurrent(S.run, .{ &conn, io, &in_deinit });
    // Cancel only once the worker is about to skip the reply, so the
    // cancelation lands in deinit and not in query.
    while (!in_deinit.load(.acquire)) try io.sleep(.fromMilliseconds(5), .awake);
    try io.sleep(.fromMilliseconds(100), .awake);
    try std.testing.expectError(error.Canceled, future.cancel(io));
    try std.testing.expect(start.durationTo(std.Io.Clock.awake.now(io)).toMilliseconds() < 1000);

    // The rest of the reply wasn't read, so the connection can't be used.
    try std.testing.expect(conn.broken);
    try std.testing.expectError(error.ConnectionBroken, conn.ping());
}

test "get non-existent key returns null" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    var buf: [1024]u8 = undefined;
    const value = try conn.getBuf(&buf, "non_existent_key_12345");

    try std.testing.expect(value == null);
}

test "set with expiration" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    try conn.set("ttl_key", "ttl_value", .{ .in = .fromSeconds(60) });

    var buf: [1024]u8 = undefined;
    const value = try conn.getBuf(&buf, "ttl_key");

    try std.testing.expect(value != null);
    try std.testing.expectEqualStrings("ttl_value", value.?);

    const ttl_ms = (try conn.ttl("ttl_key")).in.toMilliseconds();
    try std.testing.expect(ttl_ms > 0 and ttl_ms <= 60_000);
}

test "del" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    try conn.set("delete_key", "to_be_deleted", .persist);
    const deleted = try conn.del(&.{"delete_key"});
    try std.testing.expectEqual(1, deleted);

    var buf: [1024]u8 = undefined;
    const value = try conn.getBuf(&buf, "delete_key");
    try std.testing.expect(value == null);
}

test "incr/decr" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    try conn.set("counter", "10", .persist);

    const val1 = try conn.incrby("counter", 5);
    try std.testing.expectEqual(15, val1);

    const val2 = try conn.decrby("counter", 3);
    try std.testing.expectEqual(12, val2);

    const val3 = try conn.incr("counter");
    try std.testing.expectEqual(13, val3);

    const val4 = try conn.decr("counter");
    try std.testing.expectEqual(12, val4);
}

test "exists" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    try conn.set("exists_key1", "value1", .persist);
    try conn.set("exists_key2", "value2", .persist);

    const count = try conn.exists(&.{ "exists_key1", "exists_key2", "nonexistent" });
    try std.testing.expectEqual(2, count);
}

test "ping" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    try conn.ping();
}

test "expire and ttl" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    try conn.set("expire_test", "value", .persist);

    try std.testing.expect(try conn.expire("expire_test", .fromSeconds(100)));
    const ttl_ms = (try conn.ttl("expire_test")).in.toMilliseconds();
    try std.testing.expect(ttl_ms > 0 and ttl_ms <= 100_000);

    // Not whole seconds: sent as PEXPIRE.
    try std.testing.expect(try conn.expire("expire_test", .fromMilliseconds(1500)));
    try std.testing.expect((try conn.ttl("expire_test")).in.toMilliseconds() <= 1500);

    // Not positive: the key is deleted.
    try std.testing.expect(try conn.expire("expire_test", .zero));
    try std.testing.expectEqual(Ttl.missing, try conn.ttl("expire_test"));
}

test "hset/hget" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    _ = try conn.del(&.{"hash_hget"});

    const added = try conn.hset("hash_hget", "field1", "value1");
    try std.testing.expectEqual(1, added);

    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();

    const val = try conn.hgetAlloc(arena.allocator(), "hash_hget", "field1");
    try std.testing.expectEqualStrings("value1", val.?);

    const missing = try conn.hgetAlloc(arena.allocator(), "hash_hget", "nofield");
    try std.testing.expect(missing == null);
}

test "hmset" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    _ = try conn.del(&.{"hash_hmset"});

    const added = try conn.hmset("hash_hmset", &.{
        .{ .field = "f1", .value = "v1" },
        .{ .field = "f2", .value = "v2" },
    });
    try std.testing.expectEqual(2, added);

    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    try std.testing.expectEqualStrings("v1", (try conn.hgetAlloc(arena.allocator(), "hash_hmset", "f1")).?);
    try std.testing.expectEqualStrings("v2", (try conn.hgetAlloc(arena.allocator(), "hash_hmset", "f2")).?);
}

test "hdel" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    _ = try conn.del(&.{"hash_hdel"});
    _ = try conn.hmset("hash_hdel", &.{
        .{ .field = "f1", .value = "v1" },
        .{ .field = "f2", .value = "v2" },
    });

    const deleted = try conn.hdel("hash_hdel", &.{ "f1", "f2", "missing" });
    try std.testing.expectEqual(2, deleted);

    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    try std.testing.expect((try conn.hgetAlloc(arena.allocator(), "hash_hdel", "f1")) == null);
}

test "hexists" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    _ = try conn.del(&.{"hash_hexists"});
    _ = try conn.hset("hash_hexists", "field", "value");

    try std.testing.expect(try conn.hexists("hash_hexists", "field"));
    try std.testing.expect(!try conn.hexists("hash_hexists", "missing"));
}

test "hlen" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    _ = try conn.del(&.{"hash_hlen"});
    _ = try conn.hmset("hash_hlen", &.{
        .{ .field = "f1", .value = "v1" },
        .{ .field = "f2", .value = "v2" },
        .{ .field = "f3", .value = "v3" },
    });

    try std.testing.expectEqual(3, try conn.hlen("hash_hlen"));
}

test "hincrby" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    _ = try conn.del(&.{"hash_hincrby"});
    _ = try conn.hset("hash_hincrby", "counter", "10");

    try std.testing.expectEqual(15, try conn.hincrby("hash_hincrby", "counter", 5));
    try std.testing.expectEqual(12, try conn.hincrby("hash_hincrby", "counter", -3));
}

test "hgetall" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    _ = try conn.del(&.{"hash_hgetall"});
    _ = try conn.hmset("hash_hgetall", &.{
        .{ .field = "a", .value = "1" },
        .{ .field = "b", .value = "2" },
    });

    var it = try conn.hgetall("hash_hgetall");
    defer it.deinit();
    try std.testing.expectEqual(2, it.remaining());

    // The order isn't specified.
    var sum: i64 = 0;
    while (try it.next()) |pair| {
        const expected: []const u8 = if (std.mem.eql(u8, pair.field, "a")) "1" else "2";
        try std.testing.expectEqualStrings(expected, pair.value);
        sum += try std.fmt.parseInt(i64, pair.value, 10);
    }
    try std.testing.expectEqual(3, sum);
}

test "hgetall empty hash" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    _ = try conn.del(&.{"hash_hgetall_empty"});

    var it = try conn.hgetall("hash_hgetall_empty");
    defer it.deinit();
    try std.testing.expectEqual(null, try it.next());
}

test "hkeys/hvals" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    _ = try conn.del(&.{"hash_hkeys"});
    _ = try conn.hmset("hash_hkeys", &.{
        .{ .field = "f1", .value = "v1" },
        .{ .field = "f2", .value = "v2" },
    });

    {
        var keys = try conn.hkeys("hash_hkeys");
        defer keys.deinit();
        var count: usize = 0;
        while (try keys.next()) |k| : (count += 1) {
            try std.testing.expect(std.mem.eql(u8, k, "f1") or std.mem.eql(u8, k, "f2"));
        }
        try std.testing.expectEqual(2, count);
    }
    {
        var vals = try conn.hvals("hash_hkeys");
        defer vals.deinit();
        var count: usize = 0;
        while (try vals.next()) |v| : (count += 1) {
            try std.testing.expect(std.mem.eql(u8, v, "v1") or std.mem.eql(u8, v, "v2"));
        }
        try std.testing.expectEqual(2, count);
    }
}

test "hmget" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    _ = try conn.del(&.{"hash_hmget"});
    _ = try conn.hmset("hash_hmget", &.{
        .{ .field = "f1", .value = "v1" },
        .{ .field = "f2", .value = "v2" },
    });

    var it = try conn.hmget("hash_hmget", &.{ "f1", "missing", "f2" });
    defer it.deinit();
    try std.testing.expectEqualStrings("v1", (try it.next()).?.?);
    try std.testing.expectEqual(@as(?[]const u8, null), (try it.next()).?);
    try std.testing.expectEqualStrings("v2", (try it.next()).?.?);
    try std.testing.expectEqual(null, try it.next());
}

test "mget" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    try conn.set("mget_a", "1", .persist);
    _ = try conn.del(&.{"mget_missing"});
    try conn.set("mget_b", "22", .persist);

    {
        var it = try conn.mget(&.{ "mget_a", "mget_missing", "mget_b" });
        defer it.deinit();
        try std.testing.expectEqualStrings("1", (try it.next()).?.?);
        // Stop early. deinit skips the rest.
    }
    // A wrong type is a Redis error, and the connection stays usable.
    _ = try conn.del(&.{"mget_hash"});
    _ = try conn.hset("mget_hash", "f", "v");
    var it = try conn.mget(&.{ "mget_hash", "mget_b" });
    defer it.deinit();
    try std.testing.expectEqual(@as(?[]const u8, null), (try it.next()).?);
    try std.testing.expectEqualStrings("22", (try it.next()).?.?);
}

test "lists" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    _ = try conn.del(&.{"list_cmds"});
    try std.testing.expectEqual(3, try conn.rpush("list_cmds", &.{ "a", "b", "c" }));
    try std.testing.expectEqual(4, try conn.lpush("list_cmds", &.{"z"}));
    try std.testing.expectEqual(4, try conn.llen("list_cmds"));

    {
        var it = try conn.lrange("list_cmds", 0, -1);
        defer it.deinit();
        for ([_][]const u8{ "z", "a", "b", "c" }) |expected| {
            try std.testing.expectEqualStrings(expected, (try it.next()).?);
        }
        try std.testing.expectEqual(null, try it.next());
    }
    {
        var element = try conn.lindex("list_cmds", -1);
        defer element.deinit();
        try std.testing.expectEqualStrings("c", element.value.?);
    }
    var buf: [8]u8 = undefined;
    try std.testing.expectEqual(null, try conn.lindexBuf(&buf, "list_cmds", 10));

    try conn.lset("list_cmds", 1, "b");
    try std.testing.expectEqual(2, try conn.lrem("list_cmds", 0, "b"));
    try conn.ltrim("list_cmds", 0, 0);
    try std.testing.expectEqual(1, try conn.llen("list_cmds"));
    try std.testing.expectError(error.RedisError, conn.lset("list_cmds", 5, "x"));

    {
        var first = try conn.lpop("list_cmds");
        defer first.deinit();
        try std.testing.expectEqualStrings("z", first.value.?);
    }
    {
        var empty = try conn.rpop("list_cmds");
        defer empty.deinit();
        try std.testing.expectEqual(null, empty.value);
    }

    _ = try conn.rpush("list_cmds", &.{ "1", "2", "3" });
    const last = (try conn.rpopAlloc(std.testing.allocator, "list_cmds")).?;
    defer std.testing.allocator.free(last);
    try std.testing.expectEqualStrings("3", last);
    try std.testing.expectEqualStrings("1", (try conn.lpopBuf(&buf, "list_cmds")).?);
    {
        var it = try conn.lpopCount("list_cmds", 5);
        defer it.deinit();
        try std.testing.expectEqualStrings("2", (try it.next()).?);
        try std.testing.expectEqual(null, try it.next());
    }
    // A missing list gives no elements.
    var it = try conn.rpopCount("list_cmds", 5);
    defer it.deinit();
    try std.testing.expectEqual(null, try it.next());
}

test "read_timeout breaks a connection that waits too long" {
    const io = std.testing.io;
    var server: testing.FakeServer = try .init(io);
    defer server.deinit(io);
    // The second command gets no answer.
    var serving = try io.concurrent(testing.FakeServer.serve, .{ &server, io, &.{ "+PONG\r\n", "" }, .hold });
    defer serving.cancel(io) catch {};

    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, io, "127.0.0.1", server.port(), .{
        .read_timeout = .fromMilliseconds(100),
        .write_timeout = .fromMilliseconds(100),
    });
    defer conn.close();

    try conn.ping();
    try std.testing.expectError(error.Timeout, conn.ping());
    try std.testing.expectEqual(.waiting, conn.phase);
    try std.testing.expectError(error.ConnectionBroken, conn.ping());
}

test "a blocking command waits longer than read_timeout" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{
        .read_timeout = .fromMilliseconds(100),
    });
    defer conn.close();

    _ = try conn.del(&.{"read_timeout_list"});
    try std.testing.expectEqual(null, try conn.blpopAlloc(std.testing.allocator, &.{"read_timeout_list"}, .fromMilliseconds(300)));
    {
        var reply = try conn.query("BLPOP", &.{ "read_timeout_list", "0.3" });
        defer reply.deinit();
        try std.testing.expectEqual(null, try reply.readArray());
    }
    // The read timeout is back for the next command.
    try std.testing.expectEqual(std.Io.Timeout.none, blockingWait(null));
    try std.testing.expectEqual(conn.read_timeout, conn.stream_reader.timeout);
    try conn.ping();
}

test "blpop and brpop" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    _ = try conn.del(&.{ "blpop_a", "blpop_b" });
    _ = try conn.rpush("blpop_b", &.{ "x", "y" });

    {
        var popped = try conn.blpop(&.{ "blpop_a", "blpop_b" }, .fromSeconds(1));
        defer popped.deinit();
        try std.testing.expectEqualStrings("blpop_b", popped.value.?.key);
        try std.testing.expectEqualStrings("x", popped.value.?.value);
    }
    {
        const popped = (try conn.brpopAlloc(std.testing.allocator, &.{"blpop_b"}, .fromSeconds(1))).?;
        defer std.testing.allocator.free(popped.key);
        defer std.testing.allocator.free(popped.value);
        try std.testing.expectEqualStrings("y", popped.value);
    }
    {
        _ = try conn.rpush("blpop_b", &.{"z"});
        var buf: [16]u8 = undefined;
        const popped = (try conn.blpopBuf(&buf, &.{"blpop_b"}, .fromSeconds(1))).?;
        try std.testing.expectEqualStrings("blpop_b", popped.key);
        try std.testing.expectEqualStrings("z", popped.value);
        try std.testing.expectEqual(null, try conn.brpopBuf(&buf, &.{"blpop_b"}, .zero));
    }

    // Times out with nothing to pop.
    const start = std.Io.Clock.awake.now(std.testing.io);
    {
        var popped = try conn.brpop(&.{"blpop_a"}, .fromMilliseconds(100));
        defer popped.deinit();
        try std.testing.expectEqual(null, popped.value);
    }
    try std.testing.expect(start.durationTo(std.Io.Clock.awake.now(std.testing.io)).toMilliseconds() >= 100);

    // A zero or negative timeout doesn't wait, unlike Redis's 0.
    const zero_start = std.Io.Clock.awake.now(std.testing.io);
    try std.testing.expectEqual(null, try conn.blpopAlloc(std.testing.allocator, &.{"blpop_a"}, .zero));
    try std.testing.expectEqual(null, try conn.blpopAlloc(std.testing.allocator, &.{"blpop_a"}, .fromSeconds(-1)));
    try std.testing.expect(zero_start.durationTo(std.Io.Clock.awake.now(std.testing.io)).toMilliseconds() < 500);
}

test "key and expiry commands" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    _ = try conn.del(&.{ "keys_a", "keys_b", "keys_list", "keys_missing" });
    try conn.set("keys_a", "1", .persist);

    try std.testing.expectEqual(.string, try conn.keyType("keys_a"));
    try std.testing.expectEqual(.none, try conn.keyType("keys_missing"));
    _ = try conn.rpush("keys_list", &.{"x"});
    try std.testing.expectEqual(.list, try conn.keyType("keys_list"));

    try std.testing.expectEqual(Ttl.persistent, try conn.ttl("keys_a"));
    try std.testing.expect(try conn.expire("keys_a", .fromMilliseconds(60_500)));
    const ms = (try conn.ttl("keys_a")).in.toMilliseconds();
    try std.testing.expect(ms > 50_000 and ms <= 60_500);
    try std.testing.expect(try conn.persist("keys_a"));
    try std.testing.expect(!try conn.persist("keys_a"));
    try std.testing.expect(!try conn.expire("keys_missing", .fromSeconds(1)));
    try std.testing.expectEqual(Ttl.missing, try conn.ttl("keys_missing"));

    // A time in the future, in milliseconds.
    const now = std.Io.Timestamp.now(std.testing.io, .real);
    try std.testing.expect(try conn.expireat("keys_list", now.addDuration(.fromMilliseconds(60_500))));
    const at = (try conn.expiretime("keys_list")).at;
    try std.testing.expect(@abs(now.durationTo(at).toMilliseconds() - 60_500) <= 1);

    // A time in the past deletes the key.
    try std.testing.expect(try conn.expireat("keys_list", .fromNanoseconds(std.time.ns_per_s)));
    try std.testing.expectEqual(.none, try conn.keyType("keys_list"));

    try conn.rename("keys_a", "keys_b");
    try std.testing.expectEqual(.none, try conn.keyType("keys_a"));
    try conn.set("keys_a", "2", .persist);
    try std.testing.expect(!try conn.renamenx("keys_a", "keys_b"));
    try std.testing.expectError(error.RedisError, conn.rename("keys_missing", "keys_b"));

    try std.testing.expectEqual(2, try conn.unlink(&.{ "keys_a", "keys_b", "keys_missing" }));
}

test "sets" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    _ = try conn.del(&.{ "set_a", "set_b" });
    try std.testing.expectEqual(3, try conn.sadd("set_a", &.{ "x", "y", "z" }));
    try std.testing.expectEqual(0, try conn.sadd("set_a", &.{"x"}));
    try std.testing.expectEqual(2, try conn.sadd("set_b", &.{ "y", "w" }));
    try std.testing.expectEqual(3, try conn.scard("set_a"));
    try std.testing.expect(try conn.sismember("set_a", "x"));
    try std.testing.expect(!try conn.sismember("set_a", "w"));

    const expectMembers = struct {
        fn check(it: *iterator.StringIterator, expected: []const []const u8) !void {
            defer it.deinit();
            var count: usize = 0;
            while (try it.next()) |member| : (count += 1) {
                for (expected) |e| {
                    if (std.mem.eql(u8, e, member)) break;
                } else return error.TestUnexpectedResult;
            }
            try std.testing.expectEqual(expected.len, count);
        }
    }.check;
    var members = try conn.smembers("set_a");
    try expectMembers(&members, &.{ "x", "y", "z" });
    var inter = try conn.sinter(&.{ "set_a", "set_b" });
    try expectMembers(&inter, &.{"y"});
    var unio = try conn.sunion(&.{ "set_a", "set_b" });
    try expectMembers(&unio, &.{ "x", "y", "z", "w" });
    var diff = try conn.sdiff(&.{ "set_a", "set_b" });
    try expectMembers(&diff, &.{ "x", "z" });

    try std.testing.expectEqual(1, try conn.srem("set_b", &.{ "w", "missing" }));
    {
        var popped = try conn.spop("set_b");
        defer popped.deinit();
        try std.testing.expectEqualStrings("y", popped.value.?);
    }
    var buf: [8]u8 = undefined;
    try std.testing.expectEqual(null, try conn.spopBuf(&buf, "set_b"));
    const owned = (try conn.spopAlloc(std.testing.allocator, "set_a")).?;
    defer std.testing.allocator.free(owned);
    try std.testing.expectEqual(2, try conn.scard("set_a"));
}

test "string commands" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    _ = try conn.del(&.{ "str_a", "str_b", "str_c", "str_float", "str_hash" });
    try conn.mset(&.{ .{ .key = "str_a", .value = "1" }, .{ .key = "str_b", .value = "2" } });
    try std.testing.expect(!try conn.msetnx(&.{ .{ .key = "str_b", .value = "x" }, .{ .key = "str_c", .value = "3" } }));
    try std.testing.expectEqual(0, try conn.exists(&.{"str_c"}));
    try std.testing.expect(try conn.msetnx(&.{.{ .key = "str_c", .value = "3" }}));

    try std.testing.expectEqual(3, try conn.append("str_a", "23"));
    try std.testing.expectEqual(3, try conn.strlen("str_a"));
    try std.testing.expectEqual(0, try conn.strlen("str_missing"));

    {
        var value = try conn.getdel("str_a");
        defer value.deinit();
        try std.testing.expectEqualStrings("123", value.value.?);
    }
    try std.testing.expectEqual(0, try conn.exists(&.{"str_a"}));
    var buf: [8]u8 = undefined;
    try std.testing.expectEqualStrings("2", (try conn.getdelBuf(&buf, "str_b")).?);
    try std.testing.expectEqual(null, try conn.getdelAlloc(std.testing.allocator, "str_b"));

    try std.testing.expectEqual(1.5, try conn.incrbyfloat("str_float", 1.5));
    try std.testing.expectApproxEqAbs(1.6, try conn.incrbyfloat("str_float", 0.1), 1e-9);
    try std.testing.expectEqual(1001.6, try conn.incrbyfloat("str_float", 1e3));
    try std.testing.expectError(error.RedisError, conn.incrbyfloat("str_c", std.math.inf(f64)));
    try std.testing.expectError(error.RedisError, conn.incrbyfloat("str_c", std.math.nan(f64)));

    try std.testing.expect(try conn.hsetnx("str_hash", "f", "1"));
    try std.testing.expect(!try conn.hsetnx("str_hash", "f", "2"));
    try std.testing.expectEqual(3.5, try conn.hincrbyfloat("str_hash", "f", 2.5));

    // SET with an expiry.
    try conn.set("str_c", "x", .{ .in = .fromMilliseconds(60_500) });
    try std.testing.expect((try conn.ttl("str_c")).in.toMilliseconds() > 60_000);
    try conn.set("str_c", "y", .keep);
    try std.testing.expect((try conn.ttl("str_c")).in.toMilliseconds() > 50_000);
    try conn.set("str_c", "z", .persist);
    try std.testing.expectEqual(Ttl.persistent, try conn.ttl("str_c"));
    const now = std.Io.Timestamp.now(std.testing.io, .real);
    try conn.set("str_c", "z", .{ .at = now.addDuration(.fromSeconds(60)) });
    const ttl_ms = (try conn.ttl("str_c")).in.toMilliseconds();
    // The deadline is rounded up to milliseconds, so it can be 1 ms over.
    try std.testing.expect(ttl_ms > 50_000 and ttl_ms <= 60_001);
    try conn.set("str_c", "z", .{ .at = now.subDuration(.fromSeconds(1)) });
    try std.testing.expectEqual(0, try conn.exists(&.{"str_c"}));
    try conn.set("str_c", "z", .{ .at = .zero });
    try std.testing.expectEqual(0, try conn.exists(&.{"str_c"}));
    try std.testing.expectError(error.RedisError, conn.set("str_c", "w", .{ .in = .zero }));
}

test "getex, getrange, setrange, copy and expiretime" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();
    _ = try conn.del(&.{ "misc_a", "misc_b" });

    try conn.set("misc_a", "Hello World", .persist);
    {
        var value = try conn.getex("misc_a", .{ .in = .fromSeconds(60) });
        defer value.deinit();
        try std.testing.expectEqualStrings("Hello World", value.value.?);
    }
    try std.testing.expect((try conn.ttl("misc_a")).in.toSeconds() > 50);
    var buf: [16]u8 = undefined;
    try std.testing.expectEqualStrings("Hello World", (try conn.getexBuf(&buf, "misc_a", .keep)).?);
    try std.testing.expect((try conn.ttl("misc_a")).in.toSeconds() > 50);
    const exp = (try conn.expiretime("misc_a")).at;
    try std.testing.expect(exp.toSeconds() > 1_700_000_000);
    const owned = (try conn.getexAlloc(std.testing.allocator, "misc_a", .persist)).?;
    std.testing.allocator.free(owned);
    try std.testing.expectEqual(Ttl.persistent, try conn.ttl("misc_a"));
    try std.testing.expectEqual(ExpireTime.persistent, try conn.expiretime("misc_a"));
    try std.testing.expectEqual(ExpireTime.missing, try conn.expiretime("misc_missing"));
    try std.testing.expectEqual(null, try conn.getexBuf(&buf, "misc_missing", .persist));

    {
        var part = try conn.getrange("misc_a", 0, 4);
        defer part.deinit();
        try std.testing.expectEqualStrings("Hello", part.value.?);
    }
    try std.testing.expectEqualStrings("World", try conn.getrangeBuf(&buf, "misc_a", -5, -1));
    const empty = try conn.getrangeAlloc(std.testing.allocator, "misc_missing", 0, -1);
    defer std.testing.allocator.free(empty);
    try std.testing.expectEqualStrings("", empty);
    try std.testing.expectEqual(11, try conn.setrange("misc_a", 6, "Redis"));
    try std.testing.expectEqualStrings("Hello Redis", try conn.getrangeBuf(&buf, "misc_a", 0, -1));

    try std.testing.expect(try conn.copy("misc_a", "misc_b", .{}));
    try std.testing.expect(!try conn.copy("misc_a", "misc_b", .{}));
    try conn.set("misc_a", "changed", .persist);
    try std.testing.expect(try conn.copy("misc_a", "misc_b", .{ .replace = true }));
    try std.testing.expectEqualStrings("changed", (try conn.getBuf(&buf, "misc_b")).?);
    _ = try conn.del(&.{ "misc_a", "misc_b" });
}

test "lmove, blmove, linsert, lpos, smove and srandmember" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();
    _ = try conn.del(&.{ "move_src", "move_dst", "move_set_a", "move_set_b" });

    _ = try conn.rpush("move_src", &.{ "a", "b", "c" });
    {
        var moved = try conn.lmove("move_src", "move_dst", .left, .right);
        defer moved.deinit();
        try std.testing.expectEqualStrings("a", moved.value.?);
    }
    var buf: [8]u8 = undefined;
    try std.testing.expectEqualStrings("c", (try conn.lmoveBuf(&buf, "move_src", "move_dst", .right, .left)).?);
    // move_src: b, move_dst: c a
    const owned = (try conn.lmoveAlloc(std.testing.allocator, "move_src", "move_dst", .left, .left)).?;
    std.testing.allocator.free(owned);
    try std.testing.expectEqual(null, try conn.lmoveBuf(&buf, "move_src", "move_dst", .left, .left));
    {
        var moved = try conn.blmove("move_src", "move_dst", .left, .left, .fromMilliseconds(10));
        defer moved.deinit();
        try std.testing.expectEqual(null, moved.value);
    }
    try std.testing.expectEqual(null, try conn.blmoveAlloc(std.testing.allocator, "move_src", "move_dst", .left, .left, .zero));
    try std.testing.expectEqual(null, try conn.blmoveBuf(&buf, "move_src", "move_dst", .left, .left, .zero));
    {
        // The element comes from move_dst itself: rotate it.
        var moved = try conn.blmove("move_dst", "move_dst", .right, .left, null);
        defer moved.deinit();
        try std.testing.expectEqualStrings("a", moved.value.?);
    }
    // Rotate it there and back.
    try std.testing.expectEqualStrings("a", (try conn.blmoveBuf(&buf, "move_dst", "move_dst", .left, .right, null)).?);
    try std.testing.expectEqualStrings("a", (try conn.blmoveBuf(&buf, "move_dst", "move_dst", .right, .left, null)).?);
    // move_dst: a b c
    try std.testing.expectEqual(0, try conn.lpos("move_dst", "a"));
    try std.testing.expectEqual(2, try conn.lpos("move_dst", "c"));
    try std.testing.expectEqual(null, try conn.lpos("move_dst", "x"));
    try std.testing.expectEqual(4, try conn.linsert("move_dst", .before, "c", "x"));
    try std.testing.expectEqual(5, try conn.linsert("move_dst", .after, "c", "y"));
    try std.testing.expectEqual(-1, try conn.linsert("move_dst", .after, "missing", "z"));
    try std.testing.expectEqual(0, try conn.linsert("move_missing", .after, "a", "z"));
    try std.testing.expectEqual(2, try conn.lpos("move_dst", "x"));

    _ = try conn.sadd("move_set_a", &.{ "x", "y" });
    try std.testing.expect(try conn.smove("move_set_a", "move_set_b", "x"));
    try std.testing.expect(!try conn.smove("move_set_a", "move_set_b", "x"));
    {
        var member = try conn.srandmember("move_set_a");
        defer member.deinit();
        try std.testing.expectEqualStrings("y", member.value.?);
    }
    try std.testing.expectEqualStrings("x", (try conn.srandmemberBuf(&buf, "move_set_b")).?);
    try std.testing.expectEqual(null, try conn.srandmemberAlloc(std.testing.allocator, "move_missing"));
    {
        var it = try conn.srandmemberCount("move_set_a", -3);
        defer it.deinit();
        try std.testing.expectEqual(3, it.remaining());
        while (try it.next()) |member| try std.testing.expectEqualStrings("y", member);
    }
    {
        var it = try conn.srandmemberCount("move_set_a", 3);
        defer it.deinit();
        try std.testing.expectEqual(1, it.remaining());
    }
    _ = try conn.del(&.{ "move_dst", "move_set_a", "move_set_b" });
}

test "scan commands" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();

    // Enough keys to need several pages with a small COUNT.
    var name_buf: [32]u8 = undefined;
    for (0..50) |i| {
        try conn.set(try std.fmt.bufPrint(&name_buf, "scan_key:{d}", .{i}), "x", .persist);
    }
    var seen: [50]bool = @splat(false);
    var cursor: u64 = 0;
    var pages: usize = 0;
    while (true) : (pages += 1) {
        var page = try conn.scan(cursor, .{ .match = "scan_key:*", .count = 10 });
        defer page.deinit();
        while (try page.next()) |key| {
            try std.testing.expect(std.mem.startsWith(u8, key, "scan_key:"));
            seen[try std.fmt.parseInt(usize, key["scan_key:".len..], 10)] = true;
        }
        cursor = page.cursor;
        if (cursor == 0) break;
    }
    for (seen) |s| try std.testing.expect(s);
    try std.testing.expect(pages > 1);
    for (0..50) |i| _ = try conn.del(&.{try std.fmt.bufPrint(&name_buf, "scan_key:{d}", .{i})});

    _ = try conn.del(&.{ "scan_hash", "scan_set", "scan_zset" });
    _ = try conn.hset("scan_hash", "f", "v");
    _ = try conn.sadd("scan_set", &.{ "a", "b" });
    _ = try conn.zadd("scan_zset", &.{.{ .member = "m", .score = 2.5 }});
    {
        var page = try conn.hscan("scan_hash", 0, .{});
        defer page.deinit();
        try std.testing.expectEqual(0, page.cursor);
        const pair = (try page.next()).?;
        try std.testing.expectEqualStrings("f", pair.field);
        try std.testing.expectEqualStrings("v", pair.value);
        try std.testing.expectEqual(null, try page.next());
    }
    {
        var page = try conn.sscan("scan_set", 0, .{ .match = "a" });
        defer page.deinit();
        try std.testing.expectEqualStrings("a", (try page.next()).?);
        try std.testing.expectEqual(null, try page.next());
    }
    {
        var page = try conn.zscan("scan_zset", 0, .{});
        defer page.deinit();
        const pair = (try page.nextAlloc(std.testing.allocator)).?;
        defer std.testing.allocator.free(pair.member);
        try std.testing.expectEqualStrings("m", pair.member);
        try std.testing.expectEqual(2.5, pair.score);
    }
    {
        var page = try conn.sscan("scan_missing", 0, .{});
        defer page.deinit();
        try std.testing.expectEqual(0, page.cursor);
        try std.testing.expectEqual(null, try page.next());
    }
    try std.testing.expectError(error.WrongType, conn.sscan("scan_hash", 0, .{}));
    try std.testing.expectError(error.RedisError, conn.scan(0, .{ .count = 0 }));
    try conn.ping();
}

test "sorted sets" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();
    const inf = std.math.inf(f64);

    _ = try conn.del(&.{"zset"});
    try std.testing.expectEqual(3, try conn.zadd("zset", &.{
        .{ .member = "a", .score = 1 },
        .{ .member = "b", .score = 2.5 },
        .{ .member = "c", .score = -inf },
    }));
    try std.testing.expectEqual(0, try conn.zadd("zset", &.{.{ .member = "a", .score = 3 }}));
    try std.testing.expectEqual(3, try conn.zcard("zset"));
    try std.testing.expectEqual(3, try conn.zscore("zset", "a"));
    try std.testing.expectEqual(-inf, try conn.zscore("zset", "c"));
    try std.testing.expectEqual(null, try conn.zscore("zset", "missing"));
    try std.testing.expectEqual(3.5, try conn.zincrby("zset", "a", 0.5));
    try std.testing.expectEqual(1, try conn.zincrby("zset", "d", 1));
    try std.testing.expectEqual(2, try conn.zcount("zset", 1, 3));
    try std.testing.expectEqual(4, try conn.zcount("zset", -inf, inf));
    try std.testing.expectEqual(0, try conn.zrank("zset", "c"));
    try std.testing.expectEqual(0, try conn.zrevrank("zset", "a"));
    try std.testing.expectEqual(null, try conn.zrank("zset", "missing"));

    // c -inf, d 1, b 2.5, a 3.5
    {
        var it = try conn.zrange("zset", 0, -1);
        defer it.deinit();
        for ([_][]const u8{ "c", "d", "b", "a" }) |expected| {
            try std.testing.expectEqualStrings(expected, (try it.next()).?);
        }
        try std.testing.expectEqual(null, try it.next());
    }
    {
        var it = try conn.zrevrangeWithScores("zset", 0, 1);
        defer it.deinit();
        const first = (try it.next()).?;
        try std.testing.expectEqualStrings("a", first.member);
        try std.testing.expectEqual(3.5, first.score);
        try std.testing.expectEqualStrings("b", (try it.next()).?.member);
        try std.testing.expectEqual(null, try it.next());
    }
    {
        var it = try conn.zrangebyscoreWithScores("zset", -inf, 2);
        defer it.deinit();
        const first = (try it.next()).?;
        try std.testing.expectEqualStrings("c", first.member);
        try std.testing.expectEqual(-inf, first.score);
        try std.testing.expectEqualStrings("d", (try it.next()).?.member);
        try std.testing.expectEqual(null, try it.next());
    }
    {
        var it = try conn.zrangebyscore("zset", 2, inf);
        defer it.deinit();
        try std.testing.expectEqual(2, it.remaining());
    }
    {
        var it = try conn.zpopmax("zset", 1);
        defer it.deinit();
        try std.testing.expectEqualStrings("a", (try it.next()).?.member);
        try std.testing.expectEqual(null, try it.next());
    }
    {
        var it = try conn.zpopmin("zset", 10);
        defer it.deinit();
        try std.testing.expectEqual(3, it.remaining());
    }
    try std.testing.expectEqual(0, try conn.zcard("zset"));
    try std.testing.expectEqual(1, try conn.zadd("zset", &.{.{ .member = "x", .score = 0 }}));
    try std.testing.expectEqual(1, try conn.zrem("zset", &.{ "x", "missing" }));
}

test "Alloc forms of array commands" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const allocator = arena.allocator();
    _ = try conn.del(&.{ "alloc_a", "alloc_hash", "alloc_list", "alloc_zset" });

    try conn.set("alloc_a", "1", .persist);
    const values = try conn.mgetAlloc(allocator, &.{ "alloc_a", "alloc_missing" });
    try std.testing.expectEqual(2, values.len);
    try std.testing.expectEqualStrings("1", values[0].?);
    try std.testing.expectEqual(null, values[1]);

    _ = try conn.hset("alloc_hash", "f", "v");
    const fields = try conn.hgetallAlloc(allocator, "alloc_hash");
    try std.testing.expectEqual(1, fields.len);
    try std.testing.expectEqualStrings("f", fields[0].field);
    try std.testing.expectEqualStrings("v", fields[0].value);

    _ = try conn.rpush("alloc_list", &.{ "x", "y", "z" });
    const elements = try conn.lrangeAlloc(allocator, "alloc_list", 0, -1);
    try std.testing.expectEqual(3, elements.len);
    try std.testing.expectEqualStrings("z", elements[2]);

    // A missing key is an empty slice.
    const none = try conn.smembersAlloc(allocator, "alloc_missing");
    try std.testing.expectEqual(0, none.len);

    _ = try conn.zadd("alloc_zset", &.{ .{ .member = "m", .score = 1.5 }, .{ .member = "n", .score = 2 } });
    const members = try conn.zrangeWithScoresAlloc(allocator, "alloc_zset", 0, -1);
    try std.testing.expectEqual(2, members.len);
    try std.testing.expectEqualStrings("n", members[1].member);
    try std.testing.expectEqual(2, members[1].score);

    // The wrong type is an error, and the connection stays usable.
    try std.testing.expectError(error.WrongType, conn.lrangeAlloc(allocator, "alloc_hash", 0, -1));
    try conn.ping();
    _ = try conn.del(&.{ "alloc_a", "alloc_hash", "alloc_list", "alloc_zset" });
}

test "setnx, setxx and setget" {
    var conn: Connection = undefined;
    try conn.connect(std.testing.allocator, std.testing.io, "127.0.0.1", testing.node1, .{});
    defer conn.close();
    _ = try conn.del(&.{"cond_key"});

    try std.testing.expect(!try conn.setxx("cond_key", "a", .persist));
    try std.testing.expectEqual(0, try conn.exists(&.{"cond_key"}));
    try std.testing.expect(try conn.setnx("cond_key", "a", .{ .in = .fromSeconds(60) }));
    try std.testing.expect(!try conn.setnx("cond_key", "b", .persist));
    try std.testing.expect(try conn.setxx("cond_key", "c", .keep));
    try std.testing.expect((try conn.ttl("cond_key")).in.toSeconds() > 50);

    {
        var old = try conn.setget("cond_key", "d", .persist);
        defer old.deinit();
        try std.testing.expectEqualStrings("c", old.value.?);
    }
    var buf: [8]u8 = undefined;
    try std.testing.expectEqualStrings("d", (try conn.setgetBuf(&buf, "cond_key", "e", .persist)).?);
    const owned = (try conn.setgetAlloc(std.testing.allocator, "cond_key", "f", .persist)).?;
    defer std.testing.allocator.free(owned);
    try std.testing.expectEqualStrings("e", owned);

    _ = try conn.del(&.{"cond_key"});
    try std.testing.expectEqual(null, try conn.setgetBuf(&buf, "cond_key", "g", .persist));
}

test "TLS" {
    if (!ztls.enabled) return error.SkipZigTest;
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const client_cert: TlsContext.ClientCert = .{ .cert_file = "testdata/tls/client.pem", .key_file = "testdata/tls/client-key.pem" };

    var ctx: TlsContext = try .init(gpa, io, .{ .ca = .{ .file = "testdata/tls/ca.pem" }, .client_cert = client_cert });
    defer ctx.deinit(gpa);

    // The certificate is for localhost, 127.0.0.1 and ::1.
    inline for (.{ "localhost", "127.0.0.1", "::1", "::1%lo" }) |host| {
        var conn: Connection = undefined;
        try conn.connect(gpa, io, host, testing.node_tls, .{ .tls = &ctx });
        defer conn.close();
        try conn.ping();
        // More than a record's worth, both ways, through a small buffer.
        const big: [40000]u8 = @splat('x');
        try conn.set("tls_key", &big, .persist);
        const value = (try conn.getAlloc(gpa, "tls_key")).?;
        defer gpa.free(value);
        try std.testing.expectEqualSlices(u8, &big, value);
        _ = try conn.del(&.{"tls_key"});
    }

    var conn: Connection = undefined;

    // The test CA isn't one of the system's.
    var system: TlsContext = try .init(gpa, io, .{ .client_cert = client_cert });
    defer system.deinit(gpa);
    try std.testing.expectError(error.CertificateIssuerNotFound, conn.connect(gpa, io, "localhost", testing.node_tls, .{ .tls = &system }));

    // A certificate for another name.
    var other_name: TlsContext = try .init(gpa, io, .{ .ca = .{ .file = "testdata/tls/ca.pem" }, .client_cert = client_cert, .server_name = "example.com" });
    defer other_name.deinit(gpa);
    try std.testing.expectError(error.CertificateHostMismatch, conn.connect(gpa, io, "localhost", testing.node_tls, .{ .tls = &other_name }));

    // The server requires a client certificate. TLS 1.3 finishes the
    // handshake first, so the first command fails.
    var no_cert: TlsContext = try .init(gpa, io, .{ .ca = .{ .file = "testdata/tls/ca.pem" } });
    defer no_cert.deinit(gpa);
    if (conn.connect(gpa, io, "localhost", testing.node_tls, .{ .tls = &no_cert })) {
        defer conn.close();
        try std.testing.expectError(error.TlsAlertCertificateRequired, conn.ping());
    } else |err| return err;

    // A file that isn't there.
    try std.testing.expectError(error.FileNotFound, TlsContext.init(gpa, io, .{ .ca = .{ .file = "testdata/tls/missing.pem" } }));

    // A plaintext connection to the TLS port.
    try conn.connect(gpa, io, "localhost", testing.node_tls, .{ .read_timeout = .fromSeconds(5) });
    defer conn.close();
    try std.testing.expect(std.meta.isError(conn.ping()));
}

test "TLS without -Dtls" {
    if (ztls.enabled) return error.SkipZigTest;
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    try std.testing.expectError(error.TlsNotEnabled, TlsContext.init(gpa, io, .{}));

    var ctx: TlsContext = try .init(gpa, io, .{ .insecure_skip_verify = true });
    defer ctx.deinit(gpa);
    var conn: Connection = undefined;
    try std.testing.expectError(error.TlsNotEnabled, conn.connect(gpa, io, "127.0.0.1", testing.node_tls, .{ .tls = &ctx }));
}
