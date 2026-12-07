//! A reader and a writer for a network stream, with timeouts.
//!
//! These are copies of `std.Io.net.Stream.Reader` and `Stream.Writer`, without
//! control messages and `sendFile`, that run each read and write through
//! `Io.operateTimeout`. The standard ones have no timeout yet; see
//! https://codeberg.org/ziglang/zig/issues/32166.
//!
//! Without a timeout, they work like the standard ones. With one, the `Io`
//! has to run network reads and writes in a batch, and cancel one that
//! timed out, since `operateTimeout` doesn't cancel it yet
//! (https://codeberg.org/ziglang/zig/issues/36897). `Io.Threaded` and zio
//! (https://github.com/lalinsky/zio) do. `Io.Uring` panics as of Zig 0.17.1.

const std = @import("std");
const Io = std.Io;
const Stream = Io.net.Stream;
const assert = std.debug.assert;

const max_iovecs_len = 8;

pub const Reader = struct {
    io: Io,
    interface: Io.Reader,
    stream: Stream,
    err: ?Error = null,
    /// The longest each read from the socket may wait. A read that runs out
    /// of time fails with `error.Timeout`.
    timeout: Io.Timeout = .none,

    pub const Error = Io.Operation.NetRead.Error || Io.OperateTimeoutError;

    pub fn init(stream: Stream, io: Io, buffer: []u8, timeout: Io.Timeout) Reader {
        return .{
            .io = io,
            .interface = .{
                .vtable = &.{
                    .stream = streamImpl,
                    .readVec = readVec,
                },
                .buffer = buffer,
                .seek = 0,
                .end = 0,
            },
            .stream = stream,
            .timeout = timeout,
        };
    }

    fn streamImpl(io_r: *Io.Reader, io_w: *Io.Writer, limit: Io.Limit) Io.Reader.StreamError!usize {
        const dest = limit.slice(try io_w.writableSliceGreedy(1));
        var data: [1][]u8 = .{dest};
        const n = try readVec(io_r, &data);
        io_w.advance(n);
        return n;
    }

    fn readVec(io_r: *Io.Reader, data: [][]u8) Io.Reader.Error!usize {
        const r: *Reader = @alignCast(@fieldParentPtr("interface", io_r));
        var iovecs_buffer: [max_iovecs_len][]u8 = undefined;
        const dest_n, const data_size = try io_r.writableVector(&iovecs_buffer, data);
        const dest = iovecs_buffer[0..dest_n];
        assert(dest[0].len > 0);
        const result = r.io.operateTimeout(.{ .net_read = .{
            .socket_handle = r.stream.socket.handle,
            .data = dest,
        } }, r.timeout) catch |err| {
            r.err = err;
            return error.ReadFailed;
        };
        const read = result.net_read catch |err| {
            r.err = err;
            return error.ReadFailed;
        };
        if (read.data_len == 0) {
            return error.EndOfStream;
        }
        if (read.data_len > data_size) {
            r.interface.end += read.data_len - data_size;
            return data_size;
        }
        return read.data_len;
    }
};

pub const Writer = struct {
    io: Io,
    interface: Io.Writer,
    stream: Stream,
    err: ?Error = null,
    /// The longest each write to the socket may wait, like `Reader.timeout`.
    /// A write that runs out of time fails with `error.Timeout`, and part of
    /// the data may already be sent.
    timeout: Io.Timeout = .none,

    pub const Error = Io.Operation.NetWrite.Error || Io.OperateTimeoutError;

    pub fn init(stream: Stream, io: Io, buffer: []u8, timeout: Io.Timeout) Writer {
        return .{
            .io = io,
            .stream = stream,
            .interface = .{
                .vtable = &.{ .drain = drain },
                .buffer = buffer,
            },
            .timeout = timeout,
        };
    }

    fn drain(io_w: *Io.Writer, data: []const []const u8, splat: usize) Io.Writer.Error!usize {
        const w: *Writer = @alignCast(@fieldParentPtr("interface", io_w));
        const result = w.io.operateTimeout(.{ .net_write = .{
            .socket_handle = w.stream.socket.handle,
            .header = io_w.buffered(),
            .data = data,
            .splat = splat,
        } }, w.timeout) catch |err| {
            w.err = err;
            return error.WriteFailed;
        };
        const n = result.net_write catch |err| {
            w.err = err;
            return error.WriteFailed;
        };
        return io_w.consume(n);
    }
};

test "read and write with a timeout" {
    const io = std.testing.io;
    var server = try (Io.net.IpAddress{ .ip4 = .loopback(0) }).listen(io, .{});
    defer server.deinit(io);

    const client = try server.socket.address.connect(io, .{ .mode = .stream });
    defer client.close(io);
    const accepted = try server.accept(io);
    defer accepted.close(io);

    const timeout: Io.Timeout = .{ .duration = .{ .raw = .fromMilliseconds(100), .clock = .awake } };

    var write_buffer: [16]u8 = undefined;
    var writer: Writer = .init(client, io, &write_buffer, timeout);
    try writer.interface.writeAll("hello");
    try writer.interface.flush();

    var read_buffer: [16]u8 = undefined;
    var reader: Reader = .init(accepted, io, &read_buffer, timeout);
    try std.testing.expectEqualStrings("hello", try reader.interface.take(5));

    // Nothing more is sent, so the next read times out.
    try std.testing.expectError(error.ReadFailed, reader.interface.takeByte());
    try std.testing.expectEqual(error.Timeout, reader.err.?);
}

test "a write times out when the peer doesn't read" {
    const io = std.testing.io;
    var server = try (Io.net.IpAddress{ .ip4 = .loopback(0) }).listen(io, .{});
    defer server.deinit(io);

    const client = try server.socket.address.connect(io, .{ .mode = .stream });
    defer client.close(io);
    const accepted = try server.accept(io);
    defer accepted.close(io);

    const timeout: Io.Timeout = .{ .duration = .{ .raw = .fromMilliseconds(100), .clock = .awake } };
    var writer: Writer = .init(client, io, &.{}, timeout);

    // Write until the socket buffers are full, well before 1 GiB.
    const chunk: [64 * 1024]u8 = @splat('x');
    var written: usize = 0;
    while (written < 1 << 30) : (written += chunk.len) {
        writer.interface.writeAll(&chunk) catch break;
    } else return error.TestUnexpectedResult;
    try std.testing.expectEqual(error.Timeout, writer.err.?);
}
