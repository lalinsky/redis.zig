const std = @import("std");
const redis = @import("redis");

pub fn main(init: std.process.Init) !void {
    const allocator = init.gpa;
    const io = init.io;

    // Connect
    var client = try redis.connect(allocator, io, "localhost:6379");
    defer client.deinit();

    // Ping
    try client.ping();
    std.debug.print("Connected to Redis server\n", .{});

    // Set
    try client.set("hello", "world", .persist);
    std.debug.print("SET hello = world\n", .{});

    // Values are allocated from the allocator you pass in
    var arena: std.heap.ArenaAllocator = .init(allocator);
    defer arena.deinit();

    // Get
    if (try client.getAlloc(arena.allocator(), "hello")) |value| {
        std.debug.print("GET hello = {s}\n", .{value});
    } else {
        std.debug.print("GET hello = (not found)\n", .{});
    }

    // Set with TTL
    try client.set("test", "value123", .{ .in = .fromSeconds(60) });
    std.debug.print("SET test = value123 (expires in 60s)\n", .{});

    if (try client.getAlloc(arena.allocator(), "test")) |value| {
        switch (try client.ttl("test")) {
            .in => |ttl| std.debug.print("GET test = {s} (ttl={d}s)\n", .{ value, ttl.toSeconds() }),
            .missing, .persistent => std.debug.print("GET test = {s} (no ttl)\n", .{value}),
        }
    }

    // Delete
    const deleted = try client.del(&.{"hello"});
    std.debug.print("DEL hello (deleted={d})\n", .{deleted});

    if (try client.getAlloc(arena.allocator(), "hello")) |value| {
        std.debug.print("GET hello = {s}\n", .{value});
    } else {
        std.debug.print("GET hello = (not found)\n", .{});
    }

    // Counters
    try client.set("counter", "0", .persist);
    _ = try client.incrby("counter", 5);
    // Small values can also be read into a stack buffer
    var buf: [32]u8 = undefined;
    const val = try client.getBuf(&buf, "counter");
    std.debug.print("Counter value: {s}\n", .{val.?});

    std.debug.print("\nDone!\n", .{});
}
