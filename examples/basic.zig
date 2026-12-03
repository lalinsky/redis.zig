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
    try client.set("hello", "world", .{});
    std.debug.print("SET hello = world\n", .{});

    // Commands that return strings or arrays allocate the result from the
    // allocator you pass in. An arena makes it easy to free everything at once.
    var arena: std.heap.ArenaAllocator = .init(allocator);
    defer arena.deinit();
    const scratch = arena.allocator();

    // Get
    if (try client.get(scratch, "hello")) |value| {
        std.debug.print("GET hello = {s}\n", .{value});
    } else {
        std.debug.print("GET hello = (not found)\n", .{});
    }

    // Set with TTL
    try client.set("test", "value123", .{ .ex = 60 });
    std.debug.print("SET test = value123 (ex=60)\n", .{});

    if (try client.get(scratch, "test")) |value| {
        const ttl = try client.ttl("test");
        std.debug.print("GET test = {s} (ttl={d}s)\n", .{ value, ttl });
    }

    // Delete
    const deleted = try client.del(&.{"hello"});
    std.debug.print("DEL hello (deleted={d})\n", .{deleted});

    if (try client.get(scratch, "hello")) |value| {
        std.debug.print("GET hello = {s}\n", .{value});
    } else {
        std.debug.print("GET hello = (not found)\n", .{});
    }

    // Counters
    try client.set("counter", "0", .{});
    _ = try client.incrBy("counter", 5);
    const val = try client.get(scratch, "counter");
    std.debug.print("Counter value: {s}\n", .{val.?});

    // Get multiple keys at once
    try client.set("a", "1", .{});
    try client.set("b", "2", .{});
    const values = try client.mget(scratch, &.{ "a", "missing", "b" });
    for (values) |value| {
        std.debug.print("MGET value = {?s}\n", .{value});
    }

    std.debug.print("\nDone!\n", .{});
}
