# redis.zig

A Redis client library for Zig, built on `std.Io` for async I/O.

Works with Zig 0.16 and 0.17.

## Features

- Async I/O via std.Io
- Connection pooling
- RESP2 protocol implementation
- String commands (GET, MGET, SET, DEL, INCR, DECR, etc.)
- Hash commands (HGET, HSET, HGETALL, HMGET, etc.)
- Generic `command()` for anything not wrapped yet
- Pipelining
- TTL and expiration support
- Retry logic with configurable attempts and intervals

## Example

```zig
const std = @import("std");
const redis = @import("redis");

pub fn main(init: std.process.Init) !void {
    const allocator = init.gpa;
    const io = init.io;

    var client = try redis.connect(allocator, io, "localhost:6379");
    defer client.deinit();

    // Set a value
    try client.set("hello", "world", .{});

    // Results are allocated from the allocator you pass in
    var arena: std.heap.ArenaAllocator = .init(allocator);
    defer arena.deinit();

    // Get a value
    if (try client.get(arena.allocator(), "hello")) |value| {
        std.debug.print("Value: {s}\n", .{value});
    }

    // Get multiple values
    const values = try client.mget(arena.allocator(), &.{ "hello", "missing" });
    std.debug.print("Values: {?s} {?s}\n", .{ values[0], values[1] });

    // Set with expiration
    try client.set("temp", "data", .{ .ex = 60 });

    // Increment a counter
    try client.set("counter", "0", .{});
    const val = try client.incrBy("counter", 5);
    std.debug.print("Counter: {d}\n", .{val});
}
```

## API

### Memory

Commands that return strings or arrays take an `Allocator` as their first
argument. The result is allocated from it and owned by the caller. Each
allocation has its final size, so an arena works well: you free everything
at once. To avoid heap allocation, pass a `std.heap.FixedBufferAllocator`.

If the allocator runs out of memory, the command returns `error.OutOfMemory`
and the rest of the reply is skipped, so the connection stays usable.

### String Commands

- `get(allocator, key)` - Get the value of a key
- `mget(allocator, keys)` - Get the values of multiple keys
- `set(key, value, opts)` - Set the string value of a key
  - Options: `ex` (expire seconds), `nx` (only if not exists), `xx` (only if exists), `get` (return old value)
- `del(keys)` - Delete one or more keys
- `incr(key)` - Increment the integer value of a key by one
- `incrBy(key, delta)` - Increment the integer value by amount
- `decr(key)` - Decrement the integer value of a key by one
- `decrBy(key, delta)` - Decrement the integer value by amount
- `expire(key, seconds)` - Set a timeout on key
- `ttl(key)` - Get the time to live for a key
- `exists(keys)` - Determine if keys exist

### Hash Commands

- `hget(allocator, key, field)` - Get the value of a hash field
- `hset(key, field, value)` - Set the value of a hash field
- `hmset(key, fields)` - Set multiple hash fields
- `hdel(key, fields)` - Delete one or more hash fields
- `hexists(key, field)` - Determine if a hash field exists
- `hlen(key)` - Get the number of fields in a hash
- `hincrby(key, field, delta)` - Increment the integer value of a hash field
- `hgetall(allocator, key)` - Get all fields and values in a hash
- `hkeys(allocator, key)` - Get all field names in a hash
- `hvals(allocator, key)` - Get all values in a hash
- `hmget(allocator, key, fields)` - Get the values of multiple hash fields

### Generic Commands

- `command(allocator, args)` - Send any command and get the reply as a `redis.Value`

### Server Commands

- `ping(message)` - Ping the server
- `flushDB()` - Remove all keys from the current database
- `dbSize()` - Return the number of keys in the current database

## Installation

Add redis.zig as a dependency in your `build.zig.zon`:

```bash
zig fetch --save "git+https://github.com/lalinsky/redis.zig"
```

In your `build.zig`:

```zig
const redis = b.dependency("redis", .{
    .target = target,
    .optimize = optimize,
});
exe.root_module.addImport("redis", redis.module("redis"));
```

## Development

Run tests:

```bash
zig build test
```

Run example:

```bash
docker compose up -d
zig build run
```

## Roadmap

- [ ] Pub/Sub support
- [ ] Transaction support (MULTI/EXEC)
- [ ] Data structure commands (lists, sets)
- [ ] Lua scripting support
- [ ] Cluster support

## License

MIT
