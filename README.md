# redis.zig

A Redis client library for Zig, built on `std.Io` for async I/O.

Works with Zig 0.16 and 0.17.

## Features

- Async I/O via std.Io
- Connection pooling
- RESP2 protocol implementation
- Basic string commands (GET, SET, DEL, INCR, DECR, etc.)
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
at once. With other allocators, free each string and then the slice.

If the allocator runs out of memory, the command returns `error.OutOfMemory`
and the rest of the reply is skipped, so the connection stays usable.

`getBuf(buf, key)` reads a value into a buffer you provide. It returns
`error.OutOfMemory` if the value doesn't fit.

### String Commands

- `get(allocator, key)` - Get the value of a key
- `getBuf(buf, key)` - Get the value of a key into a buffer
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

### Query Cursor

`query(name, args)` sends a command and returns a `redis.Reply` cursor that
reads the reply straight from the connection, without allocating:

```zig
var reply = try client.query("MGET", &.{ "a", "b", "c" });
defer reply.deinit();

const len = try reply.readArray() orelse return;
for (0..len) |_| {
    if (try reply.readString()) |value| {
        std.debug.print("{s}\n", .{value});
    }
}
```

- Strings are borrowed from the connection's read buffer and stay valid
  until the next call on the cursor, `peekKind` included. They can be at
  most `read_buffer_size` bytes long. A longer one returns
  `error.ValueTooLarge` and is skipped, so where values may be long, read
  them with `readStringAlloc(allocator)` from the start. It copies the value
  and has no length limit. Status and error lines always have to fit in the
  read buffer.
- `readArray()` returns the number of items that follow. Read them one by
  one with `readString`, `readInteger`, `readArray` and so on, or skip one
  with `skipValue`. `peekKind()` tells what kind of value comes next, for
  replies that come in more than one form.
- The cursor holds the connection until `deinit`, which skips whatever
  wasn't read, so you can stop reading at any point.
- A Redis error reply returns `error.RedisError` from the read, also for an
  element inside an array. Reading can continue with the next value.

Commands that change the state of the connection they run on, such as
MULTI/EXEC, WATCH, SELECT, SUBSCRIBE, MONITOR, HELLO, AUTH and CLIENT, need a
dedicated `Connection`. On `Client`, connections are shared through the pool,
so `client.query` with one of these is a compile error. For the same
reason, `client.query` needs a command name known at compile time.
`Connection.query` accepts any command, including names chosen at runtime.

### Pipelining

Queue commands on a `Pipeline` and send them together with
`exec(allocator)`. It returns one `Pipeline.Result` per command. With an
arena, free the arena; otherwise use `Pipeline.freeResults`.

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

- [ ] Pipelining support
- [ ] Pub/Sub support
- [ ] Transaction support (MULTI/EXEC)
- [ ] Data structure commands (lists, sets, hashes)
- [ ] Lua scripting support
- [ ] Cluster support

## License

MIT
