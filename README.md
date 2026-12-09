# redis.zig

A Redis client library for Zig, built on `std.Io` for async I/O.

Requires Zig 0.17.

## Features

- Async I/O via std.Io
- Connection pooling with a limit, serving waiting tasks in order
- TLS, with [ztls](https://github.com/lalinsky/ztls)
- RESP2 protocol implementation, for Redis 6.2 and later (7.0 for `expiretime`)
- String, key, hash, list, set and sorted set commands
- Iterators and borrowed values that read replies without allocating
- Timeouts, and retries with backoff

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
    try client.set("hello", "world", .none);

    // Get a value, borrowed from the connection until deinit
    {
        var hello = try client.get("hello");
        defer hello.deinit();
        if (hello.value) |v| std.debug.print("Value: {s}\n", .{v});
    }

    // Or copy it into memory from an allocator
    var arena: std.heap.ArenaAllocator = .init(allocator);
    defer arena.deinit();
    if (try client.getAlloc(arena.allocator(), "hello")) |value| {
        std.debug.print("Value: {s}\n", .{value});
    }

    // Set with expiration
    try client.set("temp", "data", .{ .in = .fromSeconds(60) });

    // Increment a counter
    try client.set("counter", "0", .none);
    const val = try client.incrby("counter", 5);
    std.debug.print("Counter: {d}\n", .{val});
}
```

## API

Commands are named after the Redis commands, in lowercase (`hgetall`,
`incrbyfloat`, `hsetnx`). `setnx`, `setxx` and `setget` are SET with the NX,
XX or GET option. `Alloc`, `Buf`, `Count` and `WithScores` suffixes mark
variants of the same command, and `keyType` stands for TYPE, a keyword in Zig.

### Authentication

For a server with a password (`requirepass`), or an ACL user, pass them in
the options. Each connection sends AUTH right after connecting:

```zig
var client = try redis.Client.init(allocator, io, "localhost:6379", .{
    .username = "alice", // optional, null for the default user
    .password = "secret",
});
```

A rejected password or username returns `error.AuthenticationFailed`, which
isn't retried. The client keeps references to `username` and `password`, so
they have to stay valid until `deinit`. Without TLS, the password is sent in
cleartext.

### Database

To use a database other than 0, pass its index in the options. Each
connection sends SELECT right after connecting:

```zig
var client = try redis.Client.init(allocator, io, "localhost:6379", .{
    .database = 2,
});
```

An index the server rejects, such as one past its `databases` setting (16
by default), or anything but 0 on a cluster, returns
`error.InvalidDatabase`, which isn't retried. A `Connection` takes the same
option.

### TLS

TLS support isn't built by default, because it adds a C cryptography
library to your build. To include it, pass `.tls` to the dependency in
your `build.zig`:

```zig
const redis = b.dependency("redis", .{
    .target = target,
    .optimize = optimize,
    .tls = .native, // or .libssl, see below
});
```

Then connect with the `tls` option:

```zig
var client = try redis.Client.init(allocator, io, "redis.example.com:6379", .{
    .tls = .{},
});
defer client.deinit();
```

The server's certificate is checked against the system's certificate
authorities, and against the host, or `server_name` if set. For a server
with a certificate from your own CA, give the CA's PEM file as
`.ca = .{ .file = "ca.pem" }`.

If the server asks for a client certificate, give it as `client_cert`.
Redis servers with TLS enabled do by default; hosted services usually
don't:

```zig
.tls = .{
    .ca = .{ .file = "ca.pem" },
    .client_cert = .{ .cert_file = "client.pem", .key_file = "client-key.pem" },
},
```

The client loads the certificates once, in `init`. A `Connection` takes a
`redis.TlsContext` instead, which you load once and share:

```zig
var ctx = try redis.TlsContext.init(allocator, io, .{ .ca = .{ .file = "ca.pem" } });
defer ctx.deinit(allocator);

var conn: redis.Connection = undefined;
try conn.connect(allocator, io, "redis.example.com", 6379, .{ .tls = &ctx });
defer conn.close();
```

`read_timeout`, not `connect_timeout`, limits the handshake.
`insecure_skip_verify` turns the certificate check off, for tests only.

In a build without TLS, the `tls` option fails with `error.TlsNotEnabled`,
and `redis.tls.enabled` is false.

TLS comes from [ztls](https://github.com/lalinsky/ztls), exported as
`redis.tls`. Instead of `.native`, its own TLS implementation, you can
pick `.libssl`, for servers that need older protocol versions or cipher
suites; see ztls's README for the differences.

### Memory

Commands that return a single string, such as `get`, `hget`, `lpop` or
`lindex`, come in three forms:

- `get(key)` returns a `redis.BorrowedString`. Its `value` is borrowed from
  the connection's read buffer, and it holds the connection until `deinit`.
  A value that doesn't fit in the read buffer returns
  `error.ValueTooLarge`; it is skipped, so read it with `getAlloc`.
- `getAlloc(allocator, key)` copies the value into memory from `allocator`,
  owned by the caller, without a length limit. If the allocator runs out of
  memory, it returns `error.OutOfMemory` and the connection stays usable.
- `getBuf(buf, key)` copies the value into a buffer you provide, and
  returns `error.ValueTooLarge` if it doesn't fit.

Commands that return many values, such as `mget` or `hgetall`, return an
iterator that reads them straight from the connection:

```zig
var it = try client.hgetall("user:1");
defer it.deinit();
while (try it.next()) |pair| {
    std.debug.print("{s} = {s}\n", .{ pair.field, pair.value });
}
```

- `next()` returns items borrowed from the connection's read buffer, valid
  until the next call. An item, as encoded on the wire, has to fit in the
  read buffer (`read_buffer_size`); for `hgetall` that is the field and the
  value together, with their headers. A longer one returns
  `error.ValueTooLarge` and stays unread.
- `nextAlloc(allocator)` copies the item into memory from `allocator`,
  without a length limit. Use it for items you keep, or after
  `error.ValueTooLarge`.
- `remaining()` tells how many items haven't been read yet.
- The iterator holds its connection until `deinit`, which skips the items
  that weren't read, so you can stop at any point. On `Client`, other
  commands meanwhile use other connections from the pool.

Each of these commands also has an `Alloc` form that reads all the items
into a slice and gives the connection back at once:

```zig
var arena: std.heap.ArenaAllocator = .init(allocator);
defer arena.deinit();
const fields = try client.hgetallAlloc(arena.allocator(), "user:1");
```

What an `Alloc` form returns is allocated from the allocator you pass and
belongs to you. A single string, as from `getAlloc`, is one allocation
that you can free yourself. A result made of many strings, such as a slice
from `hgetallAlloc` or a pair from `blpopAlloc`, allocates each string on
its own, so read it into an arena and free the arena.

### Read Buffer Size

Borrowed values (`get`, `hget`, iterator `next()`, `Reply.readString`) are
slices of the connection's read buffer, so they can be at most
`read_buffer_size` bytes (4096 by default), including protocol overhead.
Size it for the largest value you want to borrow, and use the `Alloc` or
`Buf` variants for anything larger. Each connection has its own buffer,
of at least 256 bytes, so that status and error lines fit.
Pops, `getdel` and `setget` remove the value before it's read, so one that
can't be read (too large, out of memory, a broken connection) is lost. Use
`lpopAlloc`, `getdelAlloc` and the like if values can be larger than the
buffer.

### String Commands

- `get(key)`, `getAlloc(allocator, key)`, `getBuf(buf, key)` - Get the value of a key
- `mget(keys)` - Iterate over the values of keys, null for a missing key, also as `mgetAlloc`
- `set(key, value, expiry)` - Set the string value of a key
  - `expiry` is a `redis.Expiry`: `.none`, `.keep_ttl`, `.{ .in = duration }` or `.{ .at = timestamp }`
- `setnx(key, value, expiry)`, `setxx(key, value, expiry)` - Set the value only if the key doesn't exist, or only if it does; returns whether it was set
- `setget(key, value, expiry)` - Set the value and return the old one, also as `setgetAlloc`/`setgetBuf`
- `mset(pairs)`, `msetnx(pairs)` - Set the values of keys (`msetnx` only if none exists), as `redis.KeyValue` pairs
- `getdel(key)` - Get the value of a key and delete it, also as `getdelAlloc`/`getdelBuf`
- `getex(key, expiry)` - Get the value of a key and set (`.none` removes, `.keep_ttl` keeps) its timeout, also as `getexAlloc`/`getexBuf`
- `getrange(key, start, end)` - Get part of a value, also as `getrangeAlloc`/`getrangeBuf`
- `setrange(key, offset, value)` - Overwrite part of a value
- `append(key, value)` - Append a value to a key
- `strlen(key)` - Get the length of the value of a key
- `incr(key)` - Increment the integer value of a key by one
- `incrby(key, delta)` - Increment the integer value by amount
- `decr(key)` - Decrement the integer value of a key by one
- `decrby(key, delta)` - Decrement the integer value by amount
- `incrbyfloat(key, delta)` - Increment the float value of a key

### Key Commands

- `del(keys)`, `unlink(keys)` - Delete keys (`unlink` frees their memory in the background)
- `exists(keys)` - Count how many of the keys exist
- `expire(key, duration)` - Set a timeout on a key, as a `std.Io.Duration`
- `expireat(key, timestamp)` - Set the time at which a key expires, as a `std.Io.Timestamp`
- `persist(key)` - Remove the timeout of a key
- `ttl(key)` - Get the time to live of a key, as `redis.Ttl`: `.missing`, `.persistent` or `.{ .in = duration }`
- `expiretime(key)` - Get the time at which a key expires, as `redis.ExpireTime`: `.missing`, `.persistent` or `.{ .at = timestamp }`
- `copy(source, destination, opts)` - Copy the value of a key; `.{ .replace = true }` overwrites the destination
- `rename(key, new_key)`, `renamenx(key, new_key)` - Rename a key
- `keyType(key)` - Get the type of the value stored at a key, as `redis.KeyType`

### Hash Commands

- `hget(key, field)`, `hgetAlloc(allocator, key, field)`, `hgetBuf(buf, key, field)` - Get the value of a hash field
- `hset(key, field, value)` - Set the value of a hash field
- `hmset(key, fields)` - Set multiple hash fields
- `hdel(key, fields)` - Delete one or more hash fields
- `hexists(key, field)` - Determine if a hash field exists
- `hlen(key)` - Get the number of fields in a hash
- `hsetnx(key, field, value)` - Set a hash field, only if it doesn't exist
- `hincrby(key, field, delta)` - Increment the integer value of a hash field
- `hincrbyfloat(key, field, delta)` - Increment the float value of a hash field
- `hgetall(key)` - Iterate over the fields and values of a hash, also as `hgetallAlloc`
- `hkeys(key)` - Iterate over the field names of a hash, also as `hkeysAlloc`
- `hvals(key)` - Iterate over the values of a hash, also as `hvalsAlloc`
- `hmget(key, fields)` - Iterate over the values of hash fields, null for a missing field, also as `hmgetAlloc`

### List Commands

- `lpush(key, elements)`, `rpush(key, elements)` - Add elements to the start or end of a list
- `lpop(key)`, `rpop(key)` - Remove and return the first or last element, also as `lpopAlloc`/`lpopBuf` and so on
- `lpopCount(key, count)`, `rpopCount(key, count)` - Remove and iterate over up to `count` elements, also as `lpopCountAlloc`/`rpopCountAlloc`
- `blpop(keys, timeout)`, `brpop(keys, timeout)` - Like `lpop`/`rpop` on the first non-empty list, waiting up to `timeout`; returns the key and the element, also as `blpopAlloc`/`blpopBuf` and so on
- `lmove(source, destination, from, to)` - Move an element between ends of lists (`redis.ListEnd`), also as `lmoveAlloc`/`lmoveBuf`
- `blmove(source, destination, from, to, timeout)` - Like `lmove`, waiting for an element, also as `blmoveAlloc`/`blmoveBuf`
- `linsert(key, position, pivot, element)` - Insert an element before or after another (`redis.InsertPosition`)
- `lpos(key, element)` - Get the index of an element
- `llen(key)` - Get the length of a list
- `lrange(key, start, stop)` - Iterate over a range of elements, also as `lrangeAlloc`
- `lindex(key, index)` - Get an element by its index, also as `lindexAlloc`/`lindexBuf`
- `lset(key, index, element)` - Set an element by its index
- `lrem(key, count, element)` - Remove elements equal to `element`
- `ltrim(key, start, stop)` - Keep only a range of elements

The timeout of `blpop`, `brpop` and `blmove` is a `?std.Io.Duration`: null waits
forever, and a zero duration returns almost at once. They wait for their
reply up to their timeout plus 10 seconds, whatever the `read_timeout`.

### Set Commands

- `sadd(key, members)`, `srem(key, members)` - Add or remove members of a set
- `scard(key)` - Get the number of members of a set
- `sismember(key, member)` - Determine if a value is a member of a set
- `smembers(key)` - Iterate over the members of a set, also as `smembersAlloc`
- `sinter(keys)`, `sunion(keys)`, `sdiff(keys)` - Iterate over the intersection, union or difference of sets, also as `sinterAlloc` and so on
- `smove(source, destination, member)` - Move a member between sets
- `srandmember(key)` - Get a random member, also as `srandmemberAlloc`/`srandmemberBuf`
- `srandmemberCount(key, count)` - Iterate over random members, also as `srandmemberCountAlloc`
- `spop(key)` - Remove and return a random member, also as `spopAlloc`/`spopBuf`

### Sorted Set Commands

Scores are `f64`; `std.math.inf(f64)` works as an open end of a range.

- `zadd(key, members)` - Add members or update their scores, as `redis.MemberScore` pairs
- `zrem(key, members)` - Remove members
- `zscore(key, member)` - Get the score of a member
- `zincrby(key, member, delta)` - Increment the score of a member
- `zcard(key)` - Get the number of members
- `zcount(key, min, max)` - Count the members with a score in a range
- `zrank(key, member)`, `zrevrank(key, member)` - Get the index of a member, from the lowest or highest score
- `zrange(key, start, stop)`, `zrevrange(key, start, stop)` - Iterate over members by index, also as `zrangeAlloc`/`zrevrangeAlloc`
- `zrangebyscore(key, min, max)` - Iterate over members by score, also as `zrangebyscoreAlloc`
- `zrangeWithScores`, `zrevrangeWithScores`, `zrangebyscoreWithScores` - The same, as `redis.MemberScore` pairs, also as `zrangeWithScoresAlloc` and so on
- `zpopmin(key, count)`, `zpopmax(key, count)` - Remove and iterate over the members with the lowest or highest scores, also as `zpopminAlloc`/`zpopmaxAlloc`

### Scanning

`scan`, `hscan`, `sscan` and `zscan` read one page of keys, hash fields,
set members or sorted set members at a time, without blocking the server
like `KEYS` or `smembers` on a large set. Start with cursor 0 and pass each
page's `cursor` to the next call, until it's 0:

```zig
var cursor: u64 = 0;
while (true) {
    var page = try client.scan(cursor, .{ .match = "user:*", .count = 100 });
    defer page.deinit();
    while (try page.next()) |key| {
        std.debug.print("{s}\n", .{key});
    }
    cursor = page.cursor;
    if (cursor == 0) break;
}
```

A page can be empty before the scan ends, and an element can appear more
than once. Each page holds a connection until `deinit`, like an iterator.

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
  `error.ValueTooLarge` and stays unread, so you can read it with
  `readStringAlloc(allocator)` instead, which copies the value and has no
  length limit, or move past it with `skipValue()`. With a plain `try`,
  `deinit` skips it. `readStringBuf(buf)` copies a value into your own
  buffer, with the same rule when it doesn't fit. Status and error lines
  always have to fit in the read buffer.
- `readArray()` returns the number of items that follow. Read them one by
  one with `readString`, `readInteger`, `readArray` and so on, or skip one
  with `skipValue`. `peekKind()` tells what kind of value comes next, for
  replies that come in more than one form.
- The cursor holds the connection until `deinit`, which skips whatever
  wasn't read, so you can stop reading at any point.
- A Redis error reply returns an error from a typed read, such as
  `readString` or `readInteger`, also for an element inside an array (see
  [Errors and Retries](#errors-and-retries)).
  Reading can continue with the next value. `lastError()` then returns
  the error's message, until the next call on the cursor. `peekError()`
  returns it before reading, without consuming it. `readValue(allocator)` doesn't
  return the error; it gives a `redis.Value` with the `err` tag instead.
  Free the value with `value.deinit(allocator)`.

Commands that change the state of the connection they run on, such as
MULTI/EXEC, WATCH, SELECT, SUBSCRIBE, MONITOR, HELLO, AUTH and CLIENT, need a
dedicated `Connection` (see [Dedicated Connections](#dedicated-connections)).
On `Client`, connections are shared through the pool, so `client.query`
with one of these is a compile error (or
`error.StatefulCommand` for `SCRIPT DEBUG`, whose subcommand is only known
at runtime). For the same reason, `client.query` needs a command name known
at compile time. `Connection.query` accepts these commands and names chosen
at runtime. Commands that make the server send more than one reply, or keep
sending (the SUBSCRIBE and UNSUBSCRIBE families, MONITOR, SYNC), aren't
supported until there's an API for them: they are a compile error on
`Client.query`, and `Connection.query` returns `error.UnsupportedCommand`.

### Dedicated Connections

For commands that change the state of their connection, such as
MULTI/EXEC or WATCH, take a connection out of the client's pool:

```zig
const conn = try client.takeConnection();
defer client.closeConnection(conn);

var reply = try conn.query("MULTI", &.{});
reply.deinit();
// ...
```

It's an idle connection from the pool, or a new one, opened with the
client's settings (TLS, password, database), and it has the timeouts of
the client or the `withOptions` copy that took it. It has all the
`Connection` methods, and its `query` accepts any command. It's never put
back in the pool, and no longer counts toward `max_size`, so the pool can
open another in its place. Close it with `closeConnection` before the
client is `deinit`ed. Connecting is retried as for any command, but
unlike on `Client`, commands on it aren't.

### Pipelining

Queue commands on a `Pipeline` and send them together with
`exec(allocator)`. It returns one `Pipeline.Result` per command, holding
what the command returns on `Connection`: `.ok`, `.integer`, `.boolean`,
`.float`, `.string`, `.ttl` or `.expire_time`. A command that failed gets
`.err` with the Redis error message, and the others still run. With an
arena, free the arena; otherwise use `Pipeline.freeResults`.

```zig
var pipe = try client.pipeline();
defer pipe.deinit();
try pipe.incr("visits");
try pipe.get("greeting");
const results = try pipe.exec(arena.allocator());
for (results) |result| switch (result) {
    .err => |message| std.debug.print("failed: {s}\n", .{message}),
    .integer => |n| std.debug.print("visits: {d}\n", .{n}),
    .string => |value| std.debug.print("greeting: {?s}\n", .{value}),
    else => {},
};
```

Until `exec` reads the replies, the connection can't run other commands. A
pipeline dropped with commands still queued breaks its connection, since
part of them may already be sent.

### Connection Pool

`Client` keeps a pool of connections. Each command takes one, and gives it
back when it's done; iterators, borrowed values, `query` replies and
pipelines hold theirs until `deinit`.

- At most `max_size` connections are open at once (16 by default). A
  command that finds them all in use waits for one, up to `acquire_timeout`
  (10 s by default), and then returns `error.PoolTimeout`. Waiting commands
  get connections in the order they started waiting.
- Up to `max_idle` connections are kept for reuse (all of them by default).
  With `max_idle_time`, one idle for longer is closed instead of reused.
- Before an idle connection is reused, the client checks whether the server
  closed it, such as after its `timeout` setting or a restart, and opens a
  new one instead. It can check on Linux, macOS and the BSDs. Elsewhere, such
  as on Windows, set `max_idle_time` below the server's `timeout`.
- A task that holds a connection, such as with an open iterator, and runs
  another command needs a second one. With `max_size` in use, it waits for
  itself until `acquire_timeout`, or forever if that is null.
- `acquire_timeout` covers only the wait for a free connection. Opening a
  new one is limited by `connect_timeout`.

The pool itself is in `src/resource_pool.zig`, a generic pool that depends
only on `std`.

### Timeouts

Each read from the server and each write to it waits at most 5 seconds
(`read_timeout`, `write_timeout`; null waits forever). One that runs out of
time returns `error.Timeout` and closes the connection. Commands that run
long on the server, such as KEYS or a slow script, need a longer
`read_timeout`, which you can give just them with `withOptions`. Blocking commands such as `blpop` wait up to their own
timeout plus 10 seconds instead, and `query` with a blocking command, such
as BLPOP or XREAD with BLOCK, waits as long as it takes.

Set `connect_timeout` where your `Io` supports it, such as zio, so that
opening a connection to a server that doesn't answer fails instead of
waiting. It's off by default, because `Io.Threaded` doesn't support it yet
and panics.

### Errors and Retries

An error that leaves the connection in step with the server, such as a Redis
error reply, running out of memory or a value of the wrong type, is returned
and the connection stays usable. An error while reading or writing, after
which the rest of a reply is unknown, breaks the connection. On a dedicated
`Connection`, commands then return `error.ConnectionBroken`; close it and
connect again.

Commands return a Redis error reply as an error, by the code its message
starts with:

| Code | Error |
|---|---|
| `WRONGTYPE` | `error.WrongType` |
| `OOM` | `error.ServerOutOfMemory` |
| `READONLY` | `error.ReadOnlyReplica` |
| `MISCONF` | `error.WritesDisabled` |
| `NOREPLICAS` | `error.NotEnoughReplicas` |
| `NOAUTH` | `error.AuthenticationRequired` |
| `WRONGPASS` | `error.AuthenticationFailed` |
| `NOPERM` | `error.NoPermission` |
| `LOADING`, `BUSY`, `MASTERDOWN`, `TRYAGAIN`, `CLUSTERDOWN` | `error.ServerBusy` |
| `UNBLOCKED` | `error.Unblocked` |
| `DENIED` | `error.ProtectedMode` |
| anything else, such as `ERR` | `error.RedisError` |

They are `redis.ServerError`, and the connection stays usable after them,
except `error.ProtectedMode`: a server in protected mode, which takes
commands only from its own machine, closes the connection after it. Set a
password on the server, or change its `protected-mode` or `bind` setting.
In a pipeline, `.err` has the message, and `redis.Reply.errorFromMessage`
gives the error for it.

To see the messages, such as `WRONGTYPE Operation against a key
holding the wrong kind of value`, set `log_error_replies`. It logs the
message of each command whose reply is an error, `query` and AUTH
included, as a warning in the `.redis` scope; errors inside an array reply
and pipeline replies aren't logged. To read the message in your code, use
`query` (see [Query Cursor](#query-cursor)) or a pipeline.

`Client` sends a command again, up to `retry_attempts` times (3 by
default), when:

- connecting fails;
- the connection breaks before the reply starts to arrive;
- the reply is an error that says the server can't run commands for now:
  LOADING, READONLY after a failover, TRYAGAIN, MASTERDOWN, CLUSTERDOWN,
  NOREPLICAS, or too many clients.

The first retry waits up to 10 ms, and each next one up to twice as long,
at most 1 s (`min_retry_backoff`, `max_retry_backoff`). A broken connection isn't
retried once the reply has started, since the command has run. Neither is
a read timeout, since a slow server may still be running the command
(`retry_read_timeouts` turns that on, except for blocking commands), a
canceled task, a rejected password or database, `error.ProtectedMode`,
`error.PoolTimeout`, a TLS error or a pipeline.

If the connection breaks after the server got the command but before the
reply arrived, the server may have run it, and a retry runs it again. An
INCR or an LPUSH then applies twice, and other commands report what the
second run found: SETNX that the key wasn't set, DEL 0, RENAME that the key
doesn't exist, and a pop loses the element the first run removed. Where
that matters, turn retries off for those commands with `withOptions` (see
below), or for the whole client with `retry_attempts = 0`.

### Options for Some Commands

`withOptions` returns a copy of the client with other timeouts, retries or
logging, for the commands you run through it. It shares the client's
connections, so it costs nothing to make, and it has all the same methods:

```zig
// No retries for a counter that mustn't count twice
_ = try client.withOptions(.{ .retry_attempts = 0 }).incr("visits");

// A longer timeout for slow commands
const slow = client.withOptions(.{ .read_timeout = .fromSeconds(60) });
var reply = try slow.query("KEYS", &.{"user:*"});
defer reply.deinit();
```

It can change `acquire_timeout`, `read_timeout`, `write_timeout`,
`retry_attempts`, `min_retry_backoff`, `max_retry_backoff`,
`retry_read_timeouts` and `log_error_replies`; the fields you leave out keep
the client's values. To wait forever, pass `@as(?std.Io.Duration, null)`
as the timeout. Opening a new connection, with its TLS handshake, AUTH and
SELECT, uses the client's own settings. Don't `deinit` the copy; it's valid
until the client is `deinit`ed.

### Server Commands

- `ping()` - Ping the server
- `flushdb()` - Remove all keys from the current database
- `dbsize()` - Return the number of keys in the current database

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

To use TLS, see [TLS](#tls).

## Development

Run tests:

```bash
zig build test
zig build test -Dtls=native
zig build test -Dtls=libssl
```

Run example:

```bash
docker compose up -d
zig build run
```

## Roadmap

- [ ] Pub/Sub support
- [ ] Transaction support (MULTI/EXEC)
- [ ] Lua scripting support
- [ ] Cluster support

## License

MIT
