# redis.zig

A Redis client for Zig 0.17, built on `std.Io`. It works with any `Io`
implementation that supports networking, such as `std.Io.Threaded` or
[zio](https://github.com/lalinsky/zio).

- A connection pool that you share across tasks
- Typed methods for common commands, plus `query` for any other command
- Results read straight from the socket, with no allocation unless you ask for it
- Pipelines, dedicated connections for transactions, and TLS
- Retries with backoff for failures where the command can safely be sent again

It talks to a single Redis server over RESP2. It doesn't support Pub/Sub,
Cluster, Sentinel or RESP3.

## Installation

Add the package to your `build.zig.zon`:

```sh
zig fetch --save git+https://github.com/lalinsky/redis.zig
```

Then import the module in your `build.zig`:

```zig
const redis = b.dependency("redis", .{
    .target = target,
    .optimize = optimize,
});
exe.root_module.addImport("redis", redis.module("redis"));
```

To connect over TLS, see [TLS](#tls). TLS is off by default.

## Quick start

```zig
const std = @import("std");
const redis = @import("redis");

pub fn main(init: std.process.Init) !void {
    var client = try redis.connect(init.gpa, init.io, "localhost:6379");
    defer client.deinit();

    try client.set("greeting", "hello", .persist);

    var buf: [64]u8 = undefined;
    const value = try client.getBuf(&buf, "greeting");
    std.debug.print("greeting = {s}\n", .{value orelse "(missing)"});
}
```

To try it, start a server with `docker compose up -d` and run the bundled
example with `zig build run`.

## Creating a client

A `Client` manages a pool of connections to one server. Create one per
server, share it between all your tasks, and `deinit` it at shutdown.

`redis.connect` creates a client with default settings. To change them, use
`Client.init`:

```zig
var client = try redis.Client.init(gpa, io, "redis.internal:6379", .{
    .password = "secret",
    .database = 2,
    .max_size = 32,
    .read_timeout = .fromSeconds(2),
});
defer client.deinit();
```

The server is `host:port`, where the host is a host name or an IP address.
Write an IPv6 address in brackets, as in `[::1]:6379`.

Neither function connects. The first command opens the first connection, so
a wrong address or password shows up as an error from that command. If you
want to fail early, call `client.ping()` right after creating the client.

The client keeps references to the server string, `username` and
`password`. They have to stay valid until `deinit`.

The settings you are most likely to change:

| Option | Default | What it does |
|---|---|---|
| `max_size` | 16 | The most connections open at once |
| `acquire_timeout` | 10 s | How long a command waits for a free connection when all are in use, then fails with `error.PoolTimeout` |
| `read_timeout`, `write_timeout` | 5 s | How long each read or write may wait for the server |
| `connect_timeout` | none | How long opening a connection may take. `std.Io.Threaded` doesn't support it yet and panics, so leave it unset there |
| `username`, `password` | none | Credentials, sent with AUTH on each new connection |
| `database` | 0 | The database, selected with SELECT on each new connection |
| `read_buffer_size` | 4096 | Limits the size of borrowed values; see [Results and memory](#results-and-memory) |
| `retry_attempts` | 3 | See [Retries](#retries) |
| `tls` | off | See [TLS](#tls) |
| `log_error_replies` | false | See [Logging](#logging) |

`Client.Options` in the API docs lists the rest: idle connection limits,
backoff timing and buffer sizes.

## Running commands

Commands are methods on the client, named after the Redis command in lower
case: `client.set`, `client.hget`, `client.zadd`. Arguments and results are
typed:

```zig
try client.set("session:42", "abc123", .{ .in = .fromSeconds(3600) });

const visits = try client.incr("visits"); // i64
const added = try client.sadd("tags", &.{ "zig", "redis" }); // i64
const is_member = try client.sismember("tags", "zig"); // bool
const rank = try client.zrank("leaderboard", "alice"); // ?i64, null if missing

switch (try client.ttl("session:42")) {
    .in => |remaining| std.debug.print("expires in {d} s\n", .{remaining.toSeconds()}),
    .persistent => std.debug.print("no expiry\n", .{}),
    .missing => std.debug.print("no such key\n", .{}),
}
```

A few conventions:

- Durations and timestamps are `std.Io.Duration` and `std.Io.Timestamp`.
  They are sent in seconds when they are whole seconds, otherwise in
  milliseconds.
- `set`, `setnx`, `setxx`, `setget` and `getex` take an `Expiry`:
  `.persist` for no expiry, `.keep` to keep the current one,
  `.{ .in = duration }` or `.{ .at = timestamp }`.
- Commands that take many keys or values take a slice, such as
  `client.del(&.{ "a", "b" })`. Pairs use small structs: `KeyValue` for
  `mset`, `FieldValue` for `hmset` (which sends a multi-field HSET) and
  `MemberScore` for `zadd`.

Each call takes a connection from the pool, runs the command, and puts the
connection back, unless the result still needs it. That is the next topic.

For a command without a method, use [`query`](#other-commands).

## Results and memory

Commands that return a string come in three forms. Pick one by how long you
need the value and how large it can be.

Borrowed forms (`get`, iterators' `next`, the `Reply` cursor) are for
turning the bytes into your own type as they arrive, without a copy or an
allocation: parsing a number, decoding JSON, filling a struct. While the
result is open, it holds its connection, so convert the value and call
`deinit`; don't run other application logic, I/O or Redis commands in
between. If you need the string itself for longer, use the `Alloc` or
`Buf` form.

```zig
// Borrowed: no copy. The value points into the connection's read buffer.
{
    var name = try client.get("user:1:name");
    defer name.deinit(); // gives the connection back
    if (name.value) |n| std.debug.print("{s}\n", .{n});
}

// Alloc: a copy you own.
const bio = try client.getAlloc(gpa, "user:1:bio");
defer if (bio) |b| gpa.free(b);

// Buf: a copy into your buffer.
var buf: [32]u8 = undefined;
const count = try client.getBuf(&buf, "user:1:count");
```

| Form | Use it when | Size limit |
|---|---|---|
| `get` (borrowed) | You convert the value at once | `read_buffer_size` |
| `getAlloc` | You keep the value, or it may be large | none |
| `getBuf` | You know the largest size | your buffer |

A value that doesn't fit returns `error.ValueTooLarge`. The rest of the
reply is skipped, so the connection stays usable, but **for commands that
remove what they return** (`lpop`, `rpop`, `spop`, `getdel`, `setget`,
`lmove`, the blocking pops) **the value is gone**. Use the `Alloc` form for
those when values can be larger than your limit.

### A borrowed result holds a connection

A borrowed value, an iterator and a scan page each keep their connection out
of the pool until you call `deinit`. Use them briefly, and always with
`defer ... deinit()`:

- Another command run meanwhile takes a second connection. With
  `max_size = 1`, or when all connections are held this way, it waits for
  `acquire_timeout` and fails with `error.PoolTimeout`.
- `client.deinit` requires every result to be closed first.
- A borrowed value is valid only until its `deinit`.

### Lists, hashes and sets

Commands that return many items, such as `lrange`, `hgetall`, `smembers`,
`mget` or `zrange`, return an iterator. Its items are borrowed until the
next call to `next`:

```zig
var fields = try client.hgetall("user:1");
defer fields.deinit();
while (try fields.next()) |entry| {
    std.debug.print("{s} = {s}\n", .{ entry.field, entry.value });
}
```

`nextAlloc(allocator)` copies one item, and `collectAlloc(allocator)` copies
all the remaining ones. Each of these commands also has an `Alloc` form that
reads the whole reply and returns the connection right away. Every string is
a separate allocation, so pass an arena:

```zig
var arena: std.heap.ArenaAllocator = .init(gpa);
defer arena.deinit();

const tags = try client.smembersAlloc(arena.allocator(), "tags"); // [][]u8
const scores = try client.zrangeWithScoresAlloc(arena.allocator(), "leaderboard", 0, 9); // []MemberScore
```

You can stop iterating at any point. `deinit` reads and discards the items
you didn't read, so the connection is ready for the next command.

### Scanning

`scan`, `hscan`, `sscan` and `zscan` return one page at a time. Start with
cursor 0 and pass each page's `cursor` to the next call until it's 0 again:

```zig
var cursor: u64 = 0;
while (true) {
    var page = try client.scan(cursor, .{ .match = "session:*", .count = 100 });
    defer page.deinit();
    while (try page.next()) |key| {
        std.debug.print("{s}\n", .{key});
    }
    cursor = page.cursor;
    if (cursor == 0) break;
}
```

As in Redis, a key can show up more than once, and a page can be empty
before the scan is done.

### Blocking commands

`blpop`, `brpop` and `blmove` wait on the server until an element arrives or
the timeout runs out. A null timeout waits forever.

```zig
var job = try client.blpop(&.{"jobs"}, .fromSeconds(30));
defer job.deinit();
if (job.value) |item| {
    std.debug.print("{s} from {s}\n", .{ item.value, item.key });
} else {
    std.debug.print("timed out\n", .{});
}
```

The wait holds a connection, so leave room in `max_size` for every task that
blocks. The client waits for the reply up to the command's timeout plus 10
seconds, regardless of `read_timeout`.

## Errors

When Redis replies with an error, the command returns a Zig error chosen by
the reply's error code. These are in `redis.ServerError`:

| Error | Redis code | Meaning |
|---|---|---|
| `WrongType` | WRONGTYPE | The key holds another kind of value |
| `ServerOutOfMemory` | OOM | The server reached `maxmemory` |
| `ReadOnlyReplica` | READONLY | Writing to a replica |
| `WritesDisabled` | MISCONF | The server can't save to disk and refuses writes |
| `NotEnoughReplicas` | NOREPLICAS | Fewer replicas than `min-replicas-to-write` |
| `AuthenticationRequired` | NOAUTH | The server needs a password |
| `AuthenticationFailed` | WRONGPASS | Wrong username or password |
| `NoPermission` | NOPERM | The ACL user may not run this command or use this key |
| `ServerBusy` | LOADING, BUSY, MASTERDOWN, TRYAGAIN, CLUSTERDOWN | The server can't run commands for now (all but BUSY are retried first) |
| `Unblocked` | UNBLOCKED | A blocking command was ended by the server |
| `ProtectedMode` | DENIED | The server only accepts local connections |
| `RedisError` | anything else, such as ERR | |

```zig
const length = client.llen("greeting") catch |err| switch (err) {
    error.WrongType => 0, // not a list
    else => return err,
};
```

The Zig error doesn't carry the server's message. To see it, turn on
`log_error_replies`, which logs it as a warning. With `query`, read it from
`reply.lastError()`. Pipeline results include it.

Other errors you may want to handle:

- **Connection and I/O**: `error.Timeout` (read or write timeout), the socket
  errors of `std.Io.net`, such as `error.ConnectionRefused`, and
  `error.EndOfStream` when the server closed the connection. The client
  closes the connection and, if it can, retries the command.
- **Pool**: `error.PoolTimeout` when no connection became free within
  `acquire_timeout`.
- **Connecting**: `error.AuthenticationFailed` for a rejected password,
  `error.InvalidDatabase` for a rejected `database`, and TLS errors such as
  a rejected certificate. Without TLS in the build, `Client.init` with `tls`
  set fails with `error.TlsNotEnabled`.
- **Unexpected replies**: `error.UnexpectedType` when the reply isn't what
  the method expects, and `error.ProtocolError` for a malformed reply.

Methods return inferred error sets, so switch on the errors you care about
and pass on the rest with `else`.

## Retries

A command that fails is sent again, with exponential backoff, when it may
not have run, or the server asked to try later:

- Opening the connection failed.
- The connection broke before the reply started to arrive.
- The server replied LOADING, MASTERDOWN, TRYAGAIN, CLUSTERDOWN, NOREPLICAS,
  READONLY, or that it has too many clients.

It's not retried when the connection breaks after the reply started to
arrive, since the command ran, nor after `error.PoolTimeout`, a
cancelation, a rejected password or database, `error.ProtectedMode`, a TLS
error, or a read timeout. A read timeout may just mean a slow server that
is still running the command. Set `retry_read_timeouts` to retry it anyway;
blocking commands are never retried after a read timeout.

**A retried command can run twice.** If the connection breaks after the
server ran the command but before the reply arrives, the client can't tell
and sends it again. That's harmless for `get` or `set`, but `incr` or
`lpush` may be applied twice. Turn retries off where that matters, with
`retry_attempts = 0` for the whole client or `withOptions` for one call.

Commands in a pipeline or on a dedicated connection are not retried, but
getting the connection for them is.

## Per-call settings

`withOptions` returns a copy of the client with some settings changed:
timeouts, retries and error logging. The copy shares the pool, costs nothing
to make, and doesn't need `deinit`:

```zig
// Don't risk counting twice.
_ = try client.withOptions(.{ .retry_attempts = 0 }).incr("page_views");

// KEYS can take a while on a large database.
const slow = client.withOptions(.{ .read_timeout = .fromSeconds(60) });
var keys = try slow.query("KEYS", &.{"user:*"});
defer keys.deinit();
```

A field you leave out keeps the client's value. For the timeouts, this means
`null` can't mean "no timeout". To wait forever, pass `redis.no_timeout`:

```zig
const patient = client.withOptions(.{ .read_timeout = redis.no_timeout });
```

The copy is valid until the original client is `deinit`ed. New connections
are always opened with the original client's settings.

## Other commands

`query` sends any command and returns a `Reply`, a cursor that reads the
reply value by value:

```zig
var reply = try client.query("CONFIG", &.{ "GET", "maxmemory*" });
defer reply.deinit();

const len = try reply.readArray() orelse 0;
for (0..len / 2) |_| {
    const name, const value = try reply.readStringPair();
    std.debug.print("{s} = {s}\n", .{ name, value });
}
```

- The cursor holds a connection until `deinit`, which skips whatever you
  didn't read.
- `readString` borrows the string until the next call on the cursor and is
  limited to `read_buffer_size`. `readStringAlloc` and `readStringBuf` copy
  it. `readInteger`, `readStatus` and `readArray` read other types.
- An error reply is returned as a `ServerError` by the read call, and its
  message is in `reply.lastError()`.
- `readValue(allocator)` reads a whole value, nested arrays included, as a
  `redis.Value`. Free it with `value.deinit(allocator)`.

The command name must be known at compile time. Commands that change the
connection's state (MULTI, WATCH, SELECT, CLIENT, AUTH and similar) are a
compile error, because the connection goes back to a shared pool
(`SCRIPT DEBUG` returns `error.StatefulCommand`). Run them on a
[dedicated connection](#dedicated-connections).

## Pipelines

A pipeline sends several commands together and reads all the replies at
once, saving a round trip per command:

```zig
var pipe = try client.pipeline();
defer pipe.deinit();

try pipe.incr("visits");
try pipe.expire("visits", .fromSeconds(3600));
try pipe.get("motd");

var arena: std.heap.ArenaAllocator = .init(gpa);
defer arena.deinit();
const results = try pipe.exec(arena.allocator());

switch (results[0]) {
    .integer => |n| std.debug.print("visits: {d}\n", .{n}),
    .err => |message| std.debug.print("INCR failed: {s}\n", .{message}),
    else => unreachable,
}
```

- `exec` returns one `Pipeline.Result` per command, in order. A command the
  server rejected gets `.err` with the message; check for it before reading
  the value. Free the results with an arena or `Pipeline.freeResults`.
- The pipeline holds one connection from `client.pipeline()` until
  `deinit`. You can queue and `exec` again in between.
- Commands queued but not executed when you call `deinit` close the
  connection, since some may already have been sent.
- Pipelines have methods for most commands whose result is a single value,
  such as `get`, `set`, `incr`, `hset` or `zadd`. Commands that return
  lists, hashes or sets, and arbitrary commands through `query`, aren't
  available. `Pipeline` in the API docs lists what is.
- Commands in a pipeline are not retried.

## Dedicated connections

Commands that change the state of a connection, such as SELECT,
MULTI/EXEC, WATCH or CLIENT SETNAME, need a connection of their own.
`takeConnection` takes one out of the pool. Close it with `closeConnection`
when you're done; it's never reused, so its state can't leak into other
commands.

```zig
const conn = try client.takeConnection();
defer client.closeConnection(conn);

// Read from database 2 without a second client.
{
    var reply = try conn.query("SELECT", &.{"2"});
    defer reply.deinit();
    _ = try reply.readStatus();
}
const count = try conn.dbsize();
```

A `Connection` has the same command methods as the client, and its `query`
takes the command name at run time. Some things to know:

- One task at a time. Close every `Reply`, iterator or borrowed value before
  the next command.
- Nothing is retried. A connection that failed returns
  `error.ConnectionBroken` from then on; close it and take another.
- Taken connections don't count toward `max_size`.
- Close them before `client.deinit`.

You can also open a `Connection` without a client. It must not move while
it's open:

```zig
var conn: redis.Connection = undefined;
try conn.connect(gpa, io, "localhost", 6379, .{ .password = "secret" });
defer conn.close();
try conn.ping();
```

## TLS

TLS support is chosen at build time with the `tls` option:

- `none` (default): no TLS. `Client.init` with `tls` set fails with
  `error.TlsNotEnabled`.
- `native`: the TLS protocol in Zig, with the cryptography from a C library
  that is built from source along with your program.
- `libssl`: the TLS protocol from that same library too, which includes
  C++ code.

Use `native` unless you have a reason not to. Pass the option to the
dependency:

```zig
const redis = b.dependency("redis", .{
    .target = target,
    .optimize = optimize,
    .tls = .native,
});
```

Then set `tls` in the client options. `.{}` trusts the system's certificate
authorities. Redis servers require a client certificate by default
(`tls-auth-clients yes`):

```zig
var client = try redis.Client.init(gpa, io, "redis.internal:6380", .{
    .tls = .{
        .ca = .{ .file = "ca.pem" },
        .client_cert = .{ .cert_file = "client.pem", .key_file = "client-key.pem" },
    },
});
defer client.deinit();
```

`Client.init` loads the certificates once and fails if a file is missing.
The server's certificate is checked against the host name from the server
string, or `server_name` if set. `insecure_skip_verify` turns all checks off,
for tests only. `redis.tls.enabled` tells whether the build has TLS.

## Logging

The library logs in the `.redis` scope: connections opened and closed, and
retries, at debug level. With `log_error_replies`, each error reply is logged
as a warning with the server's message. To see the debug messages:

```zig
pub const std_options: std.Options = .{
    .log_scope_levels = &.{.{ .scope = .redis, .level = .debug }},
};
```

## Command overview

The client has methods for these commands. Most that return a string or a
list also have `Alloc` and `Buf` forms, as described above. The API docs
have the exact signatures.

| Group | Commands |
|---|---|
| Strings | `get`, `set`, `setnx`, `setxx`, `setget`, `getdel`, `getex`, `getrange`, `setrange`, `mget`, `mset`, `msetnx`, `append`, `strlen`, `incr`, `incrby`, `decr`, `decrby`, `incrbyfloat` |
| Keys | `del`, `unlink`, `exists`, `expire`, `expireat`, `ttl`, `expiretime`, `persist`, `rename`, `renamenx`, `copy`, `keyType`, `scan` |
| Hashes | `hget`, `hset`, `hmset`, `hsetnx`, `hdel`, `hexists`, `hlen`, `hincrby`, `hincrbyfloat`, `hgetall`, `hkeys`, `hvals`, `hmget`, `hscan` |
| Lists | `lpush`, `rpush`, `lpop`, `rpop`, `lpopCount`, `rpopCount`, `blpop`, `brpop`, `lmove`, `blmove`, `linsert`, `lpos`, `llen`, `lrange`, `lindex`, `lset`, `lrem`, `ltrim` |
| Sets | `sadd`, `srem`, `scard`, `sismember`, `smembers`, `sinter`, `sunion`, `sdiff`, `smove`, `srandmember`, `srandmemberCount`, `spop`, `sscan` |
| Sorted sets | `zadd`, `zrem`, `zscore`, `zincrby`, `zcard`, `zcount`, `zrank`, `zrevrank`, `zrange`, `zrevrange`, `zrangebyscore` (each also `...WithScores`), `zpopmin`, `zpopmax`, `zscan` |
| Server | `ping`, `dbsize`, `flushdb` |

Anything else goes through `query`.

## Development

The tests need the Redis servers from `docker-compose.test.yml`:

```sh
docker compose -f docker-compose.test.yml up -d
zig build test
zig build test -Dtls=native # also runs the TLS tests
zig build examples
```

## License

MIT
