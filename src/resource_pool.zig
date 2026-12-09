//! A fair pool of resources, such as connections, with a limit on how many
//! are open at once.
//!
//! This file depends only on `std` and can be copied into other projects.
//!
//! - At most `max_size` resources are open at a time, counting the idle ones,
//!   the ones in use and the ones being opened or closed. A slot is given up
//!   only once its resource is closed, so the limit holds for something like
//!   a database server's connection limit too, except for resources taken
//!   out of the pool with `detach`, which no longer count.
//! - A task that finds nothing free waits, up to `acquire_timeout`. Waiting
//!   tasks are served in the order they arrived: a released resource, or the
//!   slot of one that was discarded or failed to open, goes straight to the
//!   oldest one. While anyone waits, nothing is free for a task that arrives
//!   later.
//! - Idle resources are reused newest first, so the oldest age out. At most
//!   `max_idle` are kept, and with `max_idle_time`, one idle for longer is
//!   closed instead of reused.
//! - Resources are opened when needed, outside the lock.
//!
//! Waiters wait on a futex word of their own and are woken after the mutex is
//! released, so a woken task doesn't find the mutex still held. See
//! https://codeberg.org/ziglang/zig/pulls/37765 for the same technique in
//! `std.Io.Queue`.

const std = @import("std");
const Io = std.Io;
const Allocator = std.mem.Allocator;
const assert = std.debug.assert;

pub const Options = struct {
    /// The most resources open at once: idle, in use or being opened.
    max_size: usize = 16,
    /// The most idle resources kept for reuse. Null keeps up to `max_size`.
    max_idle: ?usize = null,
    /// How long `acquire` waits for a resource when `max_size` are open, or
    /// null to wait as long as it takes. It returns `error.PoolTimeout` when
    /// the time is up.
    acquire_timeout: ?Io.Duration = .fromSeconds(10),
    /// Idle resources older than this are closed instead of reused, or null
    /// to keep them indefinitely. They are closed lazily, by `acquire` and
    /// `release`, so the pool needs no background task.
    max_idle_time: ?Io.Duration = null,
};

pub const Stats = struct {
    /// Resources open: idle, in use or being opened, but not detached.
    open: usize,
    /// Resources waiting to be reused.
    idle: usize,
    /// Tasks waiting in `acquire`.
    waiting: usize,
};

/// A pool of `*T`. `Context` opens and closes them:
///
/// ```
/// fn open(ctx: *Context) !*T
/// fn close(ctx: *Context, item: *T) void
/// ```
///
/// `open` and `close` are called without the pool's lock held, possibly from
/// several tasks at once.
pub fn ResourcePool(comptime T: type, comptime Context: type) type {
    return struct {
        io: Io,
        gpa: Allocator,
        context: Context,
        max_size: usize,
        acquire_timeout: ?Io.Duration,
        max_idle_time: ?Io.Duration,
        mutex: Io.Mutex = .init,
        /// Idle resources, oldest first. Its length is `max_idle`.
        idle: []Idle,
        idle_len: usize = 0,
        /// Resources open, idle or in use, or being opened or closed, but not
        /// detached. Never more than `max_size`.
        open: usize = 0,
        /// Tasks blocked in `acquire`, oldest first. While it isn't empty,
        /// nothing is free: `idle_len == 0` and `open == max_size`.
        waiters: std.DoublyLinkedList = .{},
        waiting: usize = 0,

        const Self = @This();

        pub const OpenError = @typeInfo(@typeInfo(@TypeOf(Context.open)).@"fn".return_type.?).error_union.error_set;
        pub const AcquireError = OpenError || Io.Cancelable || error{PoolTimeout};

        const Idle = struct {
            item: *T,
            /// When it was released, if `max_idle_time` is set.
            since: Io.Timestamp,
        };

        /// What a waiter is handed: an idle resource, or a slot in `open` to
        /// open a new one in.
        const Grant = union(enum) {
            item: *T,
            slot,
        };

        /// A task blocked in `acquire`. It lives on that task's stack.
        const Waiter = struct {
            node: std.DoublyLinkedList.Node = .{},
            /// Set to 1 by `wakeAll`, as its last access to the waiter.
            futex: std.atomic.Value(u32) = .init(0),
            /// Cleared, with the mutex held, when the waiter is taken off the
            /// list and given `grant`.
            queued: bool = true,
            grant: Grant = undefined,

            fn fromNode(node: *std.DoublyLinkedList.Node) *Waiter {
                return @alignCast(@fieldParentPtr("node", node));
            }

            /// Wait for the waker to be done with the waiter, after it was
            /// taken off the list. The waker is already in `wakeAll` then, so
            /// this is short.
            fn waitForWaker(w: *Waiter, io: Io, mutex: *Io.Mutex) void {
                if (w.futex.load(.acquire) != 0) return;
                mutex.unlock(io);
                while (w.futex.load(.acquire) == 0) {
                    io.futexWaitUncancelable(u32, &w.futex.raw, 0);
                }
                mutex.lockUncancelable(io);
            }
        };

        pub fn init(gpa: Allocator, io: Io, context: Context, options: Options) Allocator.Error!Self {
            assert(options.max_size > 0);
            const max_idle = @min(options.max_idle orelse options.max_size, options.max_size);
            return .{
                .io = io,
                .gpa = gpa,
                .context = context,
                .max_size = options.max_size,
                .acquire_timeout = options.acquire_timeout,
                .max_idle_time = options.max_idle_time,
                .idle = try gpa.alloc(Idle, max_idle),
            };
        }

        /// Close the idle resources. Every resource has to be released, and
        /// no task may be waiting.
        pub fn deinit(self: *Self) void {
            assert(self.waiters.first == null); // a task is waiting in acquire
            assert(self.open == self.idle_len); // a resource wasn't released
            for (self.idle[0..self.idle_len]) |entry| self.context.close(entry.item);
            self.gpa.free(self.idle);
            self.* = undefined;
        }

        /// Take an idle resource, or open a new one if fewer than `max_size`
        /// are open. Otherwise wait for one to be released, behind the tasks
        /// that were already waiting.
        pub fn acquire(self: *Self) AcquireError!*T {
            return self.acquireTimeout(self.acquire_timeout);
        }

        /// Like `acquire`, waiting up to `timeout` instead of
        /// `Options.acquire_timeout`, or as long as it takes for null.
        pub fn acquireTimeout(self: *Self, timeout: ?Io.Duration) AcquireError!*T {
            const io = self.io;
            try self.mutex.lock(io);

            if (self.idle_len > 0) {
                const newest = self.idle[self.idle_len - 1];
                if (!self.isStale(newest)) {
                    self.idle_len -= 1;
                    self.mutex.unlock(io);
                    return newest.item;
                }
                // The newest is too old, so all of them are. Close a batch,
                // and open a new one in the slot of one of them.
                var stale: [16]*T = undefined;
                const n = @min(self.idle_len, stale.len);
                for (stale[0..n], self.idle[self.idle_len - n .. self.idle_len]) |*item, entry| item.* = entry.item;
                self.idle_len -= n;
                self.mutex.unlock(io);
                // Keep the first one's slot, and give up each of the others
                // as soon as it's closed, so that at most `max_size` are ever
                // open, and a waiting task gets a slot without delay.
                self.context.close(stale[0]);
                for (stale[1..n]) |item| self.discard(item);
                return self.openInSlot();
            }

            if (self.open < self.max_size) {
                self.open += 1;
                self.mutex.unlock(io);
                return self.openInSlot();
            }

            const grant = try self.wait(timeout);
            return switch (grant) {
                .item => |item| item,
                .slot => self.openInSlot(),
            };
        }

        /// Wait for a grant, with the mutex held. Returns with it released.
        fn wait(self: *Self, acquire_timeout: ?Io.Duration) AcquireError!Grant {
            const io = self.io;
            const deadline: ?Io.Timestamp = if (acquire_timeout) |timeout|
                Io.Clock.awake.now(io).addDuration(timeout)
            else
                null;
            const futex_timeout: Io.Timeout = if (deadline) |d|
                .{ .deadline = .{ .raw = d, .clock = .awake } }
            else
                .none;

            var waiter: Waiter = .{};
            self.waiters.append(&waiter.node);
            self.waiting += 1;

            const err: AcquireError = while (true) {
                self.mutex.unlock(io);
                const result = io.futexWaitTimeout(u32, &waiter.futex.raw, 0, futex_timeout);
                self.mutex.lockUncancelable(io);

                if (!waiter.queued) {
                    // Granted, possibly just as we timed out or were canceled.
                    waiter.waitForWaker(io, &self.mutex);
                    result catch |e| switch (e) {
                        // A canceled task can't use it, so pass it on.
                        error.Canceled => {
                            var wakes: std.DoublyLinkedList = .{};
                            const to_close = self.give(waiter.grant, &wakes);
                            self.mutex.unlock(io);
                            wakeAll(io, &wakes);
                            if (to_close) |item| self.discard(item);
                            return e;
                        },
                    };
                    self.mutex.unlock(io);
                    return waiter.grant;
                }

                result catch |e| break e;
                if (deadline) |d| {
                    if (Io.Clock.awake.now(io).compare(.gte, d)) break error.PoolTimeout;
                }
            };

            // Still queued, so nothing was given to us, and nothing that frees
            // up later is owed to us.
            self.waiters.remove(&waiter.node);
            self.waiting -= 1;
            self.mutex.unlock(io);
            return err;
        }

        /// Give back a resource that can be used again. It goes to the oldest
        /// waiting task, or is kept idle.
        pub fn release(self: *Self, item: *T) void {
            const io = self.io;
            var wakes: std.DoublyLinkedList = .{};
            self.mutex.lockUncancelable(io);
            const stale = self.evictStale();
            const to_close = self.give(.{ .item = item }, &wakes);
            self.mutex.unlock(io);
            wakeAll(io, &wakes);
            if (stale) |s| self.discard(s);
            if (to_close) |c| self.discard(c);
        }

        /// Close a resource that can't be used again, such as a broken
        /// connection. Its slot goes to the oldest waiting task, which opens
        /// a new one.
        pub fn discard(self: *Self, item: *T) void {
            self.context.close(item);
            self.dropSlot();
        }

        /// Take a resource from `acquire` out of the pool for good, without
        /// closing it. The caller closes it, and its slot goes to the oldest
        /// waiting task, so the pool can open another in its place.
        pub fn detach(self: *Self, item: *T) void {
            _ = item;
            self.dropSlot();
        }

        pub fn stats(self: *Self) Stats {
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);
            return .{ .open = self.open, .idle = self.idle_len, .waiting = self.waiting };
        }

        /// Open a resource in a slot already counted in `open`.
        fn openInSlot(self: *Self) OpenError!*T {
            return self.context.open() catch |err| {
                self.dropSlot();
                return err;
            };
        }

        /// Give up a slot in `open`, to the oldest waiting task if any.
        fn dropSlot(self: *Self) void {
            const io = self.io;
            var wakes: std.DoublyLinkedList = .{};
            self.mutex.lockUncancelable(io);
            assert(self.give(.slot, &wakes) == null);
            self.mutex.unlock(io);
            wakeAll(io, &wakes);
        }

        /// Hand `grant` to the oldest waiter, adding it to `wakes`, or make
        /// it free when nobody waits. Returns a resource to `discard` when
        /// there is no room to keep it idle; it still counts in `open` until
        /// then. The mutex must be held.
        fn give(self: *Self, grant: Grant, wakes: *std.DoublyLinkedList) ?*T {
            if (self.waiters.popFirst()) |node| {
                assert(self.idle_len == 0 and self.open == self.max_size);
                const waiter: *Waiter = .fromNode(node);
                waiter.grant = grant;
                waiter.queued = false;
                self.waiting -= 1;
                wakes.append(node);
                return null;
            }
            switch (grant) {
                .item => |item| {
                    if (self.idle_len < self.idle.len) {
                        self.idle[self.idle_len] = .{ .item = item, .since = self.now() };
                        self.idle_len += 1;
                        return null;
                    }
                    return item;
                },
                .slot => {
                    self.open -= 1;
                    return null;
                },
            }
        }

        /// Take the oldest idle resource out of the pool if it's too old to
        /// be reused, and return it to `discard`; it still counts in `open`
        /// until then. The mutex must be held.
        fn evictStale(self: *Self) ?*T {
            if (self.idle_len == 0 or !self.isStale(self.idle[0])) return null;
            const item = self.idle[0].item;
            std.mem.copyForwards(Idle, self.idle[0 .. self.idle_len - 1], self.idle[1..self.idle_len]);
            self.idle_len -= 1;
            return item;
        }

        fn isStale(self: *Self, entry: Idle) bool {
            const max_idle_time = self.max_idle_time orelse return false;
            return entry.since.addDuration(max_idle_time).compare(.lte, self.now());
        }

        fn now(self: *Self) Io.Timestamp {
            if (self.max_idle_time == null) return .zero;
            return Io.Clock.awake.now(self.io);
        }

        /// Wake the waiters in `wakes`, after the mutex is released.
        fn wakeAll(io: Io, wakes: *std.DoublyLinkedList) void {
            // Popping from the front only touches waiters not woken yet.
            while (wakes.popFirst()) |node| {
                const futex = &Waiter.fromNode(node).futex;
                futex.store(1, .release);
                // The waiter may have returned already; only the address is used.
                io.futexWake(u32, &futex.raw, 1);
            }
        }
    };
}

// --- Tests ---

const testing = std.testing;

/// Hands out numbered items, and counts what it opened and closed.
const TestContext = struct {
    gpa: Allocator,
    next_id: std.atomic.Value(u32) = .init(1),
    opened: std.atomic.Value(u32) = .init(0),
    closed: std.atomic.Value(u32) = .init(0),
    /// Items open or being opened, and the most at once. Counted before
    /// opening and after closing, so it errs high.
    live: std.atomic.Value(u32) = .init(0),
    max_live: std.atomic.Value(u32) = .init(0),
    /// Open fails this many times.
    fail_opens: std.atomic.Value(u32) = .init(0),

    const Item = struct { id: u32 };

    fn open(ctx: *TestContext) error{ OutOfMemory, OpenFailed }!*Item {
        const live = ctx.live.fetchAdd(1, .monotonic) + 1;
        _ = ctx.max_live.fetchMax(live, .monotonic);
        errdefer _ = ctx.live.fetchSub(1, .monotonic);
        var fails = ctx.fail_opens.load(.monotonic);
        while (fails > 0) {
            fails = ctx.fail_opens.cmpxchgWeak(fails, fails - 1, .monotonic, .monotonic) orelse return error.OpenFailed;
        }
        const item = try ctx.gpa.create(Item);
        item.* = .{ .id = ctx.next_id.fetchAdd(1, .monotonic) };
        _ = ctx.opened.fetchAdd(1, .monotonic);
        return item;
    }

    fn close(ctx: *TestContext, item: *Item) void {
        _ = ctx.closed.fetchAdd(1, .monotonic);
        ctx.gpa.destroy(item);
        _ = ctx.live.fetchSub(1, .monotonic);
    }
};

fn testPool(ctx: *TestContext, options: Options) !ResourcePool(TestContext.Item, Ptr) {
    return .init(testing.allocator, testing.io, .{ .ctx = ctx }, options);
}

/// Forwards to a `TestContext` the test keeps.
const Ptr = struct {
    ctx: *TestContext,

    fn open(p: *Ptr) error{ OutOfMemory, OpenFailed }!*TestContext.Item {
        return p.ctx.open();
    }

    fn close(p: *Ptr, item: *TestContext.Item) void {
        p.ctx.close(item);
    }
};

/// Wait until `n` tasks wait in `acquire`.
fn waitForWaiters(pool: anytype, n: usize) !void {
    for (0..5000) |_| {
        if (pool.stats().waiting >= n) return;
        try testing.io.sleep(.fromMilliseconds(1), .awake);
    }
    return error.TestTimeout;
}

test "reuses the newest idle resource and keeps at most max_idle" {
    var ctx: TestContext = .{ .gpa = testing.allocator };
    var pool = try testPool(&ctx, .{ .max_size = 4, .max_idle = 2 });
    defer pool.deinit();

    const a = try pool.acquire();
    const b = try pool.acquire();
    const c = try pool.acquire();
    try testing.expectEqual(3, pool.stats().open);

    pool.release(a);
    pool.release(b);
    // No room for a third idle one, so it's closed.
    pool.release(c);
    try testing.expectEqual(Stats{ .open = 2, .idle = 2, .waiting = 0 }, pool.stats());
    try testing.expectEqual(1, ctx.closed.load(.monotonic));

    try testing.expectEqual(b, try pool.acquire());
    try testing.expectEqual(a, try pool.acquire());
    pool.release(a);
    pool.release(b);
}

test "discard frees the slot" {
    var ctx: TestContext = .{ .gpa = testing.allocator };
    var pool = try testPool(&ctx, .{ .max_size = 1 });
    defer pool.deinit();

    const a = try pool.acquire();
    pool.discard(a);
    try testing.expectEqual(Stats{ .open = 0, .idle = 0, .waiting = 0 }, pool.stats());
    const b = try pool.acquire();
    try testing.expectEqual(2, b.id);
    pool.release(b);
}

test "detach frees the slot without closing" {
    const io = testing.io;
    var ctx: TestContext = .{ .gpa = testing.allocator };
    var pool = try testPool(&ctx, .{ .max_size = 1, .acquire_timeout = null });
    defer pool.deinit();

    const S = struct {
        fn run(p: *ResourcePool(TestContext.Item, Ptr)) !u32 {
            const item = try p.acquire();
            defer p.release(item);
            return item.id;
        }
    };

    const a = try pool.acquire();
    var future = try io.concurrent(S.run, .{&pool});
    try waitForWaiters(&pool, 1);
    pool.detach(a);
    // The waiter opened a new one, and the detached one is still open.
    try testing.expectEqual(2, try future.await(io));
    try testing.expectEqual(0, ctx.closed.load(.monotonic));
    try testing.expectEqual(Stats{ .open = 1, .idle = 1, .waiting = 0 }, pool.stats());
    ctx.close(a);
}

test "a failed open frees the slot" {
    var ctx: TestContext = .{ .gpa = testing.allocator };
    var pool = try testPool(&ctx, .{ .max_size = 1 });
    defer pool.deinit();

    ctx.fail_opens.store(1, .monotonic);
    try testing.expectError(error.OpenFailed, pool.acquire());
    try testing.expectEqual(0, pool.stats().open);
    pool.release(try pool.acquire());
}

test "acquire times out when the pool is exhausted" {
    var ctx: TestContext = .{ .gpa = testing.allocator };
    var pool = try testPool(&ctx, .{ .max_size = 1, .acquire_timeout = .fromMilliseconds(20) });
    defer pool.deinit();

    const a = try pool.acquire();
    try testing.expectError(error.PoolTimeout, pool.acquire());
    try testing.expectEqual(Stats{ .open = 1, .idle = 0, .waiting = 0 }, pool.stats());
    pool.release(a);
    pool.release(try pool.acquire());
}

test "waiting tasks are served in order" {
    const io = testing.io;
    var ctx: TestContext = .{ .gpa = testing.allocator };
    var pool = try testPool(&ctx, .{ .max_size = 1, .acquire_timeout = null });
    defer pool.deinit();

    const Order = struct {
        mutex: Io.Mutex = .init,
        list: [3]u8 = undefined,
        len: usize = 0,

        fn run(o: *@This(), p: *ResourcePool(TestContext.Item, Ptr), id: u8) !void {
            const item = try p.acquire();
            o.mutex.lockUncancelable(testing.io);
            o.list[o.len] = id;
            o.len += 1;
            o.mutex.unlock(testing.io);
            p.release(item);
        }
    };
    var order: Order = .{};

    const held = try pool.acquire();
    var futures: [3]Io.Future(@typeInfo(@TypeOf(Order.run)).@"fn".return_type.?) = undefined;
    for (&futures, 0..) |*f, i| {
        f.* = try io.concurrent(Order.run, .{ &order, &pool, @as(u8, @intCast(i)) });
        // Each one is queued before the next one starts.
        try waitForWaiters(&pool, i + 1);
    }

    pool.release(held);
    for (&futures) |*f| try f.await(io);
    try testing.expectEqualSlices(u8, &.{ 0, 1, 2 }, &order.list);
    try testing.expectEqual(1, ctx.opened.load(.monotonic));
}

test "a discarded resource's slot goes to a waiting task" {
    const io = testing.io;
    var ctx: TestContext = .{ .gpa = testing.allocator };
    var pool = try testPool(&ctx, .{ .max_size = 1, .acquire_timeout = null });
    defer pool.deinit();

    const S = struct {
        fn run(p: *ResourcePool(TestContext.Item, Ptr)) !u32 {
            const item = try p.acquire();
            defer p.release(item);
            return item.id;
        }
    };

    const held = try pool.acquire();
    var future = try io.concurrent(S.run, .{&pool});
    try waitForWaiters(&pool, 1);
    pool.discard(held);
    // The waiter opened a new one.
    try testing.expectEqual(2, try future.await(io));
}

test "a waiter whose open fails passes the slot on" {
    const io = testing.io;
    var ctx: TestContext = .{ .gpa = testing.allocator };
    var pool = try testPool(&ctx, .{ .max_size = 1, .acquire_timeout = null });
    defer pool.deinit();

    const S = struct {
        fn run(p: *ResourcePool(TestContext.Item, Ptr)) !u32 {
            const item = try p.acquire();
            defer p.release(item);
            return item.id;
        }
    };

    const held = try pool.acquire();
    var first = try io.concurrent(S.run, .{&pool});
    try waitForWaiters(&pool, 1);
    var second = try io.concurrent(S.run, .{&pool});
    try waitForWaiters(&pool, 2);

    ctx.fail_opens.store(1, .monotonic);
    pool.discard(held);
    try testing.expectError(error.OpenFailed, first.await(io));
    try testing.expectEqual(2, try second.await(io));
}

test "a canceled waiter leaves the queue" {
    const io = testing.io;
    var ctx: TestContext = .{ .gpa = testing.allocator };
    var pool = try testPool(&ctx, .{ .max_size = 1, .acquire_timeout = null });
    defer pool.deinit();

    const S = struct {
        fn run(p: *ResourcePool(TestContext.Item, Ptr)) !void {
            p.release(try p.acquire());
        }
    };

    const held = try pool.acquire();
    var future = try io.concurrent(S.run, .{&pool});
    try waitForWaiters(&pool, 1);
    try testing.expectError(error.Canceled, future.cancel(io));
    try testing.expectEqual(Stats{ .open = 1, .idle = 0, .waiting = 0 }, pool.stats());
    pool.release(held);
    try testing.expectEqual(1, pool.stats().idle);
}

test "idle resources older than max_idle_time are closed" {
    const io = testing.io;
    var ctx: TestContext = .{ .gpa = testing.allocator };
    var pool = try testPool(&ctx, .{ .max_size = 4, .max_idle_time = .fromMilliseconds(20) });
    defer pool.deinit();

    const a = try pool.acquire();
    const b = try pool.acquire();
    pool.release(a);
    try io.sleep(.fromMilliseconds(40), .awake);

    // Releasing closes the oldest idle one, which is too old.
    pool.release(b);
    try testing.expectEqual(Stats{ .open = 1, .idle = 1, .waiting = 0 }, pool.stats());
    try testing.expectEqual(1, ctx.closed.load(.monotonic));

    // Acquiring when they are all too old closes them all, and opens a new
    // one in place of one of them.
    const c = try pool.acquire(); // b, still fresh
    const d = try pool.acquire(); // a new one
    pool.release(c);
    pool.release(d);
    try testing.expectEqual(2, pool.stats().idle);
    try io.sleep(.fromMilliseconds(40), .awake);
    const e = try pool.acquire();
    try testing.expectEqual(4, e.id);
    try testing.expectEqual(Stats{ .open = 1, .idle = 0, .waiting = 0 }, pool.stats());
    try testing.expectEqual(3, ctx.closed.load(.monotonic));
    pool.release(e);
}

test "many tasks never exceed max_size" {
    const io = testing.io;
    var ctx: TestContext = .{ .gpa = testing.allocator };
    var pool = try testPool(&ctx, .{ .max_size = 3, .max_idle = 2, .acquire_timeout = .fromMilliseconds(5) });
    defer pool.deinit();

    const S = struct {
        in_use: std.atomic.Value(usize) = .init(0),
        max_in_use: std.atomic.Value(usize) = .init(0),
        timeouts: std.atomic.Value(usize) = .init(0),

        fn run(s: *@This(), p: *ResourcePool(TestContext.Item, Ptr), seed: u64) !void {
            var prng: std.Random.DefaultPrng = .init(seed);
            const random = prng.random();
            for (0..200) |_| {
                const item = p.acquire() catch |err| switch (err) {
                    error.PoolTimeout => {
                        _ = s.timeouts.fetchAdd(1, .monotonic);
                        continue;
                    },
                    else => |e| return e,
                };
                const n = s.in_use.fetchAdd(1, .monotonic) + 1;
                _ = s.max_in_use.fetchMax(n, .monotonic);
                if (random.boolean()) try testing.io.sleep(.fromMicroseconds(random.uintLessThan(u32, 500)), .awake);
                _ = s.in_use.fetchSub(1, .monotonic);
                if (random.uintLessThan(u8, 10) == 0) p.discard(item) else p.release(item);
            }
        }
    };
    var state: S = .{};

    var futures: [8]Io.Future(@typeInfo(@TypeOf(S.run)).@"fn".return_type.?) = undefined;
    for (&futures, 0..) |*f, i| f.* = try io.concurrent(S.run, .{ &state, &pool, i });
    for (&futures) |*f| try f.await(io);

    try testing.expect(state.max_in_use.load(.monotonic) <= 3);
    try testing.expect(ctx.max_live.load(.monotonic) <= 3);
    const stats = pool.stats();
    try testing.expectEqual(0, stats.waiting);
    try testing.expectEqual(stats.idle, stats.open);
    try testing.expect(stats.idle <= 2);
    try testing.expectEqual(ctx.opened.load(.monotonic) - stats.open, ctx.closed.load(.monotonic));
}

test "grants racing with timeouts and cancelations keep the count" {
    const io = testing.io;
    var ctx: TestContext = .{ .gpa = testing.allocator };
    var pool = try testPool(&ctx, .{
        .max_size = 2,
        .max_idle = 1,
        .acquire_timeout = .fromMicroseconds(50),
        .max_idle_time = .fromMicroseconds(200),
    });
    defer pool.deinit();

    const S = struct {
        fn worker(p: *ResourcePool(TestContext.Item, Ptr), seed: u64) !void {
            var prng: std.Random.DefaultPrng = .init(seed);
            const random = prng.random();
            for (0..1000) |_| {
                if (random.uintLessThan(u8, 20) == 0) _ = p.context.ctx.fail_opens.fetchAdd(1, .monotonic);
                const item = p.acquire() catch |err| switch (err) {
                    error.PoolTimeout, error.OpenFailed => continue,
                    else => |e| return e,
                };
                if (random.boolean()) try testing.io.sleep(.fromMicroseconds(random.uintLessThan(u32, 100)), .awake);
                if (random.uintLessThan(u8, 10) == 0) p.discard(item) else p.release(item);
            }
        }

        /// Waits without a timeout of its own, until canceled.
        fn victim(p: *ResourcePool(TestContext.Item, Ptr)) !void {
            while (true) {
                // An uncontended acquire has no cancelation point.
                try testing.io.checkCancel();
                const item = p.acquire() catch |err| switch (err) {
                    error.PoolTimeout, error.OpenFailed => continue,
                    else => |e| return e,
                };
                p.release(item);
            }
        }
    };

    var workers: [4]Io.Future(@typeInfo(@TypeOf(S.worker)).@"fn".return_type.?) = undefined;
    for (&workers, 0..) |*f, i| f.* = try io.concurrent(S.worker, .{ &pool, i });

    var prng: std.Random.DefaultPrng = .init(0);
    for (0..100) |_| {
        var victim = try io.concurrent(S.victim, .{&pool});
        try io.sleep(.fromMicroseconds(prng.random().uintLessThan(u32, 300)), .awake);
        victim.cancel(io) catch |err| switch (err) {
            error.Canceled => {},
            else => |e| return e,
        };
    }
    for (&workers) |*f| try f.await(io);

    try testing.expect(ctx.max_live.load(.monotonic) <= 2);
    const stats = pool.stats();
    try testing.expectEqual(0, stats.waiting);
    try testing.expectEqual(stats.idle, stats.open);
    try testing.expectEqual(stats.open, ctx.live.load(.monotonic));
}
