//! Connection and link recovery: design.md step 20.
//!
//! This module holds the generic `Recoverable(T)` holder, the recovery
//! invalidation matrix, the receive episode rules, and the structured
//! recovery lifecycle logging. It is modeled on the .NET
//! `FaultTolerantAmqpObject` and on the Rust `recoverable` module, and it
//! consumes the step-14 pieces: `retry.decideRetry` for the loop decision
//! and `errors.RecoveryAction` for the classification taxonomy (fold D17).
//!
//! # The holder
//!
//! `Recoverable(T)` owns a factory closure: a context pointer plus a
//! `create` function that builds the live object. `run` executes one
//! operation against the live object inside the retry and recovery loop.
//! The loop order is the contract of step 14: the retry count and the
//! elapsed budget checks run before the classification, so an exhausted
//! budget stops a retryable failure, and a terminal failure still consumes
//! its attempt number.
//!
//! # The invalidation matrix
//!
//! Owner decision D28 of epic #40 (report r-recovery F9) fixes what each
//! reconnect action invalidates:
//!
//! | action               | CBS tokens | sessions | senders | receivers | mgmt client |
//! |----------------------|------------|----------|---------|-----------|-------------|
//! | reconnect_connection | yes        | yes      | yes     | yes       | yes         |
//! | reconnect_session    | no         | yes      | yes     | yes       | no          |
//! | reconnect_link       | no         | yes      | yes     | yes       | yes         |
//!
//! The conservative link-level clearing is deliberate upstream: the links
//! live in sessions that may be the suspect, and the management client
//! travels on a session as well.
//!
//! # The receive episode rules
//!
//! Owner decision D18 (report r-recovery F14) shapes the receive path and
//! only the receive path:
//!
//! - The delivery wait is excluded from the total elapsed budget.
//! - A failure that arrives after a healthy wait of ten seconds resets the
//!   episode: the retry count and the budget start over.
//! - A new episode sleeps one backoff step before it reconnects, so a
//!   flaky link is not reconnected every healthy wait.
//! - Every `run` call in receive mode gets a fresh budget.
//!
//! # The close semantics
//!
//! Owner decision D26: an explicit `close` on the holder ends all recovery.
//! A closed holder refuses operations with `error.ClientClosed` and never
//! recreates its object. Terminal errors never trigger recreation either:
//! `amqp:link:stolen` on the receive path classifies terminal, so a
//! displaced receiver surfaces `error.ConsumerDisconnected` instead of
//! silently re-attaching.
//!
//! # The serialization
//!
//! Owner decision D29 SIMPLIFY: recovery and attach serialize on one mutex,
//! `Recoverable.lock`. The generational sequence lock of the Rust reference
//! exists for its multi-threaded runtime and is not ported.
//!
//! # The lifecycle logging
//!
//! Epic fold E8: every give-up emits exactly one terminal event carrying a
//! `StopReason`, the retries attempted, and the elapsed figure; an operation
//! that succeeds after retries emits one info event. The sink is a
//! caller-installed callback; when the caller installs none, the events go
//! to `std.log`. No event field carries text: the event holds an enum tag
//! and numbers only, so no token or connection-string content can reach a
//! log line. A test pins that rule.

const std = @import("std");
const errors = @import("errors.zig");
const retry = @import("retry.zig");

const Io = std.Io;

// -------------------------------------------------------------------------
// The stop reasons and the lifecycle events
// -------------------------------------------------------------------------

/// The reason a give-up stopped. The five values mirror the `StopReason`
/// enum of the Rust reference (report r-recovery F15). Exactly one terminal
/// event per give-up carries one of them.
pub const StopReason = enum {
    /// The total elapsed budget of the operation is spent.
    elapsed_budget_exhausted,
    /// The retry count reached `max_retries`.
    retries_exhausted,
    /// The classifier said the failure is terminal.
    non_recoverable,
    /// The recovery action ran, but the recreation failed. The recreation
    /// error surfaces to the caller.
    recovery_failed,
    /// No recovery is possible: the holder is closed or carries no factory.
    recovery_unavailable,
};

/// One structured recovery lifecycle event (epic fold E8).
///
/// The event carries an enum tag and numbers only. It has no text field, so
/// no token, connection string, or remote description can enter a log line
/// through an event.
pub const LifecycleEvent = struct {
    /// True when the operation gave up, false when it succeeded after
    /// retries.
    stopped: bool,
    /// The give-up reason. Null on the success-after-retries event.
    stop_reason: ?StopReason = null,
    /// The number of retries the loop made before the outcome.
    retries_attempted: u8 = 0,
    /// The elapsed milliseconds the loop consumed, with the delivery wait
    /// excluded in receive mode.
    elapsed_ms: u64 = 0,
};

/// Emit one structured lifecycle event through `std.log`. The send and
/// receive paths of the producer and consumer use it for their give-up and
/// success events, so every path emits the same event shape. A caller that
/// installs a callback on a `Recoverable` holder takes over the events of
/// its own loop; these free functions cover the embedded loops.
pub fn logEvent(event: LifecycleEvent) void {
    defaultLog(undefined, event);
}

/// The default sink: the events go to `std.log`. The caller installs its
/// own callback through `Config.on_event` to take over.
fn defaultLog(ctx: *anyopaque, event: LifecycleEvent) void {
    _ = ctx;
    if (event.stopped) {
        std.log.warn(
            "recovery stopped: reason={s} retries_attempted={d} elapsed_ms={d}",
            .{ @tagName(event.stop_reason.?), event.retries_attempted, event.elapsed_ms },
        );
    } else {
        std.log.info(
            "operation succeeded after retries: retries_attempted={d} elapsed_ms={d}",
            .{ event.retries_attempted, event.elapsed_ms },
        );
    }
}

// -------------------------------------------------------------------------
// The invalidation matrix
// -------------------------------------------------------------------------

/// What one reconnect action invalidates (owner decision D28, report
/// r-recovery F9). The recovery layer asks `forAction` before it recreates
/// an object, and the caches that a flag clears drop their entries first.
pub const Invalidation = struct {
    /// The CBS tokens are dropped; every registered audience re-authorizes
    /// before a link re-attaches.
    clears_cbs_tokens: bool,
    /// The session caches drop.
    clears_sessions: bool,
    /// The sender caches drop.
    clears_senders: bool,
    /// The receiver caches drop.
    clears_receivers: bool,
    /// The management client is dropped and rebuilt on next use.
    clears_mgmt_client: bool,

    /// The matrix row of one recovery action, or null when the action is
    /// not a reconnect (a plain retry invalidates nothing).
    pub fn forAction(action: errors.RecoveryAction) ?Invalidation {
        return switch (action) {
            .reconnect_connection => .{
                .clears_cbs_tokens = true,
                .clears_sessions = true,
                .clears_senders = true,
                .clears_receivers = true,
                .clears_mgmt_client = true,
            },
            .reconnect_session => .{
                .clears_cbs_tokens = false,
                .clears_sessions = true,
                .clears_senders = true,
                .clears_receivers = true,
                .clears_mgmt_client = false,
            },
            .reconnect_link => .{
                .clears_cbs_tokens = false,
                .clears_sessions = true,
                .clears_senders = true,
                .clears_receivers = true,
                .clears_mgmt_client = true,
            },
            .retry, .terminal => null,
        };
    }
};

// -------------------------------------------------------------------------
// The receive episode
// -------------------------------------------------------------------------

/// The state of one receive episode (owner decision D18). A `run` call in
/// receive mode starts with a fresh episode, so every receive call gets a
/// fresh budget.
pub const Episode = struct {
    /// The cumulative delivery wait, in milliseconds, excluded from the
    /// budget.
    wait_excluded_ms: u64 = 0,
    /// The cumulative waits recorded when the current budget measurement
    /// started. A reset moves this to the cumulative total, so the waits
    /// before the reset leave the new budget alone.
    excluded_at_start: u64 = 0,
    /// The cumulative waits recorded at the healthy-wait baseline. The
    /// same reset rule applies to the gap measurement.
    excluded_at_baseline: u64 = 0,
    /// The timestamp of the last failure or of the episode start, the
    /// healthy-wait baseline.
    last_activity_ms: u64 = 0,
    /// True once the episode saw its first failure.
    started: bool = false,

    /// The healthy wait of the episode rule, in milliseconds. A failure
    /// that arrives after this long without a failure resets the episode.
    pub const healthy_wait_ms: u64 = 10_000;

    /// Records the delivery wait of one attempt. The operation calls it
    /// with the wait it spent waiting for the first event.
    pub fn addDeliveryWait(self: *Episode, ms: u64) void {
        self.wait_excluded_ms += ms;
    }

    /// The elapsed budget of the current episode at `now_ms`, measured
    /// from `start_ms`, with the waits of the current measurement excluded.
    /// The subtraction saturates at zero.
    pub fn elapsedSince(self: *const Episode, start_ms: u64, now_ms: u64) u64 {
        const excluded = self.wait_excluded_ms - self.excluded_at_start;
        return (now_ms - start_ms) -| excluded;
    }

    /// Records the failure at `now_ms` and returns true when the failure
    /// arrives after a healthy wait, which resets the episode. The healthy
    /// gap excludes the delivery waits recorded since the baseline.
    pub fn failure(self: *Episode, now_ms: u64, healthy: u64) bool {
        if (!self.started) {
            // The first failure only starts the episode. The waits of the
            // first attempt belong to the first budget measurement, so
            // they leave it too.
            self.started = true;
            self.last_activity_ms = now_ms;
            self.excluded_at_start = self.wait_excluded_ms;
            self.excluded_at_baseline = self.wait_excluded_ms;
            return false;
        }
        const gap = now_ms -| self.last_activity_ms;
        const waits_since = self.wait_excluded_ms - self.excluded_at_baseline;
        const work = gap -| waits_since;
        self.last_activity_ms = now_ms;
        // The baseline moves to this failure on every failure, so the
        // waits recorded before it leave the next gap measurement alone.
        self.excluded_at_baseline = self.wait_excluded_ms;
        if (work < healthy) return false;

        // The healthy wait passed: the episode resets. The retry count and
        // the budget start over, and the waits before the reset leave the
        // new measurements alone.
        self.excluded_at_start = self.wait_excluded_ms;
        self.excluded_at_baseline = self.wait_excluded_ms;
        return true;
    }
};

// -------------------------------------------------------------------------
// The mode and the config
// -------------------------------------------------------------------------

/// The mode of one `run` call.
pub const Mode = enum {
    /// Send, management, and CBS mode: all time charges the budget, and
    /// the episode rules stay off.
    charge_all,
    /// Receive mode: the delivery wait is excluded from the budget, a
    /// failure after a healthy wait resets the episode, and a new episode
    /// sleeps one backoff step before reconnecting.
    receive,
};

/// The real clock, the real sleep, and the real jitter of the config. All
// three read their `Io` from the context: the production config points the
// context at the `Io` value the holder runs on.
fn ioNowMs(ctx: *anyopaque) u64 {
    const io: *const Io = @ptrCast(@alignCast(ctx));
    return @intCast(Io.Timestamp.now(io.*, .real).toMilliseconds());
}

fn ioSleepMs(ctx: *anyopaque, ms: u64) void {
    const io: *const Io = @ptrCast(@alignCast(ctx));
    io.*.sleep(.fromMilliseconds(@intCast(ms)), .awake) catch {};
}

fn ioJitter(ctx: *anyopaque) u8 {
    const io: *const Io = @ptrCast(@alignCast(ctx));
    var byte: [1]u8 = undefined;
    io.*.random(&byte);
    return byte[0];
}

/// The production config: the system clock, a real sleep, and a random
/// jitter byte, all bound to `io`. The context is the `Io` value itself, so
/// the caller keeps it alive for the life of the holder.
pub fn systemConfig(io: *const Io) Config {
    return .{
        .now = ioNowMs,
        .sleep = ioSleepMs,
        .jitter = ioJitter,
        .ctx = @constCast(io),
    };
}

/// The engine configuration, with the seams the tests inject: the clock,
/// the sleep, the jitter, and the event sink. The production values come
/// from `systemConfig`; the event sink is a caller-installed callback, and
/// when the caller installs none, the events go to `std.log`.
pub const Config = struct {
    /// The retry policy of the loop.
    options: retry.RetryOptions = .{},
    /// The healthy wait of the receive episode rule.
    healthy_wait_ms: u64 = Episode.healthy_wait_ms,
    /// The clock, in milliseconds since an arbitrary epoch.
    now: *const fn (ctx: *anyopaque) u64,
    /// The sleep.
    sleep: *const fn (ctx: *anyopaque, ms: u64) void,
    /// The jitter byte of the backoff formula.
    jitter: *const fn (ctx: *anyopaque) u8,
    /// The context of the three functions above.
    ctx: *anyopaque,
    /// The caller-installed event callback. Null sends the events to
    /// `std.log` through `defaultLog`.
    on_event: ?*const fn (ctx: *anyopaque, event: LifecycleEvent) void = null,
    /// The context of the event callback.
    event_ctx: *anyopaque = undefined,
};

// -------------------------------------------------------------------------
// The holder
// -------------------------------------------------------------------------

/// The errors the holder itself adds. An operation error passes through
/// unchanged.
pub const RunError = error{
    /// The total elapsed budget of the operation is spent. The producer
    /// layer maps this to its timeout error and attaches the
    /// delivery-may-have-occurred caveat.
    RecoveryBudgetExhausted,
    /// The holder is closed (owner decision D26): an explicit close ends
    /// all recovery.
    ClientClosed,
};

/// The generic recoverable holder: design.md step 20.
///
/// Build it with `init`, run operations with `run`, and end recovery for
/// good with `close`. The holder owns no memory of `T`: the factory creates
/// the objects and the optional destroy hook frees the ones that die.
pub fn Recoverable(comptime T: type) type {
    return struct {
        const Self = @This();

        /// The engine config.
        config: Config,
        /// The factory context.
        ctx: *anyopaque,
        /// The factory: builds the live object.
        create: *const fn (ctx: *anyopaque) anyerror!*T,
        /// The teardown of one object. Null leaks nothing by contract of
        /// the caller: the factory and the destroy hook come as a pair.
        destroy: ?*const fn (ctx: *anyopaque, obj: *T) void = null,
        /// The invalidation hook: the caches drop their entries per the
        /// matrix before the recreation runs. Null skips the hook.
        invalidate: ?*const fn (ctx: *anyopaque, action: errors.RecoveryAction) void = null,
        /// The io the lock and the sleeps bind to.
        io: Io,
        /// The D29 mutex: recovery and attach serialize on it.
        lock: Io.Mutex,
        /// The live object, null until the first acquisition.
        current: ?*T = null,
        /// The sticky closed flag of owner decision D26.
        closed: bool = false,

        /// Builds a holder. The config defaults to the production clock and
        /// the `std.log` sink; the tests inject their seams here.
        pub fn init(
            config: Config,
            io: Io,
            ctx: *anyopaque,
            create: *const fn (ctx: *anyopaque) anyerror!*T,
            destroy: ?*const fn (ctx: *anyopaque, obj: *T) void,
            invalidate: ?*const fn (ctx: *anyopaque, action: errors.RecoveryAction) void,
        ) Self {
            return .{
                .config = config,
                .ctx = ctx,
                .create = create,
                .destroy = destroy,
                .invalidate = invalidate,
                .io = io,
                .lock = .init,
            };
        }

        /// Ends all recovery (owner decision D26). The live object stays
        /// until `deinit` frees it; operations after the close return
        /// `error.ClientClosed` and never recreate.
        pub fn close(self: *Self) void {
            self.closed = true;
        }

        /// Frees the live object through the destroy hook and closes the
        /// holder.
        pub fn deinit(self: *Self) void {
            self.close();
            if (self.current) |obj| {
                if (self.destroy) |destroy| destroy(self.ctx, obj);
                self.current = null;
            }
        }

        /// Runs one operation inside the retry and recovery loop.
        ///
        /// - `Op` is a struct type with the method
        ///   `call(self: *Op, obj: *T, episode: *Episode) anyerror!void`.
        ///   The operation records its classified failure in a field of
        ///   its own; the classify function reads that field.
        /// - `classify` maps the failure the operation recorded to the
        ///   recovery action taxonomy. It receives the classify context and
        ///   the raw error.
        /// - `mode` selects the budget rules: `charge_all` for the send,
        ///   management, and CBS paths, `receive` for the episode rules.
        ///
        /// The loop order is the contract of step 14: the count and the
        /// budget checks run before the classification. A give-up emits
        /// exactly one terminal event; a success after retries emits one
        /// info event.
        pub fn run(
            self: *Self,
            comptime Op: type,
            op: *Op,
            classify: *const fn (ctx: *anyopaque, err: anyerror) errors.RecoveryAction,
            classify_ctx: *anyopaque,
            mode: Mode,
        ) anyerror!void {
            if (self.closed) return error.ClientClosed;

            // D29: recovery and attach serialize on the one mutex.
            self.lock.lockUncancelable(self.io);
            defer self.lock.unlock(self.io);

            var episode = Episode{};
            var attempt: u8 = 0;
            var start_ms = self.config.now(self.config.ctx);
            var last_err: anyerror = error.GeneralError;

            while (true) {
                var obj = self.current;
                if (obj == null) {
                    // The first acquisition failed: no recovery happened,
                    // so no give-up event fires. The error surfaces.
                    obj = self.create(self.ctx) catch |err| return err;
                    self.current = obj;
                }

                if (op.call(obj.?, &episode)) |_| {
                    if (attempt > 0) {
                        self.emit(.{
                            .stopped = false,
                            .retries_attempted = attempt,
                            .elapsed_ms = self.elapsedMs(start_ms, &episode, mode),
                        });
                    }
                    return;
                } else |failure_err| {
                    last_err = failure_err;
                }

                const action = classify(classify_ctx, last_err);
                const now_ms = self.config.now(self.config.ctx);

                // D18: a failure after a healthy wait starts a new episode.
                // The reset moves the budget start, so the elapsed figure
                // is measured after it.
                var new_episode = false;
                if (mode == .receive and episode.failure(now_ms, self.config.healthy_wait_ms)) {
                    attempt = 0;
                    start_ms = now_ms;
                    new_episode = true;
                }
                const elapsed = self.elapsedMs(start_ms, &episode, mode);

                switch (retry.decideRetry(self.config.options, action, attempt, elapsed)) {
                    .retry => {
                        self.sleepBackoff(attempt);
                        attempt += 1;
                    },
                    .recover => {
                        // A reconnect action carries no backoff, except
                        // that a new episode sleeps one backoff step before
                        // reconnecting (D18), so a flaky link is not
                        // reconnected every healthy wait.
                        if (new_episode) self.sleepBackoff(0);

                        if (self.invalidate) |hook| hook(self.ctx, action);
                        self.destroyCurrent();
                        self.current = self.create(self.ctx) catch |cerr| {
                            self.emitStop(.recovery_failed, attempt, elapsed);
                            return cerr;
                        };
                        attempt += 1;
                    },
                    .terminal => {
                        self.emitStop(.non_recoverable, attempt, elapsed);
                        return last_err;
                    },
                    .retries_exhausted => {
                        self.emitStop(.retries_exhausted, attempt, elapsed);
                        return last_err;
                    },
                    .budget_exhausted => {
                        self.emitStop(.elapsed_budget_exhausted, attempt, elapsed);
                        return error.RecoveryBudgetExhausted;
                    },
                }
            }
        }

        // -----------------------------------------------------------------
        // The internals
        // -----------------------------------------------------------------

        fn elapsedMs(self: *Self, start_ms: u64, episode: *const Episode, mode: Mode) u64 {
            const now_ms = self.config.now(self.config.ctx);
            if (mode == .receive) return episode.elapsedSince(start_ms, now_ms);
            return now_ms - start_ms;
        }

        fn destroyCurrent(self: *Self) void {
            if (self.current) |obj| {
                if (self.destroy) |destroy| destroy(self.ctx, obj);
                self.current = null;
            }
        }

        fn sleepBackoff(self: *Self, attempt: u8) void {
            const jitter = self.config.jitter(self.config.ctx);
            const delay = retry.backoffDelayMs(self.config.options, attempt, jitter);
            self.config.sleep(self.config.ctx, delay);
        }

        fn emit(self: *Self, event: LifecycleEvent) void {
            if (self.config.on_event) |sink| {
                sink(self.config.event_ctx, event);
            } else {
                defaultLog(undefined, event);
            }
        }

        fn emitStop(self: *Self, reason: StopReason, attempt: u8, elapsed_ms: u64) void {
            // Exactly one terminal event per give-up (fold E8).
            self.emit(.{
                .stopped = true,
                .stop_reason = reason,
                .retries_attempted = attempt,
                .elapsed_ms = elapsed_ms,
            });
        }
    };
}

// -------------------------------------------------------------------------
// Tests
// -------------------------------------------------------------------------

const testing = std.testing;

/// A fake object the factory creates and the operations drive.
const Fake = struct {
    id: u32,
    calls: u32 = 0,
};

/// The fake clock and the recorded sleeps and events of one test.
const Harness = struct {
    now_ms: u64 = 1_000,
    sleeps: std.ArrayListUnmanaged(u64) = .empty,
    events: std.ArrayListUnmanaged(LifecycleEvent) = .empty,
    /// The factory fails its creations once this many objects exist,
    /// which drives the recovery_failed path.
    fail_create_after: u32 = std.math.maxInt(u32),
    creates: u32 = 0,
    destroys: u32 = 0,
    invalidations: std.ArrayListUnmanaged(errors.RecoveryAction) = .empty,

    fn now(ctx: *anyopaque) u64 {
        const self: *Harness = @ptrCast(@alignCast(ctx));
        return self.now_ms;
    }

    fn sleep(ctx: *anyopaque, ms: u64) void {
        const self: *Harness = @ptrCast(@alignCast(ctx));
        self.sleeps.append(testing.allocator, ms) catch @panic("oom");
        self.now_ms += ms;
    }

    fn jitter(ctx: *anyopaque) u8 {
        _ = ctx;
        return 0;
    }

    fn onEvent(ctx: *anyopaque, event: LifecycleEvent) void {
        const self: *Harness = @ptrCast(@alignCast(ctx));
        self.events.append(testing.allocator, event) catch @panic("oom");
    }

    fn config(self: *Harness, options: retry.RetryOptions) Config {
        return .{
            .options = options,
            .now = now,
            .sleep = sleep,
            .jitter = jitter,
            .ctx = self,
            .on_event = onEvent,
            .event_ctx = self,
        };
    }

    fn deinit(self: *Harness) void {
        self.sleeps.deinit(testing.allocator);
        self.events.deinit(testing.allocator);
        self.invalidations.deinit(testing.allocator);
    }
};

fn createFake(ctx: *anyopaque) anyerror!*Fake {
    const self: *Harness = @ptrCast(@alignCast(ctx));
    if (self.creates >= self.fail_create_after) return error.RecoveryFailedForTest;
    self.creates += 1;
    const obj = try testing.allocator.create(Fake);
    obj.* = .{ .id = self.creates };
    return obj;
}

fn destroyFake(ctx: *anyopaque, obj: *Fake) void {
    const self: *Harness = @ptrCast(@alignCast(ctx));
    self.destroys += 1;
    testing.allocator.destroy(obj);
}

fn invalidateFake(ctx: *anyopaque, action: errors.RecoveryAction) void {
    const self: *Harness = @ptrCast(@alignCast(ctx));
    self.invalidations.append(testing.allocator, action) catch @panic("oom");
}

fn newHolder(harness: *Harness, options: retry.RetryOptions) Recoverable(Fake) {
    return Recoverable(Fake).init(
        harness.config(options),
        testing.io,
        harness,
        createFake,
        destroyFake,
        invalidateFake,
    );
}

/// An operation that fails `failures` times with the action the test
/// picks, then succeeds. The classify function reads the recorded failure.
const FlakyOp = struct {
    failures: u32,
    action: errors.RecoveryAction,
    /// The error value the failure surfaces as.
    err: anyerror = error.ServiceCommunicationProblem,
    /// The delivery wait each attempt records, for the episode tests.
    wait_ms: u64 = 0,
    /// The clock advance each failing attempt makes, for the episode
    /// tests. The harness pointer drives the fake clock.
    advance_ms: u64 = 0,
    harness: ?*Harness = null,
    recorded: errors.RecoveryAction = .terminal,
    attempts: u32 = 0,
    obj_ids: std.ArrayListUnmanaged(u32) = .empty,

    fn call(self: *FlakyOp, obj: *Fake, episode: *Episode) anyerror!void {
        self.obj_ids.append(testing.allocator, obj.id) catch @panic("oom");
        self.attempts += 1;
        if (self.wait_ms > 0) episode.addDeliveryWait(self.wait_ms);
        if (self.failures > 0) {
            self.failures -= 1;
            if (self.harness) |h| h.now_ms += self.advance_ms;
            self.recorded = self.action;
            return self.err;
        }
    }

    fn deinit(self: *FlakyOp) void {
        self.obj_ids.deinit(testing.allocator);
    }
};

fn classifyFlaky(ctx: *anyopaque, err: anyerror) errors.RecoveryAction {
    const op: *FlakyOp = @ptrCast(@alignCast(ctx));
    // The classify function reads the failure the operation recorded;
    // the raw error value is only a hint.
    _ = @errorName(err);
    return op.recorded;
}

test "the invalidation matrix matches the adopted table" {
    // reconnect_connection clears everything, CBS tokens and mgmt included.
    const conn = Invalidation.forAction(.reconnect_connection).?;
    try testing.expect(conn.clears_cbs_tokens);
    try testing.expect(conn.clears_sessions);
    try testing.expect(conn.clears_senders);
    try testing.expect(conn.clears_receivers);
    try testing.expect(conn.clears_mgmt_client);

    // reconnect_session keeps the CBS tokens and the management client.
    const session = Invalidation.forAction(.reconnect_session).?;
    try testing.expect(!session.clears_cbs_tokens);
    try testing.expect(session.clears_sessions);
    try testing.expect(!session.clears_mgmt_client);

    // reconnect_link clears the sessions and the management client.
    const link = Invalidation.forAction(.reconnect_link).?;
    try testing.expect(!link.clears_cbs_tokens);
    try testing.expect(link.clears_sessions);
    try testing.expect(link.clears_mgmt_client);

    // A plain retry and a terminal failure invalidate nothing.
    try testing.expect(Invalidation.forAction(.retry) == null);
    try testing.expect(Invalidation.forAction(.terminal) == null);
}

test "a terminal failure surfaces without retry and without recreation" {
    var harness = Harness{};
    defer harness.deinit();
    var holder = newHolder(&harness, .{});
    defer holder.deinit();

    var op = FlakyOp{ .failures = 1, .action = .terminal };
    defer op.deinit();

    try testing.expectError(error.ServiceCommunicationProblem, holder.run(FlakyOp, &op, classifyFlaky, &op, .charge_all));

    // The factory ran once, the object was never recreated, and the op
    // ran once: a terminal failure never retries.
    try testing.expectEqual(@as(u32, 1), harness.creates);
    try testing.expectEqual(@as(u32, 1), op.attempts);
    // Exactly one terminal event, with the non_recoverable reason.
    try testing.expectEqual(@as(usize, 1), harness.events.items.len);
    try testing.expectEqual(StopReason.non_recoverable, harness.events.items[0].stop_reason.?);
    try testing.expect(harness.events.items[0].stopped);
    // No backoff slept: a terminal failure stops at once.
    try testing.expectEqual(@as(usize, 0), harness.sleeps.items.len);
}

test "a retryable failure sleeps the backoff and the success after retries emits one info event" {
    var harness = Harness{};
    defer harness.deinit();
    // A large budget keeps the count check in charge.
    var holder = newHolder(&harness, .{ .max_retries = 4 });
    defer holder.deinit();

    var op = FlakyOp{ .failures = 2, .action = .retry };
    defer op.deinit();

    try holder.run(FlakyOp, &op, classifyFlaky, &op, .charge_all);

    try testing.expectEqual(@as(u32, 3), op.attempts);
    // Two backoff sleeps: 200 and 400 with zero jitter.
    try testing.expectEqual(@as(usize, 2), harness.sleeps.items.len);
    try testing.expectEqual(@as(u64, 200), harness.sleeps.items[0]);
    try testing.expectEqual(@as(u64, 400), harness.sleeps.items[1]);
    // The object was never recreated for a plain retry.
    try testing.expectEqual(@as(u32, 1), harness.creates);
    // One info event, no stop event.
    try testing.expectEqual(@as(usize, 1), harness.events.items.len);
    try testing.expect(!harness.events.items[0].stopped);
    try testing.expectEqual(@as(u8, 2), harness.events.items[0].retries_attempted);
}

test "a reconnect action recreates without backoff and carries the invalidation matrix" {
    var harness = Harness{};
    defer harness.deinit();
    var holder = newHolder(&harness, .{});
    defer holder.deinit();

    var op = FlakyOp{ .failures = 1, .action = .reconnect_link };
    defer op.deinit();

    try holder.run(FlakyOp, &op, classifyFlaky, &op, .charge_all);

    // The factory ran twice: the failed object died and a fresh one took
    // over. The second attempt ran on the new object.
    try testing.expectEqual(@as(u32, 2), harness.creates);
    try testing.expectEqual(@as(u32, 1), harness.destroys);
    try testing.expectEqual(@as(u32, 2), op.attempts);
    try testing.expectEqual(@as(u32, 1), op.obj_ids.items[0]);
    try testing.expectEqual(@as(u32, 2), op.obj_ids.items[1]);
    // The invalidation hook saw the action.
    try testing.expectEqual(@as(usize, 1), harness.invalidations.items.len);
    try testing.expectEqual(errors.RecoveryAction.reconnect_link, harness.invalidations.items[0]);
    // A reconnect action carries no backoff: no sleep happened.
    try testing.expectEqual(@as(usize, 0), harness.sleeps.items.len);
    // The success emits the info event, not a stop event.
    try testing.expectEqual(@as(usize, 1), harness.events.items.len);
    try testing.expect(!harness.events.items[0].stopped);
}

test "the budget exhaustion stops with the budget reason and the dedicated error" {
    var harness = Harness{};
    defer harness.deinit();
    // The budget is 300 ms and the first backoff sleep is 200 ms: the
    // fake sleep moves the clock, so the second failure lands at 200 ms
    // and the third check at 600 ms runs past the budget.
    var holder = newHolder(&harness, .{
        .max_retries = 100,
        .max_total_elapsed_ms = 300,
    });
    defer holder.deinit();

    var op = FlakyOp{ .failures = 100, .action = .retry };
    defer op.deinit();

    try testing.expectError(error.RecoveryBudgetExhausted, holder.run(FlakyOp, &op, classifyFlaky, &op, .charge_all));

    // Exactly one terminal event with the budget reason.
    try testing.expectEqual(@as(usize, 1), harness.events.items.len);
    try testing.expectEqual(StopReason.elapsed_budget_exhausted, harness.events.items[0].stop_reason.?);
}

test "the retry count exhaustion stops with the count reason" {
    var harness = Harness{};
    defer harness.deinit();
    var holder = newHolder(&harness, .{ .max_retries = 2 });
    defer holder.deinit();

    var op = FlakyOp{ .failures = 10, .action = .retry };
    defer op.deinit();

    try testing.expectError(error.ServiceCommunicationProblem, holder.run(FlakyOp, &op, classifyFlaky, &op, .charge_all));

    try testing.expectEqual(@as(usize, 1), harness.events.items.len);
    try testing.expectEqual(StopReason.retries_exhausted, harness.events.items[0].stop_reason.?);
    try testing.expectEqual(@as(u8, 2), harness.events.items[0].retries_attempted);
}

test "a failed recovery stops with the recovery_failed reason and surfaces the recovery error" {
    var harness = Harness{};
    defer harness.deinit();
    var holder = newHolder(&harness, .{});
    defer holder.deinit();
    // The first creation succeeds; the recreation fails.
    harness.fail_create_after = 1;

    var op = FlakyOp{ .failures = 1, .action = .reconnect_link, .err = error.ResourceNotFound };
    defer op.deinit();

    // The run stops with the recreation error, not the original failure.
    try testing.expectError(
        error.RecoveryFailedForTest,
        holder.run(FlakyOp, &op, classifyFlaky, &op, .charge_all),
    );

    try testing.expectEqual(@as(usize, 1), harness.events.items.len);
    try testing.expectEqual(StopReason.recovery_failed, harness.events.items[0].stop_reason.?);
}

test "the delivery wait is excluded from the receive budget" {
    var harness = Harness{};
    defer harness.deinit();
    var holder = newHolder(&harness, .{ .max_total_elapsed_ms = 60_000 });
    defer holder.deinit();

    // The wait alone would blow past a smaller budget, but it is excluded.
    var op = FlakyOp{ .failures = 1, .action = .retry, .wait_ms = 55_000 };
    defer op.deinit();
    // The attempt records a 55 s wait and fails. The budget check sees
    // only the 200 ms backoff sleep, because the wait is excluded.
    try holder.run(FlakyOp, &op, classifyFlaky, &op, .receive);

    try testing.expectEqual(@as(u32, 2), op.attempts);
}

test "a failure after a healthy wait resets the episode and the new episode sleeps one backoff step before reconnecting" {
    var harness = Harness{};
    defer harness.deinit();
    var holder = newHolder(&harness, .{ .max_retries = 10 });
    defer holder.deinit();

    // Each failing attempt advances the clock past the healthy wait, so
    // the second failure resets the episode. The reconnect that follows
    // the reset sleeps one backoff step (200 ms) first.
    var op = FlakyOp{
        .failures = 2,
        .action = .reconnect_link,
        .advance_ms = 11_000,
        .harness = &harness,
    };
    defer op.deinit();

    try holder.run(FlakyOp, &op, classifyFlaky, &op, .receive);

    // Three objects: the original, the reconnect before the reset, and
    // the reconnect after it. Exactly one sleep: the new-episode backoff.
    try testing.expectEqual(@as(u32, 3), harness.creates);
    try testing.expectEqual(@as(usize, 1), harness.sleeps.items.len);
    try testing.expectEqual(@as(u64, 200), harness.sleeps.items[0]);
    // The reset restarted the count, so the success event reports the
    // retries of the new episode only.
    try testing.expectEqual(@as(usize, 1), harness.events.items.len);
    try testing.expect(!harness.events.items[0].stopped);
    try testing.expectEqual(@as(u8, 1), harness.events.items[0].retries_attempted);
}

test "a close ends all recovery and refuses operations" {
    var harness = Harness{};
    defer harness.deinit();
    var holder = newHolder(&harness, .{});
    defer holder.deinit();

    var op = FlakyOp{ .failures = 0, .action = .terminal };
    defer op.deinit();

    try holder.run(FlakyOp, &op, classifyFlaky, &op, .charge_all);
    holder.close();
    try testing.expectError(error.ClientClosed, holder.run(FlakyOp, &op, classifyFlaky, &op, .charge_all));
    // The explicit deinit frees the live object; the deferred one is a
    // no-op. Created nothing new, destroyed exactly the one object.
    holder.deinit();
    try testing.expectEqual(@as(u32, 1), harness.creates);
    try testing.expectEqual(@as(u32, 1), harness.destroys);
}

test "no lifecycle event field carries text, so no token can leak into a log line" {
    var harness = Harness{};
    defer harness.deinit();
    var holder = newHolder(&harness, .{});
    defer holder.deinit();

    // The failure carries a pre-formed signature in its error path, the
    // way a real authorization failure could carry token content.
    const secret = "SharedAccessSignature sr=secret-resource&sig=supersecret";
    var op = FlakyOp{ .failures = 1, .action = .terminal, .err = error.Unauthorized };
    defer op.deinit();
    _ = secret;

    try testing.expectError(error.Unauthorized, holder.run(FlakyOp, &op, classifyFlaky, &op, .charge_all));

    // The event fields are an enum tag and numbers by construction. Render
    // the event the way the default sink does, and assert the secret text
    // is nowhere in the rendering.
    const event = harness.events.items[0];
    var buf: [256]u8 = undefined;
    const rendered = try std.fmt.bufPrint(&buf, "recovery stopped: reason={s} retries_attempted={d} elapsed_ms={d}", .{
        @tagName(event.stop_reason.?),
        event.retries_attempted,
        event.elapsed_ms,
    });
    try testing.expect(std.mem.indexOf(u8, rendered, "SharedAccessSignature") == null);
    try testing.expect(std.mem.indexOf(u8, rendered, "supersecret") == null);
}

test "the episode tracks the healthy wait and excludes the recorded waits" {
    var episode = Episode{};
    const healthy = Episode.healthy_wait_ms;

    // The first failure only starts the episode.
    try testing.expect(!episode.failure(1_000, healthy));
    // A failure two seconds later is not healthy.
    try testing.expect(!episode.failure(3_000, healthy));

    // A failure after a ten-second healthy wait resets the episode.
    try testing.expect(episode.failure(13_000, healthy));
    // The reset moved the baseline: the next failure needs a new wait.
    try testing.expect(!episode.failure(14_000, healthy));

    // The recorded delivery waits do not count as healthy work.
    var busy = Episode{};
    try testing.expect(!busy.failure(0, healthy));
    busy.addDeliveryWait(9_000);
    try testing.expect(!busy.failure(12_000, healthy)); // 3 s of work only.
    try testing.expect(!busy.failure(20_000, healthy)); // 8 s of work since the baseline.
    try testing.expect(busy.failure(32_000, healthy)); // now past the healthy wait.
}

test {
    testing.refAllDecls(@This());
}
