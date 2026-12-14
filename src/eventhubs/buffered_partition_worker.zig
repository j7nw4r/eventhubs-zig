//! The partition worker of the buffered producer client.
//!
//! One worker owns one partition. The worker is the only reader of the
//! partition queue, so the events keep the order that the caller enqueued
//! them, and only one send is active for the partition at a time. The worker
//! groups the events of its queue into batches with the sizing core of step
//! 15, sends each batch through the send client seam, and reports exactly one
//! outcome per batch through the delivery handlers: the success handler when
//! the service accepted the batch, and the mandatory failure handler when the
//! send failed after the retry policy settled, or when the event itself could
//! not join a batch.
//!
//! The max-wait timer of the reference client arms when the active batch
//! turns non-empty and sends the partial batch when it expires. Zig has no
//! `select` over a queue wait and a sleep future, so the timer runs as a
//! short-lived task that posts a generation-stamped timeout command into the
//! same queue: the worker loop stays a single `getOne`, and a stale timeout
//! from a superseded batch is ignored by its generation.
//!
//! Reference port: the Rust SDK's `src/producer/buffered/worker.rs` at commit
//! 80da5a3c,
//! https://github.com/Azure/azure-sdk-for-rust/blob/80da5a3c/sdk/eventhubs/azure_messaging_eventhubs/src/producer/buffered/worker.rs

const std = @import("std");
const errors = @import("errors.zig");
const event_data = @import("event_data.zig");

const Allocator = std.mem.Allocator;
const Io = std.Io;

/// Reports that the service accepted a batch of events.
///
/// The client passes this to the handler that `Options.on_batch_succeeded`
/// registers. The slices borrow from the client: they stay valid for the
/// duration of the handler call only.
pub const SendBatchSucceededContext = struct {
    /// The id of the partition that received the events.
    partition_id: []const u8,
    /// The events in the batch, in the order that the caller enqueued them.
    events: []const event_data.EventData,
};

/// Reports that the service did not durably accept a batch of events.
///
/// The client passes this to the handler that `Options.on_batch_failed`
/// registers. The client reports a failure only after the retry policy is
/// exhausted, or when the error is not retryable.
///
/// A failure does not always mean that the batch never reached the service.
/// A `Modified` or `Released` outcome settles the transfer without a durable
/// accept, and neither outcome proves whether the service stored the events.
///
/// The client does not enqueue the events again. Re-enqueueing can change the
/// order of events, and it can store an event two times. The events are in
/// this context, so the application decides what to do with them.
pub const SendBatchFailedContext = struct {
    /// The id of the partition that the client tried to send to.
    partition_id: []const u8,
    /// The events in the batch, in the order that the caller enqueued them.
    events: []const event_data.EventData,
    /// The error that stopped the batch. An oversized event carries
    /// `error.MessageSizeExceeded`; a send failure carries the terminal
    /// error of the send path.
    err: anyerror,
};

/// The handlers that a partition worker reports outcomes to.
///
/// The failure handler is mandatory: a failed batch that nobody hears about
/// would silently drop events. The success handler is optional. Both run on
/// the worker task, one batch at a time, and the capacity of the partition is
/// already back before a handler runs, so a handler can enqueue to the same
/// partition.
pub const DeliveryHandlers = struct {
    /// The handler for accepted batches, or null when the caller installed
    /// none.
    succeeded: ?*const fn (ctx: *anyopaque, context: SendBatchSucceededContext) void = null,
    /// The handler for failed batches. Required.
    failed: *const fn (ctx: *anyopaque, context: SendBatchFailedContext) void,
    /// The context of the two handlers. The client passes it through from
    /// `Options.handler_ctx`.
    ctx: *anyopaque,
};

// -------------------------------------------------------------------------
// The command queue
// -------------------------------------------------------------------------

/// A message that the client sends to a partition worker.
pub const Command = union(enum) {
    /// One event to add to the active batch. The event slices borrow from
    /// the caller, which keeps them alive until the event reaches a terminal
    /// outcome.
    event: event_data.EventData,
    /// A flush barrier. The worker sends the active batch, then completes the
    /// barrier. The position of this command in the queue is the barrier: the
    /// worker processes every command in front of it first, and no command
    /// behind it can delay it. An abandon cancels the barrier instead of
    /// completing it.
    flush: *FlushBarrier,
    /// The max-wait timer expired. The generation names the batch the timer
    /// armed for; the worker ignores a timeout whose generation is stale.
    timeout: struct { generation: u64 },
};

/// The errors of one queue put.
pub const PutError = error{Closed} || Allocator.Error;

/// The errors of one queue get.
pub const GetError = error{Closed} || error{Canceled};

/// The unbounded command queue between the client and one partition worker.
///
/// The queue is unbounded: the capacity semaphore of the client, not the
/// queue, is the backpressure of the buffer. `close` ends the queue: puts
/// fail at once, and the worker drains the elements that are left before it
/// sees `error.Closed`. The queue never blocks a put, so an enqueue never
/// waits on the worker.
pub const CommandQueue = struct {
    gpa: Allocator,
    mutex: Io.Mutex = .init,
    not_empty: Io.Condition = .init,
    closed: bool = false,
    items: std.ArrayListUnmanaged(Command) = .empty,
    /// The index of the next command to receive. The list clears when the
    /// queue drains, so a get is amortized O(1) and the memory settles at
    /// the burst peak.
    head: usize = 0,

    /// Builds an empty open queue over `gpa`.
    pub fn init(gpa: Allocator) CommandQueue {
        return .{ .gpa = gpa };
    }

    /// Frees the queued commands that the queue still holds. The mutex and
    /// the condition are inline and free nothing.
    pub fn deinit(self: *CommandQueue, gpa: Allocator) void {
        self.items.deinit(gpa);
    }

    /// Appends one command. Fails with `error.Closed` when the queue is
    /// closed, and with an allocation error otherwise. The call never waits:
    /// the queue is unbounded.
    pub fn putOne(self: *CommandQueue, io: Io, command: Command) PutError!void {
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        if (self.closed) return error.Closed;
        try self.items.append(self.gpa, command);
        self.not_empty.signal(io);
    }

    /// Receives one command, waiting while the queue is empty and open.
    /// Returns `error.Closed` when the queue is closed and drained, and
    /// `error.Canceled` when the worker task carries a cancelation request.
    pub fn getOne(self: *CommandQueue, io: Io) GetError!Command {
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        while (self.items.items.len == self.head and !self.closed) {
            self.not_empty.wait(io, &self.mutex) catch |err| switch (err) {
                error.Canceled => return error.Canceled,
            };
        }
        if (self.items.items.len == self.head) return error.Closed;
        return self.take();
    }

    /// Same as `getOne`, except it does not introduce a cancelation point.
    /// The discard path of an abandoned worker uses it.
    pub fn getOneUncancelable(self: *CommandQueue, io: Io) error{Closed}!Command {
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        while (self.items.items.len == self.head) {
            if (self.closed) return error.Closed;
            self.not_empty.waitUncancelable(io, &self.mutex);
        }
        return self.take();
    }

    /// Takes the command at the head. The caller holds the mutex.
    ///
    /// The consumed prefix is reclaimed when the queue drains and, once more
    /// than half the array is consumed, by compacting the live tail to the
    /// front. Without the compaction a queue that never fully drains, a
    /// sustained backlog, would grow the array with the lifetime throughput.
    /// The compaction is amortized O(1): it moves at most half the array and
    /// runs once every half-array of takes.
    fn take(self: *CommandQueue) Command {
        const command = self.items.items[self.head];
        self.head += 1;
        if (self.head == self.items.items.len) {
            self.items.clearRetainingCapacity();
            self.head = 0;
        } else if (self.head * 2 >= self.items.items.len) {
            const remaining = self.items.items.len - self.head;
            std.mem.copyForwards(
                Command,
                self.items.items[0..remaining],
                self.items.items[self.head..self.items.items.len],
            );
            self.items.items = self.items.items[0..remaining];
            self.head = 0;
        }
        return command;
    }

    /// Closes the queue: puts fail at once, and the elements that are left
    /// are retrieved before `error.Closed`. Wakes every waiting get.
    pub fn close(self: *CommandQueue, io: Io) void {
        self.mutex.lockUncancelable(io);
        self.closed = true;
        self.mutex.unlock(io);
        self.not_empty.broadcast(io);
    }

    /// Returns true when the queue is closed.
    pub fn isClosed(self: *CommandQueue, io: Io) bool {
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        return self.closed;
    }
};

// -------------------------------------------------------------------------
// The capacity semaphore
// -------------------------------------------------------------------------

/// The counting semaphore of one partition buffer.
///
/// One permit stands for one event that the client accepted but has not
/// finished. A permit returns once the event reaches a terminal outcome. An
/// enqueue that finds no permit waits, so the buffer never grows without a
/// bound. The `closing` flag fails every waiting acquire, which is how a
/// close releases the enqueues that wait for space.
pub const Capacity = struct {
    mutex: Io.Mutex = .init,
    cond: Io.Condition = .init,
    permits: usize,
    closing: bool = false,

    /// Builds a semaphore over `permits` permits. The caller must supply at
    /// least one permit.
    pub fn init(permits: usize) Capacity {
        std.debug.assert(permits > 0);
        return .{ .permits = permits };
    }

    /// Takes one permit, waiting while the buffer is full. Fails with
    /// `error.ClientClosed` when the semaphore is closing and no permit is
    /// free. The wait does not introduce a cancelation point: a close always
    /// resolves it.
    pub fn acquire(self: *Capacity, io: Io) error{ClientClosed}!void {
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        while (self.permits == 0 and !self.closing) {
            self.cond.waitUncancelable(io, &self.mutex);
        }
        if (self.permits == 0) return error.ClientClosed;
        self.permits -= 1;
    }

    /// Returns `count` permits and wakes the waiters.
    pub fn release(self: *Capacity, io: Io, count: usize) void {
        if (count == 0) return;
        self.mutex.lockUncancelable(io);
        self.permits += count;
        self.mutex.unlock(io);
        self.cond.broadcast(io);
    }

    /// Marks the semaphore closing: every waiting acquire fails, and a later
    /// acquire fails while no permit is free.
    pub fn close(self: *Capacity, io: Io) void {
        self.mutex.lockUncancelable(io);
        self.closing = true;
        self.mutex.unlock(io);
        self.cond.broadcast(io);
    }
};

// -------------------------------------------------------------------------
// The flush barrier
// -------------------------------------------------------------------------

/// One flush barrier of the `flush` call.
///
/// The flush caller creates the barrier, puts it into every partition queue,
/// and waits for every barrier. The worker completes the barrier after it
/// sends the batch that stands in front of it, or cancels it when the client
/// abandons its events. Complete and cancel are the worker's last access to
/// the barrier; the flush caller frees it after the wait returns.
pub const FlushBarrier = struct {
    mutex: Io.Mutex = .init,
    cond: Io.Condition = .init,
    state: State = .pending,

    /// The state of one barrier.
    pub const State = enum {
        /// The worker has not reached the barrier yet.
        pending,
        /// The worker sent the batch in front of the barrier.
        completed,
        /// The client abandoned the events; the barrier cannot report
        /// success.
        cancelled,
    };

    /// The errors of the wait.
    pub const WaitError = error{ClientClosed};

    /// Marks the barrier complete. The caller must not touch the barrier
    /// after this call returns. The broadcast runs under the mutex: the
    /// woken waiter re-acquires the mutex before it can observe the state and
    /// let the flush caller free the barrier, so the notification finishes
    /// before the barrier memory can be released.
    pub fn complete(self: *FlushBarrier, io: Io) void {
        self.mutex.lockUncancelable(io);
        self.state = .completed;
        self.cond.broadcast(io);
        self.mutex.unlock(io);
    }

    /// Cancels the barrier. The caller must not touch the barrier after this
    /// call returns. The broadcast runs under the mutex, for the reason at
    /// `complete`.
    pub fn cancel(self: *FlushBarrier, io: Io) void {
        self.mutex.lockUncancelable(io);
        self.state = .cancelled;
        self.cond.broadcast(io);
        self.mutex.unlock(io);
    }

    /// Waits for the barrier to complete or cancel. The wait does not
    /// introduce a cancelation point: the worker lifecycle always resolves
    /// it. Fails with `error.ClientClosed` when the barrier was cancelled.
    pub fn wait(self: *FlushBarrier, io: Io) WaitError!void {
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        while (self.state == .pending) {
            self.cond.waitUncancelable(io, &self.mutex);
        }
        if (self.state == .cancelled) return error.ClientClosed;
    }
};

// -------------------------------------------------------------------------
// The max-wait timer
// -------------------------------------------------------------------------

/// The context of one timer task. The task frees it on every exit.
const TimerContext = struct {
    gpa: Allocator,
    io: Io,
    queue: *CommandQueue,
    max_wait: Io.Duration,
    generation: u64,
};

/// The body of one timer task: sleep the max-wait time, then post the
/// timeout command. A cancelation or a closed queue ends the task without a
/// post. The task frees its own context, so the worker only joins the future.
fn timerRun(ctx: *TimerContext) void {
    ctx.io.sleep(ctx.max_wait, .awake) catch {
        ctx.gpa.destroy(ctx);
        return;
    };
    // Deliver the timeout. A closed queue ends the task: the worker drains
    // the batch on shutdown, so the trigger is no longer needed. A transient
    // allocation failure is retried, so the partial batch is not stranded
    // without its flush trigger; a cancelation ends the retry as well.
    while (true) {
        ctx.queue.putOne(ctx.io, .{ .timeout = .{ .generation = ctx.generation } }) catch |err| switch (err) {
            error.Closed => break,
            error.OutOfMemory => {
                ctx.io.sleep(.fromMilliseconds(1), .awake) catch break;
                continue;
            },
        };
        break;
    }
    ctx.gpa.destroy(ctx);
}

/// One armed timer: the task future and the generation it armed for.
const TimerSlot = struct {
    future: Io.Future(void),
    generation: u64,
};

// -------------------------------------------------------------------------
// The worker
// -------------------------------------------------------------------------

/// Publishes the events of one partition.
///
/// The worker is generic over the send client seam and the batch type, so
/// the production path runs over the `ProducerClient` of design.md step 18
/// and the tests run over a mock with scripted outcomes. The seam protocol is
/// three methods:
///
/// * `createPartitionBatch(partition_id)`: builds an empty, sized batch for
///   the partition, attaching the sender of the partition path. The batch
///   type supplies `tryAdd`, `isEmpty`, and `deinit`.
/// * `sendBatch(partition_id, batch)`: sends the batch and returns. An error
///   is terminal: the retry policy already ran, or the error is not
///   retryable.
///
/// The worker owns the batch: it creates it on the first event and frees it
/// when it stops. The batch is reusable after a send, which resets it.
pub fn PartitionWorker(comptime SendClient: type, comptime Batch: type) type {
    return struct {
        const Self = @This();

        /// The id of the partition. Borrowed from the partition list of the
        /// client.
        partition_id: []const u8,
        /// The send client seam.
        send_client: *SendClient,
        /// The maximum time a partial batch waits before the timer sends it.
        max_wait_time: Io.Duration,
        /// The event count that sends the batch at once, the buffer capacity
        /// of the reference client.
        max_events_per_batch: usize,
        /// The delivery handlers of the client.
        handlers: DeliveryHandlers,
        /// The per-partition count of events without a terminal outcome.
        buffered: *std.atomic.Value(usize),
        /// The whole-client count of events without a terminal outcome.
        total_buffered: *std.atomic.Value(usize),
        /// The abandon flag of the client. Set by `abort`, read at the top
        /// of every loop pass.
        abandon: *std.atomic.Value(bool),
        /// The command queue of the partition.
        queue: *CommandQueue,
        /// The capacity semaphore of the partition.
        capacity: *Capacity,
        io: Io,
        gpa: Allocator,

        // The state below belongs to the worker task alone.

        /// The active batch, created on the first event.
        batch: ?*Batch = null,
        /// The events of the active batch, in enqueue order, with the
        /// capacity accounting of the client side.
        pending: std.ArrayListUnmanaged(event_data.EventData) = .empty,
        /// The armed and recently superseded timer slots.
        timers: std.ArrayListUnmanaged(TimerSlot) = .empty,
        /// True while a timer is armed for the active batch.
        timer_active: bool = false,
        /// The batch generation. Every send advances it, which invalidates
        /// the timers armed for the batch that left.
        generation: u64 = 0,

        /// Runs the worker until the queue closes or the client abandons the
        /// events.
        pub fn run(self: *Self) void {
            while (true) {
                if (self.abandon.load(.acquire)) break;
                const command = self.queue.getOne(self.io) catch |err| switch (err) {
                    error.Closed => {
                        // The client dropped every sender: send what is left
                        // and stop. A client that abandons its events takes
                        // the same path, so sendBatch must see the flag; it
                        // returns without a send.
                        self.sendBatch();
                        break;
                    },
                    error.Canceled => {
                        // A cancelation request: stop without sending.
                        self.abandon.store(true, .release);
                        self.sendBatch();
                        break;
                    },
                };
                switch (command) {
                    .event => |event| {
                        self.addEvent(event);
                        if (self.pending.items.len >= self.max_events_per_batch) {
                            self.sendAndReset();
                        }
                    },
                    .flush => |barrier| {
                        self.sendAndReset();
                        if (self.abandon.load(.acquire)) {
                            // The client abandoned the events during this
                            // flush, so the barrier cannot report success.
                            // Cancel it, then stop.
                            barrier.cancel(self.io);
                            break;
                        }
                        barrier.complete(self.io);
                    },
                    .timeout => |timeout| {
                        self.consumeTimer(timeout.generation);
                        if (timeout.generation == self.generation and self.pending.items.len != 0) {
                            self.sendAndReset();
                        }
                    },
                }
            }
            if (self.abandon.load(.acquire)) self.discardRemaining();
            self.joinTimers();
            if (self.batch) |batch| {
                batch.deinit();
                self.batch = null;
            }
            self.pending.deinit(self.gpa);
            self.timers.deinit(self.gpa);
        }

        /// Adds one event to the active batch, and sends the batch when the
        /// event does not fit.
        fn addEvent(self: *Self, event: event_data.EventData) void {
            // The batch needs the maximum message size of the link, so it is
            // created on the first event.
            if (self.batch == null) {
                self.batch = self.send_client.createPartitionBatch(self.partition_id) catch |err| {
                    self.failOne(event, err);
                    return;
                };
            }
            // Reserve the bookkeeping slot before the batch takes the event,
            // so the append cannot fail after the encoded bytes are in the
            // batch. A failure here leaves the batch untouched.
            self.pending.ensureUnusedCapacity(self.gpa, 1) catch |err| {
                self.failOne(event, err);
                return;
            };
            const added = self.batch.?.tryAdd(event) catch |err| {
                self.failOne(event, err);
                return;
            };
            if (added) {
                self.pending.appendAssumeCapacity(event);
                // With no timer the partial batch waits for the next command
                // forever, so a failed arm sends it at once.
                if (!self.armTimer()) self.sendAndReset();
                return;
            }
            if (self.batch.?.isEmpty()) {
                // One event on its own is larger than the whole batch. Fail
                // that event only. The worker stays healthy.
                self.failOversized(event);
                return;
            }
            // The batch is full. Send it, then add the event to the fresh
            // batch. A failed send dropped the batch, so recreate it. The
            // reserved slot survives the reset, which retains the allocation.
            self.sendAndReset();
            if (self.batch == null) {
                self.batch = self.send_client.createPartitionBatch(self.partition_id) catch |err| {
                    self.failOne(event, err);
                    return;
                };
            }
            const refit = self.batch.?.tryAdd(event) catch |err| {
                self.failOne(event, err);
                return;
            };
            if (refit) {
                self.pending.appendAssumeCapacity(event);
                if (!self.armTimer()) self.sendAndReset();
            } else {
                self.failOversized(event);
            }
        }

        /// Sends the active batch and reports exactly one outcome for it.
        ///
        /// The method does nothing when the batch holds no events, so the
        /// worker never sends an empty batch. It also does nothing once the
        /// client abandons its events: every path that ends the worker calls
        /// this method, and an immediate close must not publish what it
        /// promised to drop. The events stay in `pending`, and
        /// `discardRemaining` drops them.
        fn sendBatch(self: *Self) void {
            const batch = self.batch orelse return;
            if (batch.isEmpty()) return;
            if (self.abandon.load(.acquire)) return;

            const event_count = self.pending.items.len;
            const outcome = self.send_client.sendBatch(self.partition_id, batch);

            // The send settled, so every event in the batch is at a terminal
            // outcome whatever that outcome is. Give the capacity back
            // before the handlers run. The handlers run on this task, so a
            // handler that enqueues to this partition would otherwise wait
            // for a permit that only this task can return.
            self.release(event_count);

            if (outcome) |_| {
                if (self.handlers.succeeded) |handler| {
                    handler(self.handlers.ctx, .{
                        .partition_id = self.partition_id,
                        .events = self.pending.items,
                    });
                }
            } else |err| {
                self.handlers.failed(self.handlers.ctx, .{
                    .partition_id = self.partition_id,
                    .events = self.pending.items,
                    .err = err,
                });
                // The send can fail before the envelope is taken, and then
                // the batch still holds the events' bytes. Left in place they
                // would go out again with later events, after the application
                // already heard them fail. Drop the batch; the next event
                // recreates it. A send that failed after the envelope was
                // taken left an empty batch, which the drop also frees.
                batch.deinit();
                self.batch = null;
            }
            self.pending.clearRetainingCapacity();
        }

        /// Sends the active batch and invalidates the timers armed for it.
        fn sendAndReset(self: *Self) void {
            self.sendBatch();
            self.generation += 1;
            self.timer_active = false;
        }

        /// Reports one event as failed and returns its capacity permit.
        fn failOne(self: *Self, event: event_data.EventData, err: anyerror) void {
            // Give the capacity back before the handler runs. The outcome is
            // already terminal, and the handler runs on this task, so a
            // handler that enqueues to this partition would otherwise wait
            // for a permit that only this task can return.
            self.release(1);
            self.handlers.failed(self.handlers.ctx, .{
                .partition_id = self.partition_id,
                .events = &[_]event_data.EventData{event},
                .err = err,
            });
        }

        /// Fails one event that is too large for an empty batch.
        fn failOversized(self: *Self, event: event_data.EventData) void {
            std.log.warn(
                "buffered producer: an event is too large for the maximum message size of the link; partition={s}",
                .{self.partition_id},
            );
            self.failOne(event, errors.EventHubsError.MessageSizeExceeded);
        }

        /// Arms the max-wait timer for the active batch when none is armed.
        ///
        /// Returns false when the timer could not be armed. The caller must
        /// then send the partial batch itself: with no timer the batch waits
        /// for a trigger that never arrives.
        fn armTimer(self: *Self) bool {
            if (self.timer_active) return true;
            // Read the generation before the task spawns: the task frees the
            // context, so reading ctx.generation after the spawn would be a
            // use-after-free.
            const generation = self.generation;
            const ctx = self.gpa.create(TimerContext) catch return false;
            ctx.* = .{
                .gpa = self.gpa,
                .io = self.io,
                .queue = self.queue,
                .max_wait = self.max_wait_time,
                .generation = generation,
            };
            var future = self.io.concurrent(timerRun, .{ctx}) catch {
                // The timer task never runs, so it never frees the context.
                self.gpa.destroy(ctx);
                return false;
            };
            self.timers.append(self.gpa, .{ .future = future, .generation = generation }) catch {
                // The slot is lost, so the exit path cannot join it: cancel
                // and join here instead. The task frees its own context.
                future.cancel(self.io);
                future.await(self.io);
                return false;
            };
            self.timer_active = true;
            return true;
        }

        /// Consumes the timer slot that armed one timeout: the task put the
        /// timeout as its last action, so the join does not wait.
        fn consumeTimer(self: *Self, generation: u64) void {
            self.timer_active = false;
            for (self.timers.items, 0..) |slot, index| {
                if (slot.generation == generation) {
                    var dead = self.timers.orderedRemove(index);
                    dead.future.await(self.io);
                    return;
                }
            }
        }

        /// Removes events from the buffered counts once they reach a terminal
        /// outcome, and returns their capacity permits.
        fn release(self: *Self, count: usize) void {
            if (count == 0) return;
            self.capacity.release(self.io, count);
            _ = self.buffered.fetchSub(count, .acq_rel);
            _ = self.total_buffered.fetchSub(count, .acq_rel);
        }

        /// Drops every event that the worker still holds after an immediate
        /// close, and cancels every flush barrier still in the queue, so a
        /// waiting flush does not hang.
        fn discardRemaining(self: *Self) void {
            var abandoned = self.pending.items.len;
            self.pending.clearRetainingCapacity();
            // The client closed the queue, so this loop ends.
            while (true) {
                const command = self.queue.getOneUncancelable(self.io) catch |err| switch (err) {
                    error.Closed => break,
                };
                switch (command) {
                    .event => abandoned += 1,
                    .flush => |barrier| barrier.cancel(self.io),
                    .timeout => {},
                }
            }
            if (abandoned > 0) {
                std.log.warn(
                    "buffered producer: abandoned {d} buffered events during an immediate close; partition={s}",
                    .{ abandoned, self.partition_id },
                );
            }
        }

        /// Joins every timer task that is still armed: cancel the sleep, then
        /// wait for the task to free its context. The queue outlives every
        /// timer task, because the client frees the queue only after the
        /// worker stops.
        fn joinTimers(self: *Self) void {
            for (self.timers.items) |*slot| {
                slot.future.cancel(self.io);
                slot.future.await(self.io);
            }
            self.timers.clearRetainingCapacity();
        }
    };
}
