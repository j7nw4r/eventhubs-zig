//! The buffered producer client: enqueue now, publish in the background.
//!
//! The caller enqueues single events, and the call returns before the event
//! reaches the service. One worker task per partition groups the events into
//! batches with the sizing core of step 15 and publishes each batch, so the
//! application gets a higher throughput than the direct `ProducerClient`, at
//! the cost of delivery uncertainty:
//!
//! * A successful enqueue means only that the client accepted the event into
//!   the local buffer.
//! * The process loses buffered events if it stops before a flush or a close.
//! * A send failure arrives after the enqueue call already returned, through
//!   the failure handler.
//!
//! Use the direct `ProducerClient` when the application needs the result of
//! each send.
//!
//! # The client reads the partition list one time
//!
//! The client reads the partition ids when it opens, through the management
//! client of the producer, and it does not read them again. A partition that
//! the service adds later stays unused until the application opens a new
//! client. The limitation affects the throughput, not the correctness: the
//! client still publishes every event to a partition that exists.
//!
//! # Partition selection
//!
//! The client picks the partition of every event client-side: the partition
//! id when the caller gives one, the Jenkins lookup3 hash of the partition
//! key when the caller gives one (`partition_hash.zig`, the same rule as the
//! other SDKs), and round robin otherwise. The partition id and the
//! partition key are mutually exclusive, the rule of owner decision D21.
//!
//! # Ownership
//!
//! The buffered client borrows the `ProducerClient`, which borrows the
//! `Client` facade: free the buffered client first, then the producer, then
//! the facade. The event slices travel by borrow: the caller keeps them
//! alive until the events reach a terminal outcome, which a flush or a close
//! guarantees. One allocator serves the client, the producer, and the
//! facade.
//!
//! Reference port: the Rust SDK's `src/producer/buffered/mod.rs` at commit
//! 80da5a3c,
//! https://github.com/Azure/azure-sdk-for-rust/blob/80da5a3c/sdk/eventhubs/azure_messaging_eventhubs/src/producer/buffered/mod.rs

const std = @import("std");
const errors = @import("errors.zig");
const event_data = @import("event_data.zig");
const partition_resolver = @import("partition_resolver.zig");
const producer_mod = @import("producer.zig");
const worker_mod = @import("buffered_partition_worker.zig");

const Allocator = std.mem.Allocator;
const Io = std.Io;

/// The default maximum time that the client waits before it sends a batch
/// that is not full. One second, matching the .NET, JavaScript, and Python
/// clients.
pub const default_max_wait_time: Io.Duration = .fromSeconds(1);

/// Reports that the service accepted a batch of events.
pub const SendBatchSucceededContext = worker_mod.SendBatchSucceededContext;
/// Reports that the service did not durably accept a batch of events.
pub const SendBatchFailedContext = worker_mod.SendBatchFailedContext;
/// The handlers that a partition worker reports outcomes to.
pub const DeliveryHandlers = worker_mod.DeliveryHandlers;

/// The default maximum number of events that the client buffers for one
/// partition. Matches the .NET, Java, JavaScript, and Python clients.
pub const default_max_buffered_event_count_per_partition: usize = 1500;

/// The options of the buffered producer client.
pub const Options = struct {
    /// The maximum time the client waits before it sends a batch that is not
    /// full. Zero or negative is an `error.ArgumentError`.
    max_wait_time: Io.Duration = default_max_wait_time,
    /// The maximum number of events the client buffers for one partition.
    /// The capacity semaphore stands for the events that have no terminal
    /// outcome yet; an enqueue that finds the buffer full waits for space.
    /// Zero is an `error.ArgumentError`.
    max_buffered_event_count_per_partition: usize = default_max_buffered_event_count_per_partition,
    /// The handler for accepted batches. Null installs none.
    on_batch_succeeded: ?*const fn (ctx: *anyopaque, context: worker_mod.SendBatchSucceededContext) void = null,
    /// The handler for failed batches. Required: a failed batch that nobody
    /// hears about would silently drop events. The handler runs on the
    /// worker task, after the capacity of the partition is back.
    on_batch_failed: *const fn (ctx: *anyopaque, context: worker_mod.SendBatchFailedContext) void,
    /// The context of the two handlers.
    handler_ctx: *anyopaque,
};

/// The routing options of one enqueue call.
///
/// Set at most one of `partition_id` and `partition_key`. The client rejects
/// a request that sets both with `error.ArgumentError`. When neither is set,
/// the client assigns a partition in round-robin order.
pub const EnqueueOptions = struct {
    /// The id of the partition that receives the event. The id must be one
    /// of the partitions that the client read when it opened; an unknown id
    /// fails with `error.ResourceNotFound`.
    partition_id: ?[]const u8 = null,
    /// The partition key that selects the partition for the event. Events
    /// with the same partition key go to the same partition. The client
    /// keeps the key on the event, so the service also sees it.
    partition_key: ?[]const u8 = null,
};

// -------------------------------------------------------------------------
// The production send client
// -------------------------------------------------------------------------

/// The production send client, backed by a `ProducerClient`.
///
/// The client talks to the service only through this seam: the partition
/// list reads once at open, the batch builds on the producer with the
/// partition path of the hub, and the send runs inside the retry loop of the
/// producer. A test instantiates the buffered producer over a mock seam
/// instead, so the worker tests need no network.
pub const ProducerSendClient = struct {
    producer: *producer_mod.ProducerClient,

    /// Wraps the producer into the seam.
    pub fn init(producer: *producer_mod.ProducerClient) ProducerSendClient {
        return .{ .producer = producer };
    }

    /// Reads the partition ids of the hub, one time, through the management
    /// client of the producer. The returned list and every id are owned by
    /// the caller and allocated with the `gpa` of the call, which must be
    /// the allocator of the client facade.
    pub fn partitionIds(self: *ProducerSendClient, gpa: Allocator) anyerror![]const []const u8 {
        const props = try self.producer.client.getEventHubProperties(null);
        // The id list moves to the caller; the hub name is dead here.
        const ids = props.partition_ids;
        gpa.free(props.name);
        return ids;
    }

    /// Builds an empty, sized batch for one partition path. The sender of
    /// the path attaches here, on the first event of the partition, so a
    /// batch that cannot be sized never reaches the worker loop.
    pub fn createPartitionBatch(
        self: *ProducerSendClient,
        partition_id: []const u8,
    ) anyerror!*producer_mod.EventDataBatch {
        return self.producer.createBatch(.{ .partition_id = partition_id }, null);
    }

    /// Sends one batch through the producer, inside its retry loop. An error
    /// is terminal: the retry policy ran, or the error is not retryable.
    pub fn sendBatch(
        self: *ProducerSendClient,
        partition_id: []const u8,
        batch: *producer_mod.EventDataBatch,
    ) anyerror!void {
        _ = partition_id;
        try self.producer.send(batch, null);
    }
};

// -------------------------------------------------------------------------
// The buffered producer client
// -------------------------------------------------------------------------

/// The buffered producer client over a comptime send client seam.
///
/// Build it with `init` over the seam and the options; the production
/// instantiation is `BufferedProducerClient` at the bottom of this file. The
/// seam protocol is the one at `PartitionWorker`: `partitionIds`,
/// `createPartitionBatch`, and `sendBatch`.
pub fn BufferedProducer(comptime SendClient: type, comptime Batch: type) type {
    return struct {
        const Self = @This();
        const Worker = worker_mod.PartitionWorker(SendClient, Batch);

        /// The per-partition state that the client owns.
        const PartitionState = struct {
            /// The queue that feeds the worker.
            queue: *worker_mod.CommandQueue,
            /// The capacity of the partition buffer: one permit stands for
            /// one event that has no terminal outcome yet.
            capacity: *worker_mod.Capacity,
            /// Serializes the enqueue count-and-send critical section against
            /// the shutdown count reset, so a failed send cannot subtract
            /// from counts the shutdown already cleared.
            accounting: Io.Mutex = .init,
            /// The number of events for this partition that have no terminal
            /// outcome yet.
            buffered: *std.atomic.Value(usize),
            /// The worker task.
            worker: *Worker,
            /// Resolves when the worker stopped.
            worker_future: Io.Future(void),
        };

        gpa: Allocator,
        io: Io,
        send_client: *SendClient,
        max_wait_time: Io.Duration,
        max_events_per_batch: usize,
        handlers: worker_mod.DeliveryHandlers,
        /// The partition assignment over the ids read at open.
        resolver: partition_resolver.PartitionResolver = undefined,
        /// The partition ids, owned. The resolver and the state map borrow
        /// them.
        partition_ids: []const []const u8 = &.{},
        /// True once the client took ownership of `partition_ids`.
        ids_taken: bool = false,
        /// One state per partition, in partition order.
        states: []PartitionState = &.{},
        /// The partition id to state index lookup.
        state_map: std.StringHashMapUnmanaged(usize) = .{},
        /// The whole-client count of events without a terminal outcome.
        total_buffered: ?*std.atomic.Value(usize) = null,
        /// The abandon flag the workers read.
        abandon: ?*std.atomic.Value(bool) = null,
        /// The sticky closed flag: a close, an abort, or a deinit sets it,
        /// and no operation clears it.
        closed: std.atomic.Value(bool) = .init(false),
        /// The number of workers actually started; the teardown stops
        /// exactly these.
        spawned: usize = 0,

        /// Builds the client and starts one worker for each partition.
        ///
        /// The call reads the partition list through the seam, one time. It
        /// fails with `error.ArgumentError` when the options carry a zero
        /// max wait time or a zero buffer capacity, with `error.NoPartitions`
        /// when the hub reports no partitions, and with the errors of the
        /// partition read otherwise.
        pub fn init(
            gpa: Allocator,
            io: Io,
            send_client: *SendClient,
            options: Options,
        ) anyerror!*Self {
            if (options.max_wait_time.toNanoseconds() <= 0) return errors.EventHubsError.ArgumentError;
            if (options.max_buffered_event_count_per_partition == 0) return errors.EventHubsError.ArgumentError;

            const self = try gpa.create(Self);
            errdefer {
                // A failed open stops the workers that already run: nothing
                // may outlive the error return, and the teardown frees the
                // queues and counters they reference.
                self.stopWorkers(true);
                self.teardown();
                gpa.destroy(self);
            }
            self.* = .{
                .gpa = gpa,
                .io = io,
                .send_client = send_client,
                .max_wait_time = options.max_wait_time,
                .max_events_per_batch = options.max_buffered_event_count_per_partition,
                .handlers = .{
                    .succeeded = options.on_batch_succeeded,
                    .failed = options.on_batch_failed,
                    .ctx = options.handler_ctx,
                },
            };

            self.total_buffered = try gpa.create(std.atomic.Value(usize));
            self.total_buffered.?.* = .init(0);

            self.abandon = try gpa.create(std.atomic.Value(bool));
            self.abandon.?.* = .init(false);

            // The partition list reads once, at open. The seam owns the
            // allocation until the client takes it over.
            const partition_ids = try send_client.partitionIds(gpa);
            self.partition_ids = partition_ids;
            self.ids_taken = true;
            if (partition_ids.len == 0) return error.NoPartitions;

            self.resolver = partition_resolver.PartitionResolver.init(partition_ids);
            self.states = try gpa.alloc(PartitionState, partition_ids.len);

            for (partition_ids, 0..) |partition_id, index| {
                // The map entry goes in first: a failure after the state
                // assignment would double-free, because the state owns the
                // resources the per-iteration errdefer frees.
                try self.state_map.put(gpa, partition_id, index);

                // The per-iteration errdefer frees the resources this
                // iteration created when it fails partway: the failed slot
                // never reaches the states slice, so the teardown skips it.
                const queue = try gpa.create(worker_mod.CommandQueue);
                errdefer self.gpa.destroy(queue);
                queue.* = worker_mod.CommandQueue.init(gpa);

                const capacity = try gpa.create(worker_mod.Capacity);
                errdefer self.gpa.destroy(capacity);
                capacity.* = worker_mod.Capacity.init(options.max_buffered_event_count_per_partition);

                const buffered = try gpa.create(std.atomic.Value(usize));
                errdefer self.gpa.destroy(buffered);
                buffered.* = .init(0);

                const worker = try gpa.create(Worker);
                errdefer self.gpa.destroy(worker);
                worker.* = .{
                    .partition_id = partition_id,
                    .send_client = send_client,
                    .max_wait_time = options.max_wait_time,
                    .max_events_per_batch = options.max_buffered_event_count_per_partition,
                    .handlers = self.handlers,
                    .buffered = buffered,
                    .total_buffered = self.total_buffered.?,
                    .abandon = self.abandon.?,
                    .queue = queue,
                    .capacity = capacity,
                    .io = io,
                    .gpa = gpa,
                };

                const future = try io.concurrent(Worker.run, .{worker});

                self.states[index] = .{
                    .queue = queue,
                    .capacity = capacity,
                    .buffered = buffered,
                    .worker = worker,
                    .worker_future = future,
                };
                self.spawned += 1;
            }

            return self;
        }

        /// Frees the client without the close handshake.
        ///
        /// An unclosed client abandons its buffered events here: the workers
        /// stop, no worker outlives the call, and the buffered events that
        /// never reached a terminal outcome are dropped. Call `close` for a
        /// polite drain before the deinit.
        pub fn deinit(self: *Self) void {
            if (!self.closed.load(.acquire)) self.stopWorkers(true);
            self.teardown();
            self.gpa.destroy(self);
        }

        // -----------------------------------------------------------------
        // The enqueue path
        // -----------------------------------------------------------------

        /// The errors of one enqueue.
        pub const EnqueueError = errors.EventHubsError || Allocator.Error;

        /// Adds one event to the buffer.
        ///
        /// The call returns once the client accepts the event into the local
        /// buffer. It does not wait for the service to accept the event; the
        /// delivery outcome arrives through the registered handlers. When
        /// the buffer for the target partition is full, the call waits for
        /// space; a close of the client makes a waiting call return
        /// `error.ClientClosed`.
        ///
        /// The event slices borrow from the caller: keep them alive until the
        /// event reaches a terminal outcome, which a flush or a close before
        /// freeing guarantees. Setting both the partition id and the
        /// partition key returns `error.ArgumentError`; an unknown partition
        /// id returns `error.ResourceNotFound`.
        pub fn enqueueEvent(
            self: *Self,
            event: event_data.EventData,
            options: ?EnqueueOptions,
        ) EnqueueError!void {
            const opts = options orelse EnqueueOptions{};
            if (opts.partition_id != null and opts.partition_key != null) {
                return errors.EventHubsError.ArgumentError;
            }
            if (self.closed.load(.acquire)) return errors.EventHubsError.ClientClosed;

            // Route the event: the fixed partition when the caller gave one,
            // the key hash when it gave a key, round robin otherwise.
            const partition_id = if (opts.partition_id) |fixed| blk: {
                if (!self.resolver.contains(fixed)) return errors.EventHubsError.ResourceNotFound;
                break :blk fixed;
            } else if (opts.partition_key) |key| self.resolver.assignForKey(key) else self.resolver.assignRoundRobin();

            const index = self.state_map.get(partition_id) orelse return errors.EventHubsError.ResourceNotFound;
            const state = &self.states[index];

            // The routing key is the annotation the service sees, so the
            // queued event carries it: a plain event with a partition key
            // would otherwise lose its x-opt-partition-key annotation, and
            // the handlers would receive an event without the key.
            var queued_event = event;
            if (opts.partition_key) |key| queued_event.partition_key = key;

            // Take one unit of buffer capacity. The permit travels with the
            // event and returns once the event reaches a terminal outcome. A
            // closing client fails the wait.
            state.capacity.acquire(self.io) catch return errors.EventHubsError.ClientClosed;

            // Count the event before the worker can see it. The worker
            // decrements the counts as soon as the event reaches a terminal
            // outcome, and a fast terminal path can run before this call
            // returns. Counting afterwards lets that decrement reach zero
            // first and wrap the counts. The accounting lock serializes the
            // critical section against the shutdown reset.
            state.accounting.lockUncancelable(self.io);
            defer state.accounting.unlock(self.io);
            // Re-check closed under the accounting lock. The shutdown sets
            // the flag before it closes the queues and resets the counts only
            // after the workers join, so an enqueue that passed the fast
            // check above and paused here returns before it counts: counting
            // after the reset would let this call's rollback underflow the
            // count. The permit goes back.
            if (self.closed.load(.acquire)) {
                state.capacity.release(self.io, 1);
                return errors.EventHubsError.ClientClosed;
            }
            _ = state.buffered.fetchAdd(1, .acq_rel);
            _ = self.total_buffered.?.fetchAdd(1, .acq_rel);
            state.queue.putOne(self.io, .{ .event = queued_event }) catch |err| switch (err) {
                // The worker never saw the event, so it never decrements
                // for it: roll the counts and the permit back.
                error.Closed => {
                    _ = state.buffered.fetchSub(1, .acq_rel);
                    _ = self.total_buffered.?.fetchSub(1, .acq_rel);
                    state.capacity.release(self.io, 1);
                    return errors.EventHubsError.ClientClosed;
                },
                error.OutOfMemory => {
                    _ = state.buffered.fetchSub(1, .acq_rel);
                    _ = self.total_buffered.?.fetchSub(1, .acq_rel);
                    state.capacity.release(self.io, 1);
                    return error.OutOfMemory;
                },
            };
        }

        /// Adds several events to the buffer, one at a time, in order.
        ///
        /// The call stops at the first event that it cannot accept, and it
        /// returns that error. The client keeps the events that it already
        /// accepted.
        pub fn enqueueEvents(
            self: *Self,
            events: []const event_data.EventData,
            options: ?EnqueueOptions,
        ) EnqueueError!void {
            if (options) |opts| {
                if (opts.partition_id != null and opts.partition_key != null) {
                    return errors.EventHubsError.ArgumentError;
                }
            }
            for (events) |event| try self.enqueueEvent(event, options);
        }

        // -----------------------------------------------------------------
        // The flush barrier
        // -----------------------------------------------------------------

        /// The errors of `flush`.
        pub const FlushError = Allocator.Error || errors.EventHubsError;

        /// Sends every event that the client accepted before this call.
        ///
        /// The call sets a barrier per partition. It completes once every
        /// event in front of every barrier reaches a terminal outcome, either
        /// a success or a failure. An event that the caller enqueues after
        /// the barrier does not delay the call. A client that abandons its
        /// events mid-flush fails the call with `error.ClientClosed`, and so
        /// does a flush that meets a closed queue: the shutdown closes the
        /// queues before it drains them, so a skipped queue may still hold
        /// events, and the call cannot promise they were delivered.
        pub fn flush(self: *Self) FlushError!void {
            // Count the live queues first: a closed queue means the worker
            // stopped, and the flush skips it. The count bounds the barrier
            // array, so no allocation runs after the first send.
            var live: usize = 0;
            for (self.states) |*state| {
                if (!state.queue.isClosed(self.io)) live += 1;
            }
            const barriers = try self.gpa.alloc(worker_mod.FlushBarrier, live);
            defer self.gpa.free(barriers);

            var sent: usize = 0;
            var skipped = false;
            for (self.states) |*state| {
                if (state.queue.isClosed(self.io)) {
                    skipped = true;
                    continue;
                }
                barriers[sent] = .{};
                const barrier = &barriers[sent];
                state.queue.putOne(self.io, .{ .flush = barrier }) catch |err| switch (err) {
                    error.Closed => {
                        // The queue closed between the peek and the put; the
                        // flush skips it, and a skipped queue reports closed.
                        skipped = true;
                        continue;
                    },
                    error.OutOfMemory => {
                        // Allocation failed after some barriers reached
                        // their queues. Wait for the sent ones, so the
                        // worker's completion writes land on live barriers,
                        // then report.
                        _ = self.waitBarriers(barriers[0..sent]);
                        return error.OutOfMemory;
                    },
                };
                sent += 1;
            }

            const cancelled = self.waitBarriers(barriers[0..sent]);
            if (cancelled or skipped) return errors.EventHubsError.ClientClosed;
        }

        /// Waits for every barrier and reports whether one was cancelled.
        fn waitBarriers(self: *Self, barriers: []worker_mod.FlushBarrier) bool {
            var cancelled = false;
            for (barriers) |*barrier| {
                barrier.wait(self.io) catch |err| switch (err) {
                    error.ClientClosed => cancelled = true,
                };
            }
            return cancelled;
        }

        // -----------------------------------------------------------------
        // The counts
        // -----------------------------------------------------------------

        /// Returns the number of events that have no terminal outcome yet.
        ///
        /// The count covers every partition. It includes the events in the
        /// queues, the events in an active batch, and the events of a send
        /// that is in flight.
        pub fn totalBufferedEventCount(self: *Self) usize {
            return self.total_buffered.?.load(.acquire);
        }

        /// Returns the number of events for one partition that have no
        /// terminal outcome yet. The method returns 0 for a partition id
        /// that the event hub does not have.
        pub fn bufferedEventCount(self: *Self, partition_id: []const u8) usize {
            const index = self.state_map.get(partition_id) orelse return 0;
            return self.states[index].buffered.load(.acquire);
        }

        // -----------------------------------------------------------------
        // The shutdown
        // -----------------------------------------------------------------

        /// Sends the buffered events, then stops the workers.
        ///
        /// The client stops accepting new events, sends every event that it
        /// already accepted, stops the workers, and returns. The call blocks
        /// until every worker stopped, so it does not return while a worker
        /// still sends, still calls a delivery handler, or still holds the
        /// connection. Use `abort` to close without sending the buffered
        /// events. A second call does nothing.
        ///
        /// The call does not close the producer or the facade: free the
        /// buffered client, then the producer, then the facade.
        pub fn close(self: *Self) void {
            self.shutdown(false);
        }

        /// Closes the client at once and abandons the buffered events.
        ///
        /// The client drops every event that it did not send yet. It reports
        /// the number of abandoned events in a log warning, and it removes
        /// them from the buffered counts. The call waits for every worker to
        /// stop: a worker that is inside a send when the call starts finishes
        /// that send first, so the call can take as long as one send. No
        /// batch that the client has not started to send goes to the
        /// service. A second call does nothing.
        pub fn abort(self: *Self) void {
            self.shutdown(true);
        }

        fn shutdown(self: *Self, abandon: bool) void {
            if (self.closed.swap(true, .acq_rel)) return;
            if (abandon) self.abandon.?.store(true, .release);

            // Fail every enqueue that is waiting for space.
            for (self.states) |*state| state.capacity.close(self.io);

            // End each queue. The accounting lock serializes the close
            // against an enqueue that is inside its count-and-send critical
            // section: an event accepted before the close stays in the queue,
            // and a worker drains it.
            for (self.states) |*state| {
                state.accounting.lockUncancelable(self.io);
                state.queue.close(self.io);
                state.accounting.unlock(self.io);
            }

            // Wait for every worker to stop.
            for (self.states) |*state| state.worker_future.await(self.io);

            if (abandon) {
                // A worker that stopped inside a send cannot clear its own
                // counters, so the client clears them here. The counts and
                // the abandoned events then agree. The accounting lock
                // serializes the reset against a rollback of an enqueue that
                // is still in its critical section.
                const abandoned = self.total_buffered.?.swap(0, .acq_rel);
                for (self.states) |*state| {
                    state.accounting.lockUncancelable(self.io);
                    state.buffered.store(0, .release);
                    state.accounting.unlock(self.io);
                }
                if (abandoned > 0) {
                    std.log.warn(
                        "buffered producer: abandoned {d} buffered events during an immediate close",
                        .{abandoned},
                    );
                }
            }
        }

        /// Stops the workers that already run: abandon so nothing sends,
        /// close the queues, and join every worker. The init failure path
        /// and the deinit of an unclosed client use it. The `spawned` count
        /// stays: the teardown frees exactly the states the workers ran on.
        fn stopWorkers(self: *Self, abandon: bool) void {
            if (self.spawned == 0) return;
            if (abandon) self.abandon.?.store(true, .release);
            for (self.states[0..self.spawned]) |*state| {
                state.capacity.close(self.io);
                state.accounting.lockUncancelable(self.io);
                state.queue.close(self.io);
                state.accounting.unlock(self.io);
            }
            for (self.states[0..self.spawned]) |*state| {
                state.worker_future.await(self.io);
            }
        }

        /// Frees every resource the client owns. Safe on a partially built
        /// client: the counters and the ids free only once they exist, and
        /// the states free only up to the workers that actually started.
        fn teardown(self: *Self) void {
            for (self.states[0..self.spawned]) |*state| {
                state.queue.deinit(self.gpa);
                self.gpa.destroy(state.queue);
                self.gpa.destroy(state.capacity);
                self.gpa.destroy(state.buffered);
                self.gpa.destroy(state.worker);
            }
            if (self.states.len > 0) self.gpa.free(self.states);
            self.state_map.deinit(self.gpa);
            if (self.ids_taken) {
                for (self.partition_ids) |id| self.gpa.free(id);
                self.gpa.free(self.partition_ids);
            }
            if (self.total_buffered) |total| self.gpa.destroy(total);
            if (self.abandon) |abandon| self.gpa.destroy(abandon);
        }
    };
}

/// The buffered producer client, over the production send client.
pub const BufferedProducerClient = BufferedProducer(ProducerSendClient, producer_mod.EventDataBatch);
