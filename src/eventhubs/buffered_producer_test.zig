//! The unit tests of the buffered producer client.
//!
//! The tests mirror the `src/producer/buffered/tests.rs` suite of the Rust
//! SDK at commit 80da5a3c: routing stability, the oversized event that fails
//! one event only, the buffer-full waits, the flush barrier ordering, and the
//! abort that abandons. The suite runs over a mock send client with scripted
//! outcomes and gates instead of sleeps, so no test depends on timing to
//! prove a race: a blocked operation runs in its own task, and the test
//! observes it through the mock's recorded sends and started notifications.
//!
//! The two recovery integration tests of the Rust file need a live connection
//! and stay out of this tier. The Rust panic test has no Zig counterpart: a
//! Zig handler cannot be unwound, so there is nothing to complete after.

const std = @import("std");
const buffered_producer = @import("buffered_producer.zig");
const event_data = @import("event_data.zig");
const errors = @import("errors.zig");
const partition_hash = @import("partition_hash.zig");
const worker_mod = @import("buffered_partition_worker.zig");

const testing = std.testing;
const Allocator = std.mem.Allocator;
const Io = std.Io;

/// The test client over the mock seam.
const TestClient = buffered_producer.BufferedProducer(MockSendClient, MockBatch);

/// The error the mock scripts as a terminal send failure.
const TestError = error{TestFailure};

// -------------------------------------------------------------------------
// The mock batch
// -------------------------------------------------------------------------

/// The mock batch: a byte-counting stand-in for the sized batch of step 15.
///
/// The sizing rule is deliberately simple: every event contributes its body
/// length, and an event that does not fit leaves the batch unchanged. The
/// oversized-event and batch-full tests drive the rule through
/// `max_message_size`.
const MockBatch = struct {
    gpa: Allocator,
    max_size: u64,
    size: u64 = 0,
    count: usize = 0,

    pub fn tryAdd(self: *MockBatch, event: event_data.EventData) error{}!bool {
        const contribution: u64 = @intCast(event.body.len);
        if (self.size + contribution > self.max_size) return false;
        self.size += contribution;
        self.count += 1;
        return true;
    }

    pub fn isEmpty(self: *MockBatch) bool {
        return self.count == 0;
    }

    pub fn len(self: *MockBatch) usize {
        return self.count;
    }

    pub fn deinit(self: *MockBatch) void {
        self.gpa.destroy(self);
    }
};

// -------------------------------------------------------------------------
// The mock send client
// -------------------------------------------------------------------------

/// One send that the mock observed.
const RecordedSend = struct {
    partition_id: []const u8,
    event_count: usize,
};

/// Builds an initialized gate. The test owns it until the mock takes it.
fn newGate(gpa: Allocator) !*Gate {
    const gate = try gpa.create(Gate);
    gate.* = .{};
    return gate;
}

/// A gate holds one send of the mock open until the test opens it.
const Gate = struct {
    mutex: Io.Mutex = .init,
    cond: Io.Condition = .init,
    open: bool = false,

    fn openGate(self: *Gate, io: Io) void {
        self.mutex.lockUncancelable(io);
        self.open = true;
        self.mutex.unlock(io);
        self.cond.broadcast(io);
    }

    fn waitGate(self: *Gate, io: Io) void {
        self.mutex.lockUncancelable(io);
        while (!self.open) self.cond.waitUncancelable(io, &self.mutex);
        self.mutex.unlock(io);
    }
};

/// The mock send client: scripted outcomes, gates, and a send record.
///
/// The mock reports the start of every send before it waits on any gate for
/// that send, so a test can observe that a send is in flight while it is
/// still held. The partition ids dup into the allocator of the call, because
/// the client takes ownership of the list it reads at open.
const MockSendClient = struct {
    gpa: Allocator,
    io: Io,
    partitions: []const []const u8,
    max_message_size: u64,

    mutex: Io.Mutex = .init,
    started: std.ArrayListUnmanaged([]const u8) = .empty,
    sends: std.ArrayListUnmanaged(RecordedSend) = .empty,
    scripts: std.StringHashMapUnmanaged(std.ArrayListUnmanaged(anyerror)) = .{},
    gates: std.StringHashMapUnmanaged(std.ArrayListUnmanaged(*Gate)) = .{},
    /// Every gate the mock owns, created or consumed. The deinit frees them
    /// all, so a test never frees a gate the worker might still reference.
    owned_gates: std.ArrayListUnmanaged(*Gate) = .empty,

    fn init(
        gpa: Allocator,
        io: Io,
        partitions: []const []const u8,
        max_message_size: u64,
    ) MockSendClient {
        return .{
            .gpa = gpa,
            .io = io,
            .partitions = partitions,
            .max_message_size = max_message_size,
        };
    }

    fn deinit(self: *MockSendClient) void {
        self.started.deinit(self.gpa);
        self.sends.deinit(self.gpa);
        var scripts = self.scripts.valueIterator();
        while (scripts.next()) |list| list.deinit(self.gpa);
        self.scripts.deinit(self.gpa);
        var gates = self.gates.valueIterator();
        while (gates.next()) |list| list.deinit(self.gpa);
        self.gates.deinit(self.gpa);
        for (self.owned_gates.items) |gate| self.gpa.destroy(gate);
        self.owned_gates.deinit(self.gpa);
    }

    pub fn partitionIds(self: *MockSendClient, gpa: Allocator) anyerror![]const []const u8 {
        const ids = try gpa.alloc([]const u8, self.partitions.len);
        errdefer gpa.free(ids);
        for (self.partitions, 0..) |partition, index| {
            ids[index] = try gpa.dupe(u8, partition);
        }
        return ids;
    }

    pub fn createPartitionBatch(
        self: *MockSendClient,
        partition_id: []const u8,
    ) anyerror!*MockBatch {
        _ = partition_id;
        const batch = try self.gpa.create(MockBatch);
        batch.* = .{ .gpa = self.gpa, .max_size = self.max_message_size };
        return batch;
    }

    pub fn sendBatch(
        self: *MockSendClient,
        partition_id: []const u8,
        batch: *MockBatch,
    ) anyerror!void {
        // Report the start before the gate, so a test can observe the send
        // in flight while it is held.
        self.mutex.lockUncancelable(self.io);
        try self.started.append(self.gpa, partition_id);
        self.mutex.unlock(self.io);

        // Hold the send open while a gate stands for this partition.
        var gate: ?*Gate = null;
        self.mutex.lockUncancelable(self.io);
        if (self.gates.getPtr(partition_id)) |list| {
            if (list.items.len > 0) gate = list.orderedRemove(0);
        }
        self.mutex.unlock(self.io);
        if (gate) |g| g.waitGate(self.io);

        // Record the send, reset the batch the way the real send resets it
        // through the envelope, and apply the scripted outcome. An empty
        // script means accepted.
        self.mutex.lockUncancelable(self.io);
        try self.sends.append(self.gpa, .{
            .partition_id = partition_id,
            .event_count = batch.len(),
        });
        self.mutex.unlock(self.io);
        batch.size = 0;
        batch.count = 0;
        self.mutex.lockUncancelable(self.io);
        var scripted: ?anyerror = null;
        if (self.scripts.getPtr(partition_id)) |list| {
            if (list.items.len > 0) scripted = list.orderedRemove(0);
        }
        self.mutex.unlock(self.io);
        if (scripted) |err| return err;
    }

    /// Queues one scripted terminal error for the next send of the partition.
    fn pushError(self: *MockSendClient, partition_id: []const u8, err: anyerror) void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const result = self.scripts.getOrPut(self.gpa, partition_id) catch return;
        if (!result.found_existing) result.value_ptr.* = .empty;
        result.value_ptr.append(self.gpa, err) catch {};
    }

    /// Stands a gate for the next send of the partition. The mock owns the
    /// gate and frees it in `deinit`.
    fn pushGate(self: *MockSendClient, partition_id: []const u8, gate: *Gate) void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        self.owned_gates.append(self.gpa, gate) catch {};
        const result = self.gates.getOrPut(self.gpa, partition_id) catch return;
        if (!result.found_existing) result.value_ptr.* = .empty;
        result.value_ptr.append(self.gpa, gate) catch {};
    }

    /// Returns the recorded sends, in order. The caller frees the slice.
    fn sendsSnapshot(self: *MockSendClient, gpa: Allocator) Allocator.Error![]RecordedSend {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const snapshot = try gpa.alloc(RecordedSend, self.sends.items.len);
        @memcpy(snapshot, self.sends.items);
        return snapshot;
    }

    /// Returns the total number of events across every recorded send.
    fn totalEvents(self: *MockSendClient) usize {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        var total: usize = 0;
        for (self.sends.items) |send| total += send.event_count;
        return total;
    }

    /// Returns the number of sends that started, gates or not.
    fn startedCount(self: *MockSendClient) usize {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        return self.started.items.len;
    }
};

// -------------------------------------------------------------------------
// The delivery reports
// -------------------------------------------------------------------------

/// One delivery report the handlers produced.
const Report = struct {
    partition_id: []const u8,
    bodies: [][]const u8,
    succeeded: bool,
    err_name: []const u8 = "",

    fn deinit(self: Report, gpa: Allocator) void {
        for (self.bodies) |body| gpa.free(body);
        gpa.free(self.bodies);
    }
};

/// The report sink the delivery handlers write to.
///
/// The handlers run on the worker tasks and append reports; the test polls
/// with a deadline, so a missing report fails the test instead of hanging
/// it. The bodies dup into the allocator of the sink, because the event
/// slices borrow from the test and may die with it.
const Reports = struct {
    gpa: Allocator,
    mutex: Io.Mutex = .init,
    items: std.ArrayListUnmanaged(Report) = .empty,

    fn init(gpa: Allocator) Reports {
        return .{ .gpa = gpa };
    }

    fn deinit(self: *Reports) void {
        for (self.items.items) |report| report.deinit(self.gpa);
        self.items.deinit(self.gpa);
    }

    fn append(
        self: *Reports,
        partition_id: []const u8,
        events: []const event_data.EventData,
        succeeded: bool,
        err_name: []const u8,
    ) void {
        const bodies = self.gpa.alloc([]const u8, events.len) catch @panic("report allocation");
        for (events, 0..) |event, index| {
            bodies[index] = self.gpa.dupe(u8, event.body) catch @panic("report allocation");
        }
        // The handler has no io of its own: the client runs the handlers on
        // the worker tasks, which run on the io of the test.
        self.mutex.lockUncancelable(testing.io);
        self.items.append(self.gpa, .{
            .partition_id = partition_id,
            .bodies = bodies,
            .succeeded = succeeded,
            .err_name = err_name,
        }) catch @panic("report allocation");
        self.mutex.unlock(testing.io);
    }

    /// The success handler of the harness.
    fn onSucceeded(ctx: *anyopaque, context: worker_mod.SendBatchSucceededContext) void {
        const self: *Reports = @ptrCast(@alignCast(ctx));
        self.append(context.partition_id, context.events, true, "");
    }

    /// The failure handler of the harness.
    fn onFailed(ctx: *anyopaque, context: worker_mod.SendBatchFailedContext) void {
        const self: *Reports = @ptrCast(@alignCast(ctx));
        self.append(context.partition_id, context.events, false, @errorName(context.err));
    }

    /// Waits until `count` reports stand, with a deadline, then returns the
    /// number that stood. Fails with `error.TestTimeout` when the reports do
    /// not arrive in time.
    fn waitCount(self: *Reports, io: Io, required: usize, timeout_ms: i64) !void {
        const deadline = Io.Timestamp.now(io, .real).toMilliseconds() + timeout_ms;
        while (true) {
            self.mutex.lockUncancelable(io);
            const ready = self.items.items.len >= required;
            self.mutex.unlock(io);
            if (ready) return;
            if (Io.Timestamp.now(io, .real).toMilliseconds() >= deadline) {
                return error.TestTimeout;
            }
            try io.sleep(.fromMilliseconds(2), .awake);
        }
    }

    /// Waits for the next report and consumes it.
    fn next(self: *Reports, io: Io) !Report {
        try self.waitCount(io, 1, 10_000);
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        return self.items.orderedRemove(0);
    }

    /// Consumes and frees every report that stands.
    fn drain(self: *Reports, io: Io) !void {
        _ = io;
        self.mutex.lockUncancelable(testing.io);
        defer self.mutex.unlock(testing.io);
        for (self.items.items) |report| report.deinit(self.gpa);
        self.items.clearRetainingCapacity();
    }

    /// The number of reports that stand.
    fn count(self: *Reports) usize {
        self.mutex.lockUncancelable(testing.io);
        defer self.mutex.unlock(testing.io);
        return self.items.items.len;
    }
};

// -------------------------------------------------------------------------
// The harness
// -------------------------------------------------------------------------

/// The settings that a test needs from the client.
const Config = struct {
    /// Long enough that only an explicit trigger sends a batch. A test that
    /// wants the timer sets a short time itself.
    max_wait_time: Io.Duration = .fromSeconds(30),
    max_buffered: usize = 64,
    max_message_size: u64 = 1024 * 1024,
    with_success_handler: bool = true,
};

/// The harness: a mock seam, a report sink, and a client over both.
///
/// The deinit closes the client politely and frees the rest. A test that
/// leaves a gate closed must open it before the deinit, because the close
/// waits for the worker that the gate holds.
const Harness = struct {
    gpa: Allocator,
    io: Io,
    mock: *MockSendClient,
    reports: *Reports,
    client: *TestClient,

    fn init(gpa: Allocator, io: Io, partitions: []const []const u8, config: Config) !*Harness {
        const mock = try gpa.create(MockSendClient);
        errdefer gpa.destroy(mock);
        mock.* = MockSendClient.init(gpa, io, partitions, config.max_message_size);

        const reports = try gpa.create(Reports);
        reports.* = Reports.init(gpa);
        errdefer {
            reports.deinit();
            gpa.destroy(reports);
        }

        const client = try TestClient.init(gpa, io, mock, .{
            .max_wait_time = config.max_wait_time,
            .max_buffered_event_count_per_partition = config.max_buffered,
            .on_batch_succeeded = if (config.with_success_handler) Reports.onSucceeded else null,
            .on_batch_failed = Reports.onFailed,
            .handler_ctx = reports,
        });

        const self = try gpa.create(Harness);
        self.* = .{
            .gpa = gpa,
            .io = io,
            .mock = mock,
            .reports = reports,
            .client = client,
        };
        return self;
    }

    fn deinit(self: *Harness) void {
        self.client.close();
        // The close joined the workers, so every report they produced is
        // here. Free the rest, or a failed assertion leaks them.
        self.reports.drain(self.io) catch {};
        self.client.deinit();
        self.mock.deinit();
        self.gpa.destroy(self.mock);
        self.reports.deinit();
        self.gpa.destroy(self.reports);
        self.gpa.destroy(self);
    }

    /// Waits for the next delivery report.
    fn nextReport(self: *Harness) !Report {
        return self.reports.next(self.io);
    }

    /// Waits until the mock started `count` sends.
    fn waitForStarts(self: *Harness, count: usize) !void {
        const deadline = Io.Timestamp.now(self.io, .real).toMilliseconds() + 10_000;
        while (self.mock.startedCount() < count) {
            if (Io.Timestamp.now(self.io, .real).toMilliseconds() >= deadline) {
                return error.TestTimeout;
            }
            try self.io.sleep(.fromMilliseconds(2), .awake);
        }
    }
};

/// The routing options that target one fixed partition.
fn toPartition(partition_id: []const u8) buffered_producer.EnqueueOptions {
    return .{ .partition_id = partition_id };
}

// -------------------------------------------------------------------------
// The blocked-operation tasks
// -------------------------------------------------------------------------

/// One enqueue that may park on a full buffer. The task stores the outcome,
/// so the test can observe that the call waits and read the error after the
/// join.
const EnqueueCall = struct {
    client: *TestClient,
    event: event_data.EventData,
    options: ?buffered_producer.EnqueueOptions = null,
    done: std.atomic.Value(bool) = .init(false),
    result: TestClient.EnqueueError!void = error.OutOfMemory,

    fn run(self: *EnqueueCall) void {
        self.result = self.client.enqueueEvent(self.event, self.options);
        self.done.store(true, .release);
    }
};

/// One flush that may park on a held send.
const FlushCall = struct {
    client: *TestClient,
    done: std.atomic.Value(bool) = .init(false),
    result: TestClient.FlushError!void = error.OutOfMemory,

    fn run(self: *FlushCall) void {
        self.result = self.client.flush();
        self.done.store(true, .release);
    }
};

/// One shutdown that may wait for a worker inside a held send.
const ShutdownCall = struct {
    client: *TestClient,
    abandon: bool,
    done: std.atomic.Value(bool) = .init(false),

    fn run(self: *ShutdownCall) void {
        if (self.abandon) self.client.abort() else self.client.close();
        self.done.store(true, .release);
    }
};

/// One gate releaser that opens its gate after a short delay, so a test can
/// park a shutdown on a held send and still let it finish.
const GateReleaser = struct {
    gate: *Gate,
    io: Io,
    delay_ms: i64,

    fn run(self: *GateReleaser) void {
        self.io.sleep(.fromMilliseconds(self.delay_ms), .awake) catch {};
        self.gate.openGate(self.io);
    }
};

// -------------------------------------------------------------------------
// The batch triggers
// -------------------------------------------------------------------------

test "a full batch sends without waiting for the timer" {
    const gpa = testing.allocator;
    const io = testing.io;
    var h = try Harness.init(gpa, io, &.{"0"}, .{ .max_buffered = 5 });
    defer h.deinit();

    // Five events fill the batch of the five-event capacity: the send goes
    // out at once, while the thirty-second timer has not expired.
    for (0..5) |_| {
        try h.client.enqueueEvent(.{ .body = "event" }, toPartition("0"));
    }

    const report = try h.nextReport();
    try testing.expect(report.succeeded);
    try testing.expectEqual(@as(usize, 5), report.bodies.len);
    report.deinit(gpa);

    const sends = try h.mock.sendsSnapshot(gpa);
    defer gpa.free(sends);
    try testing.expectEqual(@as(usize, 1), sends.len);
    try testing.expectEqualStrings("0", sends[0].partition_id);
    try testing.expectEqual(@as(usize, 5), sends[0].event_count);
}

test "a batch sends when the next event does not fit" {
    const gpa = testing.allocator;
    const io = testing.io;
    // Ten-byte events against a thirty-byte max: three fill the batch, the
    // fourth does not fit, and the send goes out with the three.
    var h = try Harness.init(gpa, io, &.{"0"}, .{ .max_message_size = 30 });
    defer h.deinit();

    const event = event_data.EventData{ .body = "aaaaaaaaaa" };
    for (0..3) |_| try h.client.enqueueEvent(event, toPartition("0"));
    try h.client.enqueueEvent(event, toPartition("0"));

    const first = try h.nextReport();
    try testing.expect(first.succeeded);
    try testing.expectEqual(@as(usize, 3), first.bodies.len);
    first.deinit(gpa);

    // The fourth event waits for the timer; the flush sends it.
    try h.client.flush();
    const second = try h.nextReport();
    try testing.expect(second.succeeded);
    try testing.expectEqual(@as(usize, 1), second.bodies.len);
    second.deinit(gpa);
}

test "a partial batch sends after the maximum wait time" {
    const gpa = testing.allocator;
    const io = testing.io;
    var h = try Harness.init(gpa, io, &.{"0"}, .{ .max_wait_time = .fromMilliseconds(50) });
    defer h.deinit();

    // No further command arrives: the timer is the only trigger.
    try h.client.enqueueEvent(.{ .body = "partial" }, toPartition("0"));
    const report = try h.nextReport();
    try testing.expect(report.succeeded);
    try testing.expectEqual(@as(usize, 1), report.bodies.len);
    report.deinit(gpa);
}

// -------------------------------------------------------------------------
// The routing
// -------------------------------------------------------------------------

test "an explicit partition id routes the event" {
    const gpa = testing.allocator;
    const io = testing.io;
    var h = try Harness.init(gpa, io, &.{ "0", "1" }, .{ .max_buffered = 1 });
    defer h.deinit();

    try h.client.enqueueEvent(.{ .body = "routed" }, toPartition("1"));
    const report = try h.nextReport();
    try testing.expect(report.succeeded);
    try testing.expectEqualStrings("1", report.partition_id);
    report.deinit(gpa);

    const sends = try h.mock.sendsSnapshot(gpa);
    defer gpa.free(sends);
    try testing.expectEqual(@as(usize, 1), sends.len);
    try testing.expectEqualStrings("1", sends[0].partition_id);
}

test "an unknown partition id is rejected" {
    const gpa = testing.allocator;
    const io = testing.io;
    var h = try Harness.init(gpa, io, &.{"0"}, .{});
    defer h.deinit();

    try testing.expectError(
        errors.EventHubsError.ResourceNotFound,
        h.client.enqueueEvent(.{ .body = "x" }, toPartition("9")),
    );

    // Nothing went out and nothing will go out.
    try h.io.sleep(.fromMilliseconds(20), .awake);
    try testing.expectEqual(@as(usize, 0), h.mock.startedCount());
    try testing.expectEqual(@as(usize, 0), h.reports.count());
}

test "a partition key routes every event to one partition" {
    const gpa = testing.allocator;
    const io = testing.io;
    var h = try Harness.init(gpa, io, &.{ "0", "1", "2" }, .{ .max_buffered = 1 });
    defer h.deinit();

    const key = "stable-key";
    for (0..3) |_| {
        try h.client.enqueueEvent(.{ .body = "keyed" }, .{ .partition_key = key });
    }

    // The hash is stable, and the partition is the one the resolver picks
    // for the key: the same partition the other SDKs pick.
    const expected_index = partition_hash.partition_index(partition_hash.hash(key), 3);
    const expected = ([_][]const u8{ "0", "1", "2" })[expected_index];

    for (0..3) |_| {
        const report = try h.nextReport();
        try testing.expect(report.succeeded);
        try testing.expectEqualStrings(expected, report.partition_id);
        report.deinit(gpa);
    }
}

test "automatic assignment uses round robin" {
    const gpa = testing.allocator;
    const io = testing.io;
    // One event for each batch, so each event is its own send.
    var h = try Harness.init(gpa, io, &.{ "0", "1", "2", "3" }, .{ .max_buffered = 1 });
    defer h.deinit();

    const bodies = [_][]const u8{ "e0", "e1", "e2", "e3", "e4", "e5", "e6", "e7" };
    for (bodies) |body| {
        try h.client.enqueueEvent(.{ .body = body }, null);
    }
    h.client.close();

    const sends = try h.mock.sendsSnapshot(gpa);
    defer gpa.free(sends);
    try testing.expectEqual(@as(usize, 8), sends.len);
    for ([_][]const u8{ "0", "1", "2", "3" }) |partition_id| {
        var count: usize = 0;
        for (sends) |send| {
            if (std.mem.eql(u8, send.partition_id, partition_id)) count += 1;
        }
        try testing.expectEqual(@as(usize, 2), count);
    }
}

test "conflicting routing options are rejected" {
    const gpa = testing.allocator;
    const io = testing.io;
    var h = try Harness.init(gpa, io, &.{"0"}, .{});
    defer h.deinit();

    const both = buffered_producer.EnqueueOptions{
        .partition_id = "0",
        .partition_key = "key",
    };
    try testing.expectError(
        errors.EventHubsError.ArgumentError,
        h.client.enqueueEvent(.{ .body = "x" }, both),
    );
    try testing.expectError(
        errors.EventHubsError.ArgumentError,
        h.client.enqueueEvents(&.{.{ .body = "x" }}, both),
    );
    try testing.expectEqual(@as(usize, 0), h.mock.startedCount());
}

test "events keep their order inside a partition" {
    const gpa = testing.allocator;
    const io = testing.io;
    var h = try Harness.init(gpa, io, &.{"0"}, .{});
    defer h.deinit();

    const bodies = [_][]const u8{ "e0", "e1", "e2", "e3", "e4", "e5", "e6", "e7", "e8", "e9" };
    for (bodies) |body| {
        try h.client.enqueueEvent(.{ .body = body }, toPartition("0"));
    }
    try h.client.flush();

    const report = try h.nextReport();
    try testing.expect(report.succeeded);
    try testing.expectEqual(@as(usize, 10), report.bodies.len);
    for (report.bodies, bodies) |got, want| {
        try testing.expectEqualStrings(want, got);
    }
    report.deinit(gpa);
}

// -------------------------------------------------------------------------
// The backpressure of the full buffer
// -------------------------------------------------------------------------

test "a full buffer applies backpressure and abort fails the wait" {
    const gpa = testing.allocator;
    const io = testing.io;
    // One permit: the first event holds it while the worker's send stands
    // behind the gate, so the next enqueue parks on the capacity wait.
    var h = try Harness.init(gpa, io, &.{"0"}, .{ .max_buffered = 1 });
    defer h.deinit();

    const gate = try newGate(gpa);
    h.mock.pushGate("0", gate);
    try h.client.enqueueEvent(.{ .body = "first" }, toPartition("0"));
    try h.waitForStarts(1);

    // The enqueue parks: the buffer holds one event, and the worker cannot
    // return the permit while the gate holds the send.
    var blocked = EnqueueCall{
        .client = h.client,
        .event = .{ .body = "blocked" },
        .options = toPartition("0"),
    };
    var blocked_future = try io.concurrent(EnqueueCall.run, .{&blocked});

    // Give the enqueue time to park, then abort. The shutdown fails the
    // parked wait at once and waits for the worker, so a releaser task
    // opens the gate and lets the held send finish.
    try io.sleep(.fromMilliseconds(20), .awake);
    try testing.expect(!blocked.done.load(.acquire));

    var releaser = GateReleaser{ .gate = gate, .io = io, .delay_ms = 30 };
    var releaser_future = try io.concurrent(GateReleaser.run, .{&releaser});
    var shutdown = ShutdownCall{ .client = h.client, .abandon = true };
    var shutdown_future = try io.concurrent(ShutdownCall.run, .{&shutdown});
    shutdown_future.await(io);
    releaser_future.await(io);
    blocked_future.await(io);

    // The parked enqueue failed with the closed error, and the counts agree
    // with the abandoned events: zero.
    try testing.expectError(errors.EventHubsError.ClientClosed, blocked.result);
    try testing.expect(shutdown.done.load(.acquire));
    try testing.expectEqual(@as(usize, 0), h.client.totalBufferedEventCount());
    try testing.expectEqual(@as(usize, 0), h.client.bufferedEventCount("0"));
}

test "a waiting enqueue resumes when space appears" {
    const gpa = testing.allocator;
    const io = testing.io;
    var h = try Harness.init(gpa, io, &.{"0"}, .{ .max_buffered = 1 });
    defer h.deinit();

    const gate = try newGate(gpa);
    h.mock.pushGate("0", gate);
    try h.client.enqueueEvent(.{ .body = "first" }, toPartition("0"));
    try h.waitForStarts(1);

    var waiting = EnqueueCall{
        .client = h.client,
        .event = .{ .body = "second" },
        .options = toPartition("0"),
    };
    var waiting_future = try io.concurrent(EnqueueCall.run, .{&waiting});
    try io.sleep(.fromMilliseconds(20), .awake);
    try testing.expect(!waiting.done.load(.acquire));

    // The gate opens: the send settles, the permit returns, and the parked
    // enqueue takes it. The one-event capacity sends "second" at once.
    gate.openGate(io);
    waiting_future.await(io);
    try waiting.result;

    for (0..2) |_| {
        const report = try h.nextReport();
        try testing.expect(report.succeeded);
        try testing.expectEqual(@as(usize, 1), report.bodies.len);
        report.deinit(gpa);
    }
}

test "a waiting enqueue fails when the client closes" {
    const gpa = testing.allocator;
    const io = testing.io;
    var h = try Harness.init(gpa, io, &.{"0"}, .{ .max_buffered = 1 });
    defer h.deinit();

    const gate = try newGate(gpa);
    h.mock.pushGate("0", gate);
    try h.client.enqueueEvent(.{ .body = "first" }, toPartition("0"));
    try h.waitForStarts(1);

    var blocked = EnqueueCall{
        .client = h.client,
        .event = .{ .body = "blocked" },
        .options = toPartition("0"),
    };
    var blocked_future = try io.concurrent(EnqueueCall.run, .{&blocked});
    try io.sleep(.fromMilliseconds(20), .awake);
    try testing.expect(!blocked.done.load(.acquire));

    // A close fails the parked wait and drains what the client accepted;
    // the releaser lets the held send finish so the close can join.
    var releaser = GateReleaser{ .gate = gate, .io = io, .delay_ms = 30 };
    var releaser_future = try io.concurrent(GateReleaser.run, .{&releaser});
    var shutdown = ShutdownCall{ .client = h.client, .abandon = false };
    var shutdown_future = try io.concurrent(ShutdownCall.run, .{&shutdown});
    shutdown_future.await(io);
    releaser_future.await(io);
    blocked_future.await(io);

    try testing.expectError(errors.EventHubsError.ClientClosed, blocked.result);
}

// -------------------------------------------------------------------------
// The oversized event
// -------------------------------------------------------------------------

test "an oversized event produces one failure" {
    const gpa = testing.allocator;
    const io = testing.io;
    var h = try Harness.init(gpa, io, &.{"0"}, .{ .max_message_size = 200 });
    defer h.deinit();

    var big_buf: [4096]u8 = undefined;
    @memset(&big_buf, 'x');

    try h.client.enqueueEvent(.{ .body = big_buf[0..] }, toPartition("0"));

    // The oversized event fails on its own: one failure report, and the
    // event is the one that was too large.
    const report = try h.nextReport();
    try testing.expect(!report.succeeded);
    try testing.expectEqual(@as(usize, 1), report.bodies.len);
    try testing.expectEqualStrings("MessageSizeExceeded", report.err_name);
    report.deinit(gpa);

    // The worker stays healthy, so a later event still goes out.
    try h.client.enqueueEvent(.{ .body = "small" }, toPartition("0"));
    try h.client.flush();
    const second = try h.nextReport();
    try testing.expect(second.succeeded);
    try testing.expectEqual(@as(usize, 1), second.bodies.len);
    try testing.expectEqualStrings("small", second.bodies[0]);
    second.deinit(gpa);

    try testing.expectEqual(@as(usize, 0), h.client.totalBufferedEventCount());
}

// -------------------------------------------------------------------------
// The terminal failure and the healthy worker
// -------------------------------------------------------------------------

test "a worker keeps serving after a terminal failure" {
    const gpa = testing.allocator;
    const io = testing.io;
    var h = try Harness.init(gpa, io, &.{"0"}, .{ .max_buffered = 1 });
    defer h.deinit();

    // The scripted error stands in for a terminal send failure: the retry
    // policy below the seam already ran, so the worker reports one failure
    // and does not try again.
    h.mock.pushError("0", TestError.TestFailure);
    try h.client.enqueueEvent(.{ .body = "lost" }, toPartition("0"));

    const first = try h.nextReport();
    try testing.expect(!first.succeeded);
    try testing.expectEqualStrings("TestFailure", first.err_name);
    try testing.expectEqual(@as(usize, 1), first.bodies.len);
    first.deinit(gpa);

    // The worker stays healthy: the next events go out, one per send.
    const bodies = [_][]const u8{ "after0", "after1", "after2" };
    for (bodies) |body| {
        try h.client.enqueueEvent(.{ .body = body }, toPartition("0"));
    }
    h.client.close();

    for (bodies) |want| {
        const report = try h.nextReport();
        try testing.expect(report.succeeded);
        try testing.expectEqual(@as(usize, 1), report.bodies.len);
        try testing.expectEqualStrings(want, report.bodies[0]);
        report.deinit(gpa);
    }

    const sends = try h.mock.sendsSnapshot(gpa);
    defer gpa.free(sends);
    try testing.expectEqual(@as(usize, 4), sends.len);
}

test "a successful batch produces one success report" {
    const gpa = testing.allocator;
    const io = testing.io;
    var h = try Harness.init(gpa, io, &.{"0"}, .{ .max_buffered = 1 });
    defer h.deinit();

    try h.client.enqueueEvent(.{ .body = "only" }, toPartition("0"));
    const report = try h.nextReport();
    try testing.expect(report.succeeded);
    try testing.expectEqual(@as(usize, 1), report.bodies.len);
    report.deinit(gpa);

    try testing.expectEqual(@as(usize, 0), h.client.totalBufferedEventCount());
    // No failure report stands.
    try h.io.sleep(.fromMilliseconds(20), .awake);
    try testing.expectEqual(@as(usize, 0), h.reports.count());
}

// -------------------------------------------------------------------------
// The flush barrier
// -------------------------------------------------------------------------

test "flush waits for events accepted before the barrier" {
    const gpa = testing.allocator;
    const io = testing.io;
    var h = try Harness.init(gpa, io, &.{"0"}, .{});
    defer h.deinit();

    const gate = try newGate(gpa);
    h.mock.pushGate("0", gate);
    try h.client.enqueueEvent(.{ .body = "before" }, toPartition("0"));

    // The flush is the trigger for the send, and the gate holds it: the
    // flush parks on the barrier until the send settles.
    var flush = FlushCall{ .client = h.client };
    var flush_future = try io.concurrent(FlushCall.run, .{&flush});
    try h.waitForStarts(1);
    try io.sleep(.fromMilliseconds(20), .awake);
    try testing.expect(!flush.done.load(.acquire));

    gate.openGate(io);
    flush_future.await(io);
    try flush.result;

    const report = try h.nextReport();
    try testing.expect(report.succeeded);
    try testing.expectEqualStrings("before", report.bodies[0]);
    report.deinit(gpa);
}

test "events after the barrier do not delay the flush" {
    const gpa = testing.allocator;
    const io = testing.io;
    // The thirty-second wait time keeps the second event in the buffer:
    // only the flush trigger can send it.
    var h = try Harness.init(gpa, io, &.{"0"}, .{});
    defer h.deinit();

    try h.client.enqueueEvent(.{ .body = "before" }, toPartition("0"));

    var flush = FlushCall{ .client = h.client };
    var flush_future = try io.concurrent(FlushCall.run, .{&flush});
    // Give the flush time to put its barrier into the queue, so the second
    // event sits behind the barrier.
    try io.sleep(.fromMilliseconds(50), .awake);

    try h.client.enqueueEvent(.{ .body = "after" }, toPartition("0"));
    flush_future.await(io);
    try flush.result;

    // The flush covered the first event only.
    const report = try h.nextReport();
    try testing.expect(report.succeeded);
    try testing.expectEqual(@as(usize, 1), report.bodies.len);
    try testing.expectEqualStrings("before", report.bodies[0]);
    report.deinit(gpa);
    try testing.expectEqual(@as(usize, 1), h.client.totalBufferedEventCount());
}

test "concurrent flush calls both complete" {
    const gpa = testing.allocator;
    const io = testing.io;
    var h = try Harness.init(gpa, io, &.{"0"}, .{});
    defer h.deinit();

    try h.client.enqueueEvent(.{ .body = "one" }, toPartition("0"));

    var first = FlushCall{ .client = h.client };
    var second = FlushCall{ .client = h.client };
    var first_future = try io.concurrent(FlushCall.run, .{&first});
    var second_future = try io.concurrent(FlushCall.run, .{&second});
    first_future.await(io);
    second_future.await(io);
    try first.result;
    try second.result;
}

// -------------------------------------------------------------------------
// The close and the abort
// -------------------------------------------------------------------------

test "graceful close sends buffered events" {
    const gpa = testing.allocator;
    const io = testing.io;
    var h = try Harness.init(gpa, io, &.{"0"}, .{});
    defer h.deinit();

    const bodies = [_][]const u8{ "e0", "e1", "e2" };
    for (bodies) |body| {
        try h.client.enqueueEvent(.{ .body = body }, toPartition("0"));
    }
    // The close drains: the worker sends the batch that stands in the
    // buffer, because no trigger and no timer would send it.
    h.client.close();

    const report = try h.nextReport();
    try testing.expect(report.succeeded);
    try testing.expectEqual(@as(usize, 3), report.bodies.len);
    report.deinit(gpa);
    try testing.expectEqual(@as(usize, 0), h.client.totalBufferedEventCount());
}

test "immediate close abandons buffered events" {
    const gpa = testing.allocator;
    const io = testing.io;
    var h = try Harness.init(gpa, io, &.{"0"}, .{});
    defer h.deinit();

    for (0..3) |_| {
        try h.client.enqueueEvent(.{ .body = "x" }, toPartition("0"));
    }
    // No trigger and no timer can send the batch before the abort lands,
    // so nothing goes out and the counts drop to zero.
    h.client.abort();

    try testing.expectEqual(@as(usize, 0), h.mock.startedCount());
    try testing.expectEqual(@as(usize, 0), h.reports.count());
    try testing.expectEqual(@as(usize, 0), h.client.totalBufferedEventCount());
}

test "closing an idle client completes" {
    const io = testing.io;
    var h = try Harness.init(testing.allocator, io, &.{"0"}, .{});
    defer h.deinit();
    // The close must not hang on a client that holds nothing.
    h.client.close();
}

test "enqueue after close is rejected" {
    const io = testing.io;
    var h = try Harness.init(testing.allocator, io, &.{"0"}, .{});
    defer h.deinit();

    h.client.close();
    try testing.expectError(
        errors.EventHubsError.ClientClosed,
        h.client.enqueueEvent(.{ .body = "x" }, null),
    );
}

// -------------------------------------------------------------------------
// The buffered counts
// -------------------------------------------------------------------------

test "buffered counts track each partition" {
    const gpa = testing.allocator;
    const io = testing.io;
    var h = try Harness.init(gpa, io, &.{ "0", "1" }, .{});
    defer h.deinit();

    try h.client.enqueueEvent(.{ .body = "a" }, toPartition("0"));
    try h.client.enqueueEvent(.{ .body = "b" }, toPartition("0"));
    try h.client.enqueueEvent(.{ .body = "c" }, toPartition("1"));

    try testing.expectEqual(@as(usize, 2), h.client.bufferedEventCount("0"));
    try testing.expectEqual(@as(usize, 1), h.client.bufferedEventCount("1"));
    try testing.expectEqual(@as(usize, 3), h.client.totalBufferedEventCount());
    try testing.expectEqual(@as(usize, 0), h.client.bufferedEventCount("9"));

    h.client.close();
    try testing.expectEqual(@as(usize, 0), h.client.totalBufferedEventCount());
}

test "a fast terminal outcome does not wrap the buffered counts" {
    const gpa = testing.allocator;
    const io = testing.io;
    var h = try Harness.init(gpa, io, &.{"0"}, .{
        .max_message_size = 200,
        .with_success_handler = false,
    });
    defer h.deinit();

    var big_buf: [4096]u8 = undefined;
    @memset(&big_buf, 'x');

    const event_count: usize = 200;
    for (0..event_count) |_| {
        try h.client.enqueueEvent(.{ .body = big_buf[0..] }, toPartition("0"));
        // A wrapped count is astronomically large, and the real count can
        // never pass the number of events enqueued.
        try testing.expect(h.client.totalBufferedEventCount() <= event_count);
    }
    for (0..event_count) |_| {
        const report = try h.nextReport();
        try testing.expect(!report.succeeded);
        report.deinit(gpa);
    }
    h.client.close();
    try testing.expectEqual(@as(usize, 0), h.client.totalBufferedEventCount());
    try testing.expectEqual(@as(usize, 0), h.client.bufferedEventCount("0"));
}

// -------------------------------------------------------------------------
// The handlers that enqueue again
// -------------------------------------------------------------------------

/// The context of the failure handler that re-enqueues once.
const RetryContext = struct {
    client: *TestClient = undefined,
    retried: std.atomic.Value(usize) = .init(0),
    /// True once the handler's own enqueue landed, so the test can flush
    /// after it deterministically.
    enqueued: std.atomic.Value(bool) = .init(false),
};

/// The failure handler of the re-entrancy test: the first failure enqueues
/// one event again, on the same partition.
fn onFailedRetry(ctx: *anyopaque, context: worker_mod.SendBatchFailedContext) void {
    const self: *RetryContext = @ptrCast(@alignCast(ctx));
    if (self.retried.fetchAdd(1, .acq_rel) > 0) return;
    _ = context;
    self.client.enqueueEvent(.{ .body = "small" }, toPartition("0")) catch {};
    self.enqueued.store(true, .release);
}

test "a failure handler can enqueue again" {
    const gpa = testing.allocator;
    const io = testing.io;
    // The small max makes the oversized event fail, and the one-event
    // capacity sends the re-enqueued event at once.
    const mock = try gpa.create(MockSendClient);
    mock.* = MockSendClient.init(gpa, io, &.{"0"}, 200);
    const retry_ctx = try gpa.create(RetryContext);
    retry_ctx.* = .{};
    const client = try TestClient.init(gpa, io, mock, .{
        .max_buffered_event_count_per_partition = 1,
        .on_batch_failed = onFailedRetry,
        .handler_ctx = retry_ctx,
    });
    // The handler runs only after the enqueue below, so the client pointer
    // is in place before any handler can read it.
    retry_ctx.client = client;
    defer {
        client.deinit();
        gpa.destroy(retry_ctx);
        mock.deinit();
        gpa.destroy(mock);
    }

    var big_buf: [4096]u8 = undefined;
    @memset(&big_buf, 'x');
    try client.enqueueEvent(.{ .body = big_buf[0..] }, toPartition("0"));

    // The failure handler re-enqueues "small". The flush must complete: the
    // handler did not deadlock with the worker, because the capacity went
    // back before the handler ran.
    const deadline = Io.Timestamp.now(io, .real).toMilliseconds() + 10_000;
    while (!retry_ctx.enqueued.load(.acquire)) {
        try testing.expect(
            Io.Timestamp.now(io, .real).toMilliseconds() < deadline,
        );
        try io.sleep(.fromMilliseconds(2), .awake);
    }
    try client.flush();
    try testing.expectEqual(@as(usize, 1), mock.totalEvents());
    client.close();
}

/// The context of the success handler that enqueues once, after the send
/// settled.
const SuccessRetryContext = struct {
    client: *TestClient = undefined,
    retried: std.atomic.Value(usize) = .init(0),
    enqueued: std.atomic.Value(bool) = .init(false),
};

/// The success handler of the re-entrancy test: the first success enqueues
/// one event again.
fn onSucceededRetry(ctx: *anyopaque, context: worker_mod.SendBatchSucceededContext) void {
    const self: *SuccessRetryContext = @ptrCast(@alignCast(ctx));
    _ = context;
    if (self.retried.fetchAdd(1, .acq_rel) > 0) return;
    self.client.enqueueEvent(.{ .body = "second" }, toPartition("0")) catch {};
    self.enqueued.store(true, .release);
}

test "a success handler can enqueue again after a send settles" {
    const gpa = testing.allocator;
    const io = testing.io;
    const mock = try gpa.create(MockSendClient);
    mock.* = MockSendClient.init(gpa, io, &.{"0"}, 1024 * 1024);
    const retry_ctx = try gpa.create(SuccessRetryContext);
    retry_ctx.* = .{};
    const client = try TestClient.init(gpa, io, mock, .{
        .max_buffered_event_count_per_partition = 1,
        .on_batch_succeeded = onSucceededRetry,
        .on_batch_failed = Reports.onFailed,
        .handler_ctx = retry_ctx,
    });
    retry_ctx.client = client;
    defer {
        client.deinit();
        gpa.destroy(retry_ctx);
        mock.deinit();
        gpa.destroy(mock);
    }

    // The one-event capacity sends "first" at once; the success handler
    // enqueues "second", which sends at once too.
    try client.enqueueEvent(.{ .body = "first" }, toPartition("0"));

    const deadline = Io.Timestamp.now(io, .real).toMilliseconds() + 10_000;
    while (!retry_ctx.enqueued.load(.acquire)) {
        try testing.expect(
            Io.Timestamp.now(io, .real).toMilliseconds() < deadline,
        );
        try io.sleep(.fromMilliseconds(2), .awake);
    }
    try client.flush();
    try testing.expectEqual(@as(usize, 2), mock.totalEvents());
    client.close();
}

// -------------------------------------------------------------------------
// The handler isolation
// -------------------------------------------------------------------------

/// The context of the slow handler: the success handler of partition "0"
/// parks on the gate before it reports, and partition "1" must not wait.
const SlowContext = struct {
    reports: *Reports,
    gate: *Gate,
};

fn onSucceededSlow(ctx: *anyopaque, context: worker_mod.SendBatchSucceededContext) void {
    const self: *SlowContext = @ptrCast(@alignCast(ctx));
    if (std.mem.eql(u8, context.partition_id, "0")) {
        self.gate.waitGate(testing.io);
    }
    self.reports.append(context.partition_id, context.events, true, "");
}

fn onFailedSlow(ctx: *anyopaque, context: worker_mod.SendBatchFailedContext) void {
    const self: *SlowContext = @ptrCast(@alignCast(ctx));
    self.reports.append(context.partition_id, context.events, false, @errorName(context.err));
}

test "a slow handler delays only its own partition" {
    const gpa = testing.allocator;
    const io = testing.io;
    const mock = try gpa.create(MockSendClient);
    mock.* = MockSendClient.init(gpa, io, &.{ "0", "1" }, 1024 * 1024);
    const reports = try gpa.create(Reports);
    reports.* = Reports.init(gpa);
    const gate = try newGate(gpa);
    const slow_ctx = try gpa.create(SlowContext);
    slow_ctx.* = .{ .reports = reports, .gate = gate };
    const client = try TestClient.init(gpa, io, mock, .{
        .max_buffered_event_count_per_partition = 1,
        .on_batch_succeeded = onSucceededSlow,
        .on_batch_failed = onFailedSlow,
        .handler_ctx = slow_ctx,
    });
    defer {
        client.close();
        client.deinit();
        gpa.destroy(slow_ctx);
        gpa.destroy(gate);
        reports.deinit();
        gpa.destroy(reports);
        mock.deinit();
        gpa.destroy(mock);
    }

    // The one-event capacity sends both events at once. The success handler
    // of partition "0" parks on the gate; the report of partition "1" must
    // still arrive first.
    try client.enqueueEvent(.{ .body = "a" }, toPartition("0"));
    try client.enqueueEvent(.{ .body = "b" }, toPartition("1"));

    const first = try reports.next(io);
    try testing.expectEqualStrings("1", first.partition_id);
    try testing.expectEqualStrings("b", first.bodies[0]);
    first.deinit(gpa);

    // The gate opens: the parked handler reports, and partition "0" follows.
    gate.openGate(io);
    const second = try reports.next(io);
    try testing.expectEqualStrings("0", second.partition_id);
    try testing.expectEqualStrings("a", second.bodies[0]);
    second.deinit(gpa);
}

// -------------------------------------------------------------------------
// The single in-flight send
// -------------------------------------------------------------------------

test "only one send is in flight for a partition" {
    const gpa = testing.allocator;
    const io = testing.io;
    var h = try Harness.init(gpa, io, &.{"0"}, .{});
    defer h.deinit();

    const gate = try newGate(gpa);
    h.mock.pushGate("0", gate);

    // Five events sit in the batch; the first flush triggers the send, and
    // the gate holds it.
    for (0..5) |_| {
        try h.client.enqueueEvent(.{ .body = "e" }, toPartition("0"));
    }
    var first = FlushCall{ .client = h.client };
    var first_future = try io.concurrent(FlushCall.run, .{&first});
    try h.waitForStarts(1);

    // Three more events and a second flush: the worker is inside the held
    // send, so no second send starts while the gate stands.
    for (0..3) |_| {
        try h.client.enqueueEvent(.{ .body = "e" }, toPartition("0"));
    }
    var second = FlushCall{ .client = h.client };
    var second_future = try io.concurrent(FlushCall.run, .{&second});
    try io.sleep(.fromMilliseconds(30), .awake);
    try testing.expectEqual(@as(usize, 1), h.mock.startedCount());
    try testing.expect(!second.done.load(.acquire));

    gate.openGate(io);
    first_future.await(io);
    second_future.await(io);
    try first.result;
    try second.result;
    try testing.expectEqual(@as(usize, 8), h.mock.totalEvents());
}

// -------------------------------------------------------------------------
// The concurrent enqueues
// -------------------------------------------------------------------------

/// One enqueue task of the concurrency test: 25 events without routing
/// options, so the client spreads them round robin.
const ConcurrentEnqueueTask = struct {
    client: *TestClient,
    gpa: Allocator,
    task_index: usize,
    bodies: [][]const u8 = &.{},
    failed: std.atomic.Value(bool) = .init(false),

    fn run(self: *ConcurrentEnqueueTask) void {
        const list = self.gpa.alloc([]const u8, 25) catch {
            self.failed.store(true, .release);
            return;
        };
        for (0..25) |event_index| {
            list[event_index] = std.fmt.allocPrint(
                self.gpa,
                "t{d}-e{d}",
                .{ self.task_index, event_index },
            ) catch {
                self.failed.store(true, .release);
                return;
            };
        }
        self.bodies = list;
        for (list) |body| {
            self.client.enqueueEvent(.{ .body = body }, null) catch {
                self.failed.store(true, .release);
                return;
            };
        }
    }
};

test "concurrent enqueues do not lose or repeat events" {
    const gpa = testing.allocator;
    const io = testing.io;
    var h = try Harness.init(gpa, io, &.{ "0", "1", "2", "3" }, .{});
    defer h.deinit();

    var tasks: [4]ConcurrentEnqueueTask = undefined;
    var futures: [4]Io.Future(void) = undefined;
    for (&tasks, 0..) |*task, task_index| {
        task.* = .{ .client = h.client, .gpa = gpa, .task_index = task_index };
        futures[task_index] = try io.concurrent(ConcurrentEnqueueTask.run, .{task});
    }
    for (&futures) |*future| future.await(io);
    for (tasks) |task| {
        try testing.expect(!task.failed.load(.acquire));
    }

    // The close drains every batch, so all 100 events reach the service.
    h.client.close();
    try testing.expectEqual(@as(usize, 100), h.mock.totalEvents());

    // Every report is a success, and the 100 delivered bodies are exactly
    // the 100 expected bodies: none lost, none repeated.
    var expected: std.ArrayListUnmanaged([]const u8) = .empty;
    defer {
        for (expected.items) |body| gpa.free(body);
        expected.deinit(gpa);
    }
    for (0..4) |task_index| {
        for (0..25) |event_index| {
            const body = try std.fmt.allocPrint(gpa, "t{d}-e{d}", .{ task_index, event_index });
            try expected.append(gpa, body);
        }
    }
    var used = try gpa.alloc(bool, expected.items.len);
    defer gpa.free(used);
    @memset(used, false);

    var delivered: usize = 0;
    while (h.reports.count() > 0) {
        const report = try h.reports.next(io);
        try testing.expect(report.succeeded);
        for (report.bodies) |body| {
            delivered += 1;
            for (expected.items, 0..) |want, index| {
                if (!used[index] and std.mem.eql(u8, want, body)) {
                    used[index] = true;
                    break;
                }
            }
        }
        report.deinit(gpa);
    }
    try testing.expectEqual(@as(usize, 100), delivered);
    for (used) |was_used| {
        try testing.expect(was_used);
    }

    // The task bodies outlive the close, so free them last.
    for (tasks) |task| {
        for (task.bodies) |body| gpa.free(body);
        gpa.free(task.bodies);
    }
}

// -------------------------------------------------------------------------
// The drop and the defaults
// -------------------------------------------------------------------------

test "dropping the client cancels background work" {
    const gpa = testing.allocator;
    const io = testing.io;
    // Build the client directly: the test drops it without a close, and the
    // deinit must abandon the buffered event and join the worker.
    const mock = try gpa.create(MockSendClient);
    mock.* = MockSendClient.init(gpa, io, &.{ "0", "1" }, 1024 * 1024);
    const reports = try gpa.create(Reports);
    reports.* = Reports.init(gpa);
    const client = try TestClient.init(gpa, io, mock, .{
        .on_batch_failed = Reports.onFailed,
        .handler_ctx = reports,
    });

    try client.enqueueEvent(.{ .body = "a" }, toPartition("0"));
    client.deinit();

    try testing.expectEqual(@as(usize, 0), mock.startedCount());
    try testing.expectEqual(@as(usize, 0), reports.count());
    reports.deinit();
    gpa.destroy(reports);
    mock.deinit();
    gpa.destroy(mock);
}

test "the defaults match the other azure sdks" {
    try testing.expectEqual(
        Io.Duration.fromSeconds(1),
        buffered_producer.default_max_wait_time,
    );
    try testing.expectEqual(
        @as(usize, 1500),
        buffered_producer.default_max_buffered_event_count_per_partition,
    );
    const options = buffered_producer.Options{
        .on_batch_failed = Reports.onFailed,
        .handler_ctx = undefined,
    };
    try testing.expectEqual(Io.Duration.fromSeconds(1), options.max_wait_time);
    try testing.expectEqual(
        @as(usize, 1500),
        options.max_buffered_event_count_per_partition,
    );
    try testing.expect(options.on_batch_succeeded == null);
}

// -------------------------------------------------------------------------
// The partition key annotation and the flush of a closed client
// -------------------------------------------------------------------------

/// The context of the key-annotation test: the success handler counts the
/// delivered events whose partition key matches the expected key.
const KeyCapture = struct {
    expected: []const u8,
    matched: std.atomic.Value(usize) = .init(0),
    seen: std.atomic.Value(usize) = .init(0),
};

fn onSucceededCaptureKey(ctx: *anyopaque, context: worker_mod.SendBatchSucceededContext) void {
    const self: *KeyCapture = @ptrCast(@alignCast(ctx));
    var local_matched: usize = 0;
    for (context.events) |event| {
        if (event.partition_key) |key| {
            if (std.mem.eql(u8, key, self.expected)) local_matched += 1;
        }
    }
    // The matched count lands before the seen count: a reader that observes
    // the seen count with acquire ordering also observes the matched count.
    _ = self.matched.fetchAdd(local_matched, .acq_rel);
    _ = self.seen.fetchAdd(context.events.len, .acq_rel);
}

fn onFailedCaptureKey(ctx: *anyopaque, context: worker_mod.SendBatchFailedContext) void {
    _ = ctx;
    _ = context;
}

test "the partition key rides on the queued event" {
    const gpa = testing.allocator;
    const io = testing.io;
    const mock = try gpa.create(MockSendClient);
    mock.* = MockSendClient.init(gpa, io, &.{"0"}, 1024 * 1024);
    const capture = try gpa.create(KeyCapture);
    capture.* = .{ .expected = "capture-key" };
    const client = try TestClient.init(gpa, io, mock, .{
        .max_buffered_event_count_per_partition = 1,
        .on_batch_succeeded = onSucceededCaptureKey,
        .on_batch_failed = onFailedCaptureKey,
        .handler_ctx = capture,
    });
    defer {
        client.close();
        client.deinit();
        gpa.destroy(capture);
        mock.deinit();
        gpa.destroy(mock);
    }

    // The event carries no key of its own; the enqueue option supplies it.
    // The client copies the option's key onto the event, so the service sees
    // the x-opt-partition-key annotation and the handler sees the key.
    try client.enqueueEvent(.{ .body = "keyed" }, .{ .partition_key = "capture-key" });

    const deadline = Io.Timestamp.now(io, .real).toMilliseconds() + 10_000;
    while (capture.seen.load(.acquire) == 0) {
        try testing.expect(
            Io.Timestamp.now(io, .real).toMilliseconds() < deadline,
        );
        try io.sleep(.fromMilliseconds(2), .awake);
    }
    try testing.expectEqual(@as(usize, 1), capture.seen.load(.acquire));
    try testing.expectEqual(@as(usize, 1), capture.matched.load(.acquire));
}

test "flush after close reports the closed client" {
    const io = testing.io;
    var h = try Harness.init(testing.allocator, io, &.{"0"}, .{});
    defer h.deinit();

    // The close closed the queue. The flush cannot promise delivery of the
    // events a closed queue may still hold, so it reports the closed client
    // instead of a false success.
    h.client.close();
    try testing.expectError(
        errors.EventHubsError.ClientClosed,
        h.client.flush(),
    );
}
