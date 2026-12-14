//! The live buffered producer tests.
//!
//! The tier enqueues events across the partitions of the real namespace
//! through the buffered producer client, flushes, and verifies the counts
//! through the management node: the partition properties report the sequence
//! number advance of every partition the run published to. A close test
//! proves the drain without a flush, and a timer test proves the max-wait
//! trigger of a partial batch.
//!
//! The tests return `error.SkipZigTest` when `EVENTHUB_CONNECTION_STRING` is
//! absent, so a developer with no credentials still gets a green build. The
//! connection string never reaches a log line or an error text. The counts
//! read the sequence number only after the sends settled, with the bounded
//! wait of the harness, so a run proves its own advance.

const std = @import("std");
const eventhubs = @import("eventhubs");
const harness = @import("harness.zig");

const testing = std.testing;
const Allocator = std.mem.Allocator;
const Io = std.Io;

/// The live failure counter: a live send failure fails the test through the
/// count, because the failure handler runs on the worker tasks.
const FailureCount = struct {
    count: std.atomic.Value(usize) = .init(0),
};

fn onLiveFailed(ctx: *anyopaque, context: eventhubs.buffered_producer.SendBatchFailedContext) void {
    _ = context;
    const self: *FailureCount = @ptrCast(@alignCast(ctx));
    _ = self.count.fetchAdd(1, .acq_rel);
}

/// Polls the partition properties until the sequence number reaches the
/// target, with a deadline. The service commits the sequence number when the
/// send settles, so the value is there; the wait covers the reporting lag
/// only. Returns the final properties; the caller frees them.
fn waitForSequence(
    client: *eventhubs.Client,
    io: Io,
    gpa: Allocator,
    partition_id: []const u8,
    target: i64,
) !eventhubs.PartitionProperties {
    var deadline_ms: i64 = 0;
    var props = try client.getPartitionProperties(partition_id, null);
    while (props.last_enqueued_sequence_number < target) {
        if (deadline_ms == 0) {
            deadline_ms = @as(i64, @intCast(Io.Timestamp.now(io, .real).toMilliseconds())) + 30_000;
        }
        props.deinit(gpa);
        try io.sleep(.fromMilliseconds(500), .awake);
        props = try client.getPartitionProperties(partition_id, null);
        try testing.expect(
            Io.Timestamp.now(io, .real).toMilliseconds() < deadline_ms,
        );
    }
    return props;
}

/// The open pieces every live test needs: the connection, the producer, the
/// buffered client over it, and the partition list of the hub. The seam is
/// heap allocated: the buffered client holds it for its whole life.
const LiveContext = struct {
    client: *eventhubs.Client,
    producer: *eventhubs.ProducerClient,
    seam: *eventhubs.buffered_producer.ProducerSendClient,
    buffered: *eventhubs.BufferedProducerClient,
    failures: *FailureCount,
    partition_ids: []const []const u8,
};

fn openLive(gpa: Allocator, io: Io, conn: []const u8) !LiveContext {
    const client = try eventhubs.Client.fromConnectionString(gpa, io, conn, .{});
    errdefer client.deinit();

    const producer = try eventhubs.ProducerClient.init(gpa, io, client);
    errdefer producer.deinit();

    const seam = try gpa.create(eventhubs.buffered_producer.ProducerSendClient);
    errdefer gpa.destroy(seam);
    seam.* = eventhubs.buffered_producer.ProducerSendClient.init(producer);

    const failures = try gpa.create(FailureCount);
    errdefer gpa.destroy(failures);
    failures.* = .{};

    const buffered = try eventhubs.BufferedProducerClient.init(gpa, io, seam, .{
        .on_batch_failed = onLiveFailed,
        .handler_ctx = failures,
    });
    errdefer buffered.deinit();

    // The buffered client read the partition list at open; the test reads
    // it again to verify the counts. The reply order is stable within the
    // run, so the two lists agree.
    var props = try client.getEventHubProperties(null);
    errdefer props.deinit(gpa);
    try testing.expect(props.partition_ids.len > 0);

    // The id list moves to the context; the hub name is dead here.
    const partition_ids = props.partition_ids;
    gpa.free(props.name);

    return .{
        .client = client,
        .producer = producer,
        .seam = seam,
        .buffered = buffered,
        .failures = failures,
        .partition_ids = partition_ids,
    };
}

test "the buffered producer enqueues events across partitions, flushes, and the counts advance" {
    const gpa = testing.allocator;
    const io = testing.io;

    var cfg = try harness.config(gpa);
    defer cfg.deinit(gpa);

    var live = try openLive(gpa, io, cfg.connection_string);
    defer {
        live.buffered.close();
        live.buffered.deinit();
        gpa.destroy(live.seam);
        gpa.destroy(live.failures);
        for (live.partition_ids) |id| gpa.free(id);
        gpa.free(live.partition_ids);
        live.producer.deinit();
        live.client.deinit();
    }

    // Capture the start of every partition before the enqueues.
    const starts = try gpa.alloc(i64, live.partition_ids.len);
    defer gpa.free(starts);
    for (live.partition_ids, 0..) |partition_id, index| {
        var props = try live.client.getPartitionProperties(partition_id, null);
        starts[index] = props.last_enqueued_sequence_number;
        props.deinit(gpa);
    }

    // Four events per partition, explicit routing: the count advance is
    // exact, and every partition of the hub carries events of the run.
    const per_partition = 4;
    for (live.partition_ids) |partition_id| {
        for (0..per_partition) |_| {
            try live.buffered.enqueueEvent(
                .{ .body = "buffered-live" },
                .{ .partition_id = partition_id },
            );
        }
    }

    // A successful enqueue only means the local buffer accepted the event,
    // so the test flushes before it reads the counts.
    try live.buffered.flush();

    try testing.expectEqual(@as(usize, 0), live.failures.count.load(.acquire));
    try testing.expectEqual(@as(usize, 0), live.buffered.totalBufferedEventCount());

    // Every partition advanced by the events this run published.
    for (live.partition_ids, 0..) |partition_id, index| {
        var after = try waitForSequence(
            live.client,
            io,
            gpa,
            partition_id,
            starts[index] + per_partition,
        );
        after.deinit(gpa);
    }

    // The close drains nothing here: the flush already delivered.
    live.buffered.close();
    try testing.expectEqual(@as(usize, 0), live.failures.count.load(.acquire));
}

test "the buffered producer close sends the buffered events" {
    const gpa = testing.allocator;
    const io = testing.io;

    var cfg = try harness.config(gpa);
    defer cfg.deinit(gpa);

    var live = try openLive(gpa, io, cfg.connection_string);
    defer {
        live.buffered.deinit();
        gpa.destroy(live.seam);
        gpa.destroy(live.failures);
        for (live.partition_ids) |id| gpa.free(id);
        gpa.free(live.partition_ids);
        live.producer.deinit();
        live.client.deinit();
    }

    const starts = try gpa.alloc(i64, live.partition_ids.len);
    defer gpa.free(starts);
    for (live.partition_ids, 0..) |partition_id, index| {
        var props = try live.client.getPartitionProperties(partition_id, null);
        starts[index] = props.last_enqueued_sequence_number;
        props.deinit(gpa);
    }

    // One event per partition and no flush: the close is the trigger, and
    // it must drain every buffer.
    for (live.partition_ids) |partition_id| {
        try live.buffered.enqueueEvent(
            .{ .body = "buffered-close" },
            .{ .partition_id = partition_id },
        );
    }
    live.buffered.close();

    try testing.expectEqual(@as(usize, 0), live.failures.count.load(.acquire));
    try testing.expectEqual(@as(usize, 0), live.buffered.totalBufferedEventCount());

    for (live.partition_ids, 0..) |partition_id, index| {
        var after = try waitForSequence(
            live.client,
            io,
            gpa,
            partition_id,
            starts[index] + 1,
        );
        after.deinit(gpa);
    }
}

test "the buffered producer sends a partial batch after the max wait time" {
    const gpa = testing.allocator;
    const io = testing.io;

    var cfg = try harness.config(gpa);
    defer cfg.deinit(gpa);

    var live = try openLive(gpa, io, cfg.connection_string);
    defer {
        live.buffered.close();
        live.buffered.deinit();
        gpa.destroy(live.seam);
        gpa.destroy(live.failures);
        for (live.partition_ids) |id| gpa.free(id);
        gpa.free(live.partition_ids);
        live.producer.deinit();
        live.client.deinit();
    }

    // One event to partition 0 and no flush: the default one-second wait
    // time is the only trigger, so the send lands on its own.
    var before = try live.client.getPartitionProperties("0", null);
    defer before.deinit(gpa);
    const start = before.last_enqueued_sequence_number;

    try live.buffered.enqueueEvent(
        .{ .body = "buffered-timer" },
        .{ .partition_id = "0" },
    );

    var after = try waitForSequence(live.client, io, gpa, "0", start + 1);
    after.deinit(gpa);
    try testing.expectEqual(@as(usize, 0), live.failures.count.load(.acquire));
}
