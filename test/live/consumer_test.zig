//! The live consumer tests of design.md step 19.
//!
//! The tier drives `PartitionReceiver` against the real namespace: a
//! hundred stamped events published with the step 18 producer and read
//! back from the captured start position with the bodies, the order, and
//! the system properties asserted; an owner-level displacement that maps
//! to `ConsumerDisconnected`; and the eager attach error contract of
//! owner decision D24 for an unknown partition, next to the virtual
//! consumer group rule of the service. The tests return `error.SkipZigTest` when
//! `EVENTHUB_CONNECTION_STRING` is absent, so a developer with no
//! credentials still gets a green build. The connection string never
//! reaches a log line or an error text.
//!
//! The isolation pattern of the harness: every event carries the run id
//! in its application properties, and the reads start from the position
//! captured before the sends, so a run proves its own events.

const std = @import("std");
const eventhubs = @import("eventhubs");
const harness = @import("harness.zig");

const testing = std.testing;
const Io = std.Io;
const MapEntry = eventhubs.amqp.MapEntry;

/// The number of events the round-trip test publishes.
const event_count = 10;

test "the consumer reads the stamped events from the captured start position" {
    const gpa = testing.allocator;
    const io = testing.io;

    var cfg = try harness.config(gpa);
    defer cfg.deinit(gpa);

    var client = try eventhubs.Client.fromConnectionString(gpa, io, cfg.connection_string, .{});
    defer client.deinit();
    var producer = try eventhubs.ProducerClient.init(gpa, io, client);
    defer producer.deinit();

    // The run id stamps every event, so the run proves its own read. The
    // received event model exposes the body and the system fields but not
    // the application properties, so the run id rides in the body and the
    // filter below reads it from there.
    const run_id = try harness.runId(gpa, io);
    defer gpa.free(run_id);
    const stamp = [_]MapEntry{.{
        .key = .{ .string = "run-id" },
        .value = .{ .string = run_id },
    }};
    const body_prefix = try std.fmt.allocPrint(
        gpa,
        "consumer {s} ",
        .{run_id},
    );
    defer gpa.free(body_prefix);

    // Capture the start of partition 0 before the first send. The read
    // starts from this position, exclusive, so the run reads its own
    // events and nothing before them.
    var before = try client.getPartitionProperties("0", null);
    defer before.deinit(gpa);
    const start_sequence = before.last_enqueued_sequence_number;

    // Publish the stamped events to the fixed partition 0, each with a
    // unique message id and a body that names its index.
    var batch = try producer.createBatch(.{ .partition_id = "0" }, null);
    defer batch.deinit();
    // The ids and the bodies are owned strings; the batch copies them
    // into the encodings, and this list frees them at the end.
    var allocated: std.ArrayList([]const u8) = .empty;
    defer {
        for (allocated.items) |text| gpa.free(text);
        allocated.deinit(gpa);
    }
    var i: usize = 0;
    while (i < event_count) : (i += 1) {
        const message_id = try std.fmt.allocPrint(gpa, "consumer-{s}-{d}", .{ run_id, i });
        try allocated.append(gpa, message_id);
        const body = try std.fmt.allocPrint(gpa, "{s}payload {d}", .{ body_prefix, i });
        try allocated.append(gpa, body);
        const added = try batch.tryAdd(.{
            .body = body,
            .message_id = message_id,
            .properties = &stamp,
        });
        try testing.expect(added);
    }
    try producer.send(batch, null);

    // The read starts from the captured position, exclusive. Tracking is
    // on, so the batches carry the last enqueued properties when the
    // service honors the runtime metric capability (owner decision D12).
    const position = eventhubs.EventPosition{
        .sequence_number = .{ .value = start_sequence, .inclusive = false },
    };
    var receiver = try eventhubs.PartitionReceiver.init(
        gpa,
        io,
        client,
        null,
        "0",
        position,
        .{ .track_last_enqueued = true },
        null,
    );
    defer receiver.deinit();

    // Drain until every stamped event of this run is read, with a bounded
    // wait for the service to deliver them.
    var seen: [event_count]bool = .{false} ** event_count;
    var found: usize = 0;
    var last_sequence: ?i64 = null;
    var saw_last_enqueued = false;
    var deadline_ms: i64 = 0;
    while (found < event_count) {
        if (deadline_ms == 0) {
            deadline_ms = @as(i64, @intCast(Io.Timestamp.now(io, .real).toMilliseconds())) + 60_000;
        }
        var received = try receiver.receiveBatch(20, 5000, null);
        defer received.deinit();

        for (received.events) |event| {
            if (received.last_enqueued) |last| {
                if (last.sequence_number != null) saw_last_enqueued = true;
            }
            // The run id in the body marks the events of this run; every
            // other event on the partition belongs to another run or to
            // the retention of the hub.
            if (!std.mem.startsWith(u8, event.body, body_prefix)) continue;

            // The body names the index, and the index has not been seen.
            // The body is "{run_id} payload {d}", so the index sits after
            // the last space.
            const suffix = "payload ";
            const at = std.mem.indexOf(u8, event.body, suffix) orelse
                return error.TestUnexpectedResult;
            const index = std.fmt.parseInt(usize, event.body[at + suffix.len ..], 10) catch
                return error.TestUnexpectedResult;
            try testing.expect(index < event_count);
            try testing.expect(!seen[index]);
            seen[index] = true;
            found += 1;

            // The system properties: the sequence number ascends, and the
            // offset and the enqueued time are present.
            const sequence = event.sequence_number orelse return error.TestUnexpectedResult;
            if (last_sequence) |previous| {
                try testing.expect(previous < sequence);
            }
            last_sequence = sequence;
            try testing.expect(event.offset != null);
            try testing.expect(event.enqueued_time != null);
        }

        try testing.expect(Io.Timestamp.now(io, .real).toMilliseconds() < deadline_ms);
    }

    // The tracking receiver surfaced the last enqueued position at least
    // once through the delivery annotations.
    try testing.expect(saw_last_enqueued);
}

test "the owner level 2 receiver displaces the owner level 1 receiver" {
    const gpa = testing.allocator;
    const io = testing.io;

    var cfg = try harness.config(gpa);
    defer cfg.deinit(gpa);

    var client = try eventhubs.Client.fromConnectionString(gpa, io, cfg.connection_string, .{});
    defer client.deinit();

    // The displaced receiver: owner level 1 on partition 0 of the
    // default group.
    const low = try eventhubs.PartitionReceiver.init(
        gpa,
        io,
        client,
        null,
        "0",
        null,
        .{ .owner_level = 1 },
        null,
    );
    defer low.deinit();

    // The displacing receiver: owner level 2 on the same partition and
    // group. The service detaches the low receiver with the stolen
    // condition.
    const high = try eventhubs.PartitionReceiver.init(
        gpa,
        io,
        client,
        null,
        "0",
        null,
        .{ .owner_level = 2 },
        null,
    );
    defer high.deinit();

    // The displaced receiver surfaces the terminal ConsumerDisconnected
    // error on its next read. The recovery layer of step 20 must never
    // retry it; this step only proves the mapping.
    var deadline_ms: i64 = 0;
    while (true) {
        if (deadline_ms == 0) {
            deadline_ms = @as(i64, @intCast(Io.Timestamp.now(io, .real).toMilliseconds())) + 30_000;
        }
        // The displacement has not landed while the read succeeds, even
        // with an empty result; keep waiting until the terminal error.
        var batch = low.receiveBatch(1, 1000, null) catch |err| {
            try testing.expectEqual(error.ConsumerDisconnected, err);
            return;
        };
        batch.deinit();
        try testing.expect(Io.Timestamp.now(io, .real).toMilliseconds() < deadline_ms);
    }
}

test "the equal owner level receiver displaces the first and the first never silently re-attaches" {
    const gpa = testing.allocator;
    const io = testing.io;

    var cfg = try harness.config(gpa);
    defer cfg.deinit(gpa);

    var client = try eventhubs.Client.fromConnectionString(gpa, io, cfg.connection_string, .{});
    defer client.deinit();

    // The partition comes from the hub properties, and the owner levels
    // stay clear of the levels of the other displacement test, so two
    // tests never displace each other by accident.
    var props = try client.getEventHubProperties(null);
    defer props.deinit(gpa);
    const partition = props.partition_ids[props.partition_ids.len - 1];

    // The first receiver: owner level 5 on the partition of the default
    // group.
    const first = try eventhubs.PartitionReceiver.init(
        gpa,
        io,
        client,
        null,
        partition,
        null,
        .{ .owner_level = 5 },
        null,
    );
    defer first.deinit();

    // The second receiver attaches with the same owner level. On an equal
    // owner level the service displaces the receiver that attached first,
    // the receiver-scale shape of the processor displacement test (epic
    // #40, E10b).
    const second = try eventhubs.PartitionReceiver.init(
        gpa,
        io,
        client,
        null,
        partition,
        null,
        .{ .owner_level = 5 },
        null,
    );
    defer second.deinit();

    // The displaced receiver surfaces the terminal ConsumerDisconnected
    // error within the bounded window.
    var deadline_ms: i64 = 0;
    var displaced = false;
    while (!displaced) {
        if (deadline_ms == 0) {
            deadline_ms = @as(i64, @intCast(Io.Timestamp.now(io, .real).toMilliseconds())) + 30_000;
        }
        var batch = first.receiveBatch(1, 1000, null) catch |err| {
            try testing.expectEqual(error.ConsumerDisconnected, err);
            displaced = true;
            continue;
        };
        batch.deinit();
        try testing.expect(Io.Timestamp.now(io, .real).toMilliseconds() < deadline_ms);
    }

    // The displaced receiver does not silently re-attach: the next read
    // surfaces the same terminal error, never a live stream.
    var batch = first.receiveBatch(1, 1000, null) catch |err| {
        try testing.expectEqual(error.ConsumerDisconnected, err);
        return;
    };
    batch.deinit();
    return error.TestUnexpectedResult;
}

test "the receiver init fails for an unknown partition" {
    const gpa = testing.allocator;
    const io = testing.io;

    var cfg = try harness.config(gpa);
    defer cfg.deinit(gpa);

    var client = try eventhubs.Client.fromConnectionString(gpa, io, cfg.connection_string, .{});
    defer client.deinit();

    // Owner decision D24: the attach is eager, so an unknown partition
    // fails `init` where the caller is, and never a later read. The bogus
    // id sits one past the last id the management node reports, so the test
    // never hardcodes a partition count.
    var props = try client.getEventHubProperties(null);
    defer props.deinit(gpa);
    const bogus_partition = try std.fmt.allocPrint(
        gpa,
        "{d}",
        .{props.partition_ids.len},
    );
    defer gpa.free(bogus_partition);

    if (eventhubs.PartitionReceiver.init(
        gpa,
        io,
        client,
        null,
        bogus_partition,
        null,
        .{},
        null,
    )) |receiver| {
        receiver.deinit();
        return error.TestUnexpectedResult;
    } else |_| {
        // The expected shape: the error surfaces from init.
    }
}

// The service serves virtual consumer groups, so an authorized receiver
// attaches with a group name that has no persisted resource:
// https://learn.microsoft.com/azure/event-hubs/troubleshooting-guide
// Emulator 2.2.1 refuses that attach, so the assertion runs on the real
// service only.
test "a never-created consumer group attaches on the real service" {
    try harness.skipOnEmulator("virtual consumer groups");

    const gpa = testing.allocator;
    const io = testing.io;

    var cfg = try harness.config(gpa);
    defer cfg.deinit(gpa);

    var client = try eventhubs.Client.fromConnectionString(gpa, io, cfg.connection_string, .{});
    defer client.deinit();

    const run_id = try harness.runId(gpa, io);
    defer gpa.free(run_id);
    const bogus_group = try std.fmt.allocPrint(
        gpa,
        "missing-group-{s}",
        .{run_id},
    );
    defer gpa.free(bogus_group);

    const receiver = try eventhubs.PartitionReceiver.init(
        gpa,
        io,
        client,
        bogus_group,
        "0",
        null,
        .{},
        null,
    );
    defer receiver.deinit();
}
