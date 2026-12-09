//! The live producer tests of design.md step 18.
//!
//! The tier drives `ProducerClient` against the real namespace: a hundred
//! stamped events in batches to partition 0, with the exact sequence
//! number advance asserted through the management node, one partition-key
//! batch, and one auto-routed batch. The tests return `error.SkipZigTest`
//! when `EVENTHUB_CONNECTION_STRING` is absent, so a developer with no
//! credentials still gets a green build. The connection string never
//! reaches a log line or an error text.
//!
//! The isolation pattern of the harness: every event carries the run id in
//! its application properties, and the sequence number assertions read the
//! partition state only after the sends settled, so a run proves its own
//! advance.

const std = @import("std");
const eventhubs = @import("eventhubs");
const harness = @import("harness.zig");

const testing = std.testing;
const Io = std.Io;
const MapEntry = eventhubs.amqp.MapEntry;

/// The number of events the partition 0 test publishes.
const event_count = 100;
/// The number of events per batch of the partition 0 test.
const batch_size = 10;

test "the producer sends 100 stamped events in batches to partition 0" {
    const gpa = testing.allocator;
    const io = testing.io;

    var cfg = try harness.config(gpa);
    defer cfg.deinit(gpa);

    var client = try eventhubs.Client.fromConnectionString(gpa, io, cfg.connection_string, .{});
    defer client.deinit();
    var producer = try eventhubs.ProducerClient.init(gpa, io, client);
    defer producer.deinit();

    // The run id stamps every event, so the run proves its own advance.
    const run_id = try harness.runId(gpa, io);
    defer gpa.free(run_id);
    const stamp = [_]MapEntry{.{
        .key = .{ .string = "run-id" },
        .value = .{ .string = run_id },
    }};

    // Capture the start of partition 0 before the first send.
    var before = try client.getPartitionProperties("0", null);
    defer before.deinit(gpa);
    const start = before.last_enqueued_sequence_number;

    // Publish the events in batches of ten to the fixed partition 0.
    var sent: usize = 0;
    while (sent < event_count) : (sent += batch_size) {
        var batch = try producer.createBatch(.{ .partition_id = "0" }, null);
        defer batch.deinit();
        var i: usize = 0;
        while (i < batch_size) : (i += 1) {
            const added = try batch.tryAdd(.{
                .body = "live producer payload",
                .properties = &stamp,
            });
            try testing.expect(added);
        }
        try producer.send(batch, null);
    }

    // The management node reports the advance. The service commits the
    // sequence number when the send settles, so the value is there; the
    // bounded wait below covers the reporting lag only.
    var deadline_ms: i64 = 0;
    var after = try client.getPartitionProperties("0", null);
    while (after.last_enqueued_sequence_number < start + event_count) {
        if (deadline_ms == 0) {
            deadline_ms = @as(i64, @intCast(Io.Timestamp.now(io, .real).toMilliseconds())) + 30_000;
        }
        after.deinit(gpa);
        try io.sleep(.fromMilliseconds(500), .awake);
        after = try client.getPartitionProperties("0", null);
        try testing.expect(
            Io.Timestamp.now(io, .real).toMilliseconds() < deadline_ms,
        );
    }
    // The advance is exactly the number of events this run published.
    try testing.expectEqual(start + event_count, after.last_enqueued_sequence_number);
    after.deinit(gpa);
}

test "the producer sends one partition-key batch and one auto-routed batch" {
    const gpa = testing.allocator;
    const io = testing.io;

    var cfg = try harness.config(gpa);
    defer cfg.deinit(gpa);

    var client = try eventhubs.Client.fromConnectionString(gpa, io, cfg.connection_string, .{});
    defer client.deinit();
    var producer = try eventhubs.ProducerClient.init(gpa, io, client);
    defer producer.deinit();

    const run_id = try harness.runId(gpa, io);
    defer gpa.free(run_id);
    const stamp = [_]MapEntry{.{
        .key = .{ .string = "run-id" },
        .value = .{ .string = run_id },
    }};

    // The keyed batch: the service hashes the key and routes every event
    // to one partition. The send settles without an error.
    var keyed = try producer.createBatch(.{ .partition_key = run_id }, null);
    defer keyed.deinit();
    try testing.expect(try keyed.tryAdd(.{
        .body = "keyed payload",
        .properties = &stamp,
    }));
    try producer.send(keyed, null);

    // The auto-routed batch: no key and no partition id, so the service
    // routes the events. The send settles without an error.
    var auto = try producer.createBatch(.{}, null);
    defer auto.deinit();
    try testing.expect(try auto.tryAdd(.{
        .body = "auto payload",
        .properties = &stamp,
    }));
    try producer.send(auto, null);
}
