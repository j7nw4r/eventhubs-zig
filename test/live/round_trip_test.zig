//! The live round-trip tests of design.md step 23.
//!
//! The tier proves that what a caller publishes comes back exactly: the
//! application properties of every supported value type, the routing of a
//! partition-key batch onto one partition, the quiet-partition return
//! contract of `receiveBatch`, and the last-enqueued tracking against the
//! management node. The tests return `error.SkipZigTest` when
//! `EVENTHUB_CONNECTION_STRING` is absent, so a developer with no
//! credentials still gets a green build. The connection string never
//! reaches a log line or an error text.
//!
//! The isolation pattern of the harness: every event carries the run id in
//! its application properties and body, and every read starts from the
//! position captured before the sends, so a run proves its own events.

const std = @import("std");
const eventhubs = @import("eventhubs");
const harness = @import("harness.zig");

const testing = std.testing;
const Io = std.Io;
const Value = eventhubs.amqp.Value;
const MapEntry = eventhubs.amqp.MapEntry;

/// The number of events the partition-key routing test publishes.
const keyed_event_count = 5;
/// The number of events the last-enqueued tracking test publishes.
const tracked_event_count = 10;
/// The bounded wait for the tracking agreement, in milliseconds.
const tracking_wait_ms: i64 = 60_000;

// -------------------------------------------------------------------------
// The application property round trip
// -------------------------------------------------------------------------

/// Asserts that one received value is the exact AMQP value that was sent:
/// the same tag and the same payload.
fn expectValueExact(expected: Value, actual: Value) !void {
    try testing.expectEqual(std.meta.activeTag(expected), std.meta.activeTag(actual));
    switch (expected) {
        .null => {},
        .boolean => |v| try testing.expectEqual(v, actual.boolean),
        .ubyte => |v| try testing.expectEqual(v, actual.ubyte),
        .ushort => |v| try testing.expectEqual(v, actual.ushort),
        .uint => |v| try testing.expectEqual(v, actual.uint),
        .ulong => |v| try testing.expectEqual(v, actual.ulong),
        .byte => |v| try testing.expectEqual(v, actual.byte),
        .short => |v| try testing.expectEqual(v, actual.short),
        .int => |v| try testing.expectEqual(v, actual.int),
        .long => |v| try testing.expectEqual(v, actual.long),
        .float => |v| try testing.expectEqual(v, actual.float),
        .double => |v| try testing.expectEqual(v, actual.double),
        .char => |v| try testing.expectEqual(v, actual.char),
        .timestamp => |v| try testing.expectEqual(v, actual.timestamp),
        .uuid => |v| try testing.expectEqualSlices(u8, &v, &actual.uuid),
        .binary => |v| try testing.expectEqualStrings(v, actual.binary),
        .string => |v| try testing.expectEqualStrings(v, actual.string),
        .symbol => |v| try testing.expectEqualStrings(v, actual.symbol),
        .list, .map, .array, .described => return error.TestUnexpectedResult,
    }
}

/// Returns the text of a map key, or null when the key is not text. The
/// keys of an application property map are symbols.
fn keyText(value: Value) ?[]const u8 {
    return switch (value) {
        .symbol, .string => |text| text,
        else => null,
    };
}

test "the application properties of every supported value type recover exactly" {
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

    // Capture the start of partition 0 before the send. The read starts
    // from this position, exclusive.
    var before = try client.getPartitionProperties("0", null);
    defer before.deinit(gpa);
    const start_sequence = before.last_enqueued_sequence_number;

    // The body carries the run id, so the read can find this event among
    // the traffic of the partition.
    const body = try std.fmt.allocPrint(gpa, "round-trip {s}", .{run_id});
    defer gpa.free(body);

    // One property per supported value type. The keys are symbols, which
    // is the canonical AMQP shape of an application property map key.
    const uuid: [16]u8 = .{ 0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0x0f, 0xed, 0xcb, 0xa9, 0x87, 0x65, 0x43, 0x21 };
    const expected = [_]MapEntry{
        .{ .key = .{ .symbol = "run-id" }, .value = .{ .string = run_id } },
        .{ .key = .{ .symbol = "p-null" }, .value = .null },
        .{ .key = .{ .symbol = "p-boolean" }, .value = .{ .boolean = true } },
        .{ .key = .{ .symbol = "p-ubyte" }, .value = .{ .ubyte = 201 } },
        .{ .key = .{ .symbol = "p-ushort" }, .value = .{ .ushort = 50_000 } },
        .{ .key = .{ .symbol = "p-uint" }, .value = .{ .uint = 4_000_000_000 } },
        .{ .key = .{ .symbol = "p-ulong" }, .value = .{ .ulong = 12_000_000_000 } },
        .{ .key = .{ .symbol = "p-byte" }, .value = .{ .byte = -101 } },
        .{ .key = .{ .symbol = "p-short" }, .value = .{ .short = -30_000 } },
        .{ .key = .{ .symbol = "p-int" }, .value = .{ .int = -2_000_000_000 } },
        .{ .key = .{ .symbol = "p-long" }, .value = .{ .long = -12_000_000_000 } },
        .{ .key = .{ .symbol = "p-float" }, .value = .{ .float = 1.5 } },
        .{ .key = .{ .symbol = "p-double" }, .value = .{ .double = -1234.5678 } },
        .{ .key = .{ .symbol = "p-char" }, .value = .{ .char = 'x' } },
        .{ .key = .{ .symbol = "p-timestamp" }, .value = .{ .timestamp = 1_700_000_000_000 } },
        .{ .key = .{ .symbol = "p-uuid" }, .value = .{ .uuid = uuid } },
        .{ .key = .{ .symbol = "p-binary" }, .value = .{ .binary = "binary value" } },
        .{ .key = .{ .symbol = "p-string" }, .value = .{ .string = "string value" } },
        .{ .key = .{ .symbol = "p-symbol" }, .value = .{ .symbol = "symbol-value" } },
    };

    var batch = try producer.createBatch(.{ .partition_id = "0" }, null);
    defer batch.deinit();
    try testing.expect(try batch.tryAdd(.{
        .body = body,
        .properties = &expected,
    }));
    try producer.send(batch, null);

    // The read starts from the captured position, exclusive, and drains
    // until the stamped event shows up, with a bounded wait.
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
        .{},
        null,
    );
    defer receiver.deinit();

    var found = false;
    var deadline_ms: i64 = 0;
    while (!found) {
        if (deadline_ms == 0) {
            deadline_ms = @as(i64, @intCast(Io.Timestamp.now(io, .real).toMilliseconds())) + 60_000;
        }
        var received = try receiver.receiveBatch(20, 5000, null);
        defer received.deinit();

        // The decoded message of a delivery carries the application
        // properties section, which the received event model does not
        // expose. The events and the deliveries share one order.
        for (received.events, received.deliveries) |event, delivery| {
            if (!std.mem.eql(u8, event.body, body)) continue;
            found = true;

            const app_props = delivery.message.application_properties orelse
                return error.TestUnexpectedResult;
            for (expected) |want| {
                const want_key = keyText(want.key) orelse return error.TestUnexpectedResult;
                var matched = false;
                for (app_props) |got| {
                    const got_key = keyText(got.key) orelse continue;
                    if (!std.mem.eql(u8, got_key, want_key)) continue;
                    matched = true;
                    try expectValueExact(want.value, got.value);
                }
                try testing.expect(matched);
            }
        }
        try testing.expect(Io.Timestamp.now(io, .real).toMilliseconds() < deadline_ms);
    }
    try testing.expect(found);
}

// -------------------------------------------------------------------------
// The partition-key routing (epic #40, E10a)
// -------------------------------------------------------------------------

test "the partition key routes the whole batch to one partition" {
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

    // The partition ids come from the hub properties, never from a
    // hard-coded count: the emulator declares four, the live namespace
    // declares what the tier config declares.
    var props = try client.getEventHubProperties(null);
    defer props.deinit(gpa);

    // Capture the start of every partition before the keyed send.
    const starts = try gpa.alloc(i64, props.partition_ids.len);
    defer gpa.free(starts);
    for (props.partition_ids, starts) |id, *start| {
        var before = try client.getPartitionProperties(id, null);
        before.deinit(gpa);
        start.* = before.last_enqueued_sequence_number;
    }

    // The keyed batch: the service hashes the key and routes every event
    // to one partition. Each event body carries the run id, so the reads
    // below can pick this run out of the partition traffic.
    var keyed = try producer.createBatch(.{ .partition_key = run_id }, null);
    defer keyed.deinit();
    var bodies = try gpa.alloc([]u8, keyed_event_count);
    defer {
        for (bodies) |text| gpa.free(text);
        gpa.free(bodies);
    }
    var i: usize = 0;
    while (i < keyed_event_count) : (i += 1) {
        const body = try std.fmt.allocPrint(gpa, "keyed {s} {d}", .{ run_id, i });
        bodies[i] = body;
        try testing.expect(try keyed.tryAdd(.{ .body = body }));
    }
    try producer.send(keyed, null);

    // Read every partition from its captured position and count the
    // events of this run per partition. A partition is quiet once one
    // batch comes back empty, which also proves the max-wait contract.
    const counts = try gpa.alloc(usize, props.partition_ids.len);
    defer gpa.free(counts);
    @memset(counts, 0);

    for (props.partition_ids, starts, counts) |id, start, *count| {
        const position = eventhubs.EventPosition{
            .sequence_number = .{ .value = start, .inclusive = false },
        };
        var receiver = try eventhubs.PartitionReceiver.init(
            gpa,
            io,
            client,
            null,
            id,
            position,
            .{},
            null,
        );
        defer receiver.deinit();

        var deadline_ms: i64 = 0;
        while (true) {
            if (deadline_ms == 0) {
                deadline_ms = @as(i64, @intCast(Io.Timestamp.now(io, .real).toMilliseconds())) + 30_000;
            }
            var received = try receiver.receiveBatch(50, 1500, null);
            defer received.deinit();

            if (received.events.len == 0) break; // The partition went quiet.
            for (received.events) |event| {
                if (std.mem.indexOf(u8, event.body, run_id) != null) count.* += 1;
            }
            try testing.expect(Io.Timestamp.now(io, .real).toMilliseconds() < deadline_ms);
        }
    }

    // Exactly one partition holds every event of this run, and no other
    // partition holds any of them.
    var with_events: usize = 0;
    var total: usize = 0;
    for (counts) |count| {
        total += count;
        if (count > 0) with_events += 1;
    }
    try testing.expectEqual(@as(usize, 1), with_events);
    try testing.expectEqual(keyed_event_count, total);
}

// -------------------------------------------------------------------------
// The quiet partition
// -------------------------------------------------------------------------

test "the quiet partition returns an empty batch after max wait without error" {
    const gpa = testing.allocator;
    const io = testing.io;

    var cfg = try harness.config(gpa);
    defer cfg.deinit(gpa);

    var client = try eventhubs.Client.fromConnectionString(gpa, io, cfg.connection_string, .{});
    defer client.deinit();

    // Pick a partition from the hub properties, capture its position, and
    // open a receiver there. The test publishes nothing, so the only
    // possible traffic belongs to other runs, and the run-id filter below
    // proves that this run contributed nothing.
    var props = try client.getEventHubProperties(null);
    defer props.deinit(gpa);
    const quiet_partition = props.partition_ids[props.partition_ids.len - 1];

    var before = try client.getPartitionProperties(quiet_partition, null);
    defer before.deinit(gpa);
    const start_sequence = before.last_enqueued_sequence_number;

    const run_id = try harness.runId(gpa, io);
    defer gpa.free(run_id);

    const position = eventhubs.EventPosition{
        .sequence_number = .{ .value = start_sequence, .inclusive = false },
    };
    var receiver = try eventhubs.PartitionReceiver.init(
        gpa,
        io,
        client,
        null,
        quiet_partition,
        position,
        .{},
        null,
    );
    defer receiver.deinit();

    // Drain until one batch comes back empty. An empty batch after
    // `max_wait_ms` is a normal return and never an error (owner decision
    // D9): the wait covers the first event only, and the timeout is not a
    // failure. Any event that arrives belongs to another run, because
    // this run published nothing.
    var deadline_ms: i64 = 0;
    while (true) {
        if (deadline_ms == 0) {
            deadline_ms = @as(i64, @intCast(Io.Timestamp.now(io, .real).toMilliseconds())) + 60_000;
        }
        var received = try receiver.receiveBatch(20, 2000, null);
        defer received.deinit();

        if (received.events.len == 0) return; // The quiet return proved.

        for (received.events) |event| {
            try testing.expect(std.mem.indexOf(u8, event.body, run_id) == null);
        }
        try testing.expect(Io.Timestamp.now(io, .real).toMilliseconds() < deadline_ms);
    }
}

// -------------------------------------------------------------------------
// The last-enqueued tracking
// -------------------------------------------------------------------------

test "the tracked last enqueued position matches the management properties" {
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

    var before = try client.getPartitionProperties("0", null);
    defer before.deinit(gpa);
    const start_sequence = before.last_enqueued_sequence_number;

    // Publish the stamped events to the fixed partition 0.
    var batch = try producer.createBatch(.{ .partition_id = "0" }, null);
    defer batch.deinit();
    var bodies = try gpa.alloc([]u8, tracked_event_count);
    defer {
        for (bodies) |text| gpa.free(text);
        gpa.free(bodies);
    }
    var i: usize = 0;
    while (i < tracked_event_count) : (i += 1) {
        const body = try std.fmt.allocPrint(gpa, "tracked {s} {d}", .{ run_id, i });
        bodies[i] = body;
        try testing.expect(try batch.tryAdd(.{ .body = body }));
    }
    try producer.send(batch, null);

    // The tracking receiver reads from the captured position, exclusive,
    // and carries the last enqueued properties when the service honors
    // the runtime metric capability (owner decision D12).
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

    // Drain until every stamped event of this run is read. The last
    // batch that carried events keeps its tracked last-enqueued values.
    var found: usize = 0;
    var tracked: ?eventhubs.LastEnqueuedProperties = null;
    var deadline_ms: i64 = 0;
    while (found < tracked_event_count) {
        if (deadline_ms == 0) {
            deadline_ms = @as(i64, @intCast(Io.Timestamp.now(io, .real).toMilliseconds())) + 60_000;
        }
        var received = try receiver.receiveBatch(20, 5000, null);
        defer received.deinit();

        if (received.events.len > 0) tracked = received.last_enqueued;
        for (received.events) |event| {
            if (std.mem.indexOf(u8, event.body, run_id) != null) found += 1;
        }
        try testing.expect(Io.Timestamp.now(io, .real).toMilliseconds() < deadline_ms);
    }

    // The tracked values agree with the management node. The wait covers
    // the reporting lag of the runtime metric and of the management node;
    // the agreement is the assertion, not the first reading.
    var last_mgmt = try client.getPartitionProperties("0", null);
    defer last_mgmt.deinit(gpa);
    const deadline = @as(i64, @intCast(Io.Timestamp.now(io, .real).toMilliseconds())) + tracking_wait_ms;
    while (true) {
        const agree = if (tracked) |t|
            t.sequence_number != null and
                t.offset != null and
                t.sequence_number.? == last_mgmt.last_enqueued_sequence_number and
                std.mem.eql(u8, t.offset.?, last_mgmt.last_enqueued_offset)
        else
            false;
        if (agree) break;

        try testing.expect(Io.Timestamp.now(io, .real).toMilliseconds() < deadline);
        try io.sleep(.fromMilliseconds(500), .awake);
        last_mgmt.deinit(gpa);
        last_mgmt = try client.getPartitionProperties("0", null);
    }

    // The tracked sequence number is at least the advance of this run:
    // the partition held at least the events of this run when the last
    // batch was read.
    const t = tracked.?;
    try testing.expect(t.sequence_number.? >= start_sequence + tracked_event_count);
}
