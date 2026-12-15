//! The live stress tests of design.md step 23 and epic #40.
//!
//! The tier holds two tests. The concurrency guard runs in every live
//! run: one client attaches senders to every partition of the hub
//! concurrently, which is the live guard for the per-connection CBS
//! authorization serialization (epic #40, E9; the service failure mode of
//! overlapping `$cbs` links is a non-retryable `NotAllowed`). The guard
//! drives one producer per partition task: the producer serializes the
//! authorizations of its own paths behind its sender map lock, so the
//! independent producers are what overlap the token round trips on the
//! one connection, and the per-connection CBS lock is the serialization
//! the guard proves. The reconnect soak runs only when `EVENTHUB_STRESS=1`
//! marks the run, so a normal run stays fast. The tests return
//! `error.SkipZigTest` when `EVENTHUB_CONNECTION_STRING` is absent. The
//! connection string never reaches a log line or an error text.

const std = @import("std");
const eventhubs = @import("eventhubs");
const harness = @import("harness.zig");

const testing = std.testing;
const Io = std.Io;
const MapEntry = eventhubs.amqp.MapEntry;

/// The duration of the reconnect soak, in minutes.
const soak_minutes: i64 = 10;
/// The period between the idle gaps of the soak, in milliseconds.
const soak_gap_period_ms: i64 = 60_000;
/// The length of one idle gap of the soak, in milliseconds. The gap lets
/// the connection idle long enough for the heartbeat and recovery paths
/// of step 20 to run.
const soak_gap_ms: i64 = 20_000;

// -------------------------------------------------------------------------
// The concurrent multi-partition send (epic #40, E9)
// -------------------------------------------------------------------------

/// The context of the concurrent partition sends. Each task owns one slot
/// of the results array, so the tasks need no lock. Each task builds its
/// own producer on the shared client, so the CBS authorizations of the
/// tasks overlap on the one connection.
const PartitionSendCtx = struct {
    client: *eventhubs.Client,
    gpa: std.mem.Allocator,
    io: Io,
    run_id: []const u8,
    results: []?anyerror,
};

/// The one task of the concurrent send: it builds a producer of its own,
/// builds a batch for one partition, adds one stamped event, and sends it.
/// The error, if any, lands in the results slot of the task.
const PartitionSendTask = struct {
    ctx: *PartitionSendCtx,
    partition_id: []const u8,
    index: usize,

    fn run(self: PartitionSendTask) void {
        // One producer per task: the producer serializes the CBS
        // authorizations of its own paths behind its sender map lock, so
        // independent producers are what overlap the token round trips on
        // the one connection. The per-connection CBS authorization mutex
        // serializes them; without it the service answers the overlapping
        // `$cbs` links with a non-retryable NotAllowed and this task
        // records the error.
        var producer = eventhubs.ProducerClient.init(
            self.ctx.gpa,
            self.ctx.io,
            self.ctx.client,
        ) catch |err| {
            self.ctx.results[self.index] = err;
            return;
        };
        defer producer.deinit();

        var batch = producer.createBatch(
            .{ .partition_id = self.partition_id },
            null,
        ) catch |err| {
            self.ctx.results[self.index] = err;
            return;
        };
        defer batch.deinit();

        const stamp = [_]MapEntry{.{
            .key = .{ .symbol = "run-id" },
            .value = .{ .string = self.ctx.run_id },
        }};
        const body = "concurrent partition payload";
        const added = batch.tryAdd(.{ .body = body, .properties = &stamp }) catch |err| {
            self.ctx.results[self.index] = err;
            return;
        };
        if (!added) {
            self.ctx.results[self.index] = error.TestUnexpectedResult;
            return;
        }
        producer.send(batch, null) catch |err| {
            self.ctx.results[self.index] = err;
        };
    }
};

test "one client attaches senders to every partition concurrently with zero failures" {
    const gpa = testing.allocator;
    const io = testing.io;

    var cfg = try harness.config(gpa);
    defer cfg.deinit(gpa);

    var client = try eventhubs.Client.fromConnectionString(gpa, io, cfg.connection_string, .{});
    defer client.deinit();

    const run_id = try harness.runId(gpa, io);
    defer gpa.free(run_id);

    // The partition ids come from the hub properties, never from a
    // hard-coded count. The read runs first, so the connection is open and
    // only the sender attaches and the CBS authorizations overlap.
    var props = try client.getEventHubProperties(null);
    defer props.deinit(gpa);
    // The guard needs more than one partition: with one partition there is
    // no concurrency across partitions to guard (the Rust reference asserts
    // the same).
    try testing.expect(props.partition_ids.len > 1);

    // One task per partition, all attached at once on the one connection.
    // The per-connection CBS authorization mutex serializes the token
    // exchanges; without it the service answers the overlapping `$cbs`
    // links with a non-retryable NotAllowed and this test fails.
    const results = try gpa.alloc(?anyerror, props.partition_ids.len);
    defer gpa.free(results);
    @memset(results, null);

    var ctx = PartitionSendCtx{
        .client = client,
        .gpa = gpa,
        .io = io,
        .run_id = run_id,
        .results = results,
    };
    var group: Io.Group = .init;
    defer group.cancel(io);
    for (props.partition_ids, 0..) |id, index| {
        group.async(io, PartitionSendTask.run, .{PartitionSendTask{
            .ctx = &ctx,
            .partition_id = id,
            .index = index,
        }});
    }
    try group.await(io);

    // Zero failures: every partition sender attached and every send
    // settled.
    for (results) |result| {
        if (result) |err| {
            std.debug.print("concurrent partition send failed: {s}\n", .{@errorName(err)});
            return error.TestUnexpectedResult;
        }
    }
}

// -------------------------------------------------------------------------
// The reconnect soak
// -------------------------------------------------------------------------

test "the reconnect soak runs the send and receive loop when the stress tier is on" {
    try harness.skipUnlessStress();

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
        .key = .{ .symbol = "run-id" },
        .value = .{ .string = run_id },
    }};

    var before = try client.getPartitionProperties("0", null);
    defer before.deinit(gpa);
    const start_sequence = before.last_enqueued_sequence_number;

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

    // The soak: send a small stamped batch, drain whatever arrived, and
    // take an idle gap now and then, so the connection idles and the
    // heartbeat and recovery paths of step 20 run. The loop runs for the
    // soak duration and then stops.
    const started = Io.Timestamp.now(io, .real).toMilliseconds();
    const deadline = started + soak_minutes * 60_000;
    var next_gap = started + soak_gap_period_ms;
    var cycles: usize = 0;

    while (Io.Timestamp.now(io, .real).toMilliseconds() < deadline) {
        var batch = try producer.createBatch(.{ .partition_id = "0" }, null);
        defer batch.deinit();
        const body = "soak payload";
        try testing.expect(try batch.tryAdd(.{ .body = body, .properties = &stamp }));
        try producer.send(batch, null);

        var received = try receiver.receiveBatch(50, 1000, null);
        received.deinit();
        cycles += 1;

        const now = Io.Timestamp.now(io, .real).toMilliseconds();
        if (now >= next_gap) {
            next_gap = now + soak_gap_period_ms;
            try io.sleep(.fromMilliseconds(@intCast(soak_gap_ms)), .awake);
        }
    }
    try testing.expect(cycles > 0);
}
