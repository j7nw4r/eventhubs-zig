//! The live limit tests of design.md step 23.
//!
//! The tier proves the size edges of the send path against the service: a
//! single event near the link max-message-size is accepted, an event over
//! the link max is refused locally and the link stays usable, an
//! over-link-max batch request returns `InvalidBatchSize` with the
//! requested size in the diagnostic, a caller batch cap is honored and
//! not silently replaced by the link max, and a batch filled to rejection
//! sends. Every test reads the limit from the attach frame through the
//! producer sizing path, and never from a hard-coded tier constant,
//! because the live namespace is a Dedicated cluster while the emulator
//! is not. The tests return `error.SkipZigTest` when
//! `EVENTHUB_CONNECTION_STRING` is absent. The connection string never
//! reaches a log line or an error text.

const std = @import("std");
const eventhubs = @import("eventhubs");
const harness = @import("harness.zig");

const testing = std.testing;

/// The safety margin between the link max and the near-limit body, in
/// bytes. The encoded message carries a header, a section descriptor, and
/// a length prefix around the body, and the margin covers all of it.
const near_limit_margin = 4096;

/// Returns the link max-message-size that the sender attach frame reports,
/// without a hard-coded tier constant.
///
/// The producer sizing path resolves a caller size against the link max:
/// a request far above any link max fails with `error.InvalidBatchSize`,
/// and the diagnostic carries the link max as `max_allowed`. This is the
/// only way the test tier reads the attach value, and the same read fails
/// loudly when a link reports no max at all.
fn linkMaxMessageSize(producer: *eventhubs.ProducerClient, gpa: std.mem.Allocator) !u64 {
    var diag = eventhubs.errors.Diagnostic.init(gpa);
    defer diag.deinit();

    const batch = producer.createBatch(
        .{ .partition_id = "0", .max_size = 1 << 40 },
        &diag,
    ) catch |err| {
        try testing.expectEqual(error.InvalidBatchSize, err);
        const max = diag.max_allowed orelse return error.TestUnexpectedResult;
        try testing.expect(max > 0);
        return max;
    };
    batch.deinit();
    return error.TestUnexpectedResult;
}

test "an event close to the link max message size is accepted" {
    const gpa = testing.allocator;
    const io = testing.io;

    var cfg = try harness.config(gpa);
    defer cfg.deinit(gpa);

    var client = try eventhubs.Client.fromConnectionString(gpa, io, cfg.connection_string, .{});
    defer client.deinit();
    var producer = try eventhubs.ProducerClient.init(gpa, io, client);
    defer producer.deinit();

    const link_max = try linkMaxMessageSize(producer, gpa);

    const run_id = try harness.runId(gpa, io);
    defer gpa.free(run_id);
    const stamp = [_]eventhubs.amqp.MapEntry{.{
        .key = .{ .symbol = "run-id" },
        .value = .{ .string = run_id },
    }};

    // The body sits one margin below the link max, so the whole encoded
    // message stays under the limit. The service accepts it.
    const body_size = link_max - near_limit_margin;
    const body = try gpa.alloc(u8, body_size);
    defer gpa.free(body);
    @memset(body, 'a');

    const body_sections = [_][]const u8{body};
    const near_event = eventhubs.EventData{
        .body = body,
        .properties = &stamp,
    };
    const message = near_event.toMessage(&body_sections);
    try producer.sendMessage(message, "0", null);
}

test "an event over the link max fails locally and the link stays usable" {
    const gpa = testing.allocator;
    const io = testing.io;

    var cfg = try harness.config(gpa);
    defer cfg.deinit(gpa);

    var client = try eventhubs.Client.fromConnectionString(gpa, io, cfg.connection_string, .{});
    defer client.deinit();
    var producer = try eventhubs.ProducerClient.init(gpa, io, client);
    defer producer.deinit();

    const link_max = try linkMaxMessageSize(producer, gpa);

    const run_id = try harness.runId(gpa, io);
    defer gpa.free(run_id);
    const stamp = [_]eventhubs.amqp.MapEntry{.{
        .key = .{ .symbol = "run-id" },
        .value = .{ .string = run_id },
    }};

    // The oversized event: the local size check refuses it before any
    // wire call, and the diagnostic carries the two numbers.
    const body = try gpa.alloc(u8, link_max + 1024);
    defer gpa.free(body);
    @memset(body, 'b');

    var diag = eventhubs.errors.Diagnostic.init(gpa);
    defer diag.deinit();
    const body_sections = [_][]const u8{body};
    const oversized_event = eventhubs.EventData{
        .body = body,
        .properties = &stamp,
    };
    const oversized = oversized_event.toMessage(&body_sections);
    try testing.expectError(
        error.MessageSizeExceeded,
        producer.sendMessage(oversized, "0", &diag),
    );
    try testing.expect(diag.requested != null);
    try testing.expectEqual(link_max, diag.max_allowed.?);

    // The link stays usable: a small stamped send settles after the
    // refusal.
    var batch = try producer.createBatch(.{ .partition_id = "0" }, null);
    defer batch.deinit();
    try testing.expect(try batch.tryAdd(.{
        .body = "follow-up send after the refusal",
        .properties = &stamp,
    }));
    try producer.send(batch, null);
}

test "an over-link-max batch request returns InvalidBatchSize naming the request" {
    const gpa = testing.allocator;
    const io = testing.io;

    var cfg = try harness.config(gpa);
    defer cfg.deinit(gpa);

    var client = try eventhubs.Client.fromConnectionString(gpa, io, cfg.connection_string, .{});
    defer client.deinit();
    var producer = try eventhubs.ProducerClient.init(gpa, io, client);
    defer producer.deinit();

    const link_max = try linkMaxMessageSize(producer, gpa);

    // The request sits one byte over the link max. The sizing rule
    // refuses it and never clamps it: the error is `InvalidBatchSize`,
    // and the diagnostic names the requested size and the link max.
    var diag = eventhubs.errors.Diagnostic.init(gpa);
    defer diag.deinit();
    const batch = producer.createBatch(
        .{ .partition_id = "0", .max_size = link_max + 1 },
        &diag,
    ) catch |err| {
        try testing.expectEqual(error.InvalidBatchSize, err);
        try testing.expectEqual(link_max + 1, diag.requested.?);
        try testing.expectEqual(link_max, diag.max_allowed.?);
        return;
    };
    batch.deinit();
    return error.TestUnexpectedResult;
}

test "the caller batch cap is honored and the filled batch sends" {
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
    const stamp = [_]eventhubs.amqp.MapEntry{.{
        .key = .{ .symbol = "run-id" },
        .value = .{ .string = run_id },
    }};

    // The caller cap is small: 1 KiB, far under the link max. The cap is
    // kept, not silently replaced by the link max: the fill stops at
    // zero, above zero, and below sixteen events.
    const cap: u64 = 1024;
    var batch = try producer.createBatch(.{ .partition_id = "0", .max_size = cap }, null);
    defer batch.deinit();

    const body = "caller cap payload"; // 18 bytes; the encoding carries the stamp too.
    var added: usize = 0;
    while (try batch.tryAdd(.{ .body = body, .properties = &stamp })) : (added += 1) {
        try testing.expect(added < 16);
    }
    try testing.expect(added > 0);
    try testing.expect(batch.size() <= cap);

    // The filled batch sends.
    try producer.send(batch, null);
}

test "the tryAdd overflow fills the batch to rejection and the batch sends" {
    const gpa = testing.allocator;
    const io = testing.io;

    var cfg = try harness.config(gpa);
    defer cfg.deinit(gpa);

    var client = try eventhubs.Client.fromConnectionString(gpa, io, cfg.connection_string, .{});
    defer client.deinit();
    var producer = try eventhubs.ProducerClient.init(gpa, io, client);
    defer producer.deinit();

    const link_max = try linkMaxMessageSize(producer, gpa);

    const run_id = try harness.runId(gpa, io);
    defer gpa.free(run_id);
    const stamp = [_]eventhubs.amqp.MapEntry{.{
        .key = .{ .symbol = "run-id" },
        .value = .{ .string = run_id },
    }};

    // The batch cap is the link max, the default resolution. The fill
    // stops at the first event that does not fit, and the batch stays
    // exactly as it was at that point (the tryAdd non-mutation rule).
    var batch = try producer.createBatch(.{ .partition_id = "0" }, null);
    defer batch.deinit();

    const body_size: usize = 2048;
    const body = try gpa.alloc(u8, body_size);
    defer gpa.free(body);
    @memset(body, 'c');

    var added: usize = 0;
    while (try batch.tryAdd(.{ .body = body, .properties = &stamp })) : (added += 1) {
        // A bound that the arithmetic cannot cross: no hub reports a max
        // above this many 2 KiB events.
        try testing.expect(added < 100_000);
    }
    try testing.expect(added > 0);
    try testing.expect(batch.size() <= link_max);

    // The rejected event leaves the batch unchanged, and the filled batch
    // sends. The batch resets with the envelope, so it is empty after.
    try producer.send(batch, null);
    try testing.expect(batch.isEmpty());
}
