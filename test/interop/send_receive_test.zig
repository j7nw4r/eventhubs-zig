//! The send and receive tests of the interoperability tier.
//!
//! One test sends 50 messages with application properties from a sender link
//! and receives all 50 on a receiver link on the same queue address, with
//! auto-accept. The second test rejects one delivery explicitly.

const std = @import("std");
const amqp = @import("amqp");
const harness = @import("harness.zig");

const Allocator = std.mem.Allocator;
const Io = std.Io;
const testing = std.testing;

/// The number of seconds that one receive waits for the next delivery.
const receive_timeout_seconds: i64 = 30;

test "50 messages with application properties travel from the sender to the receiver" {
    const gpa = testing.allocator;
    const io = testing.io;
    var cfg = try harness.config(gpa);
    defer cfg.deinit(gpa);

    try harness.run(io, roundTrip, .{ gpa, io, &cfg });
}

fn roundTrip(gpa: Allocator, io: Io, cfg: *const harness.Config) !void {
    var stack: harness.Stack = undefined;
    try stack.start(gpa, io, cfg.*, .{}, .{});
    defer stack.deinit();

    const queue_name = try harness.runId(gpa, io, "interop-50");
    defer gpa.free(queue_name);

    var sender = try amqp.sender.Sender.attach(stack.session, .{
        .link = .{ .address = queue_name, .name = "sender-50" },
    });
    defer sender.deinit();

    var receiver = try amqp.receiver.Receiver.attach(stack.session, .{
        .link = .{ .address = queue_name, .name = "receiver-50" },
        .prefetch = 50,
        .auto_accept = true,
    });
    defer receiver.deinit();

    // Send 50 messages, each carrying two application properties: the index
    // of the message and the name of the queue.
    for (0..50) |index| {
        var body_buf: [32]u8 = undefined;
        const body = try std.fmt.bufPrint(&body_buf, "message-{d}", .{index});
        const props = [_]amqp.MapEntry{
            .{ .key = .{ .symbol = "index" }, .value = .{ .ulong = index } },
            .{ .key = .{ .symbol = "queue" }, .value = .{ .string = queue_name } },
        };
        const encoded = try harness.encodeMessage(gpa, body, &props);
        defer gpa.free(encoded);

        const result = try sender.send(encoded, .{ .timeout = harness.timeout(30) });
        defer result.deinit();
        try testing.expect(result.outcome == .accepted);
    }

    // Receive all 50, in order, and assert the bodies and the properties.
    var actual_buf: [64]u8 = undefined;
    var expected_buf: [64]u8 = undefined;
    for (0..50) |index| {
        const delivery = try receiver.receive(harness.timeout(receive_timeout_seconds)) orelse
            return error.TestUnexpectedResult;
        defer delivery.deinit();

        const body = try bodyText(delivery, &actual_buf);
        const expected = try std.fmt.bufPrint(&expected_buf, "message-{d}", .{index});
        try testing.expectEqualStrings(expected, body);

        const index_prop = findProp(delivery.message, "index") orelse
            return error.TestUnexpectedResult;
        try testing.expect(index_prop == .ulong);
        try testing.expectEqual(@as(u64, index), index_prop.ulong);

        const queue_prop = findProp(delivery.message, "queue") orelse
            return error.TestUnexpectedResult;
        try testing.expect(queue_prop == .string);
        try testing.expectEqualStrings(queue_name, queue_prop.string);
    }
}

test "an explicit reject settles one delivery and the link keeps working" {
    const gpa = testing.allocator;
    const io = testing.io;
    var cfg = try harness.config(gpa);
    defer cfg.deinit(gpa);

    try harness.run(io, rejectOne, .{ gpa, io, &cfg });
}

fn rejectOne(gpa: Allocator, io: Io, cfg: *const harness.Config) !void {
    var stack: harness.Stack = undefined;
    try stack.start(gpa, io, cfg.*, .{}, .{});
    defer stack.deinit();

    const queue_name = try harness.runId(gpa, io, "interop-reject");
    defer gpa.free(queue_name);

    var sender = try amqp.sender.Sender.attach(stack.session, .{
        .link = .{ .address = queue_name, .name = "reject-sender" },
    });
    defer sender.deinit();

    // Auto-accept off, so the test chooses the outcome of each delivery.
    var receiver = try amqp.receiver.Receiver.attach(stack.session, .{
        .link = .{ .address = queue_name, .name = "reject-receiver" },
        .prefetch = 10,
        .auto_accept = false,
    });
    defer receiver.deinit();

    const first = try harness.encodeMessage(gpa, "the rejected message", null);
    defer gpa.free(first);
    const first_result = try sender.send(first, .{ .timeout = harness.timeout(30) });
    defer first_result.deinit();
    try testing.expect(first_result.outcome == .accepted);

    const delivery = try receiver.receive(harness.timeout(receive_timeout_seconds)) orelse
        return error.TestUnexpectedResult;
    // Artemis leaves the delivery unsettled for the receiver to settle.
    try testing.expect(!delivery.settled);

    const condition = amqp.performatives.ErrorCondition{
        .condition = .of("amqp:internal-error"),
        .description = "the interoperability tier rejects this delivery",
    };
    try receiver.reject(delivery, condition);
    delivery.deinit();

    // The link must survive the reject: one more message must travel.
    const second = try harness.encodeMessage(gpa, "the message after the reject", null);
    defer gpa.free(second);
    const second_result = try sender.send(second, .{ .timeout = harness.timeout(30) });
    defer second_result.deinit();
    try testing.expect(second_result.outcome == .accepted);

    // A broker redelivery policy may hand the rejected message back once. The
    // test accepts any delivery that is not the second one and fails only
    // when the second one never arrives.
    var body_buf: [64]u8 = undefined;
    var tries: usize = 0;
    while (tries < 5) : (tries += 1) {
        const next = try receiver.receive(harness.timeout(receive_timeout_seconds)) orelse
            return error.TestUnexpectedResult;
        const body = try bodyText(next, &body_buf);
        if (std.mem.eql(u8, body, "the message after the reject")) {
            next.deinit();
            return;
        }
        // A redelivery of the rejected message: discard it and keep looking.
        try receiver.accept(next);
        next.deinit();
    }
    return error.TestUnexpectedResult;
}

// -------------------------------------------------------------------------
// The small helpers
// -------------------------------------------------------------------------

/// Joins the data sections of one delivery into `buf` and returns the text.
fn bodyText(delivery: amqp.receiver.Delivery, buf: []u8) ![]const u8 {
    var len: usize = 0;
    switch (delivery.message.body) {
        .data => |items| for (items) |item| {
            if (len + item.len > buf.len) return error.BodyTooLong;
            @memcpy(buf[len..][0..item.len], item);
            len += item.len;
        },
        else => return error.UnexpectedBody,
    }
    return buf[0..len];
}

/// Returns the value of the application property `key`, or null.
fn findProp(message: amqp.message.Message, key: []const u8) ?amqp.Value {
    const entries = message.application_properties orelse return null;
    for (entries) |entry| {
        if (entry.key == .symbol and std.mem.eql(u8, entry.key.symbol, key)) {
            return entry.value;
        }
    }
    return null;
}
