//! The large message test of the interoperability tier.
//!
//! One test sends and receives a single message that is larger than the
//! negotiated maximum frame size, so the multi-frame transfer of section
//! 2.7.5 runs in both directions: the sender splits the payload into transfer
//! frames, and the broker splits its answer the same way.

const std = @import("std");
const amqp = @import("amqp");
const harness = @import("harness.zig");

const Allocator = std.mem.Allocator;
const Io = std.Io;
const testing = std.testing;

test "a message larger than the max frame size travels in both directions" {
    const gpa = testing.allocator;
    const io = testing.io;
    var cfg = try harness.config(gpa);
    defer cfg.deinit(gpa);

    try harness.run(io, largeMessage, .{ gpa, io, &cfg });
}

/// The size of the payload in octets. It is larger than the 65536 octet
/// maximum frame size that both peers negotiate by default, so the payload
/// must split into several transfer frames in both directions.
const payload_size: usize = 3 * 65536 + 4096;

fn largeMessage(gpa: Allocator, io: Io, cfg: *const harness.Config) !void {
    var stack: harness.Stack = undefined;
    try stack.start(gpa, io, cfg.*, .{}, .{});
    defer stack.deinit();

    // The sender splits a payload at the maximum frame size of the remote
    // peer, so the payload must pass that value for the transfer to split.
    const remote_frame_size = stack.connection.remote_max_frame_size;
    try testing.expect(payload_size > remote_frame_size);
    // The receiver reads frames up to the size this peer asked for, and the
    // broker must respect it, or the reassembly of the delivery never runs.
    const local_frame_size = stack.connection.local_max_frame_size;
    try testing.expect(payload_size > local_frame_size);

    const queue_name = try harness.runId(gpa, io, "interop-large");
    defer gpa.free(queue_name);

    var sender = try amqp.sender.Sender.attach(stack.session, .{
        .link = .{ .address = queue_name, .name = "large-sender" },
    });
    defer sender.deinit();

    var receiver = try amqp.receiver.Receiver.attach(stack.session, .{
        .link = .{ .address = queue_name, .name = "large-receiver" },
        .prefetch = 1,
        .auto_accept = true,
    });
    defer receiver.deinit();

    // A deterministic payload, so a failure names the offset that differs.
    const payload = try gpa.alloc(u8, payload_size);
    defer gpa.free(payload);
    for (payload, 0..) |*byte, i| {
        byte.* = @intCast(i % 251);
    }

    const encoded = try harness.encodeMessage(gpa, payload, null);
    defer gpa.free(encoded);

    const result = try sender.send(encoded, .{ .timeout = harness.timeout(60) });
    defer result.deinit();
    try testing.expect(result.outcome == .accepted);

    const delivery = try receiver.receive(harness.timeout(60)) orelse
        return error.TestUnexpectedResult;
    defer delivery.deinit();

    // The receiver joined every transfer frame of the delivery back into the
    // message the sender encoded, and the body sections carry the payload.
    switch (delivery.message.body) {
        .data => |items| {
            var offset: usize = 0;
            for (items) |item| {
                try testing.expectEqualSlices(u8, payload[offset..][0..item.len], item);
                offset += item.len;
            }
            try testing.expectEqual(payload_size, offset);
        },
        else => return error.UnexpectedBody,
    }
}
