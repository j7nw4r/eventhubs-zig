//! The connection tests of the interoperability tier.
//!
//! One test opens a connection with SASL PLAIN over plain TCP and closes it
//! cleanly. The second test idles past the negotiated idle timeout and then
//! sends, which proves that the heartbeat task of the amqp module keeps the
//! connection alive.

const std = @import("std");
const amqp = @import("amqp");
const harness = @import("harness.zig");

const Allocator = std.mem.Allocator;
const Io = std.Io;
const testing = std.testing;

test "a SASL PLAIN connection opens and closes cleanly against the broker" {
    const gpa = testing.allocator;
    const io = testing.io;
    var cfg = try harness.config(gpa);
    defer cfg.deinit(gpa);

    try harness.run(io, openAndClose, .{ gpa, io, &cfg });
}

fn openAndClose(gpa: Allocator, io: Io, cfg: *const harness.Config) !void {
    var transport = try amqp.transport.Transport.connect(gpa, io, cfg.host, cfg.port, .{
        .tls = .disabled,
        .sasl = cfg.sasl(),
    });
    defer transport.close();

    var connection = try amqp.connection.Connection.open(
        gpa,
        io,
        .of(transport),
        .{},
    );
    defer connection.deinit();

    // The broker answers the open frame with its own container id, and the
    // two values must survive into the running connection.
    try testing.expect(connection.remote_container_id != null);
    try testing.expect(connection.remote_max_frame_size > 0);

    // The clean close of section 2.7.2: the close frame, the answer of the
    // remote peer, and no error.
    try connection.close(null);
}

test "a connection survives an idle period past the idle timeout and still sends" {
    const gpa = testing.allocator;
    const io = testing.io;
    var cfg = try harness.config(gpa);
    defer cfg.deinit(gpa);

    try harness.run(io, idleThenSend, .{ gpa, io, &cfg });
}

/// The number of milliseconds the test idles when the broker reports a very
/// small idle timeout. The floor keeps the idle period meaningful even when
/// the broker names one second or less.
const idle_floor_ms: u64 = 4000;

fn idleThenSend(gpa: Allocator, io: Io, cfg: *const harness.Config) !void {
    var stack: harness.Stack = undefined;
    try stack.start(gpa, io, cfg.*, .{}, .{});
    defer stack.deinit();

    // The heartbeat task of the amqp module runs only when the remote peer
    // asks for an idle timeout. The compose stack of this tier configures the
    // broker to ask for one, so the negotiation must carry a non-zero value.
    const remote_idle_ms = stack.connection.remote_idle_time_out_ms orelse
        return error.TestUnexpectedResult;
    try testing.expect(remote_idle_ms > 0);

    // Idle for three idle timeouts, and not less than the floor. The broker
    // would drop the connection inside one idle timeout without a heartbeat,
    // so a send after this period proves that the heartbeat ran.
    const idle_ms: i64 = @intCast(@max(@as(u64, remote_idle_ms) * 3, idle_floor_ms));
    try io.sleep(.fromMilliseconds(idle_ms), .awake);

    // One send on a fresh link must still work after the idle period.
    const queue_name = try harness.runId(gpa, io, "interop-idle");
    defer gpa.free(queue_name);

    var sender = try amqp.sender.Sender.attach(stack.session, .{
        .link = .{ .address = queue_name, .name = "idle-sender" },
    });
    defer sender.deinit();

    const result = try sender.send("sent after the idle period", .{
        .timeout = harness.timeout(30),
    });
    defer result.deinit();
    try testing.expect(result.outcome == .accepted);
}
