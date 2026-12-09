//! The send sample of the amqp module.
//!
//! The program connects to a broker with SASL PLAIN and sends one message to
//! a node address. It imports the amqp module and nothing else, so it proves
//! the module stands alone.
//!
//! Usage:
//!
//! ```text
//! amqp-send <host:port> <address> [body]
//! ```
//!
//! The environment must hold `AMQP_SAMPLE_USER` and `AMQP_SAMPLE_PASSWORD`,
//! the identity and the secret of SASL PLAIN. The program never prints the
//! password.
//!
//! Example, against the Apache ActiveMQ Artemis interop container:
//!
//! ```text
//! AMQP_SAMPLE_USER=artemis AMQP_SAMPLE_PASSWORD=artemis \
//!   amqp-send localhost:5672 sample-queue "hello"
//! ```

const std = @import("std");
const amqp = @import("amqp");

const Allocator = std.mem.Allocator;
const Io = std.Io;

/// The time that the send waits for the credit and the disposition.
const send_timeout: Io.Timeout = .{ .duration = .{ .raw = .fromSeconds(30), .clock = .awake } };

pub fn main(init: std.process.Init) !void {
    const io = init.io;
    const allocator = init.gpa;

    const args = try init.minimal.args.toSlice(init.arena.allocator());
    if (args.len < 3) {
        std.debug.print("usage: {s} <host:port> <address> [body]\n", .{args[0]});
        std.process.exit(2);
    }
    const addr = args[1];
    const target = args[2];
    const body = if (args.len > 3) args[3] else "hello from the amqp send sample";

    const user = init.environ_map.get("AMQP_SAMPLE_USER") orelse {
        std.debug.print("the environment must hold AMQP_SAMPLE_USER\n", .{});
        std.process.exit(2);
    };
    const password = init.environ_map.get("AMQP_SAMPLE_PASSWORD") orelse {
        std.debug.print("the environment must hold AMQP_SAMPLE_PASSWORD\n", .{});
        std.process.exit(2);
    };

    const colon = std.mem.lastIndexOfScalar(u8, addr, ':') orelse {
        std.debug.print("the address must be host:port\n", .{});
        std.process.exit(2);
    };
    const host = addr[0..colon];
    const port = std.fmt.parseInt(u16, addr[colon + 1 ..], 10) catch {
        std.debug.print("the port must be a number\n", .{});
        std.process.exit(2);
    };

    // Connect with plain TCP and SASL PLAIN, open the connection, and begin
    // one session. The errdefer chain tears the stack down in reverse order
    // of registration, which is the order the module requires: link first,
    // then session, then connection, then the queue memory, then the
    // transport. The success path repeats that order at the end of main.
    const session_options: amqp.SessionOptions = .{};
    var storage = try amqp.SessionStorage.init(allocator, @intCast(session_options.incoming_window));
    errdefer storage.deinit(allocator);

    const transport = try amqp.Transport.connect(allocator, io, host, port, .{
        .tls = .disabled,
        .sasl = .{ .plain = .{ .authcid = user, .password = password } },
    });
    errdefer transport.close();
    const connection = try amqp.Connection.open(allocator, io, amqp.Stream.of(transport), .{});
    errdefer connection.deinit();
    const session = try amqp.Session.begin(connection, &storage, .{});
    errdefer session.deinit();

    var sender = try amqp.Sender.attach(session, .{
        .link = .{ .address = target, .name = "amqp-send-sample" },
    });
    errdefer sender.deinit();

    // Build one message of format 0 that carries the body as its data
    // section, and encode it into a buffer that the send owns until it
    // returns.
    const message: amqp.Message = .{ .body = .{ .data = &.{body} } };
    const encoded = try allocator.alloc(u8, try message.encodedSize());
    defer allocator.free(encoded);
    var writer: std.Io.Writer = .fixed(encoded);
    try message.encode(&writer);

    const result = try sender.send(encoded, .{ .timeout = send_timeout });
    defer result.deinit();

    const accepted = result.outcome == .accepted;
    if (!accepted) std.debug.print("the broker did not accept the message\n", .{});
    std.debug.print("sent {d} bytes to {s} on {s}\n", .{ encoded.len, addr, target });

    sender.deinit();
    session.deinit();
    connection.deinit();
    storage.deinit(allocator);
    transport.close();

    if (!accepted) std.process.exit(1);
}
