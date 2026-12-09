//! The receive sample of the amqp module.
//!
//! The program connects to a broker with SASL PLAIN, attaches a receiver to a
//! node address, and accepts the deliveries it reads. It imports the amqp
//! module and nothing else, so it proves the module stands alone.
//!
//! Usage:
//!
//! ```text
//! amqp-receive <host:port> <address> [count]
//! ```
//!
//! The environment must hold `AMQP_SAMPLE_USER` and `AMQP_SAMPLE_PASSWORD`,
//! the identity and the secret of SASL PLAIN. The program never prints the
//! password. `count` is the number of deliveries to accept, and it defaults
//! to 1. The program exits 1 when the wait runs out before it reads `count`
//! deliveries.
//!
//! Example, against the Apache ActiveMQ Artemis interop container:
//!
//! ```text
//! AMQP_SAMPLE_USER=artemis AMQP_SAMPLE_PASSWORD=artemis \
//!   amqp-receive localhost:5672 sample-queue 1
//! ```

const std = @import("std");
const amqp = @import("amqp");

const Io = std.Io;

/// The time that one receive waits for the next delivery.
const receive_timeout: Io.Timeout = .{ .duration = .{ .raw = .fromSeconds(30), .clock = .awake } };

pub fn main(init: std.process.Init) !void {
    const io = init.io;
    const allocator = init.gpa;

    const args = try init.minimal.args.toSlice(init.arena.allocator());
    if (args.len < 3) {
        std.debug.print("usage: {s} <host:port> <address> [count]\n", .{args[0]});
        std.process.exit(2);
    }
    const addr = args[1];
    const source = args[2];
    const count = if (args.len > 3)
        std.fmt.parseInt(usize, args[3], 10) catch {
            std.debug.print("the count must be a number\n", .{});
            std.process.exit(2);
        }
    else
        1;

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

    // Auto-accept stays off, so the program settles each delivery itself.
    var receiver = try amqp.Receiver.attach(session, .{
        .link = .{ .address = source, .name = "amqp-receive-sample" },
        .prefetch = @intCast(count),
        .auto_accept = false,
    });
    errdefer receiver.deinit();

    var received: usize = 0;
    var complete = true;
    while (received < count) {
        const delivery = (try receiver.receive(receive_timeout)) orelse {
            std.debug.print(
                "timed out after {d} of {d} deliveries on {s}\n",
                .{ received, count, source },
            );
            complete = false;
            break;
        };
        defer delivery.deinit();

        // Print the data sections of the delivery, then accept it.
        switch (delivery.message.body) {
            .data => |items| for (items) |item| {
                std.debug.print("received: {s}\n", .{item});
            },
            else => std.debug.print("received: <no data section>\n", .{}),
        }
        try receiver.accept(delivery);
        received += 1;
    }
    std.debug.print("accepted {d} deliveries from {s} on {s}\n", .{ received, addr, source });

    receiver.deinit();
    session.deinit();
    connection.deinit();
    storage.deinit(allocator);
    transport.close();

    if (!complete) std.process.exit(1);
}
