//! The Event Hubs send sample: connect with a connection string and send a
//! small batch to one hub.
//!
//! The README quickstart quotes this program; keep the two in sync. Run it
//! against the emulator (see docs/testing.md):
//!
//! ```sh
//! EVENTHUB_CONNECTION_STRING='Endpoint=sb://localhost;EntityPath=eh1;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=emulator;UseDevelopmentEmulator=true' \
//! zig build run-sample-send
//! ```
//!
//! An optional first argument names the fixed partition the batch targets.
//! Without it the service routes the events. The connection string is a
//! secret: the sample never prints it.

const std = @import("std");
const eventhubs = @import("eventhubs");

pub fn main(init: std.process.Init) !void {
    const gpa = init.gpa;
    const io = init.io;

    // The connection string carries the endpoint, the credential, and the
    // hub name. The emulator string ends with UseDevelopmentEmulator=true,
    // which moves the client to plain TCP on port 5672.
    const conn_str = init.environ_map.get("EVENTHUB_CONNECTION_STRING") orelse {
        std.debug.print(
            \\set EVENTHUB_CONNECTION_STRING first, and run:
            \\  zig build run-sample-send [partition-id]
            \\
        , .{});
        std.process.exit(1);
    };

    var args = try std.process.Args.Iterator.initAllocator(init.minimal.args, gpa);
    defer args.deinit();
    _ = args.skip(); // argv[0]
    const partition_id = args.next();

    var client = try eventhubs.Client.fromConnectionString(gpa, io, conn_str, .{});
    // The teardown defers below run in reverse: the producer or the
    // receiver is freed first, then the client runs its close handshake.
    defer {
        client.close();
        client.deinit();
    }
    var producer = try eventhubs.ProducerClient.init(gpa, io, client);
    defer producer.deinit();

    // Build one size-checked batch and add three events. The partition id
    // and the partition key are mutually exclusive; this sample sets only
    // the partition id when the caller passes one. An event without a
    // message id gets an auto-generated UUID v4.
    var batch = try producer.createBatch(.{ .partition_id = partition_id }, null);
    defer batch.deinit();

    for (0..3) |i| {
        const body = try std.fmt.allocPrint(gpa, "hello from eventhubs-zig #{d}", .{i});
        defer gpa.free(body);
        const added = try batch.tryAdd(.{ .body = body });
        if (!added) return error.MessageSizeExceeded;
    }
    std.debug.print("sending {d} events ({d} bytes)\n", .{ batch.len(), batch.size() });

    // The send runs inside the retry loop; the outcome policy is strict:
    // rejected, modified, or released all surface as errors.
    try producer.send(batch, null);
    std.debug.print("send complete; the receive sample can read the events back\n", .{});
}
