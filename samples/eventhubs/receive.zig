//! The Event Hubs receive sample: connect with a connection string, capture
//! the tail of one partition, and read the events that arrive after it.
//!
//! The README quickstart quotes this program; keep the two in sync. Run it
//! against the emulator (see docs/testing.md):
//!
//! ```sh
//! EVENTHUB_CONNECTION_STRING='Endpoint=sb://localhost;EntityPath=eh1;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=emulator;UseDevelopmentEmulator=true' \
//! zig build run-sample-receive
//! ```
//!
//! An optional first argument names the partition to read; the default is
//! `"0"`. The delivery wait caps at 10 seconds: a quiet partition returns
//! an empty batch, which is a normal return, not an error.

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
            \\  zig build run-sample-receive [partition-id]
            \\
        , .{});
        std.process.exit(1);
    };

    var args = try std.process.Args.Iterator.initAllocator(init.minimal.args, gpa);
    defer args.deinit();
    _ = args.skip(); // argv[0]
    const partition_id = args.next() orelse "0";

    var client = try eventhubs.Client.fromConnectionString(gpa, io, conn_str, .{});
    // The teardown defers below run in reverse: the producer or the
    // receiver is freed first, then the client runs its close handshake.
    defer {
        client.close();
        client.deinit();
    }

    // Capture the tail of the partition before the read starts. The read
    // starts after this position, so the sample reads only what arrives
    // after it opens, not the retention backlog.
    var tail = try client.getPartitionProperties(partition_id, null);
    defer tail.deinit(gpa);
    std.debug.print("partition {s}: last enqueued sequence {d}, reading from there\n", .{
        tail.id,
        tail.last_enqueued_sequence_number,
    });

    // The attach is eager: an unknown partition or consumer group fails
    // here, where the caller is. The default consumer group is
    // "$Default"; the emulator creates it automatically.
    var receiver = try eventhubs.PartitionReceiver.init(
        gpa,
        io,
        client,
        null,
        partition_id,
        .{ .sequence_number = .{
            .value = tail.last_enqueued_sequence_number,
            .inclusive = false,
        } },
        .{},
        null,
    );
    defer receiver.deinit();

    var received = try receiver.receiveBatch(10, 10_000, null);
    defer received.deinit();

    if (received.events.len == 0) {
        std.debug.print("no events within 10 s; run the send sample first\n", .{});
        return;
    }
    for (received.events) |event_data| {
        std.debug.print("seq {?d} body: {s}\n", .{ event_data.sequence_number, event_data.body });
    }
}
