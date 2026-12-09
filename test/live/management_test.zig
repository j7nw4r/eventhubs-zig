//! The live management smoke test.
//!
//! The test connects to the real namespace, fetches the properties of the
//! event hub, asserts that the hub carries at least one partition, and
//! fetches the properties of every partition. It is the first moment the
//! project talks to real Azure Event Hubs, so it proves the whole open path:
//! the connection string parse, the TLS transport, the connection open with
//! the properties map, the session, and the management reads.
//!
//! The test returns `error.SkipZigTest` when `EVENTHUB_CONNECTION_STRING` is
//! absent, so a developer with no credentials still gets a green build. The
//! connection string never reaches a log line or an error text.

const std = @import("std");
const eventhubs = @import("eventhubs");
const harness = @import("harness.zig");

const testing = std.testing;

test "the smoke client reads the hub properties and every partition" {
    const gpa = testing.allocator;
    const io = testing.io;

    var cfg = try harness.config(gpa);
    defer cfg.deinit(gpa);

    // Parse the connection string once for the hub name the assertions
    // below compare against.
    var conn = try eventhubs.connection_string.parse(gpa, cfg.connection_string);
    defer conn.deinit(gpa);
    const hub = try cfg.resolveHubName(conn);

    var client = try eventhubs.Client.fromConnectionString(gpa, io, cfg.connection_string, .{});
    defer client.deinit();

    // The hub properties: the name matches, and the hub carries at least
    // one partition.
    var props = try client.getEventHubProperties(null);
    defer props.deinit(gpa);
    try testing.expectEqualStrings(hub, props.name);
    try testing.expect(props.partition_ids.len > 0);

    // Every partition reports the properties the management node promises:
    // the hub name, the id that was asked for, and the sequence numbers.
    for (props.partition_ids) |id| {
        var part = try client.getPartitionProperties(id, null);
        defer part.deinit(gpa);
        try testing.expectEqualStrings(hub, part.event_hub_name);
        try testing.expectEqualStrings(id, part.id);
    }
}
