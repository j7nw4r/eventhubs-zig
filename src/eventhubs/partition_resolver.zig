//! The partition assignment of the buffered producer client.
//!
//! The resolver holds the partition ids that the client read when it opened,
//! and it assigns a partition in one of two ways:
//!
//! * Round robin, when the caller gives no partition id and no partition key.
//! * A hash of the partition key, when the caller gives a partition key.
//!
//! The hash is the Jenkins lookup3 hash of the `partition_hash` module, which
//! matches the other Azure SDKs and the Event Hubs gateway. Two clients in two
//! languages send the same partition key to the same partition. The resolver
//! never re-reads the partition list: a partition that the service adds later
//! stays unused until the application opens a new client.
//!
//! Reference port: the Rust SDK's `partition_resolver.rs` at commit 80da5a3c,
//! https://github.com/Azure/azure-sdk-for-rust/blob/80da5a3c/sdk/eventhubs/azure_messaging_eventhubs/src/producer/buffered/partition_resolver.rs

const std = @import("std");
const partition_hash = @import("partition_hash.zig");

/// Assigns events to the partitions of one event hub.
///
/// Build it with `init` over the partition ids of the hub. The ids are
/// borrowed and must outlive the resolver. The round-robin counter is atomic,
/// so several tasks can enqueue through one resolver.
pub const PartitionResolver = struct {
    /// The partition ids, in the order the service reported them. Borrowed.
    partitions: []const []const u8,
    /// The round-robin cursor. It wraps; a wrap changes which partition
    /// follows which, but every index stays inside the partition range.
    next: std.atomic.Value(usize),

    /// Builds a resolver over the given partition ids. The caller must supply
    /// at least one partition id.
    pub fn init(partitions: []const []const u8) PartitionResolver {
        std.debug.assert(partitions.len > 0);
        return .{
            .partitions = partitions,
            .next = .init(0),
        };
    }

    /// Returns true when the given partition id is one of the known
    /// partitions.
    pub fn contains(self: PartitionResolver, partition_id: []const u8) bool {
        for (self.partitions) |id| {
            if (std.mem.eql(u8, id, partition_id)) return true;
        }
        return false;
    }

    /// Assigns the next partition in round-robin order.
    pub fn assignRoundRobin(self: *PartitionResolver) []const u8 {
        const index = self.next.fetchAdd(1, .monotonic);
        return self.partitions[index % self.partitions.len];
    }

    /// Assigns the partition that the partition key hashes to. The rule is
    /// the `@abs(@rem(hashed, count))` rule of the `partition_hash` module,
    /// so a negative hash still lands inside the partition range.
    pub fn assignForKey(self: *PartitionResolver, partition_key: []const u8) []const u8 {
        const index = partition_hash.partition_index(
            partition_hash.hash(partition_key),
            @intCast(self.partitions.len),
        );
        return self.partitions[index];
    }
};

// The tests mirror the resolver tests of the Rust SDK's
// `partition_resolver.rs`. The hash vectors themselves are pinned by
// `partition_hash.zig`; they are not repeated here.

const testing = std.testing;

/// The partition id strings the tests use, "0" through "31", generated at
/// compile time so no test allocates.
const id_strings: [32][]const u8 = blk: {
    @setEvalBranchQuota(10_000);
    var ids: [32][]const u8 = undefined;
    var i: usize = 0;
    while (i < 32) : (i += 1) {
        ids[i] = std.fmt.comptimePrint("{d}", .{i});
    }
    break :blk ids;
};

fn idsFor(count: usize) []const []const u8 {
    return id_strings[0..count];
}

test "round robin walks every partition then wraps" {
    const ids = idsFor(4);
    var resolver = PartitionResolver.init(ids);

    var first: [4][]const u8 = undefined;
    for (&first) |*slot| slot.* = resolver.assignRoundRobin();
    try testing.expectEqualStrings("0", first[0]);
    try testing.expectEqualStrings("1", first[1]);
    try testing.expectEqualStrings("2", first[2]);
    try testing.expectEqualStrings("3", first[3]);

    // The next pass repeats the same order.
    var second: [4][]const u8 = undefined;
    for (&second) |*slot| slot.* = resolver.assignRoundRobin();
    for (first, second) |a, b| try testing.expectEqualStrings(a, b);
}

test "round robin with one partition always returns it" {
    const ids = idsFor(1);
    var resolver = PartitionResolver.init(ids);
    var i: usize = 0;
    while (i < 5) : (i += 1) {
        try testing.expectEqualStrings("0", resolver.assignRoundRobin());
    }
}

test "key assignment is stable" {
    const ids = idsFor(8);
    var resolver = PartitionResolver.init(ids);
    const first = resolver.assignForKey("some-key");
    var i: usize = 0;
    while (i < 5) : (i += 1) {
        try testing.expectEqualStrings(first, resolver.assignForKey("some-key"));
    }
}

test "key assignment stays in range" {
    // A key whose hash is negative must still map into the partition range,
    // for every partition count from 1 to 32. The keys below include the
    // negative-hash vectors of partition_hash.zig and the empty key.
    const keys = [_][]const u8{ "7", "FWfAT", "p4*!jioeO/z-!-;w:dh", "", "$0cb" };
    var count: usize = 1;
    while (count <= 32) : (count += 1) {
        const ids = idsFor(@intCast(count));
        var resolver = PartitionResolver.init(ids);
        for (keys) |key| {
            const assigned = resolver.assignForKey(key);
            try testing.expect(resolver.contains(assigned));
        }
    }
}

test "contains reports known partitions" {
    const ids = idsFor(3);
    var resolver = PartitionResolver.init(ids);
    try testing.expect(resolver.contains("0"));
    try testing.expect(resolver.contains("2"));
    try testing.expect(!resolver.contains("3"));
    try testing.expect(!resolver.contains("not-a-partition"));
}
