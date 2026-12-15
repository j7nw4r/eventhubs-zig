//! The checkpoint data models.
//!
//! This module holds the two records the checkpoint store exchanges,
//! `Checkpoint` and `Ownership`, and the blob key builders that turn a
//! record's location into the byte-exact key the stores persist under. The
//! key layout is
//! `{fqdn}/{hub}/{group}/{checkpoint|ownership}/{partition_id}`: the fully
//! qualified namespace, the event hub name, and the consumer group fold to
//! lowercase ASCII, and the partition id keeps its case. The fold is what
//! keeps one Event Hub on one key set when a deployment spells the consumer
//! group `$Default` on one run and `$default` on the next; Event Hubs treats
//! the consumer group as case insensitive. The fold applies to ASCII letters
//! only and leaves every other byte alone.
//!
//! A record handed to a store operation is borrowed: the store copies what it
//! keeps. A record a store operation returns is owned: free it with `deinit`
//! and give the allocator the operation was given.
//!
//! Reference port: the Rust SDK's `src/event_processor/models.rs` at commit
//! 80da5a3c,
//! https://github.com/Azure/azure-sdk-for-rust/blob/80da5a3c/sdk/eventhubs/azure_messaging_eventhubs/src/event_processor/models.rs

const std = @import("std");

const Allocator = std.mem.Allocator;

/// The error a blob key builder reports. Zig error values carry no payload,
/// so the name of the empty field does not travel with the error value.
pub const BlobKeyError = error{
    /// A required key field is empty.
    EmptyField,
} || std.mem.Allocator.Error;

/// The last processed position of one partition, as the checkpoint store
/// persists it. `offset` is the service offset string of the last processed
/// event and `sequence_number` its sequence number; both are absent until
/// the processor commits a position.
pub const Checkpoint = struct {
    /// The fully qualified namespace of the Event Hub.
    fully_qualified_namespace: []const u8,
    /// The name of the Event Hub.
    event_hub_name: []const u8,
    /// The name of the consumer group.
    consumer_group: []const u8,
    /// The identifier of the partition.
    partition_id: []const u8,
    /// The offset of the last processed event, when one is committed.
    offset: ?[]const u8,
    /// The sequence number of the last processed event, when one is
    /// committed.
    sequence_number: ?i64,

    /// Copy the record, allocating every slice from `gpa`. The copy owns
    /// its slices and is freed with `deinit`.
    pub fn clone(self: Checkpoint, gpa: Allocator) !Checkpoint {
        const fully_qualified_namespace = try gpa.dupe(u8, self.fully_qualified_namespace);
        errdefer gpa.free(fully_qualified_namespace);
        const event_hub_name = try gpa.dupe(u8, self.event_hub_name);
        errdefer gpa.free(event_hub_name);
        const consumer_group = try gpa.dupe(u8, self.consumer_group);
        errdefer gpa.free(consumer_group);
        const partition_id = try gpa.dupe(u8, self.partition_id);
        errdefer gpa.free(partition_id);
        const offset = if (self.offset) |value|
            try gpa.dupe(u8, value)
        else
            null;
        return .{
            .fully_qualified_namespace = fully_qualified_namespace,
            .event_hub_name = event_hub_name,
            .consumer_group = consumer_group,
            .partition_id = partition_id,
            .offset = offset,
            .sequence_number = self.sequence_number,
        };
    }

    /// Free the slices the record owns. Free the copy `clone` produced, with
    /// the allocator `clone` was given.
    pub fn deinit(self: Checkpoint, gpa: Allocator) void {
        gpa.free(self.fully_qualified_namespace);
        gpa.free(self.event_hub_name);
        gpa.free(self.consumer_group);
        gpa.free(self.partition_id);
        if (self.offset) |offset| gpa.free(offset);
    }
};

/// The ownership of one partition by one consumer of a consumer group.
/// `owner_id` absent means the partition is released: the record stays in
/// the store with no owner, so another processor can claim it immediately
/// without waiting for ownership expiration. `etag` is the store's version
/// of the record: every write rotates it, and an update that carries a stale
/// ETag loses the claim instead of overwriting the record.
/// `last_modified_time` is milliseconds after the Unix epoch.
pub const Ownership = struct {
    /// The fully qualified namespace of the Event Hub.
    fully_qualified_namespace: []const u8,
    /// The name of the Event Hub.
    event_hub_name: []const u8,
    /// The name of the consumer group.
    consumer_group: []const u8,
    /// The identifier of the partition.
    partition_id: []const u8,
    /// The identifier of the owning consumer, when the partition is owned.
    owner_id: ?[]const u8,
    /// The store's ETag of the record, when the record exists.
    etag: ?[]const u8,
    /// The last modification time, in milliseconds after the Unix epoch.
    last_modified_time: ?i64,

    /// Copy the record, allocating every slice from `gpa`. The copy owns
    /// its slices and is freed with `deinit`.
    pub fn clone(self: Ownership, gpa: Allocator) !Ownership {
        const fully_qualified_namespace = try gpa.dupe(u8, self.fully_qualified_namespace);
        errdefer gpa.free(fully_qualified_namespace);
        const event_hub_name = try gpa.dupe(u8, self.event_hub_name);
        errdefer gpa.free(event_hub_name);
        const consumer_group = try gpa.dupe(u8, self.consumer_group);
        errdefer gpa.free(consumer_group);
        const partition_id = try gpa.dupe(u8, self.partition_id);
        errdefer gpa.free(partition_id);
        const owner_id = if (self.owner_id) |value|
            try gpa.dupe(u8, value)
        else
            null;
        // The ETag copy below can fail after this one succeeds, so the
        // owner id needs its own cleanup.
        errdefer if (owner_id) |value| gpa.free(value);
        const etag = if (self.etag) |value|
            try gpa.dupe(u8, value)
        else
            null;
        return .{
            .fully_qualified_namespace = fully_qualified_namespace,
            .event_hub_name = event_hub_name,
            .consumer_group = consumer_group,
            .partition_id = partition_id,
            .owner_id = owner_id,
            .etag = etag,
            .last_modified_time = self.last_modified_time,
        };
    }

    /// Free the slices the record owns. Free the copy `clone` produced, with
    /// the allocator `clone` was given.
    pub fn deinit(self: Ownership, gpa: Allocator) void {
        gpa.free(self.fully_qualified_namespace);
        gpa.free(self.event_hub_name);
        gpa.free(self.consumer_group);
        gpa.free(self.partition_id);
        if (self.owner_id) |owner_id| gpa.free(owner_id);
        if (self.etag) |etag| gpa.free(etag);
    }
};

// ---------------------------------------------------------------------
// The blob key builders
// ---------------------------------------------------------------------

/// The record kind that marks a checkpoint key: the layout is
/// `{fqdn}/{hub}/{group}/checkpoint/{partition_id}`.
const checkpoint_kind = "checkpoint";

/// The record kind that marks an ownership key: the layout is
/// `{fqdn}/{hub}/{group}/ownership/{partition_id}`.
const ownership_kind = "ownership";

/// Fold ASCII letters to lowercase in place. Every other byte stays as it
/// is: the fold is an ASCII fold, not a Unicode fold, because the service
/// limits the three key names to ASCII.
fn foldToLowercase(text: []u8) void {
    for (text) |*byte| byte.* = std.ascii.toLower(byte.*);
}

/// Build the checkpoint blob key prefix `{fqdn}/{hub}/{group}/checkpoint/`.
///
/// The fully qualified namespace, the event hub name, and the consumer group
/// fold to lowercase ASCII, and every other byte stays as it is. Event Hubs
/// treats these three names as case insensitive, so the fold keeps one
/// prefix for one Event Hub: a deployment that spells the consumer group
/// `$Default` on one run and `$default` on the next lands on one key set.
/// An empty required field reports `error.EmptyField`.
pub fn checkpointBlobPrefix(
    gpa: Allocator,
    fully_qualified_namespace: []const u8,
    event_hub_name: []const u8,
    consumer_group: []const u8,
) BlobKeyError![]u8 {
    if (fully_qualified_namespace.len == 0 or event_hub_name.len == 0 or
        consumer_group.len == 0) return error.EmptyField;
    const prefix = try std.fmt.allocPrint(
        gpa,
        "{s}/{s}/{s}/{s}/",
        .{ fully_qualified_namespace, event_hub_name, consumer_group, checkpoint_kind },
    );
    // The kind segment is already lowercase, so folding the whole prefix
    // folds exactly the three caller-supplied segments.
    foldToLowercase(prefix);
    return prefix;
}

/// Build the ownership blob key prefix `{fqdn}/{hub}/{group}/ownership/`.
///
/// The fold and the empty-field rule are the checkpoint prefix's.
pub fn ownershipBlobPrefix(
    gpa: Allocator,
    fully_qualified_namespace: []const u8,
    event_hub_name: []const u8,
    consumer_group: []const u8,
) BlobKeyError![]u8 {
    if (fully_qualified_namespace.len == 0 or event_hub_name.len == 0 or
        consumer_group.len == 0) return error.EmptyField;
    const prefix = try std.fmt.allocPrint(
        gpa,
        "{s}/{s}/{s}/{s}/",
        .{ fully_qualified_namespace, event_hub_name, consumer_group, ownership_kind },
    );
    foldToLowercase(prefix);
    return prefix;
}

/// Build the full checkpoint blob key
/// `{fqdn}/{hub}/{group}/checkpoint/{partition_id}`.
///
/// The first three segments fold to lowercase ASCII; the partition id keeps
/// its case. An empty required field reports `error.EmptyField`. The caller
/// owns the result.
pub fn checkpointBlobKey(
    gpa: Allocator,
    fully_qualified_namespace: []const u8,
    event_hub_name: []const u8,
    consumer_group: []const u8,
    partition_id: []const u8,
) BlobKeyError![]u8 {
    if (fully_qualified_namespace.len == 0 or event_hub_name.len == 0 or
        consumer_group.len == 0 or partition_id.len == 0) return error.EmptyField;
    const prefix = try checkpointBlobPrefix(gpa, fully_qualified_namespace, event_hub_name, consumer_group);
    // The key is a fresh allocation; the prefix is scratch either way.
    defer gpa.free(prefix);
    return std.fmt.allocPrint(gpa, "{s}{s}", .{ prefix, partition_id });
}

/// Build the full ownership blob key
/// `{fqdn}/{hub}/{group}/ownership/{partition_id}`.
///
/// The fold, the case rule, and the empty-field rule are the checkpoint
/// key's. The caller owns the result.
pub fn ownershipBlobKey(
    gpa: Allocator,
    fully_qualified_namespace: []const u8,
    event_hub_name: []const u8,
    consumer_group: []const u8,
    partition_id: []const u8,
) BlobKeyError![]u8 {
    if (fully_qualified_namespace.len == 0 or event_hub_name.len == 0 or
        consumer_group.len == 0 or partition_id.len == 0) return error.EmptyField;
    const prefix = try ownershipBlobPrefix(gpa, fully_qualified_namespace, event_hub_name, consumer_group);
    // The key is a fresh allocation; the prefix is scratch either way.
    defer gpa.free(prefix);
    return std.fmt.allocPrint(gpa, "{s}{s}", .{ prefix, partition_id });
}

// The tests mirror the key-fold table of the Rust SDK's
// `src/event_processor/models.rs`. The fold is load bearing for the blob
// checkpoint store (#75): the same Event Hub must land on one key set no
// matter how the caller spells the three case insensitive segments.

const testing = std.testing;

const ns_mixed = "NS-Test.ServiceBus.Windows.Net";
const ns_lower = "ns-test.servicebus.windows.net";
const hub_mixed = "My-EventHub";
const hub_lower = "my-eventhub";
const group_mixed = "$Default";
const group_lower = "$default";
const partition = "Partition-A";

// Each of the three key fields folds to lowercase on its own, so a
// difference in one field cannot move the blob key.
test "each key field folds to lowercase on its own" {
    const Row = struct {
        label: []const u8,
        fqdn: []const u8,
        hub: []const u8,
        group: []const u8,
    };
    const rows = [_]Row{
        .{ .label = "namespace only", .fqdn = ns_mixed, .hub = hub_lower, .group = group_lower },
        .{ .label = "event hub name only", .fqdn = ns_lower, .hub = hub_mixed, .group = group_lower },
        .{ .label = "consumer group only", .fqdn = ns_lower, .hub = hub_lower, .group = group_mixed },
        .{ .label = "all three", .fqdn = ns_mixed, .hub = hub_mixed, .group = group_mixed },
    };
    const expected_checkpoint = ns_lower ++ "/" ++ hub_lower ++ "/" ++ group_lower ++ "/checkpoint/";
    const expected_ownership = ns_lower ++ "/" ++ hub_lower ++ "/" ++ group_lower ++ "/ownership/";

    // One run reports every row, so a partial fold shows all of its damage
    // at once.
    var mismatches: std.ArrayListUnmanaged([]const u8) = .empty;
    defer mismatches.deinit(testing.allocator);
    for (rows) |row| {
        const checkpoint = try checkpointBlobPrefix(testing.allocator, row.fqdn, row.hub, row.group);
        defer testing.allocator.free(checkpoint);
        if (!std.mem.eql(u8, checkpoint, expected_checkpoint)) {
            try mismatches.append(testing.allocator, row.label);
        }
        const ownership = try ownershipBlobPrefix(testing.allocator, row.fqdn, row.hub, row.group);
        defer testing.allocator.free(ownership);
        if (!std.mem.eql(u8, ownership, expected_ownership)) {
            try mismatches.append(testing.allocator, row.label);
        }
    }
    try testing.expectEqual(@as(usize, 0), mismatches.items.len);
}

test "the checkpoint blob key folds the key and keeps the partition id case" {
    const key = try checkpointBlobKey(
        testing.allocator,
        ns_mixed,
        hub_mixed,
        group_mixed,
        partition,
    );
    defer testing.allocator.free(key);
    try testing.expectEqualStrings(
        "ns-test.servicebus.windows.net/my-eventhub/$default/checkpoint/Partition-A",
        key,
    );
}

test "the ownership blob key folds the key and keeps the partition id case" {
    const key = try ownershipBlobKey(
        testing.allocator,
        ns_mixed,
        hub_mixed,
        group_mixed,
        partition,
    );
    defer testing.allocator.free(key);
    try testing.expectEqualStrings(
        "ns-test.servicebus.windows.net/my-eventhub/$default/ownership/Partition-A",
        key,
    );
}

// Two callers that spell the same Event Hub with a different case must land
// on one key set.
test "the blob key is stable across input case" {
    const mixed_group_checkpoint = try checkpointBlobKey(
        testing.allocator,
        ns_lower,
        hub_lower,
        group_mixed,
        partition,
    );
    defer testing.allocator.free(mixed_group_checkpoint);
    const lower_group_checkpoint = try checkpointBlobKey(
        testing.allocator,
        ns_lower,
        hub_lower,
        group_lower,
        partition,
    );
    defer testing.allocator.free(lower_group_checkpoint);
    try testing.expectEqualStrings(lower_group_checkpoint, mixed_group_checkpoint);

    const mixed_group_ownership = try ownershipBlobKey(
        testing.allocator,
        ns_lower,
        hub_lower,
        group_mixed,
        partition,
    );
    defer testing.allocator.free(mixed_group_ownership);
    const lower_group_ownership = try ownershipBlobKey(
        testing.allocator,
        ns_lower,
        hub_lower,
        group_lower,
        partition,
    );
    defer testing.allocator.free(lower_group_ownership);
    try testing.expectEqualStrings(lower_group_ownership, mixed_group_ownership);

    const mixed_ns = try checkpointBlobKey(
        testing.allocator,
        ns_mixed,
        hub_lower,
        group_lower,
        partition,
    );
    defer testing.allocator.free(mixed_ns);
    try testing.expectEqualStrings(lower_group_checkpoint, mixed_ns);

    const mixed_hub = try checkpointBlobKey(
        testing.allocator,
        ns_lower,
        hub_mixed,
        group_lower,
        partition,
    );
    defer testing.allocator.free(mixed_hub);
    try testing.expectEqualStrings(lower_group_checkpoint, mixed_hub);
}

// An empty key field stays an error. Zig error values carry no payload, so
// the test pins the error, not a message.
test "the blob key builders reject empty fields" {
    try testing.expectError(
        error.EmptyField,
        checkpointBlobPrefix(testing.allocator, "", "hub", "group"),
    );
    try testing.expectError(
        error.EmptyField,
        checkpointBlobPrefix(testing.allocator, ns_lower, "", "group"),
    );
    try testing.expectError(
        error.EmptyField,
        checkpointBlobPrefix(testing.allocator, ns_lower, "hub", ""),
    );
    try testing.expectError(
        error.EmptyField,
        ownershipBlobPrefix(testing.allocator, "", "hub", "group"),
    );
    try testing.expectError(
        error.EmptyField,
        ownershipBlobPrefix(testing.allocator, ns_lower, "", "group"),
    );
    try testing.expectError(
        error.EmptyField,
        ownershipBlobPrefix(testing.allocator, ns_lower, "hub", ""),
    );
    try testing.expectError(
        error.EmptyField,
        checkpointBlobKey(testing.allocator, ns_lower, "hub", "group", ""),
    );
    try testing.expectError(
        error.EmptyField,
        ownershipBlobKey(testing.allocator, ns_lower, "hub", "group", ""),
    );
}

// The fold is an ASCII fold, not a Unicode fold. A non-ASCII identifier is
// not a supported Event Hubs scenario, because the service limits these
// names to ASCII. A trailing capital sigma would fold to the final sigma
// form under a Unicode fold, because that rule depends on the position in
// the word; an ASCII fold leaves both Greek letters alone.
test "the fold is ASCII only" {
    const key = try checkpointBlobKey(
        testing.allocator,
        ns_lower,
        hub_lower,
        "$Default-\u{391}\u{3A3}",
        "0",
    );
    defer testing.allocator.free(key);
    try testing.expectEqualStrings(
        "ns-test.servicebus.windows.net/my-eventhub/$default-\u{391}\u{3A3}/checkpoint/0",
        key,
    );
}
