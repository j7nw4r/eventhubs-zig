//! The live blob checkpoint store test.
//!
//! The test drives the blob checkpoint store of milestone 5 (issue #75)
//! against a real Azure Blob Storage endpoint: the Azurite emulator is the
//! target, and the test is the checkpoint counterpart of the blob round
//! trip of issue #74.
//!
//! Two tests run. The contention test starts two processors: two store
//! instances over one container claim the same partitions, and the
//! conditional headers decide the winner. Exactly one processor wins every
//! partition, the winner's renewal keeps the partitions it holds, the
//! loser's retry loses to the blob that already exists, a stale ETag loses
//! with the 412 the store treats as a lost claim, and the listing shows
//! every partition owned by the processor that holds it. The round trip
//! test proves the checkpoint update against the service: the
//! unconditional metadata write of the missing blob reports the 404 the
//! store's create fallback keys on, the second update replaces the
//! position, and the listing reads the committed position back.
//!
//! The tests return `error.SkipZigTest` when `AZURITE_BLOB_ENDPOINT` is
//! absent, so a machine without the endpoint still gets a green build. The
//! environment variables, the account defaults, and the container
//! bootstrap are the blob round trip's: the test reuses them. The account
//! key is a secret in general and never printed; the default is the
//! well-known Azurite development key, which is public and carries no
//! access.
//!
//! The container: the blob client deliberately carries no container CRUD,
//! so the tests create their own container with the raw signed request of
//! the blob round trip when `AZURITE_BLOB_CONTAINER` is absent. The
//! container name is unique per run, and the tests leave the container and
//! its blobs behind: the tier targets a development endpoint, and the
//! cleanup would need the delete operations the client deliberately skips.

const std = @import("std");
const eventhubs = @import("eventhubs");
const harness = @import("harness.zig");
const blob_test = @import("blob_test.zig");

const storage = eventhubs.storage;

const testing = std.testing;
const Allocator = std.mem.Allocator;
const Io = std.Io;

/// The event hub name the live ownerships live under.
const live_hub = "eventhub";
/// The consumer group the live ownerships live under. The key builders
/// fold it to lowercase, and the listing folds it the same way.
const live_group = "$Default";
/// The partitions the two processors contend for.
const live_partitions = [_][]const u8{ "0", "1", "2", "3" };

/// The environment and the container of the live blob checkpoint store
/// tests: the endpoint guard, the account defaults, and the unique
/// container bootstrap, the shape of the blob round trip. The caller owns
/// every allocation and frees it with `deinit`.
const Setup = struct {
    endpoint: []u8,
    account: []u8,
    key_b64: []u8,
    run: []u8,
    container: []u8,

    fn deinit(self: Setup, gpa: Allocator) void {
        gpa.free(self.endpoint);
        gpa.free(self.account);
        gpa.free(self.key_b64);
        gpa.free(self.run);
        gpa.free(self.container);
    }
};

/// Resolves the environment and the container of the live tests. The call
/// returns `error.SkipZigTest` when `AZURITE_BLOB_ENDPOINT` is absent, so
/// a machine without the endpoint still gets a green build.
fn setup(gpa: Allocator, io: Io) !Setup {
    const endpoint = try blob_test.envAlloc(gpa, blob_test.endpoint_var) orelse return error.SkipZigTest;
    errdefer gpa.free(endpoint);
    const account = try blob_test.envOrDefault(gpa, blob_test.account_var, blob_test.default_account);
    errdefer gpa.free(account);
    const key_b64 = try blob_test.envOrDefault(gpa, blob_test.account_key_var, blob_test.default_account_key);
    errdefer gpa.free(key_b64);

    // The container: the given one, or a fresh unique one. Both forms are
    // owned allocations, and the errdefer frees whichever one it is.
    const given_container = try blob_test.envAlloc(gpa, blob_test.container_var);
    const run = try harness.runId(gpa, io);
    errdefer gpa.free(run);
    const container = given_container orelse
        try std.fmt.allocPrint(gpa, "ehlive-{s}", .{run});
    errdefer {
        if (given_container) |value| gpa.free(value);
        gpa.free(container);
    }

    if (given_container == null) {
        const key = try storage.sign.decodeAccountKey(gpa, key_b64);
        defer gpa.free(key);
        try blob_test.createContainer(gpa, io, endpoint, account, key, container);
    }

    return .{
        .endpoint = endpoint,
        .account = account,
        .key_b64 = key_b64,
        .run = run,
        .container = container,
    };
}

/// Builds the store of one processor over the live endpoint. The store
/// init takes ownership of the transport: the client init frees it on
/// every failure path, and the success path frees it in the store deinit.
fn makeStore(
    gpa: Allocator,
    io: Io,
    env: Setup,
) !*eventhubs.BlobCheckpointStore {
    var http = try storage.blob.HttpTransport.init(gpa, io);
    return eventhubs.BlobCheckpointStore.init(gpa, io, http.transport(), .{
        .account_name = env.account,
        .account_key = env.key_b64,
        .endpoint = env.endpoint,
        .container = env.container,
    });
}

/// Builds the claim batch of one processor for the live partitions: every
/// partition, owned by `owner`, with no ETag. The caller frees the slice.
fn ownershipsFor(gpa: Allocator, owner: []const u8, fqdn: []const u8) ![]eventhubs.Ownership {
    const list = try gpa.alloc(eventhubs.Ownership, live_partitions.len);
    errdefer gpa.free(list);
    for (live_partitions, 0..) |partition, i| {
        list[i] = .{
            .fully_qualified_namespace = fqdn,
            .event_hub_name = live_hub,
            .consumer_group = live_group,
            .partition_id = partition,
            .owner_id = owner,
            .etag = null,
            .last_modified_time = null,
        };
    }
    return list;
}

/// True when the list carries the partition.
fn containsPartition(list: []const eventhubs.Ownership, partition: []const u8) bool {
    for (list) |item| {
        if (std.mem.eql(u8, item.partition_id, partition)) return true;
    }
    return false;
}

/// Free a list of ownerships a store operation returned, with the allocator
/// the operation was given.
fn freeOwnerships(list: []eventhubs.Ownership, gpa: Allocator) void {
    for (list) |item| item.deinit(gpa);
    gpa.free(list);
}

/// Free a list of checkpoints a store operation returned, with the allocator
/// the operation was given.
fn freeCheckpoints(list: []eventhubs.Checkpoint, gpa: Allocator) void {
    for (list) |item| item.deinit(gpa);
    gpa.free(list);
}

// Two processors contend for the same partitions through two store
// instances over one container. The conditional headers decide the winner:
// the create-only write of the first round, the `If-Match` of the renewal
// round, and the 412 of the stale claim. Exactly one processor wins every
// partition in every round.
test "two processors contend and exactly one wins per partition" {
    const gpa = testing.allocator;
    const io = testing.io;
    const env = try setup(gpa, io);
    defer env.deinit(gpa);

    // Two stores: two processors over one container.
    const store_a = try makeStore(gpa, io, env);
    defer store_a.deinit();
    const store_b = try makeStore(gpa, io, env);
    defer store_b.deinit();

    // The run isolates its records under a unique namespace name.
    const fqdn = try std.fmt.allocPrint(gpa, "live-{s}.servicebus.windows.net", .{env.run});
    defer gpa.free(fqdn);

    const claims_a = try ownershipsFor(gpa, "processor-a", fqdn);
    defer gpa.free(claims_a);
    const claims_b = try ownershipsFor(gpa, "processor-b", fqdn);
    defer gpa.free(claims_b);

    // Both processors claim every partition in one batch. The service
    // serializes the create-only writes: every partition lands with
    // exactly one of the two.
    const won_a = try store_a.checkpointStore().claimOwnership(claims_a, gpa);
    defer freeOwnerships(won_a, gpa);
    const won_b = try store_b.checkpointStore().claimOwnership(claims_b, gpa);
    defer freeOwnerships(won_b, gpa);

    for (live_partitions) |partition| {
        const a_won = containsPartition(won_a, partition);
        const b_won = containsPartition(won_b, partition);
        // Exactly one processor wins every partition.
        try testing.expect(a_won != b_won);
    }
    try testing.expectEqual(live_partitions.len, won_a.len + won_b.len);

    // The renewal round: each winner renews with the ETag the service
    // returned and keeps every partition it holds; each loser retries with
    // no record and loses again, the create-only write meeting the blob
    // that already exists. Exactly one winner per partition again.
    const renewed_a = try store_a.checkpointStore().claimOwnership(won_a, gpa);
    defer freeOwnerships(renewed_a, gpa);
    try testing.expectEqual(won_a.len, renewed_a.len);
    const renewed_b = try store_b.checkpointStore().claimOwnership(won_b, gpa);
    defer freeOwnerships(renewed_b, gpa);
    try testing.expectEqual(won_b.len, renewed_b.len);

    const lost_retry_a = try store_a.checkpointStore().claimOwnership(claims_a, gpa);
    defer freeOwnerships(lost_retry_a, gpa);
    try testing.expectEqual(@as(usize, 0), lost_retry_a.len);
    const lost_retry_b = try store_b.checkpointStore().claimOwnership(claims_b, gpa);
    defer freeOwnerships(lost_retry_b, gpa);
    try testing.expectEqual(@as(usize, 0), lost_retry_b.len);

    // The stale claim: each winner claims again with the ETag of the first
    // round. The renewal rotated it, and the 412 the service answers is a
    // lost claim, never an error.
    const stale_a = try store_a.checkpointStore().claimOwnership(won_a, gpa);
    defer freeOwnerships(stale_a, gpa);
    try testing.expectEqual(@as(usize, 0), stale_a.len);
    const stale_b = try store_b.checkpointStore().claimOwnership(won_b, gpa);
    defer freeOwnerships(stale_b, gpa);
    try testing.expectEqual(@as(usize, 0), stale_b.len);

    // The listing: every partition is owned, by the processor that holds
    // it, with the ETag and the modification time the service reports.
    const listed = try store_a.checkpointStore().listOwnerships(fqdn, live_hub, live_group, gpa);
    defer freeOwnerships(listed, gpa);
    try testing.expectEqual(live_partitions.len, listed.len);
    for (listed) |ownership| {
        try testing.expect(ownership.owner_id != null);
        if (containsPartition(won_a, ownership.partition_id)) {
            try testing.expectEqualStrings("processor-a", ownership.owner_id.?);
        } else {
            try testing.expectEqualStrings("processor-b", ownership.owner_id.?);
        }
        try testing.expect(ownership.etag != null);
        try testing.expect(ownership.last_modified_time != null);
    }
}

// The checkpoint round trip against the service: the first update creates
// the blob through the 404 fallback, the second replaces the position, and
// the listing reads the committed position back. The mock tier pins the
// fallback against a scripted 404; this run proves the service answers the
// 404 the fallback keys on.
test "the checkpoint update creates, updates, and lists against Azurite" {
    const gpa = testing.allocator;
    const io = testing.io;
    const env = try setup(gpa, io);
    defer env.deinit(gpa);

    const store = try makeStore(gpa, io, env);
    defer store.deinit();
    const iface = store.checkpointStore();

    // The run isolates its records under a unique namespace name.
    const fqdn = try std.fmt.allocPrint(gpa, "live-{s}.servicebus.windows.net", .{env.run});
    defer gpa.free(fqdn);

    // The first update: the unconditional metadata write of the missing
    // blob reports the 404, and the store creates the blob with the same
    // metadata.
    try iface.updateCheckpoint(.{
        .fully_qualified_namespace = fqdn,
        .event_hub_name = live_hub,
        .consumer_group = live_group,
        .partition_id = "0",
        .offset = "12345",
        .sequence_number = 100,
    });

    // The second update replaces the metadata under no ETag guard.
    try iface.updateCheckpoint(.{
        .fully_qualified_namespace = fqdn,
        .event_hub_name = live_hub,
        .consumer_group = live_group,
        .partition_id = "0",
        .offset = "67890",
        .sequence_number = 200,
    });

    // The list reads the committed position back.
    const checkpoints = try iface.listCheckpoints(fqdn, live_hub, live_group, gpa);
    defer freeCheckpoints(checkpoints, gpa);
    try testing.expectEqual(@as(usize, 1), checkpoints.len);
    try testing.expectEqualStrings("0", checkpoints[0].partition_id);
    try testing.expectEqualStrings("67890", checkpoints[0].offset.?);
    try testing.expectEqual(@as(?i64, 200), checkpoints[0].sequence_number);
    try testing.expectEqualStrings(fqdn, checkpoints[0].fully_qualified_namespace);
}
