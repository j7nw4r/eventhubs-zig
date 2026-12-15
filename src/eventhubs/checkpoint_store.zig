//! The checkpoint store interface and the in-memory reference implementation.
//!
//! The `CheckpointStore` vtable is the seam the event processor of milestone
//! 5 (epic #40 E3) consumes: a store claims and renews partition ownership,
//! lists the checkpoints and the ownerships of one consumer group, and
//! commits checkpoints. The interface mirrors the step 12 `Credential`
//! pattern: a vtable struct over a heap object, boxed with the store's
//! `checkpointStore` method.
//!
//! The ownership contract of `claimOwnership`:
//!
//! * An `Ownership` with `owner_id` set claims or renews the partition for
//!   that owner. Setting `owner_id` to `null` releases the partition: the
//!   store persists the released record with no owner, so another processor
//!   can claim it immediately, without waiting for ownership expiration.
//! * Every write rotates the ETag: the record that comes back carries a
//!   fresh ETag and a fresh modification time, for a first claim and for a
//!   renewal alike. A renewal makes the caller's ETag stale, so the caller
//!   must keep the returned record for its next claim.
//! * A stale ETag is a lost claim, never an error: the store omits that
//!   partition from the result, leaves the stored record untouched, and
//!   continues with the other partitions of the batch. An `Ownership` that
//!   is invalid, for example with an empty required field, is an error.
//! * `updateOwnership`, the inherent seam of the in-memory store, reports a
//!   stale ETag as `error.EtagMismatch` instead of a lost claim, and it
//!   rejects an ETag for a key the store holds no record for.
//!
//! The in-memory store is the reference implementation: ETag is a fresh UUID
//! per write, the two record maps are guarded by one mutex, and the listing
//! folds the consumer group case the same way the blob key builders do. It
//! backs tests and development; the blob store of #75 is the production
//! shape.
//!
//! Reference port: the Rust SDK's `src/in_memory_checkpoint_store.rs` at
//! commit 80da5a3c,
//! https://github.com/Azure/azure-sdk-for-rust/blob/80da5a3c/sdk/eventhubs/azure_messaging_eventhubs/src/in_memory_checkpoint_store.rs

const std = @import("std");
const checkpoint_models = @import("checkpoint_models.zig");
const producer = @import("producer.zig");

const Allocator = std.mem.Allocator;
const Checkpoint = checkpoint_models.Checkpoint;
const Ownership = checkpoint_models.Ownership;

/// The error a checkpoint store operation reports. A lost claim is not in
/// the set: a lost claim omits the record from the result, and the batch
/// continues. Zig error values carry no payload, so the ETag texts do not
/// travel with the error value.
pub const CheckpointStoreError = error{
    /// A required field of a record or of a key is empty.
    EmptyField,
    /// `updateOwnership` was given an ETag the stored record does not carry,
    /// or an ETag for a key the store holds no record for.
    EtagMismatch,
} || std.mem.Allocator.Error;

/// The checkpoint store interface: a vtable struct over an owned store
/// object, the shape of the step 12 `Credential` interface. The future
/// event processor consumes this interface and picks the store the same way
/// the CBS authorization layer picks the credential: the in-memory store of
/// this module for tests and development, the blob store of #75 for
/// production.
pub const CheckpointStore = struct {
    ptr: *anyopaque,
    vtable: *const VTable,

    /// The function table of the checkpoint store interface. Every method
    /// that returns records allocates the records, and the slices they
    /// carry, from the `gpa` the caller passes: the caller frees each record
    /// with its `deinit` method and the slice with the same allocator. The
    /// records handed to a store operation are borrowed; the store copies
    /// what it keeps.
    pub const VTable = struct {
        /// Claim, renew, or release ownership of the given partitions. An
        /// `Ownership` with `owner_id` set claims or renews the partition
        /// for that owner; `owner_id` null releases the partition, and the
        /// store persists the released record with no owner, so another
        /// processor can claim it immediately. Every write rotates the
        /// ETag: the records that come back carry a fresh ETag and a fresh
        /// modification time. A stale ETag is a lost claim, never an error:
        /// the store omits that partition, leaves the stored record
        /// untouched, and continues with the other partitions of the batch.
        /// An invalid record is an error.
        claim_ownership: *const fn (
            ptr: *anyopaque,
            ownerships: []const Ownership,
            gpa: Allocator,
        ) anyerror![]Ownership,
        /// List the checkpoints of one namespace, event hub, and consumer
        /// group, sorted by partition id. The listing folds the three key
        /// segments the same way the blob key builders do, so a store that
        /// wrote the group as `$Default` answers a listing of `$default`.
        list_checkpoints: *const fn (
            ptr: *anyopaque,
            namespace: []const u8,
            event_hub_name: []const u8,
            consumer_group: []const u8,
            gpa: Allocator,
        ) anyerror![]Checkpoint,
        /// List the ownerships of one namespace, event hub, and consumer
        /// group, sorted by partition id. The listing includes released
        /// records whose `owner_id` is null, with their current ETags, so a
        /// processor can claim them again.
        list_ownerships: *const fn (
            ptr: *anyopaque,
            namespace: []const u8,
            event_hub_name: []const u8,
            consumer_group: []const u8,
            gpa: Allocator,
        ) anyerror![]Ownership,
        /// Update the checkpoint of one partition, committing the position
        /// the processor reached. The store copies the record; the caller's
        /// record is borrowed.
        update_checkpoint: *const fn (ptr: *anyopaque, checkpoint: Checkpoint) anyerror!void,
        /// Free the store object. After this call the interface is dead.
        deinit: *const fn (ptr: *anyopaque) void,
    };

    /// Claim, renew, or release ownership of the given partitions. The
    /// caller owns the returned records: free each with `Ownership.deinit`
    /// and the slice with the same allocator. A lost claim omits the
    /// partition from the result and is not an error.
    pub fn claimOwnership(
        self: CheckpointStore,
        ownerships: []const Ownership,
        gpa: Allocator,
    ) anyerror![]Ownership {
        return self.vtable.claim_ownership(self.ptr, ownerships, gpa);
    }

    /// List the checkpoints of one namespace, event hub, and consumer group.
    /// The caller owns the returned records.
    pub fn listCheckpoints(
        self: CheckpointStore,
        namespace: []const u8,
        event_hub_name: []const u8,
        consumer_group: []const u8,
        gpa: Allocator,
    ) anyerror![]Checkpoint {
        return self.vtable.list_checkpoints(self.ptr, namespace, event_hub_name, consumer_group, gpa);
    }

    /// List the ownerships of one namespace, event hub, and consumer group.
    /// The caller owns the returned records.
    pub fn listOwnerships(
        self: CheckpointStore,
        namespace: []const u8,
        event_hub_name: []const u8,
        consumer_group: []const u8,
        gpa: Allocator,
    ) anyerror![]Ownership {
        return self.vtable.list_ownerships(self.ptr, namespace, event_hub_name, consumer_group, gpa);
    }

    /// Update the checkpoint of one partition. The record is borrowed; the
    /// store copies what it keeps.
    pub fn updateCheckpoint(self: CheckpointStore, checkpoint: Checkpoint) anyerror!void {
        return self.vtable.update_checkpoint(self.ptr, checkpoint);
    }

    /// Free the store object. After this call the interface is dead.
    pub fn deinit(self: CheckpointStore) void {
        self.vtable.deinit(self.ptr);
    }
};

/// The in-memory checkpoint store: the reference implementation of the
/// `CheckpointStore` interface, for tests and development. The two record
/// maps are guarded by one mutex, every write rotates the ETag to a fresh
/// UUID, and a stale ETag loses the claim the way the blob store does. The
/// store owns every record and key it holds until `deinit`.
pub const InMemoryCheckpointStore = struct {
    gpa: Allocator,
    io: std.Io,
    mutex: std.Io.Mutex = .init,
    checkpoints: std.StringHashMapUnmanaged(Checkpoint) = .empty,
    ownerships: std.StringHashMapUnmanaged(Ownership) = .empty,

    const Self = @This();

    /// Build an empty store. The store holds its records and keys from the
    /// given allocator until `deinit`, so the allocator must outlive the
    /// store. `io` supplies the randomness of the ETag UUIDs and the clock
    /// of the modification times.
    pub fn init(gpa: Allocator, io: std.Io) !*Self {
        const self = try gpa.create(Self);
        errdefer gpa.destroy(self);
        self.* = .{ .gpa = gpa, .io = io };
        return self;
    }

    /// Box the store into the `CheckpointStore` interface. The interface
    /// owns the heap object and frees it in `deinit`.
    pub fn checkpointStore(self: *Self) CheckpointStore {
        return .{
            .ptr = self,
            .vtable = &.{
                .claim_ownership = claimOwnershipImpl,
                .list_checkpoints = listCheckpointsImpl,
                .list_ownerships = listOwnershipsImpl,
                .update_checkpoint = updateCheckpointImpl,
                .deinit = deinitImpl,
            },
        };
    }

    /// Update the ownership of one partition directly, the seam of the Rust
    /// store's inherent `update_ownership`. Unlike `claimOwnership`, a stale
    /// ETag is an error here, and an ETag for a key the store holds no
    /// record for is rejected with the same error. The caller owns the
    /// returned record, allocated from `gpa`.
    pub fn updateOwnership(self: *Self, ownership: Ownership, gpa: Allocator) !Ownership {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        return (try self.applyOwnership(true, gpa, ownership)).?;
    }

    /// Free every record and key the store holds, the maps, and the heap
    /// object itself. `deinit` is not concurrent with a store operation.
    pub fn deinit(self: *Self) void {
        var checkpoint_keys = self.checkpoints.keyIterator();
        while (checkpoint_keys.next()) |key| self.gpa.free(key.*);
        var checkpoint_values = self.checkpoints.valueIterator();
        while (checkpoint_values.next()) |value| value.deinit(self.gpa);
        self.checkpoints.deinit(self.gpa);

        var ownership_keys = self.ownerships.keyIterator();
        while (ownership_keys.next()) |key| self.gpa.free(key.*);
        var ownership_values = self.ownerships.valueIterator();
        while (ownership_values.next()) |value| value.deinit(self.gpa);
        self.ownerships.deinit(self.gpa);

        self.gpa.destroy(self);
    }

    /// The shared ownership update path. The caller holds the mutex. A
    /// lost claim is `null`, never an error, unless `strict` is set: the
    /// inherent seam reports it as `error.EtagMismatch` instead. The
    /// returned record is owned by the caller and allocated from `gpa`.
    fn applyOwnership(self: *Self, comptime strict: bool, gpa: Allocator, ownership: Ownership) !?Ownership {
        const key = try checkpoint_models.ownershipBlobKey(
            self.gpa,
            ownership.fully_qualified_namespace,
            ownership.event_hub_name,
            ownership.consumer_group,
            ownership.partition_id,
        );

        if (self.ownerships.get(key)) |stored| {
            // A renewal and a release must present the ETag the store holds.
            if (!etagMatches(ownership.etag, stored.etag)) {
                self.gpa.free(key);
                if (strict) return error.EtagMismatch;
                return null;
            }
        } else if (ownership.etag != null) {
            // The caller carries an ETag, which makes a statement about a
            // record that exists. No record exists for the key, so the
            // statement is false and the claim is lost.
            self.gpa.free(key);
            if (strict) return error.EtagMismatch;
            return null;
        }

        // The claim wins. A first claim and a renewal share one path, so
        // the two cannot drift apart: both rotate the ETag and stamp the
        // current time, the way the blob store does with the values the
        // service returns.
        //
        // From here the key is live: every error path frees it until the
        // map takes it over, and nothing below may free it a second time.
        errdefer self.gpa.free(key);

        var updated = try ownership.clone(self.gpa);
        errdefer updated.deinit(self.gpa);
        // Allocate the replacement ETag before dropping the copied one, so
        // an allocation failure cannot leave `updated.etag` pointing at
        // freed memory for `updated.deinit` to free a second time.
        const fresh_etag = try producer.newMessageId(self.gpa, self.io);
        if (updated.etag) |stale| self.gpa.free(stale);
        updated.etag = fresh_etag;
        updated.last_modified_time = std.Io.Timestamp.now(self.io, .real).toMilliseconds();

        // Hand the caller a copy it owns, allocated from its own allocator,
        // before the stored record takes its place in the map.
        const for_caller = try updated.clone(gpa);
        errdefer for_caller.deinit(gpa);

        const gop = try self.ownerships.getOrPut(self.gpa, key);
        if (gop.found_existing) {
            // The map keeps the key it already holds; drop the duplicate.
            self.gpa.free(key);
            gop.value_ptr.deinit(self.gpa);
        }
        gop.value_ptr.* = updated;
        return for_caller;
    }

    // -----------------------------------------------------------------
    // The vtable implementations
    // -----------------------------------------------------------------

    fn claimOwnershipImpl(ptr: *anyopaque, ownerships: []const Ownership, gpa: Allocator) anyerror![]Ownership {
        const self: *Self = @ptrCast(@alignCast(ptr));
        var list: std.ArrayListUnmanaged(Ownership) = .empty;
        errdefer {
            for (list.items) |item| item.deinit(gpa);
            list.deinit(gpa);
        }
        for (ownerships) |ownership| {
            // A lost claim is not a failure: skip that partition and keep
            // the claims this batch already made.
            if (try self.claimOne(ownership, gpa)) |claimed| {
                // Guard the record until the list takes it: a failed grow
                // would otherwise leave it allocated and unreferenced.
                errdefer claimed.deinit(gpa);
                try list.append(gpa, claimed);
            }
        }
        return list.toOwnedSlice(gpa);
    }

    /// One ownership update through the claim path: a lost claim is `null`,
    /// never an error.
    fn claimOne(self: *Self, ownership: Ownership, gpa: Allocator) !?Ownership {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        return try self.applyOwnership(false, gpa, ownership);
    }

    fn listCheckpointsImpl(ptr: *anyopaque, namespace: []const u8, event_hub_name: []const u8, consumer_group: []const u8, gpa: Allocator) anyerror![]Checkpoint {
        const self: *Self = @ptrCast(@alignCast(ptr));
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);

        const prefix = try checkpoint_models.checkpointBlobPrefix(self.gpa, namespace, event_hub_name, consumer_group);
        defer self.gpa.free(prefix);

        var list: std.ArrayListUnmanaged(Checkpoint) = .empty;
        errdefer {
            for (list.items) |item| item.deinit(gpa);
            list.deinit(gpa);
        }
        var it = self.checkpoints.iterator();
        while (it.next()) |entry| {
            if (std.mem.startsWith(u8, entry.key_ptr.*, prefix)) {
                const item = try entry.value_ptr.clone(gpa);
                // Guard the record until the list takes it: a failed grow
                // would otherwise leave it allocated and unreferenced.
                errdefer item.deinit(gpa);
                try list.append(gpa, item);
            }
        }
        std.mem.sort(Checkpoint, list.items, {}, byPartitionId);
        return list.toOwnedSlice(gpa);
    }

    fn listOwnershipsImpl(ptr: *anyopaque, namespace: []const u8, event_hub_name: []const u8, consumer_group: []const u8, gpa: Allocator) anyerror![]Ownership {
        const self: *Self = @ptrCast(@alignCast(ptr));
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);

        const prefix = try checkpoint_models.ownershipBlobPrefix(self.gpa, namespace, event_hub_name, consumer_group);
        defer self.gpa.free(prefix);

        var list: std.ArrayListUnmanaged(Ownership) = .empty;
        errdefer {
            for (list.items) |item| item.deinit(gpa);
            list.deinit(gpa);
        }
        var it = self.ownerships.iterator();
        while (it.next()) |entry| {
            if (std.mem.startsWith(u8, entry.key_ptr.*, prefix)) {
                const item = try entry.value_ptr.clone(gpa);
                // Guard the record until the list takes it: a failed grow
                // would otherwise leave it allocated and unreferenced.
                errdefer item.deinit(gpa);
                try list.append(gpa, item);
            }
        }
        std.mem.sort(Ownership, list.items, {}, byPartitionIdOwnership);
        return list.toOwnedSlice(gpa);
    }

    fn updateCheckpointImpl(ptr: *anyopaque, checkpoint: Checkpoint) anyerror!void {
        const self: *Self = @ptrCast(@alignCast(ptr));
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);

        const key = try checkpoint_models.checkpointBlobKey(
            self.gpa,
            checkpoint.fully_qualified_namespace,
            checkpoint.event_hub_name,
            checkpoint.consumer_group,
            checkpoint.partition_id,
        );
        errdefer self.gpa.free(key);
        var stored = try checkpoint.clone(self.gpa);
        errdefer stored.deinit(self.gpa);

        const gop = try self.checkpoints.getOrPut(self.gpa, key);
        if (gop.found_existing) {
            // The map keeps the key it already holds; drop the duplicate.
            self.gpa.free(key);
            gop.value_ptr.deinit(self.gpa);
        }
        gop.value_ptr.* = stored;
    }

    fn deinitImpl(ptr: *anyopaque) void {
        const self: *Self = @ptrCast(@alignCast(ptr));
        self.deinit();
    }
};

/// Compare the caller's ETag with the stored one. Both absent match; one
/// absent does not; otherwise the strings must be equal.
fn etagMatches(caller: ?[]const u8, stored: ?[]const u8) bool {
    const caller_etag = caller orelse return stored == null;
    const stored_etag = stored orelse return false;
    return std.mem.eql(u8, caller_etag, stored_etag);
}

fn byPartitionId(_: void, lhs: Checkpoint, rhs: Checkpoint) bool {
    return std.mem.order(u8, lhs.partition_id, rhs.partition_id) == .lt;
}

fn byPartitionIdOwnership(_: void, lhs: Ownership, rhs: Ownership) bool {
    return std.mem.order(u8, lhs.partition_id, rhs.partition_id) == .lt;
}

// The tests mirror the Rust SDK's `src/in_memory_checkpoint_store.rs` tests
// and `tests/eventhubs_checkpoint_store.rs`. They pin the ETag invariants:
// a fresh ETag per write, rotation on renewal, a lost claim on a stale ETag
// that is not an error, the rejection of an ETag for an absent key, and a
// batch that continues past a lost claim.

const testing = std.testing;

const test_ns = "ns.servicebus.windows.net";
const test_hub = "event_hub";
const test_group = "consumer_group";

/// Build one ownership record for the fixed test namespace, hub, and group.
/// The slices are borrowed string literals; the caller owns nothing.
fn ownershipFor(partition_id: []const u8, owner_id: ?[]const u8) Ownership {
    return .{
        .fully_qualified_namespace = test_ns,
        .event_hub_name = test_hub,
        .consumer_group = test_group,
        .partition_id = partition_id,
        .owner_id = owner_id,
        .etag = null,
        .last_modified_time = null,
    };
}

/// Build one checkpoint record for the fixed test namespace, hub, and group.
fn checkpointFor(partition_id: []const u8) Checkpoint {
    return .{
        .fully_qualified_namespace = test_ns,
        .event_hub_name = test_hub,
        .consumer_group = test_group,
        .partition_id = partition_id,
        .offset = null,
        .sequence_number = null,
    };
}

/// Free a list of ownerships a store operation returned, with the allocator
/// the operation was given.
fn freeOwnerships(list: []Ownership, gpa: Allocator) void {
    for (list) |item| item.deinit(gpa);
    gpa.free(list);
}

/// Free a list of checkpoints a store operation returned, with the allocator
/// the operation was given.
fn freeCheckpoints(list: []Checkpoint, gpa: Allocator) void {
    for (list) |item| item.deinit(gpa);
    gpa.free(list);
}

test "updateOwnership grants a first claim" {
    const store = try InMemoryCheckpointStore.init(testing.allocator, testing.io);
    defer store.deinit();

    const updated = try store.updateOwnership(ownershipFor("partition_id", "owner_id"), testing.allocator);
    defer updated.deinit(testing.allocator);
    try testing.expect(updated.etag != null);
    try testing.expect(updated.last_modified_time != null);
}

test "updateOwnership rejects an empty required field" {
    const store = try InMemoryCheckpointStore.init(testing.allocator, testing.io);
    defer store.deinit();

    var ownership = ownershipFor("partition_id", "owner_id");
    ownership.event_hub_name = "";
    try testing.expectError(
        error.EmptyField,
        store.updateOwnership(ownership, testing.allocator),
    );
}

// An ownership that carries an ETag makes a statement about a record that
// exists. A store that holds no record for the key must reject the claim.
// This is the same outcome as an ETag mismatch on a held record.
test "updateOwnership rejects an ETag for an absent key" {
    const store = try InMemoryCheckpointStore.init(testing.allocator, testing.io);
    defer store.deinit();

    var ownership = ownershipFor("partition_id", "owner_id");
    ownership.etag = "stale-etag";
    try testing.expectError(
        error.EtagMismatch,
        store.updateOwnership(ownership, testing.allocator),
    );
}

// A renewed ownership gets a new ETag and a fresh modification time, and
// the record it replaces no longer claims the partition.
test "a renewal rotates the ETag and the modification time" {
    const store = try InMemoryCheckpointStore.init(testing.allocator, testing.io);
    defer store.deinit();
    const iface = store.checkpointStore();

    const first_list = try iface.claimOwnership(&.{ownershipFor("partition_id", "owner_id")}, testing.allocator);
    defer freeOwnerships(first_list, testing.allocator);
    try testing.expectEqual(@as(usize, 1), first_list.len);
    const first = first_list[0];
    try testing.expect(first.etag != null);
    try testing.expect(first.last_modified_time != null);

    // Renew with a deliberately old modification time. A store that keeps
    // the caller's value gives the old time back, so the test tells a
    // refresh from a copy without a dependency on the clock resolution.
    var renewal = try first.clone(testing.allocator);
    defer renewal.deinit(testing.allocator);
    renewal.last_modified_time = 1;

    const second_list = try iface.claimOwnership(&.{renewal}, testing.allocator);
    defer freeOwnerships(second_list, testing.allocator);
    try testing.expectEqual(@as(usize, 1), second_list.len);
    const second = second_list[0];

    // The renewal must rotate the ETag, the same way a fresh claim does.
    try testing.expect(second.etag != null);
    try testing.expect(!std.mem.eql(u8, first.etag.?, second.etag.?));

    // The renewal must stamp the current time, not keep the caller's value.
    try testing.expect(second.last_modified_time.? > 1);

    // The first record is stale now, so a direct update that carries its
    // ETag fails.
    try testing.expectError(error.EtagMismatch, store.updateOwnership(first, testing.allocator));
}

// A claim that lost the race is a normal outcome. The store must report the
// loss with an empty result and keep the winner's record.
test "a lost claim is not an error" {
    const store = try InMemoryCheckpointStore.init(testing.allocator, testing.io);
    defer store.deinit();
    const iface = store.checkpointStore();

    const first = try iface.claimOwnership(&.{ownershipFor("0", "owner-a")}, testing.allocator);
    defer freeOwnerships(first, testing.allocator);
    try testing.expectEqual(@as(usize, 1), first.len);

    // A competing renewal rotates the ETag, which makes the first record
    // stale.
    const second = try iface.claimOwnership(&.{first[0]}, testing.allocator);
    defer freeOwnerships(second, testing.allocator);
    try testing.expectEqual(@as(usize, 1), second.len);

    const lost = try iface.claimOwnership(&.{first[0]}, testing.allocator);
    defer freeOwnerships(lost, testing.allocator);
    try testing.expectEqual(@as(usize, 0), lost.len);

    const ownerships = try iface.listOwnerships(test_ns, test_hub, test_group, testing.allocator);
    defer freeOwnerships(ownerships, testing.allocator);
    try testing.expectEqual(@as(usize, 1), ownerships.len);
    // A lost claim must not mutate the record.
    try testing.expect(std.mem.eql(u8, ownerships[0].etag.?, second[0].etag.?));
}

// One lost claim must not cancel the partitions behind it in the batch.
// The stale partition sits in the middle of the batch, so a store that
// stops at the first conflict fails this test.
test "a batch continues past a lost claim" {
    const store = try InMemoryCheckpointStore.init(testing.allocator, testing.io);
    defer store.deinit();
    const iface = store.checkpointStore();

    const claimed = try iface.claimOwnership(
        &.{ ownershipFor("0", "owner-a"), ownershipFor("1", "owner-a"), ownershipFor("2", "owner-a") },
        testing.allocator,
    );
    defer freeOwnerships(claimed, testing.allocator);
    try testing.expectEqual(@as(usize, 3), claimed.len);

    // A second instance takes partition 1 behind the caller's back.
    var rotated = claimed[1];
    rotated.owner_id = "owner-b";
    const winner_b = try iface.claimOwnership(&.{rotated}, testing.allocator);
    defer freeOwnerships(winner_b, testing.allocator);
    try testing.expectEqual(@as(usize, 1), winner_b.len);

    const result = try iface.claimOwnership(
        &.{ claimed[0], claimed[1], claimed[2] },
        testing.allocator,
    );
    defer freeOwnerships(result, testing.allocator);
    // One lost claim must not cancel the batch: partitions 0 and 2 stay.
    try testing.expectEqual(@as(usize, 2), result.len);

    var kept_zero: ?Ownership = null;
    var kept_two: ?Ownership = null;
    for (result) |item| {
        if (std.mem.eql(u8, item.partition_id, "0")) kept_zero = item;
        if (std.mem.eql(u8, item.partition_id, "2")) kept_two = item;
    }
    const zero = kept_zero.?;
    const two = kept_two.?;
    // The winner's rotated ETag must reach the caller.
    try testing.expect(!std.mem.eql(u8, zero.etag.?, claimed[0].etag.?));
    try testing.expect(!std.mem.eql(u8, two.etag.?, claimed[2].etag.?));

    const ownerships = try iface.listOwnerships(test_ns, test_hub, test_group, testing.allocator);
    defer freeOwnerships(ownerships, testing.allocator);
    try testing.expectEqual(@as(usize, 3), ownerships.len);
    // The loser must not overwrite the winner.
    for (ownerships) |item| {
        if (std.mem.eql(u8, item.partition_id, "1")) {
            try testing.expect(std.mem.eql(u8, item.etag.?, winner_b[0].etag.?));
            try testing.expectEqualStrings("owner-b", item.owner_id.?);
        }
    }
}

// A validation failure is a different outcome from a lost claim, so
// `claimOwnership` must still return an error for a record it cannot use.
test "claimOwnership still errors on an invalid record" {
    const store = try InMemoryCheckpointStore.init(testing.allocator, testing.io);
    defer store.deinit();
    const iface = store.checkpointStore();

    var ownership = ownershipFor("partition_id", "owner_id");
    ownership.event_hub_name = "";
    try testing.expectError(
        error.EmptyField,
        iface.claimOwnership(&.{ownership}, testing.allocator),
    );
}

test "updateCheckpoint stores a checkpoint and listCheckpoints returns it" {
    const store = try InMemoryCheckpointStore.init(testing.allocator, testing.io);
    defer store.deinit();
    const iface = store.checkpointStore();

    try iface.updateCheckpoint(checkpointFor("partition_id"));

    const checkpoints = try iface.listCheckpoints(test_ns, test_hub, test_group, testing.allocator);
    defer freeCheckpoints(checkpoints, testing.allocator);
    try testing.expectEqual(@as(usize, 1), checkpoints.len);
    try testing.expectEqualStrings("partition_id", checkpoints[0].partition_id);
    try testing.expect(checkpoints[0].offset == null);
    try testing.expect(checkpoints[0].sequence_number == null);
}

// Even though the store holds a checkpoint in one namespace, it does not
// change the listing of another namespace.
test "checkpoints are isolated by namespace" {
    const store = try InMemoryCheckpointStore.init(testing.allocator, testing.io);
    defer store.deinit();
    const iface = store.checkpointStore();

    const empty = try iface.listCheckpoints(
        "fully-qualified-namespace",
        "event-hub-name",
        "consumer-group",
        testing.allocator,
    );
    testing.allocator.free(empty);
    try testing.expectEqual(@as(usize, 0), empty.len);

    const checkpoint = Checkpoint{
        .fully_qualified_namespace = test_ns,
        .event_hub_name = "event-hub-name",
        .consumer_group = "consumer-group",
        .partition_id = "checkpoint-1",
        .offset = "offset",
        .sequence_number = 0,
    };
    try iface.updateCheckpoint(checkpoint);

    const still_empty = try iface.listCheckpoints(
        "fully-qualified-namespace",
        "event-hub-name",
        "consumer-group",
        testing.allocator,
    );
    testing.allocator.free(still_empty);
    try testing.expectEqual(@as(usize, 0), still_empty.len);

    const found = try iface.listCheckpoints(
        test_ns,
        "event-hub-name",
        "consumer-group",
        testing.allocator,
    );
    defer freeCheckpoints(found, testing.allocator);
    try testing.expectEqual(@as(usize, 1), found.len);
    try testing.expectEqualStrings("checkpoint-1", found[0].partition_id);
    try testing.expectEqualStrings("offset", found[0].offset.?);
    try testing.expectEqual(@as(?i64, 0), found[0].sequence_number);
    try testing.expectEqualStrings("event-hub-name", found[0].event_hub_name);
    try testing.expectEqualStrings("consumer-group", found[0].consumer_group);
}

// A checkpoint that one caller stores with a mixed case consumer group must
// come back to a caller that lists with a lowercase consumer group. The
// store returns a clone of the stored record, so the fields keep the case
// of the caller that stored them. No folded value leaks into a field.
test "a checkpoint key survives a consumer group case change" {
    const store = try InMemoryCheckpointStore.init(testing.allocator, testing.io);
    defer store.deinit();
    const iface = store.checkpointStore();

    try iface.updateCheckpoint(.{
        .fully_qualified_namespace = "NS-Test.ServiceBus.Windows.Net",
        .event_hub_name = "My-EventHub",
        .consumer_group = "$Default",
        .partition_id = "Partition-A",
        .offset = null,
        .sequence_number = null,
    });

    const checkpoints = try iface.listCheckpoints(
        "ns-test.servicebus.windows.net",
        "my-eventhub",
        "$default",
        testing.allocator,
    );
    defer freeCheckpoints(checkpoints, testing.allocator);
    try testing.expectEqual(@as(usize, 1), checkpoints.len);
    try testing.expectEqualStrings("Partition-A", checkpoints[0].partition_id);
    try testing.expectEqualStrings("$Default", checkpoints[0].consumer_group);
    try testing.expectEqualStrings("My-EventHub", checkpoints[0].event_hub_name);
    try testing.expectEqualStrings("NS-Test.ServiceBus.Windows.Net", checkpoints[0].fully_qualified_namespace);
}

// The load balancer drives the ownership path, so it needs the same
// stability across the case of the consumer group.
test "an ownership key survives a consumer group case change" {
    const store = try InMemoryCheckpointStore.init(testing.allocator, testing.io);
    defer store.deinit();
    const iface = store.checkpointStore();

    var ownership = ownershipFor("Partition-A", "owner_id");
    ownership.fully_qualified_namespace = "NS-Test.ServiceBus.Windows.Net";
    ownership.event_hub_name = "My-EventHub";
    ownership.consumer_group = "$Default";
    const claimed = try iface.claimOwnership(&.{ownership}, testing.allocator);
    defer freeOwnerships(claimed, testing.allocator);

    const ownerships = try iface.listOwnerships(
        "ns-test.servicebus.windows.net",
        "my-eventhub",
        "$default",
        testing.allocator,
    );
    defer freeOwnerships(ownerships, testing.allocator);
    try testing.expectEqual(@as(usize, 1), ownerships.len);
    try testing.expectEqualStrings("Partition-A", ownerships[0].partition_id);
}

// The claim, renew, release, and reclaim cycle of the shutdown contract: a
// release is a claim with no owner, the released record stays listed with
// its current ETag, a reclaim takes it immediately, and a release that
// carries a stale ETag from the previous owner must not clear the
// new owner's claim.
test "ownership can be released and reclaimed without expiration" {
    const store = try InMemoryCheckpointStore.init(testing.allocator, testing.io);
    defer store.deinit();
    const iface = store.checkpointStore();

    var ownership = ownershipFor("0", "first-owner");
    ownership.fully_qualified_namespace = "example.servicebus.windows.net";
    ownership.event_hub_name = "eventhub";
    ownership.consumer_group = "consumer-group";
    const first = try iface.claimOwnership(&.{ownership}, testing.allocator);
    defer freeOwnerships(first, testing.allocator);
    try testing.expectEqual(@as(usize, 1), first.len);

    // Release: the same record, with no owner.
    var release = first[0];
    release.owner_id = null;
    const released = try iface.claimOwnership(&.{release}, testing.allocator);
    defer freeOwnerships(released, testing.allocator);
    try testing.expectEqual(@as(usize, 1), released.len);
    try testing.expect(released[0].owner_id == null);
    try testing.expect(released[0].etag != null);
    try testing.expect(!std.mem.eql(u8, released[0].etag.?, first[0].etag.?));
    try testing.expect(released[0].last_modified_time != null);

    // The released record stays listed, with no owner.
    const listed = try iface.listOwnerships(
        "example.servicebus.windows.net",
        "eventhub",
        "consumer-group",
        testing.allocator,
    );
    defer freeOwnerships(listed, testing.allocator);
    try testing.expectEqual(@as(usize, 1), listed.len);
    try testing.expect(listed[0].owner_id == null);
    try testing.expect(std.mem.eql(u8, listed[0].etag.?, released[0].etag.?));

    // Reclaim immediately, using the released record's current ETag.
    var reclaim = listed[0];
    reclaim.owner_id = "second-owner";
    const reclaimed = try iface.claimOwnership(&.{reclaim}, testing.allocator);
    defer freeOwnerships(reclaimed, testing.allocator);
    try testing.expectEqual(@as(usize, 1), reclaimed.len);
    try testing.expectEqualStrings("second-owner", reclaimed[0].owner_id.?);
    try testing.expect(!std.mem.eql(u8, reclaimed[0].etag.?, released[0].etag.?));

    // A release from the previous owner must not clear the new owner's
    // claim: the stale ETag loses.
    const stale_release = try iface.claimOwnership(&.{release}, testing.allocator);
    defer freeOwnerships(stale_release, testing.allocator);
    try testing.expectEqual(@as(usize, 0), stale_release.len);

    const listed_again = try iface.listOwnerships(
        "example.servicebus.windows.net",
        "eventhub",
        "consumer-group",
        testing.allocator,
    );
    defer freeOwnerships(listed_again, testing.allocator);
    try testing.expectEqual(@as(usize, 1), listed_again.len);
    try testing.expectEqualStrings("second-owner", listed_again[0].owner_id.?);
    try testing.expect(std.mem.eql(u8, listed_again[0].etag.?, reclaimed[0].etag.?));
}

// The interface owns the heap object and frees it in `deinit`, the same
// way the credential interface does.
test "the checkpoint store interface owns and frees the store" {
    const store = try InMemoryCheckpointStore.init(testing.allocator, testing.io);
    const iface = store.checkpointStore();

    try iface.updateCheckpoint(checkpointFor("0"));
    const checkpoints = try iface.listCheckpoints(test_ns, test_hub, test_group, testing.allocator);
    defer freeCheckpoints(checkpoints, testing.allocator);
    try testing.expectEqual(@as(usize, 1), checkpoints.len);

    // The interface deinit consumes the heap object; no second deinit.
    iface.deinit();
}

// The sweep below is the regression test for the allocation-failure review
// items: every allocation the claim path makes fails once, in turn, and the
// path must surface the failure as error.OutOfMemory without a double free
// (the debug backing allocator catches it) and without a leak (the leak
// check catches it).

test "the claim path survives an induced allocation failure" {
    // Sweep one: a first claim, which copies no ETag.
    for (0..48) |fail_index| {
        var failing = std.testing.FailingAllocator.init(testing.allocator, .{
            .fail_index = fail_index,
        });
        const gpa = failing.allocator();

        const store = InMemoryCheckpointStore.init(gpa, testing.io) catch |err| {
            // Index 0 fails the store object itself; that path is clean.
            try testing.expect(err == error.OutOfMemory);
            continue;
        };
        const iface = store.checkpointStore();

        const result = iface.claimOwnership(&.{ownershipFor("0", "owner-a")}, gpa);
        if (result) |claimed_list| {
            // The induced failure did not land in this path.
            defer freeOwnerships(claimed_list, gpa);
            try testing.expectEqual(@as(usize, 1), claimed_list.len);
        } else |err| {
            try testing.expect(err == error.OutOfMemory);
        }

        iface.deinit();
    }

    // Sweep two: a renewal, which copies the caller's ETag before it
    // rotates. A failure between the copy and the rotation is the window a
    // double free hides in, so each iteration seeds a fresh store with a
    // healthy claim and then renews it under one induced failure.
    for (0..48) |delta| {
        var failing = std.testing.FailingAllocator.init(testing.allocator, .{});
        const gpa = failing.allocator();

        const store = try InMemoryCheckpointStore.init(gpa, testing.io);
        const iface = store.checkpointStore();
        const seed = try iface.claimOwnership(&.{ownershipFor("0", "owner-a")}, gpa);
        defer freeOwnerships(seed, gpa);

        failing.fail_index = failing.alloc_index + delta;
        const result = iface.claimOwnership(&.{seed[0]}, gpa);
        if (result) |renewed| {
            // The induced failure did not land in this path.
            defer freeOwnerships(renewed, gpa);
            try testing.expectEqual(@as(usize, 1), renewed.len);
        } else |err| {
            try testing.expect(err == error.OutOfMemory);
        }

        iface.deinit();
    }
}
