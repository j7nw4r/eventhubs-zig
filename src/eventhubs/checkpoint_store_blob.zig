//! The blob checkpoint store: the `CheckpointStore` vtable of milestone 5
//! (epic #40 E3, issue #73) over the Azure Blob Storage client of E4
//! (issue #74).
//!
//! The store persists the checkpoint and ownership records as blobs, one
//! blob per record under the key layout of `checkpoint_models.zig`:
//!
//! * The claim is the conditional write the ETag shape picks. A record
//!   that carries an ETag takes the metadata write under `If-Match`, the
//!   renewal and release shape; a record without one takes the create-only
//!   write under `If-None-Match: *`, the first-claim shape.
//! * A lost claim is a successful outcome with the record omitted, never
//!   an error: the HTTP 412 `ConditionNotMet` of the stale `If-Match` and
//!   the HTTP 409 `BlobAlreadyExists` of the create-only write that met
//!   the blob are the two contention outcomes. The distinction from the
//!   real errors that wear the same status runs over the `x-ms-error-code`
//!   header the client extracts, with the XML `<Error><Code>` body as the
//!   fallback: a `LeaseIdMissing` or an `InvalidBlobType` is an error and
//!   propagates.
//! * The checkpoint update is the unconditional metadata write, no ETag
//!   guards it, with the 404-create fallback: only ownerships are
//!   ETag-guarded.
//! * No blob lease exists anywhere in the store: the concurrency is
//!   purely the conditional headers, the shape the Rust reference carries.
//!
//! The listing pages the blobs back into the records: the partition id is
//! the name segment after the last slash, the checkpoint metadata carries
//! the `offset` and `sequencenumber` elements, and the ownership metadata
//! carries the `ownerid` element with the blob properties' ETag and last
//! modification time. The listings fold the consumer group case the same
//! way the key builders do and sort by partition id, the contract of the
//! `CheckpointStore` interface.
//!
//! The store owns the blob client, and the client owns the transport: the
//! constructor takes the transport the way `BlobClient.init` does, and the
//! `deinit` frees the whole chain. The records the operations return are
//! allocated from the `gpa` the caller passes, the contract of the
//! interface.
//!
//! Reference port: the Rust SDK's companion crate at commit 80da5a3c,
//! `sdk/eventhubs/azure_messaging_eventhubs_checkpointstore_blob/src/checkpoint_store.rs`.

const std = @import("std");
const checkpoint_models = @import("checkpoint_models.zig");
const checkpoint_store = @import("checkpoint_store.zig");
const blob = @import("storage/blob.zig");
const sign = @import("storage/sign.zig");

const Allocator = std.mem.Allocator;
const Io = std.Io;
const Checkpoint = checkpoint_models.Checkpoint;
const Ownership = checkpoint_models.Ownership;
const CheckpointStore = checkpoint_store.CheckpointStore;

/// The metadata name that carries the owner id of an ownership blob.
const owner_id_meta = "ownerid";
/// The metadata name that carries the offset of a checkpoint blob.
const offset_meta = "offset";
/// The metadata name that carries the sequence number of a checkpoint blob.
const sequence_number_meta = "sequencenumber";

/// The error the blob checkpoint store reports on top of the blob client's
/// set: the two parse failures of the record conversion. The claim and
/// write failures travel as the classified errors of the client, and the
/// key builders report the empty field.
pub const BlobCheckpointStoreError = error{
    /// A last-modified value the service returned is not the RFC 1123 GMT
    /// date shape the parse reads.
    InvalidLastModified,
    /// A checkpoint metadata `sequencenumber` value is not a valid integer.
    InvalidSequenceNumber,
} || blob.BlobClientError;

/// The blob checkpoint store: the `CheckpointStore` interface over the
/// Azure Blob Storage client, the production shape of the milestone 5
/// surface. The store owns the client, and the client owns the transport:
/// the constructor takes the transport the way `BlobClient.init` does, and
/// the `deinit` frees the whole chain.
///
/// The claim, the release, and the reclaim all run through one path, the
/// shape the ETag picks; the checkpoint update is the unconditional
/// metadata write with the 404-create fallback; the listings page the
/// container back into the records. The concurrency is purely the
/// conditional headers: no blob lease exists anywhere, and a lost claim is
/// the 412 or 409 contention outcome with the record omitted.
pub const BlobCheckpointStore = struct {
    gpa: Allocator,
    client: *blob.BlobClient,

    const Self = @This();

    /// Build the store over `transport` and `options`. The call takes
    /// ownership of the transport, the way `BlobClient.init` does: it frees
    /// the transport on every failure path, and the success path frees it
    /// in `deinit`. The allocator must outlive the store.
    pub fn init(
        gpa: Allocator,
        io: Io,
        transport: blob.Transport,
        options: blob.Options,
    ) BlobCheckpointStoreError!*Self {
        const client = try blob.BlobClient.init(gpa, io, transport, options);
        errdefer client.deinit();
        const self = try gpa.create(Self);
        errdefer gpa.destroy(self);
        self.* = .{
            .gpa = gpa,
            .client = client,
        };
        return self;
    }

    /// Free the client, the transport the client owns, and the heap object
    /// itself. `deinit` is not concurrent with a store operation.
    pub fn deinit(self: *Self) void {
        self.client.deinit();
        self.gpa.destroy(self);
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

    /// One ownership update through the claim path. The claim shape
    /// follows the ETag: a record that carries one takes the conditional
    /// metadata write, the renewal and release shape; a record without one
    /// takes the create-only write, the first-claim shape. The contention
    /// outcomes of the two writes are lost claims, `null` here and never
    /// an error; every other failure propagates. The returned record is
    /// owned by the caller and allocated from `gpa`.
    fn claimOne(self: *Self, ownership: Ownership, gpa: Allocator) !?Ownership {
        const key = try checkpoint_models.ownershipBlobKey(
            self.gpa,
            ownership.fully_qualified_namespace,
            ownership.event_hub_name,
            ownership.consumer_group,
            ownership.partition_id,
        );
        defer self.gpa.free(key);

        // A released claim carries no owner: the metadata is empty, and the
        // write replaces the owner with none.
        const metadata: []const blob.MetadataEntry = if (ownership.owner_id) |owner_id|
            &.{.{ .name = owner_id_meta, .value = owner_id }}
        else
            &.{};

        // The client fills the diagnostic on every non-2xx answer: the
        // extracted code is the source of the contention distinction, the
        // `x-ms-error-code` header with the XML fallback.
        var diag: blob.StorageError = .{};
        defer diag.deinit(self.gpa);

        var write = if (ownership.etag) |etag|
            self.client.setBlobMetadata(key, metadata, etag, &diag) catch |err| {
                if (isLostClaim(err, &diag)) return null;
                return err;
            }
        else
            self.client.putBlob(key, metadata, &diag) catch |err| {
                if (isLostClaim(err, &diag)) return null;
                return err;
            };
        defer write.deinit(self.gpa);

        // An empty ETag is not a record the caller can carry: the Rust
        // reference omits the partition in that case, and so does this
        // store.
        if (write.etag.len == 0) return null;

        var updated = try ownership.clone(gpa);
        errdefer updated.deinit(gpa);

        // Rotate the ETag to the one the service reported, before dropping
        // the caller's stale copy, so an allocation failure cannot leave
        // the record pointing at freed memory for `deinit` to free a second
        // time.
        const fresh_etag = try gpa.dupe(u8, write.etag);
        if (updated.etag) |stale| gpa.free(stale);
        updated.etag = fresh_etag;

        updated.last_modified_time = try parseLastModified(write.last_modified);
        return updated;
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

    fn listCheckpointsImpl(ptr: *anyopaque, namespace: []const u8, event_hub_name: []const u8, consumer_group: []const u8, gpa: Allocator) anyerror![]Checkpoint {
        const self: *Self = @ptrCast(@alignCast(ptr));

        const prefix = try checkpoint_models.checkpointBlobPrefix(self.gpa, namespace, event_hub_name, consumer_group);
        defer self.gpa.free(prefix);

        var list: std.ArrayListUnmanaged(Checkpoint) = .empty;
        errdefer {
            for (list.items) |item| item.deinit(gpa);
            list.deinit(gpa);
        }

        // The continuation marker of the page being processed: a null
        // marker is the last page.
        var marker: ?[]u8 = null;
        defer if (marker) |value| self.gpa.free(value);

        while (true) {
            var page = try self.client.listBlobs(prefix, marker, null);
            defer page.deinit(self.gpa);

            for (page.blobs) |info| {
                var checkpoint = Checkpoint{
                    .fully_qualified_namespace = namespace,
                    .event_hub_name = event_hub_name,
                    .consumer_group = consumer_group,
                    .partition_id = partitionIdOf(info.name),
                    .offset = null,
                    .sequence_number = null,
                };
                for (info.metadata) |entry| {
                    if (std.mem.eql(u8, entry.name, sequence_number_meta)) {
                        checkpoint.sequence_number = std.fmt.parseInt(
                            i64,
                            entry.value,
                            10,
                        ) catch return error.InvalidSequenceNumber;
                    } else if (std.mem.eql(u8, entry.name, offset_meta)) {
                        checkpoint.offset = entry.value;
                    }
                }
                // The record the page carries dies with the page: hand the
                // caller a copy it owns, allocated from its own allocator.
                const item = try checkpoint.clone(gpa);
                // Guard the record until the list takes it: a failed grow
                // would otherwise leave it allocated and unreferenced.
                errdefer item.deinit(gpa);
                try list.append(gpa, item);
            }

            const next = page.next_marker orelse break;
            // Allocate the replacement marker before dropping the old one,
            // so an allocation failure cannot lose the continuation.
            const copy = try self.gpa.dupe(u8, next);
            if (marker) |old| self.gpa.free(old);
            marker = copy;
        }

        std.mem.sort(Checkpoint, list.items, {}, byPartitionId);
        return list.toOwnedSlice(gpa);
    }

    fn listOwnershipsImpl(ptr: *anyopaque, namespace: []const u8, event_hub_name: []const u8, consumer_group: []const u8, gpa: Allocator) anyerror![]Ownership {
        const self: *Self = @ptrCast(@alignCast(ptr));

        const prefix = try checkpoint_models.ownershipBlobPrefix(self.gpa, namespace, event_hub_name, consumer_group);
        defer self.gpa.free(prefix);

        var list: std.ArrayListUnmanaged(Ownership) = .empty;
        errdefer {
            for (list.items) |item| item.deinit(gpa);
            list.deinit(gpa);
        }

        var marker: ?[]u8 = null;
        defer if (marker) |value| self.gpa.free(value);

        while (true) {
            var page = try self.client.listBlobs(prefix, marker, null);
            defer page.deinit(self.gpa);

            for (page.blobs) |info| {
                var ownership = Ownership{
                    .fully_qualified_namespace = namespace,
                    .event_hub_name = event_hub_name,
                    .consumer_group = consumer_group,
                    .partition_id = partitionIdOf(info.name),
                    .owner_id = null,
                    .etag = info.etag,
                    .last_modified_time = if (info.last_modified) |value|
                        try parseLastModified(value)
                    else
                        null,
                };
                for (info.metadata) |entry| {
                    if (std.mem.eql(u8, entry.name, owner_id_meta)) {
                        ownership.owner_id = entry.value;
                    }
                }
                // The record the page carries dies with the page: hand the
                // caller a copy it owns, allocated from its own allocator.
                const item = try ownership.clone(gpa);
                // Guard the record until the list takes it: a failed grow
                // would otherwise leave it allocated and unreferenced.
                errdefer item.deinit(gpa);
                try list.append(gpa, item);
            }

            const next = page.next_marker orelse break;
            const copy = try self.gpa.dupe(u8, next);
            if (marker) |old| self.gpa.free(old);
            marker = copy;
        }

        std.mem.sort(Ownership, list.items, {}, byPartitionIdOwnership);
        return list.toOwnedSlice(gpa);
    }

    fn updateCheckpointImpl(ptr: *anyopaque, checkpoint: Checkpoint) anyerror!void {
        const self: *Self = @ptrCast(@alignCast(ptr));

        const key = try checkpoint_models.checkpointBlobKey(
            self.gpa,
            checkpoint.fully_qualified_namespace,
            checkpoint.event_hub_name,
            checkpoint.consumer_group,
            checkpoint.partition_id,
        );
        defer self.gpa.free(key);

        // The position metadata: the sequence number when one is committed
        // and the offset when one is committed, and empty when neither is.
        var seq_value: ?[]u8 = null;
        defer if (seq_value) |value| self.gpa.free(value);
        var entries: [2]blob.MetadataEntry = undefined;
        var count: usize = 0;
        if (checkpoint.sequence_number) |sequence| {
            seq_value = try std.fmt.allocPrint(self.gpa, "{d}", .{sequence});
            entries[count] = .{ .name = sequence_number_meta, .value = seq_value.? };
            count += 1;
        }
        if (checkpoint.offset) |offset| {
            entries[count] = .{ .name = offset_meta, .value = offset };
            count += 1;
        }
        const metadata = entries[0..count];

        // The checkpoint write is unconditional: only ownerships are
        // ETag-guarded. A missing blob is the create case: the metadata
        // write reports the 404 and the store creates the blob with the
        // same metadata, the fallback of the Rust reference. A create that
        // meets the blob another writer made in between is a real error.
        const write = self.client.setBlobMetadata(key, metadata, null, null) catch |err| {
            if (err == error.ResourceNotFound) {
                const created = try self.client.putBlob(key, metadata, null);
                created.deinit(self.gpa);
                return;
            }
            return err;
        };
        write.deinit(self.gpa);
    }

    fn deinitImpl(ptr: *anyopaque) void {
        const self: *Self = @ptrCast(@alignCast(ptr));
        self.deinit();
    }
};

/// True when the failure is the contention outcome of the claim flow and
/// not a real error: the precondition failure of the stale `If-Match` ETag
/// (`ConditionNotMet`), and the conflict of the create-only write that met
/// the blob (`BlobAlreadyExists`). The code is the one the client
/// extracted, the `x-ms-error-code` header with the XML error body as the
/// fallback, and the distinction from the other codes that wear the same
/// status is exactly the distinction the Rust reference keys on: a
/// `LeaseIdMissing` or an `InvalidBlobType` is a real error and must
/// propagate.
fn isLostClaim(err: blob.BlobClientError, diag: *const blob.StorageError) bool {
    const expected_code = switch (err) {
        error.PreconditionFailed => "ConditionNotMet",
        error.Conflict => "BlobAlreadyExists",
        else => return false,
    };
    const code = diag.code orelse return false;
    return std.mem.eql(u8, code, expected_code);
}

/// The partition id of a listed blob name: the segment after the last
/// slash, the rule the Rust reference keys on. A name without a slash
/// yields the empty id, the way the reference's `unwrap_or_default` does.
fn partitionIdOf(name: []const u8) []const u8 {
    const slash = std.mem.lastIndexOfScalar(u8, name, '/') orelse return "";
    return name[slash + 1 ..];
}

fn byPartitionId(_: void, lhs: Checkpoint, rhs: Checkpoint) bool {
    return std.mem.order(u8, lhs.partition_id, rhs.partition_id) == .lt;
}

fn byPartitionIdOwnership(_: void, lhs: Ownership, rhs: Ownership) bool {
    return std.mem.order(u8, lhs.partition_id, rhs.partition_id) == .lt;
}

// ---------------------------------------------------------------------
// The last-modified parse
// ---------------------------------------------------------------------

/// The error of the last-modified parse: the value is not the RFC 1123
/// GMT date shape the `Last-Modified` header carries.
const ParseLastModifiedError = error{InvalidLastModified};

/// The three-letter month names of the date shape, in calendar order.
const month_names = [_][]const u8{
    "Jan", "Feb", "Mar", "Apr", "May", "Jun",
    "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
};

/// Parse the RFC 1123 GMT date of the `Last-Modified` header into
/// milliseconds after the Unix epoch, the form the `Ownership` record
/// carries. The shape is `[Ddd, ]DD Mmm YYYY HH:MM:SS GMT`: an optional
/// weekday prefix up to the first comma, a one- or two-digit day, a
/// three-letter month, a four-digit year, the time of the day, and the GMT
/// zone. The parse is strict about every field it reads and reports
/// `error.InvalidLastModified` for anything else, the way the Rust
/// reference propagates the parse failure of its date reader.
fn parseLastModified(text: []const u8) ParseLastModifiedError!i64 {
    var index: usize = 0;

    // The weekday prefix, when present, ends at the first comma, and the
    // day follows after the space of the comma.
    if (std.mem.indexOfScalar(u8, text, ',')) |comma| index = comma + 1;
    try skipSpaces(text, &index);

    const day = try readDigits(text, &index, 1, 2);
    try skipSpaces(text, &index);
    const month = try readMonth(text, &index);
    try skipSpaces(text, &index);
    const year = try readDigits(text, &index, 4, 4);
    try skipSpaces(text, &index);
    const hour = try readDigits(text, &index, 2, 2);
    try expectScalar(text, &index, ':');
    const minute = try readDigits(text, &index, 2, 2);
    try expectScalar(text, &index, ':');
    const second = try readDigits(text, &index, 2, 2);
    try skipSpaces(text, &index);

    // The zone: the service answers GMT, and the parse accepts the zone
    // case-insensitively and nothing else after the time.
    if (index + 3 > text.len or !std.ascii.eqlIgnoreCase(text[index .. index + 3], "GMT")) {
        return error.InvalidLastModified;
    }
    index += 3;
    try skipSpaces(text, &index);
    if (index != text.len) return error.InvalidLastModified;

    // The field ranges: the calendar carries the month, and the time of
    // the day stays inside the day. The leap second counts as 60.
    if (day < 1 or day > 31 or hour > 23 or minute > 59 or second > 60) {
        return error.InvalidLastModified;
    }

    const days = daysFromCivil(year, month, @intCast(day));
    const seconds = days * 86_400 + hour * 3600 + minute * 60 + second;
    return seconds * 1000;
}

/// Read 1..max_digits digits into the value and advance the cursor. The
/// digit count must sit within min_digits..max_digits.
fn readDigits(text: []const u8, index: *usize, min_digits: usize, max_digits: usize) ParseLastModifiedError!i64 {
    var value: i64 = 0;
    var count: usize = 0;
    while (count < max_digits and index.* < text.len and std.ascii.isDigit(text[index.*])) : (index.* += 1) {
        value = value * 10 + @as(i64, text[index.*] - '0');
        count += 1;
    }
    if (count < min_digits) return error.InvalidLastModified;
    return value;
}

/// Skip spaces and tabs.
fn skipSpaces(text: []const u8, index: *usize) ParseLastModifiedError!void {
    while (index.* < text.len and (text[index.*] == ' ' or text[index.*] == '\t')) index.* += 1;
}

/// Read the three-letter month name, case-insensitive, and advance the
/// cursor past it.
fn readMonth(text: []const u8, index: *usize) ParseLastModifiedError!u8 {
    if (index.* + 3 > text.len) return error.InvalidLastModified;
    const name = text[index.* .. index.* + 3];
    var month: ?u8 = null;
    for (month_names, 0..) |candidate, i| {
        if (std.ascii.eqlIgnoreCase(name, candidate)) {
            month = @intCast(i + 1);
            break;
        }
    }
    const result = month orelse return error.InvalidLastModified;
    index.* += 3;
    return result;
}

/// Consume the expected byte and advance the cursor.
fn expectScalar(text: []const u8, index: *usize, expected: u8) ParseLastModifiedError!void {
    if (index.* >= text.len or text[index.*] != expected) return error.InvalidLastModified;
    index.* += 1;
}

/// The number of days from the Unix epoch to the civil date, the inverse
/// of the calendar arithmetic `sign.zig` formats with: the year restarts
/// at March so the leap day sits at the end of the shifted year, and the
/// era arithmetic carries the four-year cycle through the four hundred
/// year leap rule.
fn daysFromCivil(year: i64, month: u8, day: u8) i64 {
    // January and February belong to the previous year of the shifted
    // calendar.
    const y = year - @as(i64, if (month <= 2) 1 else 0);
    const era = @divTrunc(if (y >= 0) y else y - 399, 400);
    const yoe = y - era * 400; // [0, 399]
    // March is the first month of the shifted year, so the month index
    // restarts at zero there.
    const mp = @as(i64, if (month > 2) month - 3 else month + 9);
    const doy = @divTrunc(153 * mp + 2, 5) + @as(i64, day) - 1; // [0, 365]
    const doe = yoe * 365 + @divTrunc(yoe, 4) - @divTrunc(yoe, 100) + doy; // [0, 146096]
    return era * 146_097 + doe - 719_468;
}

// The tests port the Rust companion's mock tests
// (`src/checkpoint_store.rs`, the `mod tests` block) and cover the four
// vtable methods the store implements. The fake transport scripts the
// responses and captures the requests, the shape of the blob client's own
// tests; the golden dates pin the last-modified parse; the sweep fails the
// claim path once at every allocation index, in turn.

const testing = std.testing;

const test_account = "testaccount";
const test_key_b64 = "MDEyMzQ1Njc4OWFiY2RlZg=="; // base64 of "0123456789abcdef"
const test_endpoint = "https://testaccount.blob.core.windows.net";
const test_container = "checkpoints";
const test_ns = "example.servicebus.windows.net";
const test_hub = "eventhub";
const test_group = "consumer-group";
const test_modified = "Wed, 01 Apr 2026 00:00:00 GMT";
/// The epoch milliseconds of the fixed test modification time, the golden
/// vector of the last-modified parse: 2026-04-01T00:00:00Z.
const test_modified_millis: i64 = 1_775_001_600_000;

/// The ownership blob key of partition "0" under the fixed test location.
const ownership_key = test_ns ++ "/" ++ test_hub ++ "/" ++ test_group ++ "/ownership/0";
/// The checkpoint blob keys of partitions "0" and "1" under the fixed test
/// location.
const checkpoint_key_0 = test_ns ++ "/" ++ test_hub ++ "/" ++ test_group ++ "/checkpoint/0";
const checkpoint_key_1 = test_ns ++ "/" ++ test_hub ++ "/" ++ test_group ++ "/checkpoint/1";
/// The wire-encoded ownership prefix of the fixed test location: the list
/// request carries the encoded form.
const encoded_ownership_prefix = "example.servicebus.windows.net%2Feventhub%2Fconsumer-group%2Fownership%2F";
/// The wire-encoded checkpoint prefix of the fixed test location.
const encoded_checkpoint_prefix = "example.servicebus.windows.net%2Feventhub%2Fconsumer-group%2Fcheckpoint%2F";

/// One scripted response of the fake transport.
const Step = struct {
    status: u16 = 200,
    headers: []const sign.Header = &.{},
    body: []const u8 = "",
};

/// One captured request of the fake transport, deep-copied so the test can
/// read it after the client freed its scratch.
const Captured = struct {
    method: std.http.Method,
    url: []const u8,
    headers: []const sign.Header,
    body: ?[]const u8,
};

/// A transport fake that scripts the responses and captures the requests.
const FakeTransport = struct {
    steps: []const Step,
    step_index: usize = 0,
    deinit_count: usize = 0,
    captured: std.ArrayListUnmanaged(Captured) = .empty,

    fn transport(self: *FakeTransport) blob.Transport {
        return .{
            .ptr = self,
            .vtable = &.{
                .send = sendImpl,
                .deinit = deinitImpl,
            },
        };
    }

    fn sendImpl(ptr: *anyopaque, request: blob.Request, gpa: Allocator) blob.SendError!blob.Response {
        const self: *FakeTransport = @ptrCast(@alignCast(ptr));

        // Capture the request: the seam contract says the request borrows
        // its slices, so the fake copies what the test reads. The copies
        // build with one cleanup path guarded by the ownership flag below:
        // before the append the fake owns every copy it made, and the
        // append hands the capture to the captured list, which the test
        // frees with freeCaptured. A failure after the append belongs to
        // the response phase and leaves the capture as it is. The empty
        // strings are the sentinels of the slots a failed build never
        // filled: freeing one is a no-op, so the cleanup walks every slot
        // without tracking which one the failure struck.
        const headers = try gpa.alloc(sign.Header, request.headers.len);
        for (headers) |*header| header.* = .{ .name = "", .value = "" };
        var url: ?[]u8 = null;
        var body: ?[]u8 = null;
        var response_headers: []sign.Header = &.{};
        var response_body: ?[]u8 = null;
        var capture_appended = false;
        errdefer {
            if (!capture_appended) {
                for (headers) |header| {
                    gpa.free(header.name);
                    gpa.free(header.value);
                }
                if (headers.len > 0) gpa.free(headers);
                if (url) |value| gpa.free(value);
                if (body) |value| gpa.free(value);
            }
            for (response_headers) |header| {
                gpa.free(header.name);
                gpa.free(header.value);
            }
            if (response_headers.len > 0) gpa.free(response_headers);
            if (response_body) |value| gpa.free(value);
        }

        // The name and the value land in their slots one at a time: a
        // failure between the two leaves the filled slot to the cleanup
        // above, never an orphaned copy.
        for (request.headers, 0..) |header, i| {
            headers[i].name = try gpa.dupe(u8, header.name);
            headers[i].value = try gpa.dupe(u8, header.value);
        }
        url = try gpa.dupe(u8, request.url);
        if (request.body) |value| body = try gpa.dupe(u8, value);
        try self.captured.append(gpa, .{
            .method = request.method,
            .url = url.?,
            .headers = headers,
            .body = body,
        });
        // The append took ownership of the copies: from here the captured
        // list owns them, and a failure below must not free them.
        capture_appended = true;

        if (self.step_index >= self.steps.len) @panic("the fake transport ran out of script");
        const step = self.steps[self.step_index];
        self.step_index += 1;

        // The seam contract: the response copies are allocated from the
        // caller's allocator and freed with Response.deinit. A build that
        // fails below leaves the partial copies to the errdefer above.
        response_headers = try gpa.alloc(sign.Header, step.headers.len);
        for (response_headers) |*header| header.* = .{ .name = "", .value = "" };
        for (step.headers, 0..) |header, i| {
            response_headers[i].name = try gpa.dupe(u8, header.name);
            response_headers[i].value = try gpa.dupe(u8, header.value);
        }
        response_body = try gpa.dupe(u8, step.body);
        return .{
            .status = step.status,
            .headers = response_headers,
            .body = response_body.?,
        };
    }

    fn deinitImpl(ptr: *anyopaque) void {
        // The test fixture owns the fake and frees the captures; the
        // counter records how many times the store chain freed the
        // transport.
        const self: *FakeTransport = @ptrCast(@alignCast(ptr));
        self.deinit_count += 1;
    }

    fn freeCaptured(self: *FakeTransport, gpa: Allocator) void {
        for (self.captured.items) |request| {
            gpa.free(request.url);
            for (request.headers) |header| {
                gpa.free(header.name);
                gpa.free(header.value);
            }
            if (request.headers.len > 0) gpa.free(request.headers);
            if (request.body) |body| gpa.free(body);
        }
        self.captured.deinit(gpa);
    }
};

/// The parts of a store test that most cases build: a fake transport over
/// a script, and a store over the fake.
const Fixture = struct {
    gpa: Allocator,
    transport: FakeTransport,
    store: *BlobCheckpointStore,

    fn start(self: *Fixture, gpa: Allocator, io: Io, steps: []const Step) !void {
        self.gpa = gpa;
        self.transport = .{ .steps = steps };
        self.store = try BlobCheckpointStore.init(gpa, io, self.transport.transport(), .{
            .account_name = test_account,
            .account_key = test_key_b64,
            .endpoint = test_endpoint,
            .container = test_container,
        });
    }

    fn deinit(self: *Fixture) void {
        // The store deinit frees the client and the transport the client
        // owns; the fixture frees the request captures.
        self.store.deinit();
        self.transport.freeCaptured(self.gpa);
    }
};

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

/// Find a header by name, case-insensitive.
fn findHeader(headers: []const sign.Header, name: []const u8) ?[]const u8 {
    for (headers) |header| {
        if (std.ascii.eqlIgnoreCase(header.name, name)) return header.value;
    }
    return null;
}

/// One list page carrying the single ownership blob under the fixed test
/// key, with the given ETag and the metadata body: the empty body is the
/// released record, and the owner element is the owned one.
fn ownershipListPage(comptime etag: []const u8, comptime metadata: []const u8) []const u8 {
    return std.fmt.comptimePrint(
        \\<EnumerationResults ContainerName="checkpoints"><Blobs><Blob><Name>{[0]s}</Name><Properties><Etag>{[1]s}</Etag><Last-Modified>{[2]s}</Last-Modified></Properties><Metadata>{[3]s}</Metadata></Blob></Blobs><NextMarker /></EnumerationResults>
    ,
        .{ ownership_key, etag, test_modified, metadata },
    );
}

/// One list page carrying the single checkpoint blob under partition "1"
/// of the fixed test location, with the given `sequencenumber` metadata
/// value.
fn checkpointListPage(comptime sequence: []const u8) []const u8 {
    return std.fmt.comptimePrint(
        \\<EnumerationResults ContainerName="checkpoints"><Blobs><Blob><Name>{[0]s}</Name><Properties><Etag>{[1]s}</Etag><Last-Modified>{[2]s}</Last-Modified></Properties><Metadata><offset>12345</offset><sequencenumber>{[3]s}</sequencenumber></Metadata></Blob></Blobs><NextMarker /></EnumerationResults>
    ,
        .{ checkpoint_key_1, "etag-1", test_modified, sequence },
    );
}

// -------------------------------------------------------------------------
// The contention distinction of the Rust reference
// -------------------------------------------------------------------------

// The port of `claim_ownership_distinguishes_storage_errors_from_contention`:
// the two contention outcomes are successful results with the record
// omitted, and the other codes that wear the same statuses are real errors
// that propagate. The distinction runs over the extracted code, the
// `x-ms-error-code` header with the XML fallback.
test "claim distinguishes the storage errors from the contention outcomes" {
    const cases = .{
        .{ .status = 409, .code = "BlobAlreadyExists", .contention = true, .err = error.Conflict },
        .{ .status = 409, .code = "InvalidBlobType", .contention = false, .err = error.Conflict },
        .{ .status = 412, .code = "ConditionNotMet", .contention = true, .err = error.PreconditionFailed },
        .{ .status = 412, .code = "LeaseIdMissing", .contention = false, .err = error.PreconditionFailed },
    };
    inline for (cases) |case| {
        const script = [_]Step{.{
            .status = case.status,
            .headers = &.{.{ .name = "x-ms-error-code", .value = case.code }},
        }};

        var fixture: Fixture = undefined;
        try fixture.start(testing.allocator, testing.io, &script);
        defer fixture.deinit();

        const result = fixture.store.checkpointStore().claimOwnership(
            &.{ownershipFor("0", "owner")},
            testing.allocator,
        );
        if (case.contention) {
            // A contention outcome is a successful result with the record
            // omitted: an empty list, never an error.
            const claimed = result catch |err| {
                return err;
            };
            testing.allocator.free(claimed);
            try testing.expectEqual(@as(usize, 0), claimed.len);
        } else {
            // The other codes of the same status are real errors: they
            // propagate as the classified error of the client.
            try testing.expectError(case.err, result);
        }
    }
}

// The port of `claim_ownership_propagates_xml_errors_without_error_code_header`:
// the services that predate the `x-ms-error-code` header answer the code
// only in the XML body. A non-contention code in that shape must propagate
// instead of becoming a lost claim.
test "claim propagates the XML-only error without the error code header" {
    const script = [_]Step{.{
        .status = 409,
        .body =
        \\<Error><Code>InvalidBlobType</Code></Error>
        ,
    }};

    var fixture: Fixture = undefined;
    try fixture.start(testing.allocator, testing.io, &script);
    defer fixture.deinit();

    const result = fixture.store.checkpointStore().claimOwnership(
        &.{ownershipFor("0", "owner")},
        testing.allocator,
    );
    try testing.expectError(error.Conflict, result);
}

// The port of `claim_ownership_propagates_errors_from_metadata_updates`: an
// ownership that carries an ETag takes the conditional metadata write, not
// the create-only write, so an unexpected error there must propagate the
// same way. The request shape pins the path: the metadata write with the
// `If-Match` of the record.
test "claim propagates the errors of the metadata update path" {
    const cases = .{
        .{ .status = 412, .code = "LeaseIdMissing", .err = error.PreconditionFailed },
        .{ .status = 409, .code = "InvalidBlobType", .err = error.Conflict },
    };
    inline for (cases) |case| {
        const script = [_]Step{.{
            .status = case.status,
            .headers = &.{.{ .name = "x-ms-error-code", .value = case.code }},
        }};

        var fixture: Fixture = undefined;
        try fixture.start(testing.allocator, testing.io, &script);
        defer fixture.deinit();

        var ownership = ownershipFor("0", "owner");
        ownership.etag = "stored-etag";
        const result = fixture.store.checkpointStore().claimOwnership(
            &.{ownership},
            testing.allocator,
        );
        try testing.expectError(case.err, result);

        const request = fixture.transport.captured.items[0];
        try testing.expectEqual(std.http.Method.PUT, request.method);
        try testing.expect(std.mem.indexOf(u8, request.url, "?comp=metadata") != null);
        try testing.expectEqualStrings("stored-etag", findHeader(request.headers, "If-Match").?);
    }
}

// The port of `claim_ownership_releases_and_reclaims_without_expiration`:
// the claim, renew, release, and reclaim cycle of the shutdown contract.
// The release is a claim with no owner, the released record stays listed
// with its current ETag, a reclaim takes it immediately, and a release that
// carries a stale ETag from the previous owner must not clear the new
// owner's claim. The stale release answers the XML-only `ConditionNotMet`
// shape, the pre-2017-07-29 form of the lost claim.
test "ownership can be released and reclaimed without expiration" {
    const script = [_]Step{
        // 1: the first claim, the create-only write with the owner.
        .{
            .status = 201,
            .headers = &.{
                .{ .name = "ETag", .value = "first-etag" },
                .{ .name = "Last-Modified", .value = test_modified },
            },
        },
        // 2: the release, the metadata write with no owner.
        .{
            .status = 200,
            .headers = &.{
                .{ .name = "ETag", .value = "released-etag" },
                .{ .name = "Last-Modified", .value = test_modified },
            },
        },
        // 3: the list: the released record, no owner metadata.
        .{ .status = 200, .body = ownershipListPage("released-etag", "") },
        // 4: the reclaim: the metadata write with the new owner.
        .{
            .status = 200,
            .headers = &.{
                .{ .name = "ETag", .value = "reclaimed-etag" },
                .{ .name = "Last-Modified", .value = test_modified },
            },
        },
        // 5: the stale release: the service rejects the previous owner's
        // ETag, and the pre-2017-07-29 shape carries the code only in the
        // XML body.
        .{
            .status = 412,
            .body =
            \\<Error><Code>ConditionNotMet</Code></Error>
            ,
        },
        // 6: the list: the reclaimed record with the new owner.
        .{ .status = 200, .body = ownershipListPage("reclaimed-etag", "<ownerid>second-owner</ownerid>") },
    };

    var fixture: Fixture = undefined;
    try fixture.start(testing.allocator, testing.io, &script);
    defer fixture.deinit();
    const iface = fixture.store.checkpointStore();

    const first = try iface.claimOwnership(&.{ownershipFor("0", "first-owner")}, testing.allocator);
    defer freeOwnerships(first, testing.allocator);
    try testing.expectEqual(@as(usize, 1), first.len);
    try testing.expectEqualStrings("first-etag", first[0].etag.?);
    try testing.expectEqual(@as(?i64, test_modified_millis), first[0].last_modified_time);

    // The first claim is the create-only write: the `If-None-Match` of the
    // create, the owner metadata, and no `If-Match`.
    const claim_request = fixture.transport.captured.items[0];
    try testing.expectEqual(std.http.Method.PUT, claim_request.method);
    try testing.expectEqualStrings("*", findHeader(claim_request.headers, "If-None-Match").?);
    try testing.expectEqualStrings("first-owner", findHeader(claim_request.headers, "x-ms-meta-ownerid").?);
    try testing.expect(findHeader(claim_request.headers, "If-Match") == null);

    // The release: the same record, with no owner.
    var release = first[0];
    release.owner_id = null;
    const released = try iface.claimOwnership(&.{release}, testing.allocator);
    defer freeOwnerships(released, testing.allocator);
    try testing.expectEqual(@as(usize, 1), released.len);
    try testing.expect(released[0].owner_id == null);
    try testing.expectEqualStrings("released-etag", released[0].etag.?);
    try testing.expect(released[0].last_modified_time != null);

    // The release write carries the previous ETag under `If-Match` and no
    // owner metadata.
    const release_request = fixture.transport.captured.items[1];
    try testing.expectEqualStrings("first-etag", findHeader(release_request.headers, "If-Match").?);
    try testing.expect(findHeader(release_request.headers, "x-ms-meta-ownerid") == null);

    // The list: the released record stays listed, with no owner.
    const listed = try iface.listOwnerships(test_ns, test_hub, test_group, testing.allocator);
    defer freeOwnerships(listed, testing.allocator);
    try testing.expectEqual(@as(usize, 1), listed.len);
    try testing.expect(listed[0].owner_id == null);
    try testing.expectEqualStrings("released-etag", listed[0].etag.?);

    // The list request carries the ownership prefix, folded and encoded.
    const list_request = fixture.transport.captured.items[2];
    try testing.expectEqual(std.http.Method.GET, list_request.method);
    try testing.expect(std.mem.indexOf(u8, list_request.url, "prefix=" ++ encoded_ownership_prefix) != null);

    // Reclaim immediately, using the released record's current ETag: no
    // expiration wait.
    var reclaim = listed[0];
    reclaim.owner_id = "second-owner";
    const reclaimed = try iface.claimOwnership(&.{reclaim}, testing.allocator);
    defer freeOwnerships(reclaimed, testing.allocator);
    try testing.expectEqual(@as(usize, 1), reclaimed.len);
    try testing.expectEqualStrings("second-owner", reclaimed[0].owner_id.?);
    try testing.expectEqualStrings("reclaimed-etag", reclaimed[0].etag.?);
    try testing.expect(!std.mem.eql(u8, released[0].etag.?, reclaimed[0].etag.?));

    // A release from the previous owner must not clear the new owner's
    // claim: the stale ETag loses, and the loss is the XML-only
    // ConditionNotMet.
    const stale = try iface.claimOwnership(&.{release}, testing.allocator);
    defer freeOwnerships(stale, testing.allocator);
    try testing.expectEqual(@as(usize, 0), stale.len);

    const stale_request = fixture.transport.captured.items[4];
    try testing.expectEqualStrings("first-etag", findHeader(stale_request.headers, "If-Match").?);

    // The list: the new owner keeps the partition, with the reclaimed ETag.
    const listed_again = try iface.listOwnerships(test_ns, test_hub, test_group, testing.allocator);
    defer freeOwnerships(listed_again, testing.allocator);
    try testing.expectEqual(@as(usize, 1), listed_again.len);
    try testing.expectEqualStrings("second-owner", listed_again[0].owner_id.?);
    try testing.expectEqualStrings("reclaimed-etag", listed_again[0].etag.?);
}

// -------------------------------------------------------------------------
// The checkpoint update and listing
// -------------------------------------------------------------------------

// The port of the Rust `update_checkpoint` create case: the unconditional
// metadata write of the missing blob reports the 404, and the store creates
// the blob with the same metadata. The first write carries no `If-Match`:
// only ownerships are ETag-guarded.
test "updateCheckpoint creates the blob when the metadata write reports the missing blob" {
    const script = [_]Step{
        // The unconditional metadata write of the missing blob.
        .{
            .status = 404,
            .headers = &.{.{ .name = "x-ms-error-code", .value = "BlobNotFound" }},
        },
        // The create-only write of the same metadata.
        .{
            .status = 201,
            .headers = &.{
                .{ .name = "ETag", .value = "0x8D1" },
                .{ .name = "Last-Modified", .value = test_modified },
            },
        },
    };

    var fixture: Fixture = undefined;
    try fixture.start(testing.allocator, testing.io, &script);
    defer fixture.deinit();

    try fixture.store.checkpointStore().updateCheckpoint(.{
        .fully_qualified_namespace = test_ns,
        .event_hub_name = test_hub,
        .consumer_group = test_group,
        .partition_id = "0",
        .offset = "12345",
        .sequence_number = 100,
    });

    const first = fixture.transport.captured.items[0];
    // The first write is the unconditional metadata write: no `If-Match`,
    // the committed position in the metadata.
    try testing.expectEqual(std.http.Method.PUT, first.method);
    try testing.expect(std.mem.indexOf(u8, first.url, "?comp=metadata") != null);
    try testing.expect(findHeader(first.headers, "If-Match") == null);
    try testing.expectEqualStrings("12345", findHeader(first.headers, "x-ms-meta-offset").?);
    try testing.expectEqualStrings("100", findHeader(first.headers, "x-ms-meta-sequencenumber").?);

    const second = fixture.transport.captured.items[1];
    // The fallback is the create-only write: the blob type, the
    // `If-None-Match` of the create, and the same metadata.
    try testing.expectEqual(std.http.Method.PUT, second.method);
    try testing.expect(std.mem.indexOf(u8, second.url, "comp=metadata") == null);
    try testing.expectEqualStrings("BlockBlob", findHeader(second.headers, "x-ms-blob-type").?);
    try testing.expectEqualStrings("*", findHeader(second.headers, "If-None-Match").?);
    try testing.expectEqualStrings("12345", findHeader(second.headers, "x-ms-meta-offset").?);
    try testing.expectEqualStrings("100", findHeader(second.headers, "x-ms-meta-sequencenumber").?);
}

// The port of the Rust `update_checkpoint` update case: the blob exists,
// so the unconditional metadata write replaces the position and the
// fallback never runs.
test "updateCheckpoint replaces the metadata when the blob exists" {
    const script = [_]Step{.{
        .status = 200,
        .headers = &.{
            .{ .name = "ETag", .value = "0x8D2" },
            .{ .name = "Last-Modified", .value = test_modified },
        },
    }};

    var fixture: Fixture = undefined;
    try fixture.start(testing.allocator, testing.io, &script);
    defer fixture.deinit();

    try fixture.store.checkpointStore().updateCheckpoint(.{
        .fully_qualified_namespace = test_ns,
        .event_hub_name = test_hub,
        .consumer_group = test_group,
        .partition_id = "0",
        .offset = "67890",
        .sequence_number = 200,
    });

    try testing.expectEqual(@as(usize, 1), fixture.transport.captured.items.len);
    const request = fixture.transport.captured.items[0];
    try testing.expectEqual(std.http.Method.PUT, request.method);
    try testing.expect(std.mem.indexOf(u8, request.url, "?comp=metadata") != null);
    try testing.expect(findHeader(request.headers, "If-Match") == null);
    try testing.expectEqualStrings("67890", findHeader(request.headers, "x-ms-meta-offset").?);
    try testing.expectEqualStrings("200", findHeader(request.headers, "x-ms-meta-sequencenumber").?);
}

// The port of the Rust `update_checkpoint` metadata variants: the metadata
// carries only the committed fields. Offset only, sequence only, and the
// empty position all write successfully; the empty position carries no
// metadata at all.
test "the checkpoint metadata carries only the committed fields" {
    const cases = .{
        .{ .offset = "67890", .sequence = @as(?i64, null), .has_offset = true, .has_sequence = false },
        .{ .offset = null, .sequence = @as(?i64, 200), .has_offset = false, .has_sequence = true },
        .{ .offset = null, .sequence = null, .has_offset = false, .has_sequence = false },
    };
    inline for (cases) |case| {
        const script = [_]Step{.{
            .status = 200,
            .headers = &.{
                .{ .name = "ETag", .value = "0x8D2" },
                .{ .name = "Last-Modified", .value = test_modified },
            },
        }};

        var fixture: Fixture = undefined;
        try fixture.start(testing.allocator, testing.io, &script);
        defer fixture.deinit();

        try fixture.store.checkpointStore().updateCheckpoint(.{
            .fully_qualified_namespace = test_ns,
            .event_hub_name = test_hub,
            .consumer_group = test_group,
            .partition_id = "0",
            .offset = case.offset,
            .sequence_number = case.sequence,
        });

        const request = fixture.transport.captured.items[0];
        if (case.has_offset) {
            try testing.expectEqualStrings("67890", findHeader(request.headers, "x-ms-meta-offset").?);
        } else {
            try testing.expect(findHeader(request.headers, "x-ms-meta-offset") == null);
        }
        if (case.has_sequence) {
            try testing.expectEqualStrings("200", findHeader(request.headers, "x-ms-meta-sequencenumber").?);
        } else {
            try testing.expect(findHeader(request.headers, "x-ms-meta-sequencenumber") == null);
        }
    }
}

// The port of the Rust `update_checkpoint_multiple_updates`: three updates
// of one partition land as three unconditional metadata writes, each
// carrying the position the caller committed.
test "three checkpoint updates land as three metadata writes" {
    const script = [_]Step{
        .{
            .status = 200,
            .headers = &.{ .{ .name = "ETag", .value = "0x8D1" }, .{ .name = "Last-Modified", .value = test_modified } },
        },
        .{
            .status = 200,
            .headers = &.{ .{ .name = "ETag", .value = "0x8D2" }, .{ .name = "Last-Modified", .value = test_modified } },
        },
        .{
            .status = 200,
            .headers = &.{ .{ .name = "ETag", .value = "0x8D3" }, .{ .name = "Last-Modified", .value = test_modified } },
        },
    };

    var fixture: Fixture = undefined;
    try fixture.start(testing.allocator, testing.io, &script);
    defer fixture.deinit();
    const iface = fixture.store.checkpointStore();

    const offsets = [_][]const u8{ "100", "200", "300" };
    for (offsets, 0..) |offset, i| {
        try iface.updateCheckpoint(.{
            .fully_qualified_namespace = test_ns,
            .event_hub_name = test_hub,
            .consumer_group = test_group,
            .partition_id = "0",
            .offset = offset,
            .sequence_number = @intCast(i + 10),
        });
    }

    try testing.expectEqual(@as(usize, 3), fixture.transport.captured.items.len);
    for (offsets, 0..) |offset, i| {
        const request = fixture.transport.captured.items[i];
        try testing.expectEqualStrings(offset, findHeader(request.headers, "x-ms-meta-offset").?);
        try testing.expect(findHeader(request.headers, "If-Match") == null);
    }
}

// The port of the Rust `list_checkpoints`: the listing reads the offset and
// the sequence number from the metadata, echoes the caller's location
// fields, and sorts by partition id. The page carries the two partitions
// out of order, so a store that keeps the page order fails.
test "listCheckpoints reads the position and sorts by partition id" {
    const page = std.fmt.comptimePrint(
        \\<EnumerationResults ContainerName="checkpoints"><Blobs><Blob><Name>{[0]s}</Name><Properties><Etag>etag-1</Etag><Last-Modified>{[2]s}</Last-Modified></Properties><Metadata><offset>12345</offset><sequencenumber>100</sequencenumber></Metadata></Blob><Blob><Name>{[1]s}</Name><Properties><Etag>etag-0</Etag><Last-Modified>{[2]s}</Last-Modified></Properties><Metadata /></Blob></Blobs><NextMarker /></EnumerationResults>
    ,
        .{ checkpoint_key_1, checkpoint_key_0, test_modified },
    );
    const script = [_]Step{.{ .status = 200, .body = page }};

    var fixture: Fixture = undefined;
    try fixture.start(testing.allocator, testing.io, &script);
    defer fixture.deinit();

    const checkpoints = try fixture.store.checkpointStore().listCheckpoints(
        test_ns,
        test_hub,
        test_group,
        testing.allocator,
    );
    defer freeCheckpoints(checkpoints, testing.allocator);

    try testing.expectEqual(@as(usize, 2), checkpoints.len);
    // Sorted by partition id: "0" before "1".
    try testing.expectEqualStrings("0", checkpoints[0].partition_id);
    try testing.expect(checkpoints[0].offset == null);
    try testing.expect(checkpoints[0].sequence_number == null);
    try testing.expectEqualStrings("1", checkpoints[1].partition_id);
    try testing.expectEqualStrings("12345", checkpoints[1].offset.?);
    try testing.expectEqual(@as(?i64, 100), checkpoints[1].sequence_number);

    // The location fields echo the caller's arguments, not the folded key.
    for (checkpoints) |checkpoint| {
        try testing.expectEqualStrings(test_ns, checkpoint.fully_qualified_namespace);
        try testing.expectEqualStrings(test_hub, checkpoint.event_hub_name);
        try testing.expectEqualStrings(test_group, checkpoint.consumer_group);
    }

    // The list request carries the checkpoint prefix, folded and encoded.
    const request = fixture.transport.captured.items[0];
    try testing.expectEqual(std.http.Method.GET, request.method);
    try testing.expect(std.mem.indexOf(u8, request.url, "prefix=" ++ encoded_checkpoint_prefix) != null);
}

// A checkpoint metadata value that is not a number is a broken record, not
// a skip: the listing reports the error the way the Rust reference
// propagates the parse failure.
test "a checkpoint with an invalid sequence number is an error" {
    const script = [_]Step{.{ .status = 200, .body = checkpointListPage("abc") }};

    var fixture: Fixture = undefined;
    try fixture.start(testing.allocator, testing.io, &script);
    defer fixture.deinit();

    const result = fixture.store.checkpointStore().listCheckpoints(
        test_ns,
        test_hub,
        test_group,
        testing.allocator,
    );
    try testing.expectError(error.InvalidSequenceNumber, result);
}

// The listing follows the continuation marker to the last page: the first
// page carries no blob and a marker, and the second carries the record.
test "the checkpoint listing follows the continuation marker" {
    const first_page =
        \\<EnumerationResults ContainerName="checkpoints"><Blobs></Blobs><NextMarker>marker-1</NextMarker></EnumerationResults>
    ;
    const second_page = std.fmt.comptimePrint(
        \\<EnumerationResults ContainerName="checkpoints"><Blobs><Blob><Name>{[0]s}</Name><Properties><Etag>{[1]s}</Etag><Last-Modified>{[2]s}</Last-Modified></Properties><Metadata><offset>777</offset></Metadata></Blob></Blobs><NextMarker /></EnumerationResults>
    ,
        .{ checkpoint_key_1, "etag-1", test_modified },
    );
    const script = [_]Step{
        .{ .status = 200, .body = first_page },
        .{ .status = 200, .body = second_page },
    };

    var fixture: Fixture = undefined;
    try fixture.start(testing.allocator, testing.io, &script);
    defer fixture.deinit();

    const checkpoints = try fixture.store.checkpointStore().listCheckpoints(
        test_ns,
        test_hub,
        test_group,
        testing.allocator,
    );
    defer freeCheckpoints(checkpoints, testing.allocator);

    try testing.expectEqual(@as(usize, 1), checkpoints.len);
    try testing.expectEqualStrings("1", checkpoints[0].partition_id);
    try testing.expectEqualStrings("777", checkpoints[0].offset.?);

    // The second request carries the marker of the first page.
    const request = fixture.transport.captured.items[1];
    try testing.expect(std.mem.indexOf(u8, request.url, "&marker=marker-1") != null);
}

// -------------------------------------------------------------------------
// The batch and validation outcomes
// -------------------------------------------------------------------------

// One lost claim must not cancel the partitions behind it in the batch:
// the lost partition sits in the middle, so a store that stops at the first
// conflict fails. The claim of partition "1" meets the blob that already
// exists, the contention outcome of the create-only write.
test "a batch continues past a lost claim" {
    const script = [_]Step{
        // Partition 0: the claim wins.
        .{
            .status = 201,
            .headers = &.{ .{ .name = "ETag", .value = "etag-0" }, .{ .name = "Last-Modified", .value = test_modified } },
        },
        // Partition 1: the blob already exists, the lost claim.
        .{
            .status = 409,
            .headers = &.{.{ .name = "x-ms-error-code", .value = "BlobAlreadyExists" }},
        },
        // Partition 2: the claim wins.
        .{
            .status = 201,
            .headers = &.{ .{ .name = "ETag", .value = "etag-2" }, .{ .name = "Last-Modified", .value = test_modified } },
        },
    };

    var fixture: Fixture = undefined;
    try fixture.start(testing.allocator, testing.io, &script);
    defer fixture.deinit();

    const claimed = try fixture.store.checkpointStore().claimOwnership(
        &.{ ownershipFor("0", "owner-a"), ownershipFor("1", "owner-a"), ownershipFor("2", "owner-a") },
        testing.allocator,
    );
    defer freeOwnerships(claimed, testing.allocator);

    // The lost partition is omitted; the batch keeps the other two.
    try testing.expectEqual(@as(usize, 2), claimed.len);
    try testing.expectEqualStrings("0", claimed[0].partition_id);
    try testing.expectEqualStrings("etag-0", claimed[0].etag.?);
    try testing.expectEqualStrings("2", claimed[1].partition_id);
    try testing.expectEqualStrings("etag-2", claimed[1].etag.?);
}

// A validation failure is a different outcome from a lost claim, so
// `claimOwnership` must still return an error for a record it cannot use.
// The key builder rejects the empty field before any request: the fake
// script is empty, and a request would run it out.
test "claimOwnership still errors on an invalid record" {
    const script = [_]Step{};

    var fixture: Fixture = undefined;
    try fixture.start(testing.allocator, testing.io, &script);
    defer fixture.deinit();

    var ownership = ownershipFor("0", "owner");
    ownership.event_hub_name = "";
    try testing.expectError(
        error.EmptyField,
        fixture.store.checkpointStore().claimOwnership(&.{ownership}, testing.allocator),
    );
}

// -------------------------------------------------------------------------
// The last-modified parse
// -------------------------------------------------------------------------

// The golden dates of the parse: the epoch, the date of the blob client's
// own fixtures, and the fixed test modification time.
test "the last-modified parse reads the golden dates" {
    try testing.expectEqual(@as(i64, 0), try parseLastModified("Thu, 01 Jan 1970 00:00:00 GMT"));
    try testing.expectEqual(
        @as(i64, 1_700_000_000_000),
        try parseLastModified("Tue, 14 Nov 2023 22:13:20 GMT"),
    );
    try testing.expectEqual(test_modified_millis, try parseLastModified(test_modified));

    // A value that is not the date shape is an error, the way the Rust
    // reference propagates the parse failure.
    try testing.expectError(error.InvalidLastModified, parseLastModified(""));
    try testing.expectError(error.InvalidLastModified, parseLastModified("not a date"));
    try testing.expectError(error.InvalidLastModified, parseLastModified("Tue, 14 Nov 2023 22:13:20"));
    try testing.expectError(error.InvalidLastModified, parseLastModified("Tue, 32 Nov 2023 22:13:20 GMT"));
    try testing.expectError(error.InvalidLastModified, parseLastModified("Tue, 14 Nov 2023 25:13:20 GMT"));
}

// The parse round trips the writer of `sign.zig`: every date the client
// formats parses back to the epoch milliseconds it was formatted from.
test "the last-modified parse round trips the RFC 1123 writer" {
    const gpa = testing.allocator;
    const seconds = [_]i64{
        0,
        1,
        86_399,
        1_700_000_000,
        test_modified_millis / 1000,
        2_147_483_647,
    };
    for (seconds) |epoch_seconds| {
        const text = try sign.formatRfc1123(gpa, epoch_seconds);
        defer gpa.free(text);
        try testing.expectEqual(epoch_seconds * 1000, try parseLastModified(text));
    }
}

// -------------------------------------------------------------------------
// The allocation-failure sweep
// -------------------------------------------------------------------------

// The sweep below is the regression test for the allocation-failure safety
// of the claim path, the shape of the in-memory store's sweep: every
// allocation the renewal path makes fails once, in turn, and the path must
// surface the failure as error.OutOfMemory without a double free (the debug
// backing allocator catches it) and without a leak (the leak check catches
// it). The seed claim runs healthy, so the renewal below renews a record
// that carries an ETag and takes the metadata update path.
test "the claim path survives an induced allocation failure" {
    const seed_script = [_]Step{
        // The seed claim: the create-only write.
        .{
            .status = 201,
            .headers = &.{ .{ .name = "ETag", .value = "seed-etag" }, .{ .name = "Last-Modified", .value = test_modified } },
        },
        // The renewal under the induced failure: the metadata write.
        .{
            .status = 200,
            .headers = &.{ .{ .name = "ETag", .value = "renewed-etag" }, .{ .name = "Last-Modified", .value = test_modified } },
        },
    };

    for (0..64) |delta| {
        var failing = std.testing.FailingAllocator.init(testing.allocator, .{});
        const gpa = failing.allocator();

        var transport: FakeTransport = .{ .steps = &seed_script };
        const store = try BlobCheckpointStore.init(gpa, testing.io, transport.transport(), .{
            .account_name = test_account,
            .account_key = test_key_b64,
            .endpoint = test_endpoint,
            .container = test_container,
        });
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
        transport.freeCaptured(gpa);
    }
}
