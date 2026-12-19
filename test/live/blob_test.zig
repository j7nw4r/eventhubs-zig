//! The live Azure Blob Storage test.
//!
//! The test drives the blob client of milestone 5 (issue #74) against a
//! real Azure Blob Storage endpoint: the Azurite emulator is the target,
//! and the test is the blob counterpart of the live Event Hubs smoke test.
//! It puts a blob with metadata, replaces the metadata under the returned
//! ETag, lists the prefix back and reads the record, and then writes under
//! the stale ETag and reads the 412 the claim flow of the Rust reference
//! keys on.
//!
//! The test returns `error.SkipZigTest` when `AZURITE_BLOB_ENDPOINT` is
//! absent, so a machine without the endpoint still gets a green build. The
//! account key is a secret in general and never printed; the default is the
//! well-known Azurite development key, which is public and carries no
//! access.
//!
//! The container: the blob client deliberately carries no container CRUD,
//! so the test creates its own container with a raw signed request when
//! `AZURITE_BLOB_CONTAINER` is absent. The container name is unique per
//! run, and the test leaves the container and its blobs behind: the tier
//! targets a development endpoint, and the cleanup would need the delete
//! operations the client deliberately skips.

const std = @import("std");
const eventhubs = @import("eventhubs");
const harness = @import("harness.zig");

const storage = eventhubs.storage;

const testing = std.testing;
const Allocator = std.mem.Allocator;
const Io = std.Io;

/// The environment variable that holds the blob endpoint, for example
/// `http://127.0.0.1:10000/devstoreaccount1` for the Azurite default. The
/// test skips when it is absent.
pub const endpoint_var = "AZURITE_BLOB_ENDPOINT";

/// The environment variable that holds the account name. The default is the
/// well-known Azurite development account.
pub const account_var = "AZURITE_BLOB_ACCOUNT";
pub const default_account = "devstoreaccount1";

/// The environment variable that holds the base64 account key. The default
/// is the well-known Azurite development key: it is public, it is printed
/// in the Azurite documentation, and it carries no access beyond the local
/// emulator.
pub const account_key_var = "AZURITE_BLOB_ACCOUNT_KEY";
pub const default_account_key =
    "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==";

/// The environment variable that holds the container name. When it is
/// absent, the test creates a container with a unique name.
pub const container_var = "AZURITE_BLOB_CONTAINER";

/// The errors of the container bootstrap that are not client errors.
pub const ContainerError = error{
    /// The container create request did not answer 201.
    ContainerCreateFailed,
} || storage.blob.SendError || std.Uri.ParseError || Allocator.Error;

test "the blob client round trips against Azurite" {
    const gpa = testing.allocator;
    const io = testing.io;

    // The endpoint is required; everything else has a default.
    const endpoint = try envAlloc(gpa, endpoint_var) orelse return error.SkipZigTest;
    defer gpa.free(endpoint);
    const account = try envOrDefault(gpa, account_var, default_account);
    defer gpa.free(account);
    const key_b64 = try envOrDefault(gpa, account_key_var, default_account_key);
    defer gpa.free(key_b64);
    const key = try storage.sign.decodeAccountKey(gpa, key_b64);
    defer gpa.free(key);

    // The container: the given one, or a fresh unique one. Both forms are
    // owned allocations, and the defer frees whichever one it is.
    const given_container = try envAlloc(gpa, container_var);
    const run = try harness.runId(gpa, io);
    defer gpa.free(run);
    const container = given_container orelse
        try std.fmt.allocPrint(gpa, "ehlive-{s}", .{run});
    defer gpa.free(container);

    if (given_container == null) {
        try createContainer(gpa, io, endpoint, account, key, container);
    }

    // The client under test. The init takes ownership of the transport:
    // it frees the transport on every failure path and in the client
    // deinit, so the catch carries no cleanup of its own.
    var http = try storage.blob.HttpTransport.init(gpa, io);
    const client = try storage.blob.BlobClient.init(gpa, io, http.transport(), .{
        .account_name = account,
        .account_key = key_b64,
        .endpoint = endpoint,
        .container = container,
    });
    defer client.deinit();

    // The run isolates its blobs under one prefix.
    const prefix = try std.fmt.allocPrint(gpa, "eventhubs-live/{s}/", .{run});
    defer gpa.free(prefix);
    const blob_name = try std.fmt.allocPrint(gpa, "{s}checkpoint-0", .{prefix});
    defer gpa.free(blob_name);

    const owner_1 = [_]storage.blob.MetadataEntry{
        .{ .name = "ownerid", .value = "live-owner-1" },
    };
    const owner_2 = [_]storage.blob.MetadataEntry{
        .{ .name = "ownerid", .value = "live-owner-2" },
    };
    const owner_3 = [_]storage.blob.MetadataEntry{
        .{ .name = "ownerid", .value = "live-owner-3" },
    };

    // The put: the blob comes back with a fresh ETag and a modification
    // time.
    var put = try client.putBlob(blob_name, &owner_1, null);
    defer put.deinit(gpa);
    try testing.expect(put.etag.len > 0);
    try testing.expect(put.last_modified.len > 0);

    // The metadata write under the returned ETag: the ETag rotates.
    var set = try client.setBlobMetadata(blob_name, &owner_2, put.etag, null);
    defer set.deinit(gpa);
    try testing.expect(set.etag.len > 0);
    try testing.expect(!std.mem.eql(u8, put.etag, set.etag));

    // The list: the record comes back under the prefix with the new
    // metadata and the new ETag.
    var page = try client.listBlobs(prefix, null, null);
    defer page.deinit(gpa);
    var found = false;
    for (page.blobs) |blob| {
        if (!std.mem.eql(u8, blob.name, blob_name)) continue;
        found = true;
        try testing.expect(blob.etag != null);
        try testing.expect(std.mem.eql(u8, blob.etag.?, set.etag));
        try testing.expect(blob.last_modified != null);
        var owner_found = false;
        for (blob.metadata) |entry| {
            if (std.mem.eql(u8, entry.name, "ownerid")) {
                owner_found = true;
                try testing.expectEqualStrings("live-owner-2", entry.value);
            }
        }
        try testing.expect(owner_found);
    }
    try testing.expect(found);

    // The stale ETag: the write under the first ETag fails with the
    // precondition failure the claim flow treats as a lost claim.
    var diag: storage.blob.StorageError = .{};
    defer diag.deinit(gpa);
    try testing.expectError(
        error.PreconditionFailed,
        client.setBlobMetadata(blob_name, &owner_3, put.etag, &diag),
    );
    try testing.expectEqual(@as(u16, 412), diag.status);
    try testing.expectEqual(storage.blob.ErrorCategory.precondition_failed, diag.category);
}

/// The value of `name`, or the default when the variable is absent. The
/// caller frees the result.
pub fn envOrDefault(gpa: Allocator, name: []const u8, default: []const u8) ![]u8 {
    return try envAlloc(gpa, name) orelse try gpa.dupe(u8, default);
}

/// Returns the value of `name`, or null when the variable is absent. The
/// caller frees the result.
pub fn envAlloc(gpa: Allocator, name: []const u8) !?[]u8 {
    return testing.environ.getAlloc(gpa, name) catch |err| switch (err) {
        error.EnvironmentVariableMissing => null,
        else => |e| return e,
    };
}

/// Create the container with a raw signed request: the blob client
/// deliberately carries no container CRUD, so the bootstrap signs one
/// `PUT ?restype=container` itself. The canonicalized resource is the
/// account name prefixed to the wire path, the rule the service recomputes:
/// for the Azurite path shape the signed string carries the account twice.
/// The blob checkpoint store test of issue #75 reuses the bootstrap.
pub fn createContainer(
    gpa: Allocator,
    io: Io,
    endpoint: []const u8,
    account: []const u8,
    key: []const u8,
    container: []const u8,
) ContainerError!void {
    var http = try storage.blob.HttpTransport.init(gpa, io);
    defer http.deinit();

    const url = try std.fmt.allocPrint(gpa, "{s}/{s}?restype=container", .{ endpoint, container });
    defer gpa.free(url);

    // The endpoint path, which for the Azurite shape carries the account.
    const uri = try std.Uri.parse(endpoint);
    const endpoint_path = switch (uri.path) {
        .raw, .percent_encoded => |text| text,
    };

    const date = try storage.sign.formatRfc1123(
        gpa,
        Io.Timestamp.now(io, .real).toSeconds(),
    );
    defer gpa.free(date);

    const headers = [_]storage.sign.Header{
        .{ .name = "x-ms-date", .value = date },
        .{ .name = "x-ms-version", .value = storage.blob.default_api_version },
    };
    const resource = try std.fmt.allocPrint(
        gpa,
        "/{s}{s}/{s}",
        .{ account, endpoint_path, container },
    );
    defer gpa.free(resource);
    const query = [_]storage.sign.QueryParam{.{ .name = "restype", .value = "container" }};

    const string_to_sign = try storage.sign.stringToSign(gpa, "PUT", &headers, resource, &query);
    defer gpa.free(string_to_sign);
    const signature = try storage.sign.hmacSignature(gpa, key, string_to_sign);
    defer gpa.free(signature);
    const authorization = try std.fmt.allocPrint(
        gpa,
        "SharedKey {s}:{s}",
        .{ account, signature },
    );
    defer gpa.free(authorization);

    const signed_headers = try gpa.alloc(storage.sign.Header, headers.len + 1);
    defer gpa.free(signed_headers);
    @memcpy(signed_headers[0..headers.len], &headers);
    signed_headers[headers.len] = .{ .name = "Authorization", .value = authorization };

    var response = try http.transport().send(.{
        .method = .PUT,
        .url = url,
        .headers = signed_headers,
        .body = "",
    }, gpa);
    defer response.deinit(gpa);

    if (response.status != 201) return error.ContainerCreateFailed;
}
