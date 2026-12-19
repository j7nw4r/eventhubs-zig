//! The minimal Azure Blob Storage client with SharedKey authentication.
//!
//! The client is the blob surface the checkpoint store of milestone 5
//! (epic #40 §5 E4, issue #74) stands on, ported from the Rust companion
//! crate `azure_messaging_eventhubs_checkpointstore_blob` at the four
//! operations the store needs and nothing more:
//!
//! - `putBlob`: `PUT /{container}/{blob}` with an empty body, the
//!   `x-ms-meta-*` metadata headers, and `If-None-Match: *`, so the call
//!   creates the blob or fails with a conflict instead of overwriting an
//!   existing one.
//! - `setBlobMetadata`: `PUT /{container}/{blob}?comp=metadata` with the
//!   metadata headers and `If-Match: {etag}`, so a stale ETag fails with a
//!   precondition failure instead of overwriting a concurrent write.
//! - `listBlobs`: `GET /{container}?restype=container&comp=list&include=metadata&prefix={prefix}`
//!   with the optional `marker` continuation, parsed through the XML
//!   tokenizer of `xml.zig` into the blob records the store reads.
//! - Error extraction: the `x-ms-error-code` response header, with the XML
//!   `<Error><Code>` body as the fallback for the services that predate the
//!   header (before 2017-07-29), and the 412/409/404-versus-other
//!   classification the claim flow of the Rust reference keys on.
//!
//! The signing is the SharedKey canonicalized-request scheme of
//! `sign.zig`: the account name and the base64 account key go in, the
//! `Authorization: SharedKey {account}:{signature}` header comes out. The
//! endpoint accepts both URL shapes the service answers: the account
//! subdomain shape `https://{account}.blob.core.windows.net`, and the path
//! shape `http://127.0.0.1:10000/{account}` (Azurite). The canonicalized
//! resource is the account name prefixed to the wire path in both shapes,
//! the rule the service recomputes and the reference SDKs spell: for the
//! path shape the signed string carries the account twice.
//!
//! What the client deliberately does not carry: container CRUD, SAS
//! generation, page blobs, blob read and delete, redirect following, and a
//! built-in retry loop. The retry policy of `src/eventhubs/retry.zig`
//! (issue #15) wraps the operations from the caller side: each operation is
//! one attempt, and the caller decides what a failure means. The four
//! operations are one attempt each on purpose; the claim flow of the Rust
//! reference treats 412 and 409 as outcomes, not retries.
//!
//! The transport is a seam, the shape of `src/eventhubs/management.zig`:
//! `HttpTransport` is the production `std.http.Client` implementation, and
//! the tests of this file drive the client against a fake that scripts the
//! responses and captures the requests.
//!
//! Reference port: the Rust SDK's companion crate at commit 80da5a3c,
//! `sdk/eventhubs/azure_messaging_eventhubs_checkpointstore_blob/src/checkpoint_store.rs`,
//! and the SharedKey canonicalization of the Python and C++ SDKs at
//! `sdk/storage/azure-storage-blob/azure/storage/blob/_shared/authentication.py`
//! and `sdk/storage/azure-storage-common/src/shared_key_policy.cpp`.

const std = @import("std");
const sign = @import("sign.zig");
const xml = @import("xml.zig");
const sas = @import("../auth/sas.zig");

const Allocator = std.mem.Allocator;
const Io = std.Io;

/// The `x-ms-version` the client sends. The version gates nothing the four
/// operations use: list with metadata, set metadata, and the conditional
/// writes all predate it, and the value pins the behavior against a service
/// that changes its default.
pub const default_api_version: []const u8 = "2025-07-05";

/// One metadata pair of a blob: the `x-ms-meta-{name}` header on the wire,
/// the `{name}` element of the list page metadata. The checkpoint store
/// writes `ownerid`, `offset`, and `sequencenumber`; the client carries any
/// pair the caller gives.
pub const MetadataEntry = struct {
    name: []const u8,
    value: []const u8,
};

// -------------------------------------------------------------------------
// The transport seam
// -------------------------------------------------------------------------

/// One built request. The client borrows every slice for the duration of
/// the call only; the transport copies what it keeps.
pub const Request = struct {
    method: std.http.Method,
    /// The fully encoded wire URL.
    url: []const u8,
    /// The headers the client sends, `Authorization` included.
    headers: []const sign.Header,
    /// The request body: null for the bodiless GET, empty for the bodiless
    /// PUT of the two write operations.
    body: ?[]const u8,
};

/// The outcome of one request, as the client reads it. The transport owns
/// the copies: every header slice and the body are allocated from the
/// allocator the caller passes, and the caller frees them with
/// `Response.deinit`. The fake transports of the tests follow the same rule.
pub const Response = struct {
    status: u16,
    headers: []const sign.Header,
    body: []const u8,

    /// Free the header list and the body. Give the allocator that produced
    /// the copies.
    pub fn deinit(self: Response, gpa: Allocator) void {
        for (self.headers) |header| {
            gpa.free(header.name);
            gpa.free(header.value);
        }
        if (self.headers.len > 0) gpa.free(self.headers);
        if (self.body.len > 0) gpa.free(self.body);
    }
};

/// The errors of one round trip: the URL parse, the connection and TLS of
/// `std.http.Client`, the head read, the body write and read, and the
/// allocations of the response copies.
pub const SendError = std.mem.Allocator.Error ||
    std.http.Client.RequestError ||
    std.http.Client.Request.ReceiveHeadError ||
    std.Io.Writer.Error ||
    error{
        /// The wire URL did not parse.
        InvalidUrl,
        /// The response body read failed.
        ReadFailed,
    };

/// The seam that carries one built request to the service and the response
/// back. `HttpTransport` is the production implementation; the tests of
/// this file drive the client against a fake.
pub const Transport = struct {
    ptr: *anyopaque,
    vtable: *const VTable,

    /// The function table of the blob transport seam.
    pub const VTable = struct {
        /// Send one request and return the response. The request borrows
        /// every slice for the duration of the call only; the response
        /// copies are allocated from `gpa` and freed with `Response.deinit`.
        send: *const fn (ptr: *anyopaque, request: Request, gpa: Allocator) SendError!Response,
        /// Free the transport object.
        deinit: *const fn (ptr: *anyopaque) void,
    };

    /// Send one request and return the response.
    pub fn send(self: Transport, request: Request, gpa: Allocator) SendError!Response {
        return self.vtable.send(self.ptr, request, gpa);
    }

    /// Free the transport object. After this call the transport is dead.
    pub fn deinit(self: Transport) void {
        self.vtable.deinit(self.ptr);
    }
};

/// The production transport: one `std.http.Client` over the caller's `Io`.
///
/// Redirects are not followed: a 3xx lands in the client as a non-2xx
/// response and surfaces through the error extraction, because the client
/// never resends a signed request and the credential headers must not
/// travel to another origin.
pub const HttpTransport = struct {
    gpa: Allocator,
    io: Io,
    http: std.http.Client,

    const Self = @This();

    /// Build the transport. The call opens no connection; the first send
    /// does.
    pub fn init(gpa: Allocator, io: Io) Allocator.Error!*Self {
        const self = try gpa.create(Self);
        errdefer gpa.destroy(self);
        self.* = .{
            .gpa = gpa,
            .io = io,
            .http = .{ .allocator = gpa, .io = io },
        };
        return self;
    }

    /// Free the transport and the HTTP client.
    pub fn deinit(self: *Self) void {
        self.http.deinit();
        self.gpa.destroy(self);
    }

    /// Box the transport into the `Transport` interface.
    pub fn transport(self: *Self) Transport {
        return .{
            .ptr = self,
            .vtable = &.{
                .send = sendImpl,
                .deinit = deinitImpl,
            },
        };
    }

    fn sendImpl(ptr: *anyopaque, request: Request, gpa: Allocator) SendError!Response {
        const self: *Self = @ptrCast(@alignCast(ptr));

        const uri = std.Uri.parse(request.url) catch return error.InvalidUrl;

        // The headers go as extra headers: the client keeps them for the
        // duration of the request, and the request outlives the send.
        const http_headers = try gpa.alloc(std.http.Header, request.headers.len);
        for (request.headers, 0..) |header, i| {
            http_headers[i] = .{ .name = header.name, .value = header.value };
        }

        var req = self.http.request(request.method, uri, .{
            // Redirects are not followed: a 3xx lands in the client as a
            // non-2xx response, and the signed headers must not travel to
            // another origin.
            .redirect_behavior = .unhandled,
            .extra_headers = http_headers,
        }) catch |err| {
            // The request failed before the defers below registered: the
            // header array frees here.
            gpa.free(http_headers);
            return err;
        };
        // The defers run in the reverse order: the request deinits while
        // the headers it borrows are still alive.
        defer gpa.free(http_headers);
        defer req.deinit();

        if (request.body) |body| {
            req.transfer_encoding = .{ .content_length = body.len };
            var body_writer = try req.sendBodyUnflushed(&.{});
            try body_writer.writer.writeAll(body);
            try body_writer.end();
            // request() guarantees the connection: the fallback is
            // unreachable.
            const connection = req.connection orelse return error.ReadFailed;
            try connection.flush();
        } else {
            try req.sendBodiless();
        }

        var response = try req.receiveHead(&.{});

        // The response headers are copied before the body read: the head
        // strings are invalidated by the reader call below.
        var headers: std.ArrayListUnmanaged(sign.Header) = .empty;
        errdefer {
            for (headers.items) |header| {
                gpa.free(header.name);
                gpa.free(header.value);
            }
            headers.deinit(gpa);
        }
        var head_it = std.mem.splitScalar(u8, response.head.bytes, '\n');
        _ = head_it.first(); // the status line
        while (head_it.next()) |line| {
            if (line.len == 0) break;
            const trimmed_line = std.mem.trimEnd(u8, line, "\r");
            if (trimmed_line.len == 0) break;
            const colon = std.mem.indexOfScalar(u8, trimmed_line, ':') orelse continue;
            const name = trimmed_line[0..colon];
            const value = std.mem.trim(u8, trimmed_line[colon + 1 ..], " \t");
            try headers.append(gpa, .{
                .name = try gpa.dupe(u8, name),
                .value = try gpa.dupe(u8, value),
            });
        }

        var body_out = std.Io.Writer.Allocating.init(gpa);
        errdefer body_out.deinit();
        var transfer_buffer: [64]u8 = undefined;
        _ = response.reader(&transfer_buffer).streamRemaining(&body_out.writer) catch |err| {
            return switch (err) {
                error.ReadFailed => error.ReadFailed,
                else => error.WriteFailed,
            };
        };

        // The response copies transfer to the caller: the owned header
        // array and the owned body. A failure after the first transfer
        // frees what the transfer already took ownership of.
        const owned_headers = if (headers.items.len == 0) &.{} else try headers.toOwnedSlice(gpa);
        errdefer {
            for (owned_headers) |header| {
                gpa.free(header.name);
                gpa.free(header.value);
            }
            if (owned_headers.len > 0) gpa.free(owned_headers);
        }
        const owned_body = if (body_out.written().len == 0) "" else try body_out.toOwnedSlice();

        return .{
            .status = @intFromEnum(response.head.status),
            .headers = owned_headers,
            .body = owned_body,
        };
    }

    fn deinitImpl(ptr: *anyopaque) void {
        const self: *Self = @ptrCast(@alignCast(ptr));
        self.deinit();
    }
};

// -------------------------------------------------------------------------
// The error extraction and the classification
// -------------------------------------------------------------------------

/// The classification the claim flow of the Rust reference keys on: a
/// precondition failure is a stale ETag, a conflict is the blob that already
/// exists, a not found is the missing container or blob, and every other
/// code is an error the caller surfaces.
pub const ErrorCategory = enum {
    /// 412: the `If-Match` ETag is stale, or the `If-None-Match: *` found
    /// the blob.
    precondition_failed,
    /// 409: the blob already exists, or the container write raced.
    conflict,
    /// 404: the container or the blob does not exist.
    not_found,
    /// Every other non-2xx code.
    other,
};

/// Classify a response status.
pub fn errorCategory(status: u16) ErrorCategory {
    return switch (status) {
        412 => .precondition_failed,
        409 => .conflict,
        404 => .not_found,
        else => .other,
    };
}

/// The extracted failure of one non-2xx response. The `code` is the
/// `x-ms-error-code` header when the service sent it, and the XML
/// `<Error><Code>` when it did not: the services that predate the header
/// (before 2017-07-29) answer the header-less XML body only. The `message`
/// is the XML `<Error><Message>` when the body carried one.
pub const StorageError = struct {
    status: u16 = 0,
    category: ErrorCategory = .other,
    code: ?[]u8 = null,
    message: ?[]u8 = null,

    /// Free the owned code and message.
    pub fn deinit(self: StorageError, gpa: Allocator) void {
        if (self.code) |code| gpa.free(code);
        if (self.message) |message| gpa.free(message);
    }
};

/// Extract the failure of one non-2xx response. The extraction never fails
/// on a malformed body: the header code, the XML code, and the XML message
/// are best effort, and a body that is not XML leaves them null. The caller
/// owns the result.
pub fn extractError(
    gpa: Allocator,
    status: u16,
    headers: []const sign.Header,
    body: []const u8,
) Allocator.Error!StorageError {
    var result: StorageError = .{ .status = status, .category = errorCategory(status) };
    errdefer result.deinit(gpa);

    // The x-ms-error-code header is the primary source of the code.
    if (findHeaderCaseInsensitive(headers, "x-ms-error-code")) |code| {
        result.code = try gpa.dupe(u8, code);
    }

    // The XML body is the fallback for the code: the services that predate
    // the header (before 2017-07-29) answer the header-less XML body only.
    // It is also the source of the message, header or not. The parse is
    // best effort: a body that is not XML leaves the fields null.
    var root: ?xml.Node = null;
    if (xml.parse(gpa, body)) |parsed| {
        root = parsed;
    } else |err| {
        if (err == error.OutOfMemory) return error.OutOfMemory;
    }
    defer if (root) |parsed| parsed.deinit(gpa);

    if (root) |parsed| {
        // The error document carries the Error element as its root; a body
        // that wraps it in another element carries it as a child.
        const error_node = if (std.mem.eql(u8, parsed.name, "Error"))
            parsed
        else
            xml.child(parsed, "Error") orelse return result;
        if (result.code == null) {
            if (xml.child(error_node, "Code")) |code_node| {
                result.code = try gpa.dupe(u8, code_node.text);
            }
        }
        if (xml.child(error_node, "Message")) |message_node| {
            result.message = try gpa.dupe(u8, message_node.text);
        }
    }
    return result;
}

/// Find a header by name, case-insensitive.
fn findHeaderCaseInsensitive(headers: []const sign.Header, name: []const u8) ?[]const u8 {
    for (headers) |header| {
        if (std.ascii.eqlIgnoreCase(header.name, name)) return header.value;
    }
    return null;
}

// -------------------------------------------------------------------------
// The client
// -------------------------------------------------------------------------

/// The options of the blob client. The constructor copies all four strings,
/// so the caller may free its copies immediately.
pub const Options = struct {
    /// The storage account name, for example `devstoreaccount1`.
    account_name: []const u8,
    /// The account key in its base64 form, the form the portal and the
    /// connection strings carry. The client decodes it once at construction.
    account_key: []const u8,
    /// The blob endpoint: the account subdomain shape
    /// `https://{account}.blob.core.windows.net`, or the path shape
    /// `http://127.0.0.1:10000/{account}` for Azurite.
    endpoint: []const u8,
    /// The container the four operations address.
    container: []const u8,
};

/// The outcome of a write operation: the ETag and the last modification
/// time the service reported in the response headers. The ETag carries the
/// unquoted form: the `ETag` header value arrives quoted per RFC 9110 and
/// the list page carries it unquoted, and the client presents the one form
/// so the store can hold and compare a single ETag per record. The caller
/// owns both strings.
pub const WriteResult = struct {
    etag: []u8,
    last_modified: []u8,

    /// Free the two strings with the allocator the operation was given.
    pub fn deinit(self: WriteResult, gpa: Allocator) void {
        gpa.free(self.etag);
        gpa.free(self.last_modified);
    }
};

/// One blob record of a list page: the name, the ETag and the last
/// modification time when the properties carried them, and the metadata
/// elements of the page. The caller owns every string.
pub const BlobInfo = struct {
    name: []u8,
    etag: ?[]u8 = null,
    last_modified: ?[]u8 = null,
    metadata: []MetadataEntry = &.{},

    /// Free the record and every string below it.
    pub fn deinit(self: BlobInfo, gpa: Allocator) void {
        gpa.free(self.name);
        if (self.etag) |etag| gpa.free(etag);
        if (self.last_modified) |last_modified| gpa.free(last_modified);
        for (self.metadata) |entry| {
            gpa.free(entry.name);
            gpa.free(entry.value);
        }
        if (self.metadata.len > 0) gpa.free(self.metadata);
    }
};

/// The outcome of one list page: the blob records and the continuation
/// marker. A null `next_marker` is the last page. The caller owns the
/// records and the marker.
pub const ListResult = struct {
    blobs: []BlobInfo,
    next_marker: ?[]u8 = null,

    /// Free every record, every string below it, and the marker.
    pub fn deinit(self: ListResult, gpa: Allocator) void {
        for (self.blobs) |blob| blob.deinit(gpa);
        if (self.blobs.len > 0) gpa.free(self.blobs);
        if (self.next_marker) |marker| gpa.free(marker);
    }
};

/// The errors of the blob client that are not transport or allocation
/// failures. The three classification errors mirror the categories of the
/// claim flow: `PreconditionFailed` is the stale ETag, `Conflict` is the
/// blob that already exists, and `ResourceNotFound` is the missing
/// container or blob. Every other non-2xx answer is `RequestFailed`, and
/// the `StorageError` the operation filled the diagnostic with carries the
/// service code.
pub const BlobClientError = error{
    /// A required field is empty: the blob name, the container, or the
    /// account name.
    EmptyField,
    /// The endpoint did not parse, or it is not an http(s) URL with a host.
    InvalidEndpoint,
    /// The account key is not valid base64.
    InvalidAccountKey,
    /// A header value carried a control byte: the metadata name or value,
    /// the ETag, or the account name.
    InvalidHeaderValue,
    /// The service answered 412: the `If-Match` ETag is stale, or the
    /// `If-None-Match: *` found the blob.
    PreconditionFailed,
    /// The service answered 409: the blob already exists, or a write raced.
    Conflict,
    /// The service answered 404: the container or the blob is missing.
    ResourceNotFound,
    /// The service answered another non-2xx code.
    RequestFailed,
    /// A 2xx response did not carry the shape the operation needs: a write
    /// without the `ETag` header, or a list page without the `Blobs`
    /// element.
    MalformedResponse,
} || SendError || Allocator.Error || xml.ParseError;

/// The blob client of one container.
///
/// The client owns its configuration: the constructor copies the account
/// name, the container, and the endpoint, and decodes the base64 account
/// key into the raw bytes the HMAC runs over. Every operation is one
/// attempt: sign, send, classify. The caller wraps the operations with the
/// retry policy of `src/eventhubs/retry.zig` when it wants retries.
pub const BlobClient = struct {
    gpa: Allocator,
    io: Io,
    transport: Transport,
    account_name: []u8,
    /// The decoded account key: the raw bytes the HMAC runs over.
    account_key: []u8,
    /// The endpoint origin, `{scheme}://{host}[:{port}]`.
    endpoint_base: []u8,
    /// The endpoint path without a trailing slash: empty for the account
    /// subdomain shape, `/{account}` for the Azurite path shape.
    endpoint_path: []u8,
    container: []u8,
    api_version: []const u8,

    const Self = @This();

    /// Build the client over `transport`. The call takes ownership of the
    /// transport: it frees the transport on every failure path, and the
    /// success path frees it in `deinit`.
    pub fn init(
        gpa: Allocator,
        io: Io,
        transport: Transport,
        options: Options,
    ) BlobClientError!*Self {
        // The transport is owned from the first line: every failure path
        // below frees it, so a rejected endpoint or account key never
        // leaks the transport, and the success path hands it to `deinit`.
        var transport_owned = true;
        errdefer if (transport_owned) transport.deinit();

        if (options.account_name.len == 0 or options.container.len == 0) return error.EmptyField;
        if (hasControlByte(options.account_name)) return error.InvalidHeaderValue;

        const account_key = try sign.decodeAccountKey(gpa, options.account_key);
        errdefer gpa.free(account_key);

        const uri = std.Uri.parse(options.endpoint) catch return error.InvalidEndpoint;
        if (!std.mem.eql(u8, uri.scheme, "http") and !std.mem.eql(u8, uri.scheme, "https")) {
            return error.InvalidEndpoint;
        }
        const host = uri.host orelse return error.InvalidEndpoint;

        const endpoint_base = if (uri.port) |port|
            try std.fmt.allocPrint(gpa, "{s}://{s}:{d}", .{ uri.scheme, componentText(host), port })
        else
            try std.fmt.allocPrint(gpa, "{s}://{s}", .{ uri.scheme, componentText(host) });
        errdefer gpa.free(endpoint_base);

        // The endpoint path, without a trailing slash: "" for the account
        // subdomain shape, "/{account}" for the Azurite path shape.
        const raw_path = componentText(uri.path);
        const trimmed = if (raw_path.len > 0 and raw_path[raw_path.len - 1] == '/')
            raw_path[0 .. raw_path.len - 1]
        else
            raw_path;
        const endpoint_path = try gpa.dupe(u8, trimmed);
        errdefer gpa.free(endpoint_path);

        const container = try gpa.dupe(u8, options.container);
        errdefer gpa.free(container);
        const account_name = try gpa.dupe(u8, options.account_name);
        errdefer gpa.free(account_name);

        const self = try gpa.create(Self);
        errdefer gpa.destroy(self);
        self.* = .{
            .gpa = gpa,
            .io = io,
            .transport = transport,
            .account_name = account_name,
            .account_key = account_key,
            .endpoint_base = endpoint_base,
            .endpoint_path = endpoint_path,
            .container = container,
            .api_version = default_api_version,
        };
        transport_owned = false;
        return self;
    }

    /// Free the client and the transport.
    pub fn deinit(self: *Self) void {
        self.transport.deinit();
        self.gpa.free(self.account_name);
        self.gpa.free(self.account_key);
        self.gpa.free(self.endpoint_base);
        self.gpa.free(self.endpoint_path);
        self.gpa.free(self.container);
        self.gpa.destroy(self);
    }

    /// Create the blob with an empty body, the metadata, and the
    /// `If-None-Match: *` condition: the call succeeds when the blob does
    /// not exist, and fails with `error.Conflict` when it does. The
    /// returned ETag and last modification time come from the response
    /// headers. A non-2xx answer fills `diag` when the caller passes one.
    pub fn putBlob(
        self: *Self,
        blob_name: []const u8,
        metadata: []const MetadataEntry,
        diag: ?*StorageError,
    ) BlobClientError!WriteResult {
        if (blob_name.len == 0) return error.EmptyField;
        try self.validateMetadata(metadata);

        const encoded_blob = try encodeBlobPath(self.gpa, blob_name);
        defer self.gpa.free(encoded_blob);
        const wire_path = try std.fmt.allocPrint(
            self.gpa,
            "/{s}/{s}",
            .{ self.container, encoded_blob },
        );
        defer self.gpa.free(wire_path);
        const url = try self.buildUrl(wire_path, "");
        defer self.gpa.free(url);

        const date = try self.nowDate();
        defer self.gpa.free(date);

        var headers: std.ArrayListUnmanaged(sign.Header) = .empty;
        defer headers.deinit(self.gpa);
        // The metadata header names live as long as the header list: the
        // signer reads them after the operation built them.
        var meta_names: std.ArrayListUnmanaged([]const u8) = .empty;
        defer {
            for (meta_names.items) |name| self.gpa.free(name);
            meta_names.deinit(self.gpa);
        }
        try headers.append(self.gpa, .{ .name = "x-ms-blob-type", .value = "BlockBlob" });
        try headers.append(self.gpa, .{ .name = "x-ms-date", .value = date });
        try headers.append(self.gpa, .{ .name = "x-ms-version", .value = self.api_version });
        for (metadata) |entry| {
            const name = try std.fmt.allocPrint(
                self.gpa,
                "x-ms-meta-{s}",
                .{trimOws(entry.name)},
            );
            // Guard the name until the meta list takes it: a failed append
            // would otherwise leave it allocated and unreferenced. The
            // headers append runs first, so the guard covers every window
            // before the meta list owns the name.
            errdefer self.gpa.free(name);
            try headers.append(self.gpa, .{ .name = name, .value = trimOws(entry.value) });
            try meta_names.append(self.gpa, name);
        }
        // The create-only condition: the call fails with a conflict when
        // the blob exists instead of overwriting it.
        try headers.append(self.gpa, .{ .name = "If-None-Match", .value = "*" });

        var response = try self.call(.PUT, url, wire_path, &.{}, headers.items, "", diag);
        defer response.deinit(self.gpa);
        return parseWriteResult(self.gpa, response.headers);
    }

    /// Replace the metadata of an existing blob. A non-null `etag` guards
    /// the write with the `If-Match` condition: a stale ETag fails with
    /// `error.PreconditionFailed` instead of overwriting a concurrent
    /// write. A null `etag` drops the condition: the write replaces the
    /// metadata of whatever blob is there, the unconditional form the
    /// checkpoint update of #75 uses, and a missing blob fails with
    /// `error.ResourceNotFound` instead. The returned ETag and last
    /// modification time come from the response headers. A non-2xx answer
    /// fills `diag` when the caller passes one.
    pub fn setBlobMetadata(
        self: *Self,
        blob_name: []const u8,
        metadata: []const MetadataEntry,
        etag: ?[]const u8,
        diag: ?*StorageError,
    ) BlobClientError!WriteResult {
        if (blob_name.len == 0) return error.EmptyField;
        try self.validateMetadata(metadata);
        if (etag) |value| {
            if (hasControlByte(value)) return error.InvalidHeaderValue;
        }

        const encoded_blob = try encodeBlobPath(self.gpa, blob_name);
        defer self.gpa.free(encoded_blob);
        const wire_path = try std.fmt.allocPrint(
            self.gpa,
            "/{s}/{s}",
            .{ self.container, encoded_blob },
        );
        defer self.gpa.free(wire_path);
        const url = try self.buildUrl(wire_path, "?comp=metadata");
        defer self.gpa.free(url);

        const date = try self.nowDate();
        defer self.gpa.free(date);

        var headers: std.ArrayListUnmanaged(sign.Header) = .empty;
        defer headers.deinit(self.gpa);
        // The metadata header names live as long as the header list: the
        // signer reads them after the operation built them.
        var meta_names: std.ArrayListUnmanaged([]const u8) = .empty;
        defer {
            for (meta_names.items) |name| self.gpa.free(name);
            meta_names.deinit(self.gpa);
        }
        try headers.append(self.gpa, .{ .name = "x-ms-date", .value = date });
        try headers.append(self.gpa, .{ .name = "x-ms-version", .value = self.api_version });
        for (metadata) |entry| {
            const name = try std.fmt.allocPrint(
                self.gpa,
                "x-ms-meta-{s}",
                .{trimOws(entry.name)},
            );
            // Guard the name until the meta list takes it: a failed append
            // would otherwise leave it allocated and unreferenced. The
            // headers append runs first, so the guard covers every window
            // before the meta list owns the name.
            errdefer self.gpa.free(name);
            try headers.append(self.gpa, .{ .name = name, .value = trimOws(entry.value) });
            try meta_names.append(self.gpa, name);
        }
        // The conditional write: a stale ETag fails with a precondition
        // failure instead of overwriting a concurrent write. The null ETag
        // drops the If-Match header: the unconditional write replaces the
        // metadata of whatever blob is there.
        if (etag) |value| {
            try headers.append(self.gpa, .{ .name = "If-Match", .value = value });
        }

        const query = [_]sign.QueryParam{.{ .name = "comp", .value = "metadata" }};
        var response = try self.call(.PUT, url, wire_path, &query, headers.items, "", diag);
        defer response.deinit(self.gpa);
        return parseWriteResult(self.gpa, response.headers);
    }

    /// List one page of the blobs under `prefix`, the metadata included,
    /// starting after the continuation `marker`. The result carries the
    /// page records and the `next_marker` the service reported: a null
    /// marker is the last page, and the caller passes it back as the
    /// `marker` of the next call. A non-2xx answer fills `diag` when the
    /// caller passes one.
    pub fn listBlobs(
        self: *Self,
        prefix: []const u8,
        marker: ?[]const u8,
        diag: ?*StorageError,
    ) BlobClientError!ListResult {
        // The wire query carries the encoded values; the raw values go to
        // the signer, which sees the decoded form.
        var wire_query: std.ArrayList(u8) = .empty;
        defer wire_query.deinit(self.gpa);
        try wire_query.appendSlice(self.gpa, "?restype=container&comp=list&include=metadata&prefix=");
        const encoded_prefix = try sas.sasEncode(self.gpa, prefix);
        defer self.gpa.free(encoded_prefix);
        try wire_query.appendSlice(self.gpa, encoded_prefix);

        var query_params: std.ArrayListUnmanaged(sign.QueryParam) = .empty;
        defer query_params.deinit(self.gpa);
        try query_params.append(self.gpa, .{ .name = "restype", .value = "container" });
        try query_params.append(self.gpa, .{ .name = "comp", .value = "list" });
        try query_params.append(self.gpa, .{ .name = "include", .value = "metadata" });
        try query_params.append(self.gpa, .{ .name = "prefix", .value = prefix });
        if (marker) |value| {
            try wire_query.appendSlice(self.gpa, "&marker=");
            const encoded_marker = try sas.sasEncode(self.gpa, value);
            defer self.gpa.free(encoded_marker);
            try wire_query.appendSlice(self.gpa, encoded_marker);
            try query_params.append(self.gpa, .{ .name = "marker", .value = value });
        }

        const wire_path = try std.fmt.allocPrint(self.gpa, "/{s}", .{self.container});
        defer self.gpa.free(wire_path);
        const url = try std.fmt.allocPrint(
            self.gpa,
            "{s}{s}{s}{s}",
            .{ self.endpoint_base, self.endpoint_path, wire_path, wire_query.items },
        );
        defer self.gpa.free(url);

        const date = try self.nowDate();
        defer self.gpa.free(date);

        var headers: std.ArrayListUnmanaged(sign.Header) = .empty;
        defer headers.deinit(self.gpa);
        try headers.append(self.gpa, .{ .name = "x-ms-date", .value = date });
        try headers.append(self.gpa, .{ .name = "x-ms-version", .value = self.api_version });

        var response = try self.call(
            .GET,
            url,
            wire_path,
            query_params.items,
            headers.items,
            null,
            diag,
        );
        defer response.deinit(self.gpa);
        return parseListPage(self.gpa, response.body);
    }

    // ----- the internals -----

    /// The canonicalized resource of one wire path: the account name
    /// prefixed to the wire path as it goes on the wire. The service
    /// recomputes the resource the same way, so the rule holds for both
    /// endpoint shapes: the account subdomain shape carries the account in
    /// the host, and the prefix lands the resource on the account, while
    /// the Azurite path shape carries the account in the path already, and
    /// the signed string doubles it. The Python and C++ reference SDKs
    /// spell the rule exactly so: `/{account}` plus the request path.
    fn canonicalResource(self: *Self, wire_path: []const u8) ![]u8 {
        const full_path = try std.fmt.allocPrint(
            self.gpa,
            "{s}{s}",
            .{ self.endpoint_path, wire_path },
        );
        defer self.gpa.free(full_path);
        return std.fmt.allocPrint(self.gpa, "/{s}{s}", .{ self.account_name, full_path });
    }

    /// Sign `headers` for `verb` over `resource` and `query`, append the
    /// `Authorization` header, send the request, and classify the answer.
    /// A 2xx answer returns the owned response; a non-2xx answer fills
    /// `diag`, frees the response, and returns the mapped classification
    /// error.
    fn call(
        self: *Self,
        verb: std.http.Method,
        url: []const u8,
        wire_path: []const u8,
        query: []const sign.QueryParam,
        headers: []const sign.Header,
        body: ?[]const u8,
        diag: ?*StorageError,
    ) BlobClientError!Response {
        // The canonicalized resource, the string to sign, and the
        // signature of the request as it goes on the wire.
        const resource = try self.canonicalResource(wire_path);
        defer self.gpa.free(resource);

        const string_to_sign = try sign.stringToSign(
            self.gpa,
            @tagName(verb),
            headers,
            resource,
            query,
        );
        defer self.gpa.free(string_to_sign);

        const signature = try sign.hmacSignature(self.gpa, self.account_key, string_to_sign);
        defer self.gpa.free(signature);

        const authorization = try std.fmt.allocPrint(
            self.gpa,
            "SharedKey {s}:{s}",
            .{ self.account_name, signature },
        );
        defer self.gpa.free(authorization);

        // The signed header list: the sent headers plus the Authorization.
        const signed_headers = try self.gpa.alloc(sign.Header, headers.len + 1);
        defer self.gpa.free(signed_headers);
        @memcpy(signed_headers[0..headers.len], headers);
        signed_headers[headers.len] = .{ .name = "Authorization", .value = authorization };

        var response = try self.transport.send(.{
            .method = verb,
            .url = url,
            .headers = signed_headers,
            .body = body,
        }, self.gpa);

        if (response.status >= 200 and response.status < 300) return response;

        // The non-2xx answer: extract the failure, hand it to the
        // diagnostic, free the response, and return the mapped
        // classification.
        const storage_error = try extractError(
            self.gpa,
            response.status,
            response.headers,
            response.body,
        );
        const mapped: BlobClientError = switch (storage_error.category) {
            .precondition_failed => error.PreconditionFailed,
            .conflict => error.Conflict,
            .not_found => error.ResourceNotFound,
            .other => error.RequestFailed,
        };
        deliverStorageError(diag, self.gpa, storage_error);
        response.deinit(self.gpa);
        return mapped;
    }

    /// The wire URL of one request: the endpoint origin, the endpoint
    /// path, the wire path, and the wire query.
    fn buildUrl(self: *Self, wire_path: []const u8, wire_query: []const u8) ![]u8 {
        return std.fmt.allocPrint(
            self.gpa,
            "{s}{s}{s}{s}",
            .{ self.endpoint_base, self.endpoint_path, wire_path, wire_query },
        );
    }

    /// The current time as the RFC 1123 GMT string the `x-ms-date` header
    /// carries. The caller owns the result.
    fn nowDate(self: *Self) ![]u8 {
        return sign.formatRfc1123(self.gpa, unixNowSeconds(self.io));
    }

    /// The metadata header names and values, the ETag, and the account name
    /// travel as header values: a control byte in any of them would split
    /// the header line. Reject them here, at the door.
    fn validateMetadata(self: *Self, metadata: []const MetadataEntry) !void {
        _ = self;
        for (metadata) |entry| {
            if (hasControlByte(entry.name) or hasControlByte(entry.value)) {
                return error.InvalidHeaderValue;
            }
        }
    }
};

// -------------------------------------------------------------------------
// The helpers
// -------------------------------------------------------------------------

/// The text of a `std.Uri.Component`, whichever variant it carries.
fn componentText(component: std.Uri.Component) []const u8 {
    return switch (component) {
        .raw, .percent_encoded => |text| text,
    };
}

/// True when `text` carries a control byte: below 0x20 or 0x7F. The header
/// values the client builds from caller input must not carry one.
fn hasControlByte(text: []const u8) bool {
    for (text) |byte| {
        if (byte < 0x20 or byte == 0x7f) return true;
    }
    return false;
}

/// The OWS trim of a metadata name or value: the HTTP parsers strip the
/// leading and trailing spaces and tabs of a header value, and the service
/// signs what it sees, so the client trims before it builds the header:
/// the wire, the signature, and the service all carry the trimmed form.
fn trimOws(text: []const u8) []const u8 {
    var start: usize = 0;
    var end: usize = text.len;
    while (start < end and (text[start] == ' ' or text[start] == '\t')) start += 1;
    while (end > start and (text[end - 1] == ' ' or text[end - 1] == '\t')) end -= 1;
    return text[start..end];
}

/// Percent-encode one blob name for the wire path: every byte that is not
/// alphanumeric and not one of `-`, `_`, `.`, `~` becomes `%XX` with
/// uppercase hex digits, and the `/` separators stay separators. The
/// encoding set is the one `src/eventhubs/auth/sas.zig` pins (issue #13);
/// the path keeps the slashes because the blob name is a path below the
/// container. The caller owns the result.
fn encodeBlobPath(gpa: Allocator, blob_name: []const u8) ![]u8 {
    if (blob_name.len == 0) return try gpa.alloc(u8, 0);
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(gpa);
    var segments = std.mem.splitScalar(u8, blob_name, '/');
    var first = true;
    while (segments.next()) |segment| {
        if (!first) try out.append(gpa, '/');
        first = false;
        const encoded = try sas.sasEncode(gpa, segment);
        defer gpa.free(encoded);
        try out.appendSlice(gpa, encoded);
    }
    return out.toOwnedSlice(gpa);
}

/// Hand the extracted failure to the diagnostic: a diagnostic the caller
/// passed replaces its earlier content, and a null diagnostic drops it.
fn deliverStorageError(diag: ?*StorageError, gpa: Allocator, err: StorageError) void {
    if (diag) |target| {
        target.deinit(gpa);
        target.* = err;
    } else {
        err.deinit(gpa);
    }
}

/// Read the ETag and the last modification time of a write result. Both
/// headers come with every 2xx of the two write operations; a reply that
/// lacks one does not carry the shape the operation needs. The ETag loses
/// its RFC 9110 quotes: the list page carries the unquoted form, and the
/// store holds one ETag per record.
fn parseWriteResult(gpa: Allocator, headers: []const sign.Header) BlobClientError!WriteResult {
    const etag = findHeaderCaseInsensitive(headers, "ETag") orelse
        return error.MalformedResponse;
    const etag_copy = try gpa.dupe(u8, stripEtagQuotes(etag));
    errdefer gpa.free(etag_copy);
    const last_modified = findHeaderCaseInsensitive(headers, "Last-Modified") orelse
        return error.MalformedResponse;
    return .{
        .etag = etag_copy,
        .last_modified = try gpa.dupe(u8, last_modified),
    };
}

/// The ETag without its RFC 9110 quotes: a value that starts and ends with
/// a double quote loses both; every other value passes through, because
/// the list page carries the unquoted form already.
fn stripEtagQuotes(etag: []const u8) []const u8 {
    if (etag.len >= 2 and etag[0] == '"' and etag[etag.len - 1] == '"') {
        return etag[1 .. etag.len - 1];
    }
    return etag;
}

/// Parse one list page into the records the checkpoint store reads: every
/// `Blob` element with its `Name`, the `Properties` ETag and last
/// modification time when they are there, and the `Metadata` elements.
/// The `NextMarker` of the page is the continuation token: an empty or
/// missing marker is the last page.
fn parseListPage(gpa: Allocator, body: []const u8) BlobClientError!ListResult {
    const root = try xml.parse(gpa, body);
    defer root.deinit(gpa);

    const blobs_node = xml.child(root, "Blobs") orelse return error.MalformedResponse;

    var blobs: std.ArrayListUnmanaged(BlobInfo) = .empty;
    errdefer {
        for (blobs.items) |blob| blob.deinit(gpa);
        blobs.deinit(gpa);
    }

    for (blobs_node.children) |blob_node| {
        if (!std.mem.eql(u8, blob_node.name, "Blob")) continue;

        const name_node = xml.child(blob_node, "Name") orelse return error.MalformedResponse;
        const name = try gpa.dupe(u8, name_node.text);
        errdefer gpa.free(name);

        var etag: ?[]u8 = null;
        var last_modified: ?[]u8 = null;
        if (xml.child(blob_node, "Properties")) |properties| {
            if (xml.child(properties, "Etag")) |etag_node| {
                etag = try gpa.dupe(u8, stripEtagQuotes(etag_node.text));
            }
            errdefer if (etag) |value| gpa.free(value);
            if (xml.child(properties, "Last-Modified")) |last_modified_node| {
                last_modified = try gpa.dupe(u8, last_modified_node.text);
            }
            errdefer if (last_modified) |value| gpa.free(value);
        }

        var metadata: std.ArrayListUnmanaged(MetadataEntry) = .empty;
        errdefer {
            for (metadata.items) |entry| {
                gpa.free(entry.name);
                gpa.free(entry.value);
            }
            metadata.deinit(gpa);
        }
        if (xml.child(blob_node, "Metadata")) |metadata_node| {
            for (metadata_node.children) |entry_node| {
                try metadata.append(gpa, .{
                    .name = try gpa.dupe(u8, entry_node.name),
                    .value = try gpa.dupe(u8, entry_node.text),
                });
            }
        }

        try blobs.append(gpa, .{
            .name = name,
            .etag = etag,
            .last_modified = last_modified,
            .metadata = if (metadata.items.len == 0) &.{} else try metadata.toOwnedSlice(gpa),
        });
    }

    var next_marker: ?[]u8 = null;
    errdefer if (next_marker) |value| gpa.free(value);
    if (xml.child(root, "NextMarker")) |marker_node| {
        if (marker_node.text.len > 0) {
            next_marker = try gpa.dupe(u8, marker_node.text);
        }
    }

    return .{
        .blobs = if (blobs.items.len == 0) &.{} else try blobs.toOwnedSlice(gpa),
        .next_marker = next_marker,
    };
}

/// The current Unix time in whole seconds, from the real clock of `io`.
fn unixNowSeconds(io: Io) i64 {
    return Io.Timestamp.now(io, .real).toSeconds();
}

// -------------------------------------------------------------------------
// Tests
// -------------------------------------------------------------------------

const testing = std.testing;

const test_account = "testaccount";
const test_key_b64 = "MDEyMzQ1Njc4OWFiY2RlZg=="; // base64 of "0123456789abcdef"
const test_endpoint = "https://testaccount.blob.core.windows.net";
const test_container = "checkpoints";
const test_blob = "ns-test.servicebus.windows.net/my-eventhub/$default/checkpoint/0";
const test_encoded_blob = "ns-test.servicebus.windows.net/my-eventhub/%24default/checkpoint/0";
const test_resource = "/testaccount/checkpoints/" ++ test_encoded_blob;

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

    fn transport(self: *FakeTransport) Transport {
        return .{
            .ptr = self,
            .vtable = &.{
                .send = sendImpl,
                .deinit = deinitImpl,
            },
        };
    }

    fn sendImpl(ptr: *anyopaque, request: Request, gpa: Allocator) SendError!Response {
        const self: *FakeTransport = @ptrCast(@alignCast(ptr));

        // Capture the request: the seam contract says the request borrows
        // its slices, so the fake copies what the test reads.
        const headers = try gpa.alloc(sign.Header, request.headers.len);
        errdefer gpa.free(headers);
        for (request.headers, 0..) |header, i| {
            headers[i] = .{
                .name = try gpa.dupe(u8, header.name),
                .value = try gpa.dupe(u8, header.value),
            };
        }
        try self.captured.append(gpa, .{
            .method = request.method,
            .url = try gpa.dupe(u8, request.url),
            .headers = headers,
            .body = if (request.body) |body| try gpa.dupe(u8, body) else null,
        });

        if (self.step_index >= self.steps.len) @panic("the fake transport ran out of script");
        const step = self.steps[self.step_index];
        self.step_index += 1;

        // The seam contract: the response copies are allocated from the
        // caller's allocator and freed with Response.deinit.
        const response_headers = try gpa.alloc(sign.Header, step.headers.len);
        errdefer gpa.free(response_headers);
        for (step.headers, 0..) |header, i| {
            response_headers[i] = .{
                .name = try gpa.dupe(u8, header.name),
                .value = try gpa.dupe(u8, header.value),
            };
        }
        return .{
            .status = step.status,
            .headers = response_headers,
            .body = try gpa.dupe(u8, step.body),
        };
    }

    fn deinitImpl(ptr: *anyopaque) void {
        // The test fixture owns the fake and frees the captures; the
        // counter records how many times the client freed the transport.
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

/// The parts of a client test that most cases build: a fake transport over
/// a script, and a client over the fake.
const Fixture = struct {
    gpa: Allocator,
    transport: FakeTransport,
    client: *BlobClient,

    fn start(self: *Fixture, gpa: Allocator, io: Io, endpoint: []const u8, steps: []const Step) !void {
        self.gpa = gpa;
        self.transport = .{ .steps = steps };
        self.client = try BlobClient.init(gpa, io, self.transport.transport(), .{
            .account_name = test_account,
            .account_key = test_key_b64,
            .endpoint = endpoint,
            .container = test_container,
        });
    }

    fn deinit(self: *Fixture) void {
        self.client.deinit();
        self.transport.freeCaptured(self.gpa);
    }
};

/// Find a header by name, case-insensitive.
fn findHeader(headers: []const sign.Header, name: []const u8) ?[]const u8 {
    for (headers) |header| {
        if (std.ascii.eqlIgnoreCase(header.name, name)) return header.value;
    }
    return null;
}

/// The Authorization header of the first captured request.
fn capturedAuthorization(fixture: *const Fixture) []const u8 {
    const request = fixture.transport.captured.items[0];
    return findHeader(request.headers, "Authorization").?;
}

/// Recompute the expected Authorization of the first captured request from
/// the headers the client actually sent (minus the Authorization itself),
/// the expected canonicalized resource, and the expected query. The check
/// pins the assembly: the signed header set, the resource path, and the
/// query must be the ones that went on the wire. The golden signature of
/// `sign.zig` pins the signer itself.
fn expectAuthorizationMatches(
    fixture: *const Fixture,
    resource: []const u8,
    query: []const sign.QueryParam,
) !void {
    try expectAuthorizationOf(
        &fixture.transport.captured.items[0],
        test_account,
        resource,
        query,
    );
}

const test_metadata = [_]MetadataEntry{
    .{ .name = "ownerid", .value = "owner-1" },
};

// -------------------------------------------------------------------------
// The putBlob request shape
// -------------------------------------------------------------------------

test "the putBlob request carries the create-blob shape" {
    const gpa = testing.allocator;
    const io = testing.io;
    const script = [_]Step{.{
        .status = 201,
        .headers = &.{
            .{ .name = "ETag", .value = "0x8D1234567890B" },
            .{ .name = "Last-Modified", .value = "Tue, 14 Nov 2023 22:13:20 GMT" },
        },
    }};

    var fixture: Fixture = undefined;
    try fixture.start(gpa, io, test_endpoint, &script);
    defer fixture.deinit();

    var result = try fixture.client.putBlob(test_blob, &test_metadata, null);
    defer result.deinit(gpa);

    try testing.expectEqualStrings("0x8D1234567890B", result.etag);
    try testing.expectEqualStrings("Tue, 14 Nov 2023 22:13:20 GMT", result.last_modified);

    const request = fixture.transport.captured.items[0];
    try testing.expectEqual(std.http.Method.PUT, request.method);
    try testing.expectEqualStrings(
        test_endpoint ++ "/checkpoints/" ++ test_encoded_blob,
        request.url,
    );

    // The create-blob headers: the blob type, the date, the version, the
    // metadata, and the If-None-Match of the create-only write.
    try testing.expectEqualStrings("BlockBlob", findHeader(request.headers, "x-ms-blob-type").?);
    try testing.expect(findHeader(request.headers, "x-ms-date") != null);
    try testing.expectEqualStrings(
        default_api_version,
        findHeader(request.headers, "x-ms-version").?,
    );
    try testing.expectEqualStrings("owner-1", findHeader(request.headers, "x-ms-meta-ownerid").?);
    try testing.expectEqualStrings("*", findHeader(request.headers, "If-None-Match").?);
    // The empty body goes as an empty body, not as a missing one.
    try testing.expect(request.body != null);
    try testing.expectEqual(@as(usize, 0), request.body.?.len);

    // The Authorization carries the SharedKey scheme, and the signed
    // assembly matches the resource and the empty query.
    try testing.expect(std.mem.startsWith(u8, capturedAuthorization(&fixture), "SharedKey testaccount:"));
    try expectAuthorizationMatches(&fixture, test_resource, &.{});
}

test "the putBlob without the etag header is a malformed response" {
    const gpa = testing.allocator;
    const script = [_]Step{.{
        .status = 201,
        .headers = &.{.{ .name = "Last-Modified", .value = "Tue, 14 Nov 2023 22:13:20 GMT" }},
    }};

    var fixture: Fixture = undefined;
    try fixture.start(gpa, testing.io, test_endpoint, &script);
    defer fixture.deinit();

    try testing.expectError(
        error.MalformedResponse,
        fixture.client.putBlob(test_blob, &test_metadata, null),
    );
}

test "the etag quotes come off the write result" {
    // The ETag header carries the RFC 9110 quotes and the list page does
    // not: the client presents the unquoted form from both, so the store
    // holds one ETag per record.
    const gpa = testing.allocator;
    const script = [_]Step{.{
        .status = 201,
        .headers = &.{ .{
            .name = "ETag",
            .value = "\"0x8D1234567890B\"",
        }, .{ .name = "Last-Modified", .value = "Tue, 14 Nov 2023 22:13:20 GMT" } },
    }};

    var fixture: Fixture = undefined;
    try fixture.start(gpa, testing.io, test_endpoint, &script);
    defer fixture.deinit();

    var result = try fixture.client.putBlob(test_blob, &test_metadata, null);
    defer result.deinit(gpa);
    try testing.expectEqualStrings("0x8D1234567890B", result.etag);

    // The unquoted value passes through unchanged.
    try testing.expectEqualStrings("0x8D1234567890B", stripEtagQuotes("0x8D1234567890B"));
    // A value that carries a quote at one end only is not an entity-tag:
    // it passes through.
    try testing.expectEqualStrings("\"0x8D", stripEtagQuotes("\"0x8D"));
}

// -------------------------------------------------------------------------
// The classification of the failures
// -------------------------------------------------------------------------

test "the conflict classifies as Conflict and extracts the header code" {
    const gpa = testing.allocator;
    const script = [_]Step{.{
        .status = 409,
        .headers = &.{.{ .name = "x-ms-error-code", .value = "BlobAlreadyExists" }},
        .body =
        \\<Error><Code>BlobAlreadyExists</Code><Message>The blob already exists.</Message></Error>
        ,
    }};

    var fixture: Fixture = undefined;
    try fixture.start(gpa, testing.io, test_endpoint, &script);
    defer fixture.deinit();

    var diag: StorageError = .{};
    defer diag.deinit(gpa);

    try testing.expectError(
        error.Conflict,
        fixture.client.putBlob(test_blob, &test_metadata, &diag),
    );
    try testing.expectEqual(@as(u16, 409), diag.status);
    try testing.expectEqual(ErrorCategory.conflict, diag.category);
    try testing.expectEqualStrings("BlobAlreadyExists", diag.code.?);
}

test "the precondition failure falls back to the XML error body" {
    // The pre-2017-07-29 shape: no x-ms-error-code header, the code only in
    // the XML body. This is the stale-ETag failure of the claim flow.
    const gpa = testing.allocator;
    const script = [_]Step{.{
        .status = 412,
        .body =
        \\<Error><Code>PositionConditionalCheckFailed</Code><Message>The conditional request failed.</Message></Error>
        ,
    }};

    var fixture: Fixture = undefined;
    try fixture.start(gpa, testing.io, test_endpoint, &script);
    defer fixture.deinit();

    var diag: StorageError = .{};
    defer diag.deinit(gpa);

    try testing.expectError(
        error.PreconditionFailed,
        fixture.client.setBlobMetadata(test_blob, &test_metadata, "stale-etag", &diag),
    );
    try testing.expectEqual(@as(u16, 412), diag.status);
    try testing.expectEqual(ErrorCategory.precondition_failed, diag.category);
    try testing.expectEqualStrings("PositionConditionalCheckFailed", diag.code.?);
    try testing.expectEqualStrings(
        "The conditional request failed.",
        diag.message.?,
    );
}

test "the not found classifies as ResourceNotFound" {
    const gpa = testing.allocator;
    const script = [_]Step{.{
        .status = 404,
        .headers = &.{.{ .name = "x-ms-error-code", .value = "ContainerNotFound" }},
    }};

    var fixture: Fixture = undefined;
    try fixture.start(gpa, testing.io, test_endpoint, &script);
    defer fixture.deinit();

    var diag: StorageError = .{};
    defer diag.deinit(gpa);

    try testing.expectError(
        error.ResourceNotFound,
        fixture.client.listBlobs("prefix/", null, &diag),
    );
    try testing.expectEqual(ErrorCategory.not_found, diag.category);
    try testing.expectEqualStrings("ContainerNotFound", diag.code.?);
}

test "the other failures classify as RequestFailed and carry the code" {
    const gpa = testing.allocator;
    const script = [_]Step{.{
        .status = 500,
        .headers = &.{.{ .name = "x-ms-error-code", .value = "InternalError" }},
    }};

    var fixture: Fixture = undefined;
    try fixture.start(gpa, testing.io, test_endpoint, &script);
    defer fixture.deinit();

    var diag: StorageError = .{};
    defer diag.deinit(gpa);

    try testing.expectError(
        error.RequestFailed,
        fixture.client.listBlobs("prefix/", null, &diag),
    );
    try testing.expectEqual(ErrorCategory.other, diag.category);
    try testing.expectEqualStrings("InternalError", diag.code.?);
}

// -------------------------------------------------------------------------
// The setBlobMetadata request shape
// -------------------------------------------------------------------------

test "the setBlobMetadata request carries the comp=metadata shape and the If-Match" {
    const gpa = testing.allocator;
    const script = [_]Step{.{
        .status = 200,
        .headers = &.{
            .{ .name = "ETag", .value = "0x8DFFFFFFFFFFF" },
            .{ .name = "Last-Modified", .value = "Wed, 15 Nov 2023 00:00:00 GMT" },
        },
    }};

    var fixture: Fixture = undefined;
    try fixture.start(gpa, testing.io, test_endpoint, &script);
    defer fixture.deinit();

    var result = try fixture.client.setBlobMetadata(
        test_blob,
        &test_metadata,
        "0x8D1234567890B",
        null,
    );
    defer result.deinit(gpa);

    try testing.expectEqualStrings("0x8DFFFFFFFFFFF", result.etag);

    const request = fixture.transport.captured.items[0];
    try testing.expectEqual(std.http.Method.PUT, request.method);
    try testing.expectEqualStrings(
        test_endpoint ++ "/checkpoints/" ++ test_encoded_blob ++ "?comp=metadata",
        request.url,
    );
    try testing.expectEqualStrings(
        "0x8D1234567890B",
        findHeader(request.headers, "If-Match").?,
    );
    try testing.expectEqualStrings("owner-1", findHeader(request.headers, "x-ms-meta-ownerid").?);
    // The metadata write carries no blob type and no If-None-Match.
    try testing.expect(findHeader(request.headers, "x-ms-blob-type") == null);
    try testing.expect(findHeader(request.headers, "If-None-Match") == null);
    try testing.expect(request.body != null);
    try testing.expectEqual(@as(usize, 0), request.body.?.len);

    const query = [_]sign.QueryParam{.{ .name = "comp", .value = "metadata" }};
    try expectAuthorizationMatches(&fixture, test_resource, &query);
}

test "the setBlobMetadata without the etag carries no If-Match" {
    // The unconditional form the checkpoint update of #75 uses: the same
    // comp=metadata shape, and no If-Match header.
    const gpa = testing.allocator;
    const script = [_]Step{.{
        .status = 200,
        .headers = &.{
            .{ .name = "ETag", .value = "0x8DFFFFFFFFFFF" },
            .{ .name = "Last-Modified", .value = "Wed, 15 Nov 2023 00:00:00 GMT" },
        },
    }};

    var fixture: Fixture = undefined;
    try fixture.start(gpa, testing.io, test_endpoint, &script);
    defer fixture.deinit();

    var result = try fixture.client.setBlobMetadata(test_blob, &test_metadata, null, null);
    defer result.deinit(gpa);

    const request = fixture.transport.captured.items[0];
    try testing.expectEqual(std.http.Method.PUT, request.method);
    try testing.expectEqualStrings(
        test_endpoint ++ "/checkpoints/" ++ test_encoded_blob ++ "?comp=metadata",
        request.url,
    );
    try testing.expect(findHeader(request.headers, "If-Match") == null);
    try testing.expectEqualStrings("owner-1", findHeader(request.headers, "x-ms-meta-ownerid").?);

    const query = [_]sign.QueryParam{.{ .name = "comp", .value = "metadata" }};
    try expectAuthorizationMatches(&fixture, test_resource, &query);
}

// -------------------------------------------------------------------------
// The listBlobs request shape and the page parse
// -------------------------------------------------------------------------

const list_page =
    \\<?xml version="1.0" encoding="utf-8"?>
    \\<EnumerationResults ContainerName="checkpoints">
    \\  <Blobs>
    \\    <Blob>
    \\      <Name>ns-test.servicebus.windows.net/my-eventhub/$default/checkpoint/0</Name>
    \\      <Properties>
    \\        <Etag>0x8D1234567890B</Etag>
    \\        <Last-Modified>Tue, 14 Nov 2023 22:13:20 GMT</Last-Modified>
    \\      </Properties>
    \\      <Metadata>
    \\        <ownerid>owner-1</ownerid>
    \\        <offset>12345</offset>
    \\        <sequencenumber>100</sequencenumber>
    \\      </Metadata>
    \\    </Blob>
    \\  </Blobs>
    \\  <NextMarker />
    \\</EnumerationResults>
;

const list_prefix = "ns-test.servicebus.windows.net/my-eventhub/$default/checkpoint/";
const encoded_list_prefix =
    "ns-test.servicebus.windows.net%2Fmy-eventhub%2F%24default%2Fcheckpoint%2F";

test "the listBlobs request carries the list shape and parses the page" {
    const gpa = testing.allocator;
    const script = [_]Step{.{
        .status = 200,
        .body = list_page,
    }};

    var fixture: Fixture = undefined;
    try fixture.start(gpa, testing.io, test_endpoint, &script);
    defer fixture.deinit();

    var page = try fixture.client.listBlobs(list_prefix, null, null);
    defer page.deinit(gpa);

    try testing.expectEqual(@as(usize, 1), page.blobs.len);
    const blob = page.blobs[0];
    try testing.expectEqualStrings(test_blob, blob.name);
    try testing.expectEqualStrings("0x8D1234567890B", blob.etag.?);
    try testing.expectEqualStrings("Tue, 14 Nov 2023 22:13:20 GMT", blob.last_modified.?);
    try testing.expectEqual(@as(usize, 3), blob.metadata.len);
    try testing.expectEqualStrings("owner-1", blob.metadata[0].value);
    try testing.expectEqualStrings("ownerid", blob.metadata[0].name);
    try testing.expectEqualStrings("12345", blob.metadata[1].value);
    try testing.expectEqualStrings("100", blob.metadata[2].value);
    // The empty NextMarker is the last page.
    try testing.expect(page.next_marker == null);

    const request = fixture.transport.captured.items[0];
    try testing.expectEqual(std.http.Method.GET, request.method);
    try testing.expectEqualStrings(
        test_endpoint ++ "/checkpoints?restype=container&comp=list&include=metadata&prefix=" ++
            encoded_list_prefix,
        request.url,
    );
    // The list carries no body.
    try testing.expect(request.body == null);
    // The metadata write headers stay out of the list.
    try testing.expect(findHeader(request.headers, "x-ms-meta-ownerid") == null);

    const query = [_]sign.QueryParam{
        .{ .name = "restype", .value = "container" },
        .{ .name = "comp", .value = "list" },
        .{ .name = "include", .value = "metadata" },
        .{ .name = "prefix", .value = list_prefix },
    };
    try expectAuthorizationMatches(&fixture, "/testaccount/checkpoints", &query);
}

test "the listBlobs continuation carries the marker" {
    const gpa = testing.allocator;
    const first_page =
        \\<EnumerationResults ContainerName="checkpoints"><Blobs></Blobs><NextMarker>marker-1</NextMarker></EnumerationResults>
    ;
    const script = [_]Step{
        .{ .status = 200, .body = first_page },
        .{ .status = 200, .body = list_page },
    };

    var fixture: Fixture = undefined;
    try fixture.start(gpa, testing.io, test_endpoint, &script);
    defer fixture.deinit();

    var first = try fixture.client.listBlobs(list_prefix, null, null);
    defer first.deinit(gpa);
    try testing.expectEqual(@as(usize, 0), first.blobs.len);
    try testing.expectEqualStrings("marker-1", first.next_marker.?);

    var second = try fixture.client.listBlobs(list_prefix, first.next_marker, null);
    defer second.deinit(gpa);
    try testing.expectEqual(@as(usize, 1), second.blobs.len);

    const request = fixture.transport.captured.items[1];
    try testing.expect(std.mem.indexOf(u8, request.url, "&marker=marker-1") != null);
}

// -------------------------------------------------------------------------
// The endpoint shapes and the validation
// -------------------------------------------------------------------------

test "the path style endpoint signs the account prefixed to the wire path" {
    // The Azurite shape: the endpoint carries the account in its path, and
    // the canonicalized resource prefixes the account to the wire path
    // anyway: the signed string carries the account twice, the shape the
    // service recomputes and the reference SDKs spell.
    const gpa = testing.allocator;
    const script = [_]Step{.{
        .status = 201,
        .headers = &.{
            .{ .name = "ETag", .value = "0x8D1234567890B" },
            .{ .name = "Last-Modified", .value = "Tue, 14 Nov 2023 22:13:20 GMT" },
        },
    }};

    var transport: FakeTransport = .{ .steps = &script };
    defer transport.freeCaptured(gpa);

    const client = try BlobClient.init(gpa, testing.io, transport.transport(), .{
        .account_name = "devstoreaccount1",
        .account_key = test_key_b64,
        .endpoint = "http://127.0.0.1:10000/devstoreaccount1",
        .container = test_container,
    });
    defer client.deinit();

    var result = try client.putBlob(test_blob, &test_metadata, null);
    defer result.deinit(gpa);

    const request = transport.captured.items[0];
    try testing.expectEqualStrings(
        "http://127.0.0.1:10000/devstoreaccount1/checkpoints/" ++ test_encoded_blob,
        request.url,
    );

    // The resource is the account prefixed to the wire path: the account
    // appears twice in the signed string.
    const resource = "/devstoreaccount1/devstoreaccount1/checkpoints/" ++ test_encoded_blob;
    try expectAuthorizationOf(&request, "devstoreaccount1", resource, &.{});
}

/// Recompute the Authorization of one captured request under `account`,
/// `resource`, and `query`, and compare it with the one the client sent.
/// The check pins the assembly: the signed header set, the resource path,
/// and the query must be the ones that went on the wire. The golden
/// signature of `sign.zig` pins the signer itself.
fn expectAuthorizationOf(
    request: *const Captured,
    account: []const u8,
    resource: []const u8,
    query: []const sign.QueryParam,
) !void {
    const gpa = testing.allocator;

    var signed_count: usize = 0;
    for (request.headers) |header| {
        if (!std.ascii.eqlIgnoreCase(header.name, "Authorization")) signed_count += 1;
    }
    const signed = try gpa.alloc(sign.Header, signed_count);
    defer gpa.free(signed);
    var i: usize = 0;
    for (request.headers) |header| {
        if (std.ascii.eqlIgnoreCase(header.name, "Authorization")) continue;
        signed[i] = header;
        i += 1;
    }

    const sts = try sign.stringToSign(gpa, @tagName(request.method), signed, resource, query);
    defer gpa.free(sts);
    const key = try sign.decodeAccountKey(gpa, test_key_b64);
    defer gpa.free(key);
    const sig = try sign.hmacSignature(gpa, key, sts);
    defer gpa.free(sig);

    const expected = try std.fmt.allocPrint(gpa, "SharedKey {s}:{s}", .{ account, sig });
    defer gpa.free(expected);
    try testing.expectEqualStrings(expected, findHeader(request.headers, "Authorization").?);
}

test "the blob name percent-encodes on the wire and keeps the slashes" {
    // The encoding set is the SAS unreserved set of issue #13: the `$` of
    // the consumer group segment becomes %24, the space becomes %20, and
    // the `/` separators stay separators.
    const encoded = try encodeBlobPath(testing.allocator, "a b/c$d/e-f.g_h~i");
    defer testing.allocator.free(encoded);
    try testing.expectEqualStrings("a%20b/c%24d/e-f.g_h~i", encoded);

    // An empty name encodes to nothing; the operations reject it earlier.
    const empty = try encodeBlobPath(testing.allocator, "");
    defer testing.allocator.free(empty);
    try testing.expectEqual(@as(usize, 0), empty.len);
}

test "the empty blob name is rejected" {
    const gpa = testing.allocator;
    const script = [_]Step{.{}};

    var fixture: Fixture = undefined;
    try fixture.start(gpa, testing.io, test_endpoint, &script);
    defer fixture.deinit();

    try testing.expectError(
        error.EmptyField,
        fixture.client.putBlob("", &test_metadata, null),
    );
}

test "the metadata with a control byte is rejected" {
    const gpa = testing.allocator;
    const script = [_]Step{.{}};

    var fixture: Fixture = undefined;
    try fixture.start(gpa, testing.io, test_endpoint, &script);
    defer fixture.deinit();

    const bad = [_]MetadataEntry{.{ .name = "owner", .value = "a\r\nInjected: header" }};
    try testing.expectError(
        error.InvalidHeaderValue,
        fixture.client.putBlob(test_blob, &bad, null),
    );
}

test "the metadata OWS comes off the header before the wire and the signature" {
    // The HTTP parsers strip the leading and trailing spaces and tabs of a
    // header value, and the service signs what it sees: the client trims
    // before it builds the header, so the wire, the signature, and the
    // service all carry the trimmed form.
    const gpa = testing.allocator;
    const script = [_]Step{.{
        .status = 201,
        .headers = &.{
            .{ .name = "ETag", .value = "0x8D1234567890B" },
            .{ .name = "Last-Modified", .value = "Tue, 14 Nov 2023 22:13:20 GMT" },
        },
    }};

    var fixture: Fixture = undefined;
    try fixture.start(gpa, testing.io, test_endpoint, &script);
    defer fixture.deinit();

    const padded = [_]MetadataEntry{.{
        .name = " ownerid ",
        .value = "  owner-1  ",
    }};
    var result = try fixture.client.putBlob(test_blob, &padded, null);
    defer result.deinit(gpa);

    const request = fixture.transport.captured.items[0];
    try testing.expectEqualStrings("owner-1", findHeader(request.headers, "x-ms-meta-ownerid").?);

    // The signed assembly matches the trimmed header: the signature check
    // recomputes it from the headers that went on the wire.
    try expectAuthorizationMatches(&fixture, test_resource, &.{});
}

test "the invalid account key and endpoint are rejected at init" {
    const gpa = testing.allocator;
    var transport: FakeTransport = .{ .steps = &.{} };
    defer transport.freeCaptured(gpa);

    // Not base64.
    try testing.expectError(
        error.InvalidAccountKey,
        BlobClient.init(gpa, testing.io, transport.transport(), .{
            .account_name = test_account,
            .account_key = "not base64!",
            .endpoint = test_endpoint,
            .container = test_container,
        }),
    );

    // Not a URL at all, and not an http(s) scheme.
    try testing.expectError(
        error.InvalidEndpoint,
        BlobClient.init(gpa, testing.io, transport.transport(), .{
            .account_name = test_account,
            .account_key = test_key_b64,
            .endpoint = "not a url",
            .container = test_container,
        }),
    );
    try testing.expectError(
        error.InvalidEndpoint,
        BlobClient.init(gpa, testing.io, transport.transport(), .{
            .account_name = test_account,
            .account_key = test_key_b64,
            .endpoint = "ftp://example.blob.core.windows.net",
            .container = test_container,
        }),
    );

    // An empty container is an empty field.
    try testing.expectError(
        error.EmptyField,
        BlobClient.init(gpa, testing.io, transport.transport(), .{
            .account_name = test_account,
            .account_key = test_key_b64,
            .endpoint = test_endpoint,
            .container = "",
        }),
    );
}

test "the init failure frees the transport the client took ownership of" {
    const gpa = testing.allocator;

    // The rejected endpoint fails init after the ownership is taken: the
    // transport must come back freed, never leak. The counting fake
    // records the one free the failure path performs.
    var transport: FakeTransport = .{ .steps = &.{} };
    defer transport.freeCaptured(gpa);

    try testing.expectError(
        error.InvalidEndpoint,
        BlobClient.init(gpa, testing.io, transport.transport(), .{
            .account_name = test_account,
            .account_key = test_key_b64,
            .endpoint = "not a url",
            .container = test_container,
        }),
    );
    try testing.expectEqual(@as(usize, 1), transport.deinit_count);
}
