//! The management client: hub properties and partition properties.
//!
//! The management operations are the smallest useful thing the SDK can do
//! end to end: one request/response pair on the `$management` node, from
//! the transport through the reply decode. Design step 16 defines the wire
//! shape, and the parity epic folds two concrete behaviors into it.
//!
//! # The request
//!
//! One request carries one READ operation. The application properties name
//! the entity: `operation = "READ"`, `type = "com.microsoft:eventhub"` for
//! the hub case or `"com.microsoft:partition"` for the partition case,
//! `name` is the hub, `partition` is the partition id in the partition
//! case, and `security_token` is a fresh token from the credential. The
//! message carries no body (the READ request body is empty by the AMQP
//! management convention).
//!
//! # The reply
//!
//! The reply carries the result in two places. The application properties
//! may carry `status-code` and `status-description`. The body is an
//! amqp-value map of the entity attributes, with the keys of
//! `AmqpManagement.cs:51-118`. A `georeplication_factor` above one means
//! geo-replication is on.
//!
//! # The retry loop
//!
//! Both operations run inside the retry loop of `src/eventhubs/retry.zig`.
//! A status code classifies through
//! `errors.managementStatusAction`: 408, 429, 500, 502, 503, and 504 are
//! retryable, and every other code is terminal. A bogus partition id
//! therefore surfaces as a terminal failure whose `Diagnostic` carries the
//! `status-code: 400` text (the live shape of the Rust reference test). A
//! wire-level failure is transient, and the transport recreates the rpc
//! link on the next attempt: `RpcTransport` drops its link on any call
//! error, and the lazy open of the next attempt attaches a fresh pair.

const std = @import("std");
const amqp = @import("amqp");
const errors = @import("errors.zig");
const models = @import("models.zig");
const retry = @import("retry.zig");
const credential_mod = @import("auth/credential.zig");

const Allocator = std.mem.Allocator;
const Io = std.Io;
const MapEntry = amqp.MapEntry;
const Message = amqp.Message;
const Value = amqp.Value;
const Credential = credential_mod.Credential;
const Token = credential_mod.Token;

// -------------------------------------------------------------------------
// The wire names
// -------------------------------------------------------------------------

/// The address of the management node. The design contract puts the node
/// name in this file, not in the `amqp` module.
pub const management_node = "$management";

/// The `operation` application property of a management request. The
/// management client reads entities only.
pub const read_operation = "READ";

/// The `type` application property of an event hub READ request.
pub const eventhub_entity_type = "com.microsoft:eventhub";

/// The `type` application property of a partition READ request.
pub const partition_entity_type = "com.microsoft:partition";

const operation_key = "operation";
const type_key = "type";
const name_key = "name";
const partition_key = "partition";
const security_token_key = "security_token";
const status_code_key = "status-code";
const status_description_key = "status-description";

// The response map keys of `AmqpManagement.cs:51-118`.
const created_at_key = "created_at";
const partition_ids_key = "partition_ids";
const georeplication_factor_key = "georeplication_factor";
const begin_sequence_number_key = "begin_sequence_number";
const last_enqueued_sequence_number_key = "last_enqueued_sequence_number";
const last_enqueued_offset_key = "last_enqueued_offset";
const last_enqueued_time_utc_key = "last_enqueued_time_utc";
const is_partition_empty_key = "is_partition_empty";

// -------------------------------------------------------------------------
// The status mapping
// -------------------------------------------------------------------------

/// Map a management `status-code` to the SDK error set. The table keeps the
/// codes that the merged error model of `src/eventhubs/errors.zig` can name
/// precisely; every other code, including the 400 of a bogus partition id,
/// lands in `GeneralError`, and the `Diagnostic` carries the status text.
/// The retry decision is a separate table: `errors.managementStatusAction`.
pub fn statusToError(status: i64) errors.EventHubsError {
    return switch (status) {
        401, 403 => error.Unauthorized,
        404 => error.ResourceNotFound,
        408 => error.ServiceTimeout,
        429 => error.ServiceBusy,
        else => error.GeneralError,
    };
}

/// The retry action for a management `status-code`. A code outside the
/// `u16` range is terminal: no table can classify it.
fn statusAction(status: i64) errors.RecoveryAction {
    if (status < 0 or status > std.math.maxInt(u16)) return .terminal;
    return errors.managementStatusAction(@intCast(status));
}

// -------------------------------------------------------------------------
// The transport seam
// -------------------------------------------------------------------------

/// The errors of one management round trip over the wire: opening or
/// attaching the `$management` link pair, sending the request, waiting for
/// the reply, and the allocations of the reply copy.
pub const CallError = amqp.rpc.OpenError || amqp.rpc.RequestError || Allocator.Error;

/// The outcome of one management round trip, as the client reads it. The
/// transport decodes the reply down to these fields.
///
/// The transport owns the copies: `status_description` and every slice of
/// `attributes` are allocated from the allocator the caller passes, so the
/// caller frees them with `Reply.deinit`. The fake transports of the tests
/// follow the same rule and copy every string they return.
pub const Reply = struct {
    /// The `status-code` application property of the reply, or null when
    /// the reply carries none.
    status_code: ?i64 = null,
    /// The `status-description` application property. Null when the reply
    /// carries none.
    status_description: ?[]const u8 = null,
    /// The entity attributes of the body amqp-value map, or null when the
    /// body carries no map.
    attributes: ?[]const MapEntry = null,

    /// Free the description and the attribute map, including every string
    /// below it. Give the allocator that produced the copies.
    pub fn deinit(self: Reply, gpa: Allocator) void {
        if (self.status_description) |text| gpa.free(text);
        if (self.attributes) |entries| {
            for (entries) |entry| {
                entry.key.deinit(gpa);
                entry.value.deinit(gpa);
            }
            gpa.free(entries);
        }
    }
};

/// The seam that carries one management request to the `$management` node
/// and the reply back. The production implementation is `RpcTransport`;
/// the tests of this file drive the client against a fake.
///
/// The seam contract carries the link lifecycle of the production
/// transport: a call that fails at the wire level leaves the transport
/// without a link, and the next call attaches a fresh one. The loop of
/// this module retries such a failure, and the retry therefore runs on a
/// recreated link.
pub const Transport = struct {
    ptr: *anyopaque,
    vtable: *const VTable,

    /// The function table of the management transport seam.
    pub const VTable = struct {
        /// Send one management request and return the decoded reply. The
        /// request borrows every slice for the duration of the call only.
        call: *const fn (ptr: *anyopaque, request: Message, gpa: Allocator) CallError!Reply,
        /// Free the transport object.
        deinit: *const fn (ptr: *anyopaque) void,
    };

    /// Send one management request and return the decoded reply.
    pub fn call(self: Transport, request: Message, gpa: Allocator) CallError!Reply {
        return self.vtable.call(self.ptr, request, gpa);
    }

    /// Free the transport object. After this call the transport is dead.
    pub fn deinit(self: Transport) void {
        self.vtable.deinit(self.ptr);
    }
};

/// The request timeout of one management round trip. Sixty seconds matches
/// the request timeout of the CBS layer and the total elapsed budget of
/// the retry policy.
pub const default_request_timeout: Io.Timeout = .{
    .duration = .{ .raw = .fromSeconds(60), .clock = .awake },
};

/// The production transport: one `amqp.RpcLink` pair on the `$management`
/// node, opened on demand and dropped on any call error.
///
/// The link opens lazily, and only `ManagementClient` drives the transport,
/// and it drives it from one operation at a time, so the lazy open needs no
/// lock of its own.
///
/// # The order of the calls
///
/// Free the `ManagementClient` before the `Session` ends: the rpc link pair
/// must deinit before `Session.deinit`, the rule every link follows.
pub const RpcTransport = struct {
    session: *amqp.session.Session,
    gpa: Allocator,
    link: ?*amqp.rpc.RpcLink = null,
    timeout: Io.Timeout = default_request_timeout,

    const Self = @This();

    /// Build the transport. The call opens no link; the first call does.
    pub fn init(session: *amqp.session.Session, gpa: Allocator) Allocator.Error!*Self {
        const self = try gpa.create(Self);
        self.* = .{ .session = session, .gpa = gpa };
        return self;
    }

    /// Free the transport, including the link when it opened.
    pub fn deinit(self: *Self) void {
        if (self.link) |link| link.deinit();
        self.gpa.destroy(self);
    }

    /// Box the transport into the `Transport` interface.
    pub fn transport(self: *Self) Transport {
        return .{
            .ptr = self,
            .vtable = &.{
                .call = callImpl,
                .deinit = deinitImpl,
            },
        };
    }

    fn callImpl(ptr: *anyopaque, request: Message, gpa: Allocator) CallError!Reply {
        const self: *Self = @ptrCast(@alignCast(ptr));
        if (self.link == null) {
            self.link = try amqp.rpc.RpcLink.open(self.session, .{
                .link = .{ .address = management_node },
            });
        }
        const delivery = self.link.?.request(request, self.timeout) catch |err| {
            // Drop the link on any call error: the fold of the parity epic
            // recreates the rpc link after a transient failure, and the
            // next attempt attaches a fresh pair through the lazy open.
            self.closeLink();
            return err;
        };
        defer delivery.deinit();

        var reply: Reply = .{};
        const properties = delivery.message.application_properties;
        if (properties) |entries| {
            for (entries) |entry| {
                const key = switch (entry.key) {
                    .string, .symbol => |text| text,
                    else => continue,
                };
                if (std.mem.eql(u8, key, status_code_key)) {
                    reply.status_code = switch (entry.value) {
                        .ubyte, .ushort, .uint, .long, .int => |v| v,
                        .ulong => |v| @intCast(v),
                        else => null,
                    };
                } else if (std.mem.eql(u8, key, status_description_key)) {
                    if (entry.value == .string) {
                        reply.status_description = try gpa.dupe(u8, entry.value.string);
                    }
                }
            }
        }
        switch (delivery.message.body) {
            .value => |value| {
                if (value == .map) reply.attributes = try copyMap(gpa, value.map);
            },
            else => {},
        }
        return reply;
    }

    fn deinitImpl(ptr: *anyopaque) void {
        const self: *Self = @ptrCast(@alignCast(ptr));
        self.deinit();
    }

    fn closeLink(self: *Self) void {
        if (self.link) |link| {
            link.deinit();
            self.link = null;
        }
    }
};

/// Copy one decoded map into the caller's allocator, so that the reply
/// outlives the delivery that carried it.
fn copyMap(gpa: Allocator, entries: []const MapEntry) Allocator.Error![]const MapEntry {
    const copied = try gpa.alloc(MapEntry, entries.len);
    for (entries, 0..) |entry, i| {
        copied[i] = .{
            .key = try copyValue(gpa, entry.key),
            .value = try copyValue(gpa, entry.value),
        };
    }
    return copied;
}

/// Copy one decoded value into the caller's allocator. The copy owns its
/// slices, so `Value.deinit` frees it with the same allocator.
fn copyValue(gpa: Allocator, value: Value) Allocator.Error!Value {
    return switch (value) {
        .null,
        .boolean,
        .ubyte,
        .ushort,
        .uint,
        .ulong,
        .byte,
        .short,
        .int,
        .long,
        .float,
        .double,
        .char,
        .timestamp,
        .uuid,
        => value,
        .binary => |bytes| .{ .binary = try gpa.dupe(u8, bytes) },
        .string => |text| .{ .string = try gpa.dupe(u8, text) },
        .symbol => |text| .{ .symbol = try gpa.dupe(u8, text) },
        .list => |items| blk: {
            const copied = try gpa.alloc(Value, items.len);
            for (items, 0..) |item, i| copied[i] = try copyValue(gpa, item);
            break :blk .{ .list = copied };
        },
        .map => |entries| .{ .map = try copyMap(gpa, entries) },
        .array => |array| blk: {
            const copied = try gpa.alloc(Value, array.items.len);
            for (array.items, 0..) |item, i| copied[i] = try copyValue(gpa, item);
            var descriptor: ?*const Value = null;
            if (array.descriptor) |described| {
                const dupe = try gpa.create(Value);
                dupe.* = try copyValue(gpa, described.*);
                descriptor = dupe;
            }
            break :blk .{ .array = .{
                .element = array.element,
                .descriptor = descriptor,
                .items = copied,
            } };
        },
        .described => |described| blk: {
            const key_copy = try gpa.create(Value);
            key_copy.* = try copyValue(gpa, described.descriptor.*);
            const value_copy = try gpa.create(Value);
            value_copy.* = try copyValue(gpa, described.value.*);
            break :blk .{ .described = .{ .descriptor = key_copy, .value = value_copy } };
        },
    };
}

// -------------------------------------------------------------------------
// The read request builder
// -------------------------------------------------------------------------

/// One built READ request. The message borrows the entity type, the hub
/// name, the partition id, and the token: the caller must keep all four
/// alive until the transport has sent the request. Free the map with
/// `deinit`.
pub const ReadRequest = struct {
    gpa: Allocator,
    message: Message,

    /// Free the property map. The message borrows every other slice from
    /// the caller, so the call frees nothing else.
    pub fn deinit(self: ReadRequest) void {
        if (self.message.application_properties) |map| self.gpa.free(map);
    }
};

/// Build one READ request. The application properties carry `operation =
/// "READ"`, the entity `type`, `name`, the `partition` id in the partition
/// case, and `security_token`. The message carries no body.
pub fn buildReadRequest(
    gpa: Allocator,
    entity_type: []const u8,
    name: []const u8,
    partition: ?[]const u8,
    token_value: []const u8,
) Allocator.Error!ReadRequest {
    const count: usize = if (partition != null) 5 else 4;
    const map = try gpa.alloc(MapEntry, count);
    map[0] = .{ .key = .{ .string = operation_key }, .value = .{ .string = read_operation } };
    map[1] = .{ .key = .{ .string = type_key }, .value = .{ .string = entity_type } };
    map[2] = .{ .key = .{ .string = name_key }, .value = .{ .string = name } };
    if (partition) |id| {
        map[3] = .{ .key = .{ .string = partition_key }, .value = .{ .string = id } };
        map[4] = .{ .key = .{ .string = security_token_key }, .value = .{ .string = token_value } };
    } else {
        map[3] = .{ .key = .{ .string = security_token_key }, .value = .{ .string = token_value } };
    }
    return .{
        .gpa = gpa,
        .message = .{ .application_properties = map },
    };
}

// -------------------------------------------------------------------------
// The response parsers
// -------------------------------------------------------------------------

/// The errors of a response parser: the allocation of the copied strings
/// and the mapped failure of a reply that does not carry the shape the
/// operation needs.
pub const ParseError = Allocator.Error || errors.EventHubsError;

/// Find the value of a string key in the attribute map.
fn findAttribute(attributes: ?[]const MapEntry, key: []const u8) ?Value {
    const entries = attributes orelse return null;
    for (entries) |entry| {
        if (entry.key == .string and std.mem.eql(u8, entry.key.string, key)) {
            return entry.value;
        }
    }
    return null;
}

/// Record that the reply does not carry a usable value for `key`.
fn noteKeyProblem(gpa: Allocator, diag: ?*errors.Diagnostic, key: []const u8) void {
    const d = diag orelse return;
    const text = std.fmt.allocPrint(
        gpa,
        "the management reply does not carry a usable value for \"{s}\"",
        .{key},
    ) catch return;
    defer gpa.free(text);
    d.description.clearRetainingCapacity();
    d.description.appendSlice(gpa, text) catch {};
}

/// Read one attribute as an owned string.
fn expectString(
    gpa: Allocator,
    attributes: ?[]const MapEntry,
    key: []const u8,
    diag: ?*errors.Diagnostic,
) ParseError![]const u8 {
    const value = findAttribute(attributes, key) orelse {
        noteKeyProblem(gpa, diag, key);
        return error.GeneralError;
    };
    return switch (value) {
        .string => |text| try gpa.dupe(u8, text),
        else => {
            noteKeyProblem(gpa, diag, key);
            return error.GeneralError;
        },
    };
}

/// Read one attribute as a signed 64-bit number. The timestamp type counts
/// as a number: it is milliseconds after the epoch, the unit the models
/// carry.
fn expectInt(
    gpa: Allocator,
    attributes: ?[]const MapEntry,
    key: []const u8,
    diag: ?*errors.Diagnostic,
) ParseError!i64 {
    const value = findAttribute(attributes, key) orelse {
        noteKeyProblem(gpa, diag, key);
        return error.GeneralError;
    };
    return intValue(value) orelse {
        noteKeyProblem(gpa, diag, key);
        return error.GeneralError;
    };
}

/// The numeric reading of a value, or null for every other type.
fn intValue(value: Value) ?i64 {
    return switch (value) {
        .ubyte => |v| v,
        .ushort => |v| v,
        .uint => |v| v,
        .ulong => |v| @intCast(v),
        .byte => |v| v,
        .short => |v| v,
        .int => |v| v,
        .long => |v| v,
        .timestamp => |v| v,
        else => null,
    };
}

/// Read one attribute as a boolean.
fn expectBool(
    gpa: Allocator,
    attributes: ?[]const MapEntry,
    key: []const u8,
    diag: ?*errors.Diagnostic,
) ParseError!bool {
    const value = findAttribute(attributes, key) orelse {
        noteKeyProblem(gpa, diag, key);
        return error.GeneralError;
    };
    return switch (value) {
        .boolean => |flag| flag,
        else => {
            noteKeyProblem(gpa, diag, key);
            return error.GeneralError;
        },
    };
}

/// Parse the attribute map of a hub READ reply into `EventHubProperties`.
/// A missing or malformed required key fails with `error.GeneralError`, and
/// the `Diagnostic` names the key. The `georeplication_factor` key is
/// optional: a factor above one turns geo-replication on, and a reply
/// without the factor reports it off.
fn parseEventHubProperties(
    gpa: Allocator,
    attributes: ?[]const MapEntry,
    diag: ?*errors.Diagnostic,
) ParseError!models.EventHubProperties {
    const name = try expectString(gpa, attributes, name_key, diag);
    errdefer gpa.free(name);
    const created_at = try expectInt(gpa, attributes, created_at_key, diag);

    const ids_value = findAttribute(attributes, partition_ids_key) orelse {
        noteKeyProblem(gpa, diag, partition_ids_key);
        return error.GeneralError;
    };
    const partition_ids = blk: {
        const items = switch (ids_value) {
            .array => |array| array.items,
            else => {
                noteKeyProblem(gpa, diag, partition_ids_key);
                return error.GeneralError;
            },
        };
        const list = try gpa.alloc([]const u8, items.len);
        for (items, 0..) |item, i| {
            list[i] = switch (item) {
                .string => |text| try gpa.dupe(u8, text),
                else => {
                    for (list[0..i]) |done| gpa.free(done);
                    gpa.free(list);
                    noteKeyProblem(gpa, diag, partition_ids_key);
                    return error.GeneralError;
                },
            };
        }
        break :blk list;
    };

    var geo_replication_enabled = false;
    if (findAttribute(attributes, georeplication_factor_key)) |factor| {
        if (intValue(factor)) |value| {
            geo_replication_enabled = value > 1;
        }
    }

    return .{
        .name = name,
        .created_at = created_at,
        .partition_ids = partition_ids,
        .geo_replication_enabled = geo_replication_enabled,
    };
}

/// Parse the attribute map of a partition READ reply into
/// `PartitionProperties`. A missing or malformed required key fails with
/// `error.GeneralError`, and the `Diagnostic` names the key.
fn parsePartitionProperties(
    gpa: Allocator,
    attributes: ?[]const MapEntry,
    diag: ?*errors.Diagnostic,
) ParseError!models.PartitionProperties {
    const event_hub_name = try expectString(gpa, attributes, name_key, diag);
    errdefer gpa.free(event_hub_name);
    const id = try expectString(gpa, attributes, partition_key, diag);
    errdefer gpa.free(id);
    const is_empty = try expectBool(gpa, attributes, is_partition_empty_key, diag);
    const begin_sequence_number = try expectInt(gpa, attributes, begin_sequence_number_key, diag);
    const last_enqueued_sequence_number = try expectInt(gpa, attributes, last_enqueued_sequence_number_key, diag);
    const last_enqueued_offset = try expectString(gpa, attributes, last_enqueued_offset_key, diag);
    errdefer gpa.free(last_enqueued_offset);
    const last_enqueued_time = try expectInt(gpa, attributes, last_enqueued_time_utc_key, diag);

    return .{
        .event_hub_name = event_hub_name,
        .id = id,
        .is_empty = is_empty,
        .begin_sequence_number = begin_sequence_number,
        .last_enqueued_sequence_number = last_enqueued_sequence_number,
        .last_enqueued_offset = last_enqueued_offset,
        .last_enqueued_time = last_enqueued_time,
    };
}

// -------------------------------------------------------------------------
// The management client
// -------------------------------------------------------------------------

/// The management client of one connection.
///
/// The client borrows the credential and the hub name: the caller keeps
/// both alive until `deinit`, the same rule the transport follows for the
/// session. Every operation fetches a fresh token from the credential for
/// the hub audience, builds the READ request, and runs the round trip
/// inside the retry loop.
pub const ManagementClient = struct {
    gpa: Allocator,
    io: Io,
    transport: Transport,
    credential: Credential,
    /// The fully qualified namespace, borrowed like the hub name. Both
    /// borrows must outlive the client.
    fqdn: []const u8,
    event_hub: []const u8,
    retry_options: retry.RetryOptions = .{},

    /// Build the client over `transport`. The call takes ownership of the
    /// transport and frees it in `deinit`. The credential, the namespace, and
    /// the hub name stay owned by the caller.
    pub fn init(
        gpa: Allocator,
        io: Io,
        transport: Transport,
        credential: Credential,
        fqdn: []const u8,
        event_hub: []const u8,
    ) Allocator.Error!*ManagementClient {
        const self = try gpa.create(ManagementClient);
        errdefer gpa.destroy(self);
        self.* = .{
            .gpa = gpa,
            .io = io,
            .transport = transport,
            .credential = credential,
            .fqdn = fqdn,
            .event_hub = event_hub,
        };
        return self;
    }

    /// Free the client and the transport.
    ///
    /// Call it before the `Session` ends, because the production transport
    /// holds an rpc link pair that must deinit before `Session.deinit`.
    pub fn deinit(self: *ManagementClient) void {
        self.transport.deinit();
        self.gpa.destroy(self);
    }

    /// Fetch the properties of the event hub.
    ///
    /// A non-2xx reply fills `diag` when the caller passes one, with the
    /// `status-code` and the `status-description` text of the reply. The
    /// token value never reaches the diagnostic.
    pub fn getEventHubProperties(
        self: *ManagementClient,
        diag: ?*errors.Diagnostic,
    ) anyerror!models.EventHubProperties {
        return self.read(
            models.EventHubProperties,
            eventhub_entity_type,
            null,
            parseEventHubProperties,
            diag,
        );
    }

    /// Fetch the properties of one partition of the event hub. A bogus
    /// partition id fails terminally: the service answers status-code 400,
    /// and the diagnostic carries that status text.
    pub fn getPartitionProperties(
        self: *ManagementClient,
        partition_id: []const u8,
        diag: ?*errors.Diagnostic,
    ) anyerror!models.PartitionProperties {
        return self.read(
            models.PartitionProperties,
            partition_entity_type,
            partition_id,
            parsePartitionProperties,
            diag,
        );
    }

    /// Run one READ operation inside the retry loop: fetch a fresh token,
    /// build the request, run the round trip, and classify the failure.
    /// The retry count and the elapsed budget checks run before the
    /// classification, the loop order of `src/eventhubs/retry.zig`.
    fn read(
        self: *ManagementClient,
        comptime T: type,
        entity_type: []const u8,
        partition: ?[]const u8,
        parse: fn (Allocator, ?[]const MapEntry, ?*errors.Diagnostic) ParseError!T,
        diag: ?*errors.Diagnostic,
    ) anyerror!T {
        var attempt: u8 = 0;
        const start = Io.Timestamp.now(self.io, .boot);

        while (true) {
            var failure: anyerror = error.GeneralError;
            var action: errors.RecoveryAction = .terminal;

            attempt_block: {
                // A credential failure surfaces as it is: the loop of this
                // module retries the round trip, not the token fetch.

                // The management token signs for the connection resource,
                // not for the bare hub name, which draws status-code 401
                // with the description `InvalidAudience`. The shape follows
                // .NET `EventHubConnection` and matches the link audiences.
                const audience = try std.fmt.allocPrint(
                    self.gpa,
                    "amqps://{s}/{s}",
                    .{ self.fqdn, self.event_hub },
                );
                defer self.gpa.free(audience);

                var token: Token = try self.credential.getToken(audience, self.gpa);
                defer token.deinit(self.gpa);

                var request = try buildReadRequest(
                    self.gpa,
                    entity_type,
                    self.event_hub,
                    partition,
                    token.value,
                );
                defer request.deinit();

                var reply = self.transport.call(request.message, self.gpa) catch |err| {
                    if (err == error.Canceled) return err;
                    // A wire-level failure is transient, and the transport
                    // dropped its link on the failure, so the next attempt
                    // recreates the rpc link.
                    failure = err;
                    action = .retry;
                    break :attempt_block;
                };

                const status = reply.status_code orelse {
                    reply.deinit(self.gpa);
                    noteDescription(self.gpa, diag, "the management reply carried no status-code");
                    failure = error.ServiceCommunicationProblem;
                    action = .retry;
                    break :attempt_block;
                };

                if (status >= 200 and status < 300) {
                    const parsed = parse(self.gpa, reply.attributes, diag) catch |err| {
                        reply.deinit(self.gpa);
                        failure = err;
                        action = .terminal;
                        break :attempt_block;
                    };
                    reply.deinit(self.gpa);
                    return parsed;
                }

                // A rejection: the diagnostic carries the status text,
                // never a token, and the status table classifies the retry.
                noteStatus(self.gpa, diag, status, reply.status_description);
                reply.deinit(self.gpa);
                failure = statusToError(status);
                action = statusAction(status);
                break :attempt_block;
            }

            const elapsed_ms = elapsedMillis(start, self.io);
            switch (retry.decideRetry(self.retry_options, action, attempt, elapsed_ms)) {
                .retry => {
                    const delay = retry.backoffDelayMs(
                        self.retry_options,
                        attempt,
                        jitterByte(self.io),
                    );
                    attempt += 1;
                    self.io.sleep(.fromMilliseconds(@intCast(delay)), .awake) catch |err| return err;
                },
                else => return failure,
            }
        }
    }
};

/// Append the status text to a diagnostic, in the shape of the CBS layer:
/// `status-code: {code}`, plus `; status-description: {text}` when the
/// reply carries one.
fn noteStatus(gpa: Allocator, diag: ?*errors.Diagnostic, status: i64, description: ?[]const u8) void {
    const d = diag orelse return;
    var suffix: ?[]const u8 = null;
    if (description) |text| {
        suffix = std.fmt.allocPrint(gpa, "; status-description: {s}", .{text}) catch null;
    }
    defer if (suffix) |text| gpa.free(text);
    const text = std.fmt.allocPrint(
        gpa,
        "status-code: {d}{s}",
        .{ status, suffix orelse "" },
    ) catch return;
    defer gpa.free(text);
    d.description.clearRetainingCapacity();
    d.description.appendSlice(gpa, text) catch {};
}

/// Append a fixed text to a diagnostic.
fn noteDescription(gpa: Allocator, diag: ?*errors.Diagnostic, text: []const u8) void {
    const d = diag orelse return;
    d.description.clearRetainingCapacity();
    d.description.appendSlice(gpa, text) catch {};
}

/// The milliseconds elapsed since `start`, on the boot clock.
fn elapsedMillis(start: Io.Timestamp, io: Io) u64 {
    const now = Io.Timestamp.now(io, .boot);
    const elapsed = now.nanoseconds - start.nanoseconds;
    if (elapsed <= 0) return 0;
    return @intCast(@divTrunc(elapsed, std.time.ns_per_ms));
}

/// The jitter of one backoff delay, in milliseconds, derived from the boot
/// clock. The value stays in 0..255, the byte the retry policy injects.
fn jitterByte(io: Io) u8 {
    const ns = Io.Timestamp.now(io, .boot).toNanoseconds();
    return @intCast(@mod(ns, 256));
}

// -------------------------------------------------------------------------
// The tests
// -------------------------------------------------------------------------

const testing = std.testing;

const test_hub = "test-hub";
const test_fqdn = "example.servicebus.windows.net";
const test_audience = "amqps://example.servicebus.windows.net/test-hub";
const test_token = "SharedAccessSignature sr=test&sig=abc&se=9999999999";

/// A credential that hands back one fixed token and owns a copy of the
/// audience of the last request.
const FixedCredential = struct {
    gpa: Allocator,
    token_value: []const u8,
    get_count: usize = 0,
    last_audience: ?[]const u8 = null,

    fn credential(self: *FixedCredential) Credential {
        return .{
            .ptr = self,
            .vtable = &.{
                .get_token = getTokenImpl,
                .deinit = deinitImpl,
            },
        };
    }

    fn getTokenImpl(ptr: *anyopaque, audience: []const u8, gpa: Allocator) anyerror!Token {
        const self: *FixedCredential = @ptrCast(@alignCast(ptr));
        self.get_count += 1;
        if (self.last_audience) |old| self.gpa.free(old);
        self.last_audience = try self.gpa.dupe(u8, audience);
        return .{
            .value = try gpa.dupe(u8, self.token_value),
            .expires_at = 9_999_999_999,
            .kind = .sas,
        };
    }

    fn deinitImpl(ptr: *anyopaque) void {
        _ = ptr;
    }
};

/// One scripted round trip of the fake transport. A `fail` step models a
/// wire-level failure: it drops the fake link, and the next call reopens
/// it, the lifecycle contract of the production transport.
const Step = struct {
    fail: bool = false,
    status_code: ?i64 = 200,
    description: ?[]const u8 = null,
    attributes: ?[]const MapEntry = null,
};

/// A transport fake that answers with a script and records the requests.
/// The fake emulates the link lifecycle of `RpcTransport`: the first call
/// opens the link, a failed call closes it, and the next call reopens it.
const FakeTransport = struct {
    steps: []const Step,
    step_index: usize = 0,
    requests: usize = 0,
    opens: usize = 0,
    closes: usize = 0,
    link_open: bool = false,
    /// The application properties of the requests, deep-copied so that the
    /// fixture can free them and the test can read them.
    captured_props: std.ArrayListUnmanaged(MapEntry) = .empty,

    fn transport(self: *FakeTransport) Transport {
        return .{
            .ptr = self,
            .vtable = &.{
                .call = callImpl,
                .deinit = deinitImpl,
            },
        };
    }

    fn callImpl(ptr: *anyopaque, request: Message, gpa: Allocator) CallError!Reply {
        const self: *FakeTransport = @ptrCast(@alignCast(ptr));
        self.requests += 1;

        if (request.application_properties) |props| {
            for (props) |entry| {
                try self.captured_props.append(gpa, .{
                    .key = try copyValue(gpa, entry.key),
                    .value = try copyValue(gpa, entry.value),
                });
            }
        }

        if (self.step_index >= self.steps.len) @panic("the fake transport ran out of script");
        const step = self.steps[self.step_index];
        self.step_index += 1;

        if (!self.link_open) {
            self.link_open = true;
            self.opens += 1;
        }

        if (step.fail) {
            // The wire-level failure drops the link after the open, the
            // lifecycle contract of the production transport: it opens the
            // pair first and closes it on any call error.
            self.link_open = false;
            self.closes += 1;
            return error.RequestTimeout;
        }

        var reply: Reply = .{
            .status_code = step.status_code,
            .status_description = if (step.description) |text|
                try gpa.dupe(u8, text)
            else
                null,
        };
        if (step.attributes) |attrs| reply.attributes = try copyMap(gpa, attrs);
        return reply;
    }

    fn deinitImpl(ptr: *anyopaque) void {
        // The test fixture owns the fake and frees the captured properties;
        // the transport object has nothing else to release.
        _ = ptr;
    }

    fn freeCaptured(self: *FakeTransport, gpa: Allocator) void {
        for (self.captured_props.items) |entry| {
            entry.key.deinit(gpa);
            entry.value.deinit(gpa);
        }
        self.captured_props.deinit(gpa);
    }
};

/// The hub attribute map of the scripted replies: a scripted response for
/// the hub case. The strings and the array are static; the fake transport
/// deep-copies them into the test allocator.
const hub_attributes = [_]MapEntry{
    .{ .key = .{ .string = "name" }, .value = .{ .string = test_hub } },
    .{ .key = .{ .string = "created_at" }, .value = .{ .timestamp = 1_700_000_000_000 } },
    .{ .key = .{ .string = "partition_ids" }, .value = .{ .array = .{
        .element = .str32,
        .items = &.{ .{ .string = "0" }, .{ .string = "1" }, .{ .string = "2" }, .{ .string = "3" } },
    } } },
    .{ .key = .{ .string = "georeplication_factor" }, .value = .{ .ulong = 2 } },
};

/// The scripted response of the partition case.
const partition_attributes = [_]MapEntry{
    .{ .key = .{ .string = "name" }, .value = .{ .string = test_hub } },
    .{ .key = .{ .string = "partition" }, .value = .{ .string = "0" } },
    .{ .key = .{ .string = "is_partition_empty" }, .value = .{ .boolean = false } },
    .{ .key = .{ .string = "begin_sequence_number" }, .value = .{ .long = -1 } },
    .{ .key = .{ .string = "last_enqueued_sequence_number" }, .value = .{ .long = 41 } },
    .{ .key = .{ .string = "last_enqueued_offset" }, .value = .{ .string = "42" } },
    .{ .key = .{ .string = "last_enqueued_time_utc" }, .value = .{ .timestamp = 1_700_000_123_000 } },
};

/// The parts of a client test that most cases build: a credential, a fake
/// transport over a script, and a client over the fake.
const Fixture = struct {
    gpa: Allocator,
    io: Io,
    cred: FixedCredential,
    transport: FakeTransport,
    client: *ManagementClient,
    retry_options: retry.RetryOptions = .{ .max_retries = 3, .initial_delay_ms = 1 },

    fn start(self: *Fixture, gpa: Allocator, io: Io, steps: []const Step) !void {
        self.gpa = gpa;
        self.io = io;
        self.cred = .{ .gpa = gpa, .token_value = test_token };
        self.transport = .{ .steps = steps };
        // The fixture starts as undefined, which skips the field default,
        // so the retry options get an explicit assignment here. The delay
        // stays at one millisecond so a retried test runs fast.
        self.retry_options = .{ .max_retries = 3, .initial_delay_ms = 1 };
        const client = try ManagementClient.init(
            gpa,
            io,
            self.transport.transport(),
            self.cred.credential(),
            test_fqdn,
            test_hub,
        );
        client.retry_options = self.retry_options;
        self.client = client;
    }

    fn deinit(self: *Fixture) void {
        self.client.deinit();
        if (self.cred.last_audience) |audience| self.gpa.free(audience);
        self.transport.freeCaptured(self.gpa);
    }
};

/// Find a captured request property by key.
fn capturedValue(fixture: *const Fixture, key: []const u8) ?Value {
    for (fixture.transport.captured_props.items) |entry| {
        if (entry.key == .string and std.mem.eql(u8, entry.key.string, key)) {
            return entry.value;
        }
    }
    return null;
}

// -------------------------------------------------------------------------
// The pure functions
// -------------------------------------------------------------------------

test "the status mapping names the precise codes and buckets the rest" {
    try testing.expectEqual(error.Unauthorized, statusToError(401));
    try testing.expectEqual(error.Unauthorized, statusToError(403));
    try testing.expectEqual(error.ResourceNotFound, statusToError(404));
    try testing.expectEqual(error.ServiceTimeout, statusToError(408));
    try testing.expectEqual(error.ServiceBusy, statusToError(429));
    // A bogus partition id answers 400: the error set carries the generic
    // failure, and the diagnostic carries the status text.
    try testing.expectEqual(error.GeneralError, statusToError(400));
    try testing.expectEqual(error.GeneralError, statusToError(500));
    // A code outside the u16 range is terminal.
    try testing.expectEqual(errors.RecoveryAction.terminal, statusAction(-1));
    try testing.expectEqual(errors.RecoveryAction.terminal, statusAction(70_000));
}

test "the hub parser reads the scripted map and the geo replication factor" {
    const gpa = testing.allocator;

    var props = try parseEventHubProperties(gpa, &hub_attributes, null);
    defer props.deinit(gpa);
    try testing.expectEqualStrings(test_hub, props.name);
    try testing.expectEqual(@as(i64, 1_700_000_000_000), props.created_at);
    try testing.expectEqual(@as(usize, 4), props.partition_ids.len);
    try testing.expectEqualStrings("0", props.partition_ids[0]);
    try testing.expectEqualStrings("3", props.partition_ids[3]);
    // The factor 2 means geo-replication is on.
    try testing.expect(props.geo_replication_enabled);
}

test "the geo replication factor boundary sets the flag above one only" {
    const gpa = testing.allocator;

    // The factor of the scripted map is the boundary case. Drop it from the
    // map, set it to one, and read the flag both ways through the parser.
    // Each parse gets its own variable: two defers on one variable would
    // free the last value twice.
    const no_factor = [_]MapEntry{ hub_attributes[0], hub_attributes[1], hub_attributes[2] };
    var no_props = try parseEventHubProperties(gpa, &no_factor, null);
    defer no_props.deinit(gpa);
    try testing.expect(!no_props.geo_replication_enabled);

    const single = [_]MapEntry{
        hub_attributes[0],
        hub_attributes[1],
        hub_attributes[2],
        .{ .key = .{ .string = "georeplication_factor" }, .value = .{ .ulong = 1 } },
    };
    var single_props = try parseEventHubProperties(gpa, &single, null);
    defer single_props.deinit(gpa);
    try testing.expect(!single_props.geo_replication_enabled);

    const twin = [_]MapEntry{
        hub_attributes[0],
        hub_attributes[1],
        hub_attributes[2],
        .{ .key = .{ .string = "georeplication_factor" }, .value = .{ .ulong = 2 } },
    };
    var twin_props = try parseEventHubProperties(gpa, &twin, null);
    defer twin_props.deinit(gpa);
    try testing.expect(twin_props.geo_replication_enabled);
}

test "the partition parser reads the scripted map" {
    const gpa = testing.allocator;

    var props = try parsePartitionProperties(gpa, &partition_attributes, null);
    defer props.deinit(gpa);
    try testing.expectEqualStrings(test_hub, props.event_hub_name);
    try testing.expectEqualStrings("0", props.id);
    try testing.expect(!props.is_empty);
    try testing.expectEqual(@as(i64, -1), props.begin_sequence_number);
    try testing.expectEqual(@as(i64, 41), props.last_enqueued_sequence_number);
    try testing.expectEqualStrings("42", props.last_enqueued_offset);
    try testing.expectEqual(@as(i64, 1_700_000_123_000), props.last_enqueued_time);
}

test "a malformed reply fails terminally and the diagnostic names the key" {
    const gpa = testing.allocator;

    var diag = errors.Diagnostic.init(gpa);
    defer diag.deinit();

    // The partition map without the offset key.
    try testing.expectError(
        error.GeneralError,
        parsePartitionProperties(gpa, partition_attributes[0..5], &diag),
    );
    try testing.expect(std.mem.indexOf(u8, diag.description.items, "last_enqueued_offset") != null);

    // The hub map with a string where the partition ids belong.
    const bad = [_]MapEntry{
        .{ .key = .{ .string = "name" }, .value = .{ .string = test_hub } },
        .{ .key = .{ .string = "created_at" }, .value = .{ .timestamp = 1 } },
        .{ .key = .{ .string = "partition_ids" }, .value = .{ .string = "0" } },
    };
    try testing.expectError(error.GeneralError, parseEventHubProperties(gpa, &bad, null));
}

// -------------------------------------------------------------------------
// The request shape
// -------------------------------------------------------------------------

test "the read request matches the golden bytes" {
    const gpa = testing.allocator;

    // The hub request, built from fixed inputs.
    var hub_request = try buildReadRequest(gpa, eventhub_entity_type, test_hub, null, test_token);
    defer hub_request.deinit();

    // The golden message, built independently from the literal wire shape:
    // operation, type, name, and security token as application properties,
    // and no body.
    const hub_expected = Message{
        .application_properties = &.{
            .{ .key = .{ .string = "operation" }, .value = .{ .string = "READ" } },
            .{ .key = .{ .string = "type" }, .value = .{ .string = "com.microsoft:eventhub" } },
            .{ .key = .{ .string = "name" }, .value = .{ .string = test_hub } },
            .{ .key = .{ .string = "security_token" }, .value = .{ .string = test_token } },
        },
    };

    var sink_a: std.Io.Writer.Allocating = .init(gpa);
    defer sink_a.deinit();
    try hub_request.message.encode(&sink_a.writer);

    var sink_b: std.Io.Writer.Allocating = .init(gpa);
    defer sink_b.deinit();
    try hub_expected.encode(&sink_b.writer);

    try testing.expectEqualSlices(u8, sink_b.written(), sink_a.written());

    // The partition request adds the partition id between the name and the
    // token, and swaps the type string.
    var part_request = try buildReadRequest(
        gpa,
        partition_entity_type,
        test_hub,
        "0",
        test_token,
    );
    defer part_request.deinit();
    const props = part_request.message.application_properties.?;
    try testing.expectEqualStrings("type", props[1].key.string);
    try testing.expectEqualStrings("com.microsoft:partition", props[1].value.string);
    try testing.expectEqualStrings("partition", props[3].key.string);
    try testing.expectEqualStrings("0", props[3].value.string);
    try testing.expectEqualStrings("security_token", props[4].key.string);
}

// -------------------------------------------------------------------------
// The operations over the fake transport
// -------------------------------------------------------------------------

test "getEventHubProperties parses the scripted map response" {
    const gpa = testing.allocator;
    const io = testing.io;
    const script = [_]Step{
        .{ .attributes = &hub_attributes },
    };
    var fixture: Fixture = undefined;
    try fixture.start(gpa, io, &script);
    defer fixture.deinit();

    var props = try fixture.client.getEventHubProperties(null);
    defer props.deinit(gpa);

    try testing.expectEqualStrings(test_hub, props.name);
    try testing.expectEqual(@as(usize, 4), props.partition_ids.len);
    try testing.expect(props.geo_replication_enabled);
    try testing.expectEqual(@as(usize, 1), fixture.transport.requests);

    // The request carried the READ shape and a fresh token.
    try testing.expectEqualStrings("READ", (capturedValue(&fixture, "operation").?.string));
    try testing.expectEqualStrings(
        "com.microsoft:eventhub",
        (capturedValue(&fixture, "type").?.string),
    );
    try testing.expectEqualStrings(test_hub, (capturedValue(&fixture, "name").?.string));
    try testing.expectEqualStrings(test_token, (capturedValue(&fixture, "security_token").?.string));
    // The hub case carries no partition key.
    try testing.expect(capturedValue(&fixture, "partition") == null);
    try testing.expectEqual(@as(usize, 1), fixture.cred.get_count);
}

// Regression: a bare hub name audience draws status-code 401 with the
// description `InvalidAudience` from the real service, which is what every
// live management read hit before the connection resource landed.
test "the management token signs for the connection resource and not for the bare hub" {
    const gpa = testing.allocator;
    const io = testing.io;
    const script = [_]Step{
        .{ .attributes = &hub_attributes },
    };

    var cred: FixedCredential = .{ .gpa = gpa, .token_value = test_token };
    defer if (cred.last_audience) |audience| gpa.free(audience);

    var transport: FakeTransport = .{ .steps = &script };
    defer transport.freeCaptured(gpa);

    const client = try ManagementClient.init(
        gpa,
        io,
        transport.transport(),
        cred.credential(),
        test_fqdn,
        test_hub,
    );
    defer client.deinit();

    var props = try client.getEventHubProperties(null);
    defer props.deinit(gpa);

    try testing.expectEqualStrings(test_audience, cred.last_audience.?);
}

test "getPartitionProperties parses the scripted map response" {
    const gpa = testing.allocator;
    const io = testing.io;
    const script = [_]Step{
        .{ .attributes = &partition_attributes },
    };
    var fixture: Fixture = undefined;
    try fixture.start(gpa, io, &script);
    defer fixture.deinit();

    var props = try fixture.client.getPartitionProperties("0", null);
    defer props.deinit(gpa);

    try testing.expectEqualStrings(test_hub, props.event_hub_name);
    try testing.expectEqualStrings("0", props.id);
    try testing.expectEqual(@as(i64, 41), props.last_enqueued_sequence_number);
    try testing.expectEqualStrings("42", props.last_enqueued_offset);
    try testing.expectEqual(@as(usize, 1), fixture.transport.requests);

    try testing.expectEqualStrings("READ", (capturedValue(&fixture, "operation").?.string));
    try testing.expectEqualStrings(
        "com.microsoft:partition",
        (capturedValue(&fixture, "type").?.string),
    );
    try testing.expectEqualStrings("0", (capturedValue(&fixture, "partition").?.string));
}

test "a transient status retries and then succeeds" {
    const gpa = testing.allocator;
    const io = testing.io;
    // The service answers 503 once, then the read lands.
    const script = [_]Step{
        .{ .status_code = 503, .description = "the service is busy" },
        .{ .attributes = &hub_attributes },
    };
    var fixture: Fixture = undefined;
    try fixture.start(gpa, io, &script);
    defer fixture.deinit();

    var props = try fixture.client.getEventHubProperties(null);
    defer props.deinit(gpa);
    try testing.expectEqualStrings(test_hub, props.name);
    try testing.expectEqual(@as(usize, 2), fixture.transport.requests);
}

test "a wire failure retries on a recreated link and then succeeds" {
    const gpa = testing.allocator;
    const io = testing.io;
    // The first attempt fails at the wire level, the fake drops the link,
    // and the second attempt reopens it. The link lifecycle is the fold of
    // the parity epic: recreate the rpc link on transient failure.
    const script = [_]Step{
        .{ .fail = true },
        .{ .attributes = &partition_attributes },
    };
    var fixture: Fixture = undefined;
    try fixture.start(gpa, io, &script);
    defer fixture.deinit();

    var props = try fixture.client.getPartitionProperties("0", null);
    defer props.deinit(gpa);
    try testing.expectEqualStrings("0", props.id);
    try testing.expectEqual(@as(usize, 2), fixture.transport.requests);
    // Two opens and one close: the failed attempt dropped the link that the
    // first open attached, and the retry opened a fresh pair.
    try testing.expectEqual(@as(usize, 2), fixture.transport.opens);
    try testing.expectEqual(@as(usize, 1), fixture.transport.closes);
}

test "a bogus partition id fails terminally with the status-code text" {
    const gpa = testing.allocator;
    const io = testing.io;
    // The live shape of the Rust reference test: a bogus partition id
    // answers status-code 400, and 400 is terminal in the retry table.
    const script = [_]Step{
        .{ .status_code = 400, .description = "the partition does not exist" },
    };
    var fixture: Fixture = undefined;
    try fixture.start(gpa, io, &script);
    defer fixture.deinit();

    var diag = errors.Diagnostic.init(gpa);
    defer diag.deinit();

    try testing.expectError(
        error.GeneralError,
        fixture.client.getPartitionProperties("bogus", &diag),
    );

    // One attempt only: 400 is terminal, so the loop never retried.
    try testing.expectEqual(@as(usize, 1), fixture.transport.requests);
    // The diagnostic carries the status text and never a token.
    try testing.expect(std.mem.indexOf(u8, diag.description.items, "status-code: 400") != null);
    try testing.expect(
        std.mem.indexOf(u8, diag.description.items, "the partition does not exist") != null,
    );
    try testing.expect(std.mem.indexOf(u8, diag.description.items, test_token) == null);
}

test "a reply with no status code is a transient communication problem" {
    const gpa = testing.allocator;
    const io = testing.io;
    // Every scripted step answers null status; the loop stops on the
    // exhausted retry count and surfaces the mapped error.
    const script = [_]Step{
        .{ .status_code = null },
        .{ .status_code = null },
        .{ .status_code = null },
        .{ .status_code = null },
    };
    var fixture: Fixture = undefined;
    try fixture.start(gpa, io, &script);
    defer fixture.deinit();

    try testing.expectError(
        error.ServiceCommunicationProblem,
        fixture.client.getEventHubProperties(null),
    );
    // The initial attempt plus the three retries of the fixture options.
    try testing.expectEqual(@as(usize, 4), fixture.transport.requests);
}

test "a retryable failure past the retry budget surfaces the last error" {
    const gpa = testing.allocator;
    const io = testing.io;
    // Every step answers 500, and the fixture allows three retries.
    const script = [_]Step{
        .{ .status_code = 500 },
        .{ .status_code = 500 },
        .{ .status_code = 500 },
        .{ .status_code = 500 },
    };
    var fixture: Fixture = undefined;
    try fixture.start(gpa, io, &script);
    defer fixture.deinit();

    var diag = errors.Diagnostic.init(gpa);
    defer diag.deinit();

    try testing.expectError(
        error.GeneralError,
        fixture.client.getEventHubProperties(&diag),
    );
    try testing.expectEqual(@as(usize, 4), fixture.transport.requests);
    try testing.expect(std.mem.indexOf(u8, diag.description.items, "status-code: 500") != null);
}
