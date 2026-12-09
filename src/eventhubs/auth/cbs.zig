//! Claims-based security (CBS) authorization and token refresh.
//!
//! Event Hubs does not authenticate over SASL. The SASL layer carries
//! ANONYMOUS only, and the real authorization happens over the `$cbs` node:
//! the client puts a bearer token for an audience on that node, and the
//! service arms the audience for the links that name it. Every producer
//! link, receiver link, and management link needs an authorized audience
//! before it attaches, so this layer gates the whole SDK.
//!
//! # The put-token request
//!
//! One request carries one token. The application properties name the
//! operation and the token: `operation = "put-token"`, `type` is
//! `servicebus.windows.net:sastoken` for a SAS token or `jwt` for an Entra
//! ID token (the kind comes from `Token.kind`), `name` is the audience, and
//! `expiration` is the token expiry as an AMQP timestamp in milliseconds
//! after the epoch. The body is an amqp-value string that holds the token.
//!
//! A reply with a `status-code` in the 2xx range is a success. Any other
//! status code fails the call: `statusToError` maps the code through the
//! error model of `src/eventhubs/errors.zig`, and the `status-description`
//! text travels in the `Diagnostic` out parameter. A reply with no
//! `status-code` at all is a malformed answer and maps to
//! `error.ServiceCommunicationProblem`.
//!
//! # The locks
//!
//! Two locks guard two things, and no path holds both at the same time.
//!
//! 1. `put_mutex` serializes the full put-token round trip per connection
//!    (owner decision D8 of epic #40): one `$cbs` link per connection, and
//!    a concurrent second put-token would make the service answer
//!    `NotAllowed`, which is not retryable. `authorize` and the refresh
//!    pass both run their round trip under this lock.
//! 2. `registry_mutex` guards the registry of authorized audiences and the
//!    generation counter.
//!
//! A credential `getToken` call runs under `registry_mutex` in the refresh
//! pass, so a credential must not call back into the client.
//!
//! # The refresh manager
//!
//! `authorize` registers the audience and starts one refresh task per
//! connection. The task wakes at `expires_at` minus the refresh bias of
//! six minutes, plus or minus five seconds of jitter (owner decision D7 of
//! epic #40, which adopts the Rust reference constants), fetches a fresh
//! token from the credential, and puts it. A pass has three outcomes, the
//! `RefreshPass` model: `completed` when the fresh tokens landed,
//! `discarded` when a result reached a registry entry that a concurrent
//! `authorize` or `deauthorize` had already replaced (the generation guard,
//! the stale-token discard of upstream issue #4454), and `stop` when no
//! refreshable audience is left and the task ends. A failed or discarded
//! pass waits at least `refresh_backoff_seconds` before the next pass, so
//! a broken credential never busy-spins.
//!
//! A pre-formed SAS token is non-refreshable: the credential hands the same
//! token, with the same expiry, back on every call. The pass detects the
//! non-advancing expiry, marks the entry non-refreshable, and stops. The
//! service then drops the links at the token expiry, and the caller must
//! supply a new token (r-core F17).
//!
//! # Token secrecy
//!
//! A token value is a secret. This module never logs one, never copies one
//! into a `Diagnostic`, and never stores one in the registry: the registry
//! holds the expiry and the credential, and a refresh fetches a fresh value
//! from the credential when it needs one.

const std = @import("std");
const amqp = @import("amqp");
const errors = @import("../errors.zig");
const credential_mod = @import("credential.zig");

const Allocator = std.mem.Allocator;
const Io = std.Io;
const MapEntry = amqp.MapEntry;
const Message = amqp.Message;
const Value = amqp.Value;
const Credential = credential_mod.Credential;
const Token = credential_mod.Token;
const TokenKind = credential_mod.TokenKind;

// -------------------------------------------------------------------------
// The wire names and the refresh constants
// -------------------------------------------------------------------------

/// The address of the CBS node. The design contract puts the node name in
/// this file, not in the `amqp` module.
pub const cbs_node = "$cbs";

/// The `operation` application property of a put-token request.
pub const put_token_operation = "put-token";

/// The `type` application property that carries a SAS token.
pub const sastoken_type = "servicebus.windows.net:sastoken";

/// The `type` application property that carries an Entra ID token.
pub const jwt_type = "jwt";

const operation_key = "operation";
const type_key = "type";
const name_key = "name";
const expiration_key = "expiration";
const status_code_key = "status-code";
const status_description_key = "status-description";

/// The refresh manager wakes this many seconds before the token expires
/// (owner decision D7 of epic #40, the Rust reference value).
pub const refresh_bias_seconds: i64 = 6 * 60;

/// The jitter window of the wake time, in seconds. The task adds a value
/// from `-refresh_jitter_seconds` to `+refresh_jitter_seconds` to the bias,
/// so connected clients do not refresh in lockstep.
pub const refresh_jitter_seconds: i64 = 5;

/// The floor, in seconds, of the wait after a failed or discarded refresh
/// pass (owner decision D7 of epic #40). A broken credential retries on
/// this floor and never busy-spins.
pub const refresh_backoff_seconds: i64 = 30;

/// Map a token kind to the CBS `type` application property.
pub fn tokenTypeString(kind: TokenKind) []const u8 {
    return switch (kind) {
        .sas => sastoken_type,
        .jwt => jwt_type,
    };
}

// -------------------------------------------------------------------------
// The refresh interval math (pure)
// -------------------------------------------------------------------------

/// Seconds from `now` until the scheduled refresh of a token that expires
/// at `expires_at`. The wake time is `expires_at - refresh_bias_seconds +
/// jitter_seconds`, and a wake time in the past yields zero.
/// `jitter_seconds` must stay inside `[-refresh_jitter_seconds,
/// refresh_jitter_seconds]`.
pub fn refreshDelaySeconds(expires_at: i64, now: i64, jitter_seconds: i64) i64 {
    const target = expires_at - refresh_bias_seconds + jitter_seconds;
    return if (target > now) target - now else 0;
}

/// Seconds to wait before the next refresh attempt after a failed or
/// discarded pass: the scheduled delay, but never less than
/// `refresh_backoff_seconds`.
pub fn retryDelaySeconds(expires_at: i64, now: i64, jitter_seconds: i64) i64 {
    return @max(refreshDelaySeconds(expires_at, now, jitter_seconds), refresh_backoff_seconds);
}

/// True when the scheduled refresh time of a token has arrived. The due
/// check carries no jitter; the jitter shifts the wake time of the task.
pub fn refreshDue(expires_at: i64, now: i64) bool {
    return now + refresh_bias_seconds >= expires_at;
}

// -------------------------------------------------------------------------
// The status mapping
// -------------------------------------------------------------------------

/// Map a CBS `status-code` to the SDK error set. The .NET reference fails
/// every non-2xx answer as an authorization failure; this table keeps the
/// codes that the merged error model of `src/eventhubs/errors.zig` can name
/// precisely, and every other code lands in `GeneralError`.
pub fn statusToError(status: i64) errors.EventHubsError {
    return switch (status) {
        401, 403 => error.Unauthorized,
        404 => error.ResourceNotFound,
        408 => error.ServiceTimeout,
        429 => error.ServiceBusy,
        else => error.GeneralError,
    };
}

// -------------------------------------------------------------------------
// The transport seam
// -------------------------------------------------------------------------

/// The errors of one put-token round trip over the wire: opening or
/// attaching the `$cbs` link, sending the request, waiting for the reply,
/// and the allocations of the request and the reply copy.
pub const PutError = amqp.rpc.OpenError || amqp.rpc.RequestError || Allocator.Error;

/// The outcome of one put-token round trip, as the CBS layer reads it.
///
/// The transport decodes the reply down to these two fields. The
/// `status_description` text is owned by the callee: the transport copies
/// it from the allocator that the client passes, and the client frees it.
pub const Reply = struct {
    /// The `status-code` application property of the reply, or null when
    /// the reply carries none.
    status_code: ?i64 = null,
    /// The `status-description` application property, copied into the
    /// allocator that the client passes. Null when the reply carries none.
    status_description: ?[]const u8 = null,
};

/// The seam that carries one put-token request to the `$cbs` node and the
/// reply back. The production implementation is `RpcTransport`; the tests
/// of this file drive the client against a fake.
pub const Transport = struct {
    ptr: *anyopaque,
    vtable: *const VTable,

    /// The function table of the CBS transport seam.
    pub const VTable = struct {
        /// Send one put-token request and return the decoded reply. The
        /// request borrows the audience and the token slices for the
        /// duration of the call only.
        put: *const fn (ptr: *anyopaque, request: Message, gpa: Allocator) PutError!Reply,
        /// Free the transport object.
        deinit: *const fn (ptr: *anyopaque) void,
    };

    /// Send one put-token request and return the decoded reply.
    pub fn put(self: Transport, request: Message, gpa: Allocator) PutError!Reply {
        return self.vtable.put(self.ptr, request, gpa);
    }

    /// Free the transport object. After this call the transport is dead.
    pub fn deinit(self: Transport) void {
        self.vtable.deinit(self.ptr);
    }
};

/// The request timeout of one put-token round trip. Sixty seconds matches
/// the default try timeout of the retry policy of design.md step 14.
pub const default_request_timeout: Io.Timeout = .{
    .duration = .{ .raw = .fromSeconds(60), .clock = .awake },
};

/// The production transport: one `amqp.RpcLink` pair on the `$cbs` node,
/// opened on the first put.
///
/// The link opens lazily, and only `CbsClient` drives the transport, and it
/// drives it under `put_mutex`, so the lazy open needs no lock of its own.
///
/// # The order of the calls
///
/// Free the `CbsClient` before the `Session` ends: the rpc link pair must
/// deinit before `Session.deinit`, the rule every link follows.
pub const RpcTransport = struct {
    session: *amqp.session.Session,
    gpa: Allocator,
    link: ?*amqp.rpc.RpcLink = null,
    timeout: Io.Timeout = default_request_timeout,

    const Self = @This();

    /// Build the transport. The call opens no link; the first put does.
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
                .put = putImpl,
                .deinit = deinitImpl,
            },
        };
    }

    fn putImpl(ptr: *anyopaque, request: Message, gpa: Allocator) PutError!Reply {
        const self: *Self = @ptrCast(@alignCast(ptr));
        if (self.link == null) {
            self.link = try amqp.rpc.RpcLink.open(self.session, .{
                .link = .{ .address = cbs_node },
            });
        }
        const delivery = try self.link.?.request(request, self.timeout);
        defer delivery.deinit();
        return parseReply(gpa, delivery.message.application_properties);
    }

    fn deinitImpl(ptr: *anyopaque) void {
        const self: *Self = @ptrCast(@alignCast(ptr));
        self.deinit();
    }
};

/// Read the `status-code` and `status-description` application properties
/// of a reply. A key matches as a string or a symbol. A `status-code` of a
/// type this function does not read stays null, which the client treats as
/// a malformed reply.
fn parseReply(gpa: Allocator, properties: ?[]const MapEntry) PutError!Reply {
    var reply: Reply = .{};
    const entries = properties orelse return reply;
    for (entries) |entry| {
        const key = switch (entry.key) {
            .string, .symbol => |text| text,
            else => continue,
        };
        if (std.mem.eql(u8, key, status_code_key)) {
            reply.status_code = switch (entry.value) {
                .byte => |v| v,
                .ushort => |v| v,
                .uint => |v| v,
                .int => |v| v,
                .long => |v| v,
                else => null,
            };
        } else if (std.mem.eql(u8, key, status_description_key)) {
            if (entry.value == .string) {
                reply.status_description = try gpa.dupe(u8, entry.value.string);
            }
        }
    }
    return reply;
}

// -------------------------------------------------------------------------
// The put-token request builder
// -------------------------------------------------------------------------

/// The reasons the request builder can fail: the allocation of the property
/// map, and an expiry that does not fit the millisecond timestamp.
pub const BuildRequestError = Allocator.Error || error{Overflow};

/// One built put-token request. The message borrows the audience and the
/// token slices: the caller must keep both alive until the transport has
/// sent the request. Free the map with `deinit`.
pub const PutTokenRequest = struct {
    gpa: Allocator,
    message: Message,

    /// Free the property map. The message borrows every other slice from
    /// the caller, so the call frees nothing else.
    pub fn deinit(self: PutTokenRequest) void {
        if (self.message.application_properties) |map| self.gpa.free(map);
    }
};

/// Build one put-token request. The application properties carry
/// `operation = "put-token"`, the `type` of the token kind, `name =
/// audience`, and `expiration`, the expiry as milliseconds after the epoch.
/// The body is an amqp-value string that holds `token_value`.
pub fn buildPutTokenRequest(
    gpa: Allocator,
    audience: []const u8,
    token_value: []const u8,
    kind: TokenKind,
    expires_at: i64,
) BuildRequestError!PutTokenRequest {
    const expiration_ms = try std.math.mul(i64, expires_at, 1000);
    const map = try gpa.alloc(MapEntry, 4);
    errdefer gpa.free(map);
    map[0] = .{ .key = .{ .string = operation_key }, .value = .{ .string = put_token_operation } };
    map[1] = .{ .key = .{ .string = type_key }, .value = .{ .string = tokenTypeString(kind) } };
    map[2] = .{ .key = .{ .string = name_key }, .value = .{ .string = audience } };
    map[3] = .{ .key = .{ .string = expiration_key }, .value = .{ .timestamp = expiration_ms } };
    return .{
        .gpa = gpa,
        .message = .{
            .application_properties = map,
            .body = .{ .value = .{ .string = token_value } },
        },
    };
}

// -------------------------------------------------------------------------
// The CBS client
// -------------------------------------------------------------------------

/// The errors of one put-token call: the round trip errors, the mapped
/// status failures, and the expiry overflow.
pub const PutTokenError = PutError || errors.EventHubsError || error{Overflow};

/// One fresh token that a refresh pass fetched and is about to put.
const PendingPut = struct {
    /// A copy of the audience, because the registry entry that named it
    /// can be freed while the round trip runs.
    audience: []u8,
    token: Token,
    /// The registry generation the pass captured. A commit whose entry has
    /// moved past this generation is stale and discarded.
    generation: u64,
};

/// The outcome of one refresh pass. This is the `RefreshPass` model of
/// owner decision D7: `completed` is Completed, `discarded` is Discarded,
/// and the Stop outcome comes from the registry, because a pass stops the
/// task when it leaves no refreshable audience. A pass whose token fetch or
/// put failed reports `failed`, and the task loop waits on the backoff
/// floor instead of the schedule.
const PassResult = enum { completed, discarded, failed };

/// The CBS authorization client of one connection.
///
/// `authorize` puts a token for an audience on the `$cbs` node and
/// registers the audience for refresh; link creation calls it before the
/// attach, and link close calls `deauthorize`. One refresh task per
/// connection keeps the registered tokens fresh until `deauthorize` or
/// `deinit` ends them.
///
/// The client takes ownership of every `Credential` that `authorize`
/// accepts: replacement, `deauthorize`, and `deinit` free it through the
/// credential vtable. The caller must keep the credential alive until
/// `authorize` returns.
pub const CbsClient = struct {
    gpa: Allocator,
    io: Io,
    transport: Transport,

    /// The lock that serializes the full put-token round trip per
    /// connection (owner decision D8 of epic #40).
    put_mutex: Io.Mutex = .init,
    /// The lock that guards `entries` and `generation`. No path holds both
    /// locks at the same time, so no lock cycle exists.
    registry_mutex: Io.Mutex = .init,

    /// The registry of the authorized audiences, keyed by the audience copy
    /// that each entry owns.
    entries: std.StringHashMap(*Entry),

    /// Bumped on every registry mutation. A refresh pass that captured an
    /// earlier generation finds its result stale and discards it, so a
    /// slow pass can never overwrite a newer `authorize` (the generation
    /// guard of upstream issue #4454).
    generation: u64 = 0,

    /// The group that holds the refresh task.
    refresh_group: Io.Group = .init,
    /// True while the refresh task runs or is starting.
    task_running: bool = false,
    /// Set by `deinit` before the task group is cancelled.
    stopped: bool = false,

    /// One registered audience.
    const Entry = struct {
        /// A copy of the audience, owned by the entry and used as the
        /// registry key, so the key outlives the caller's buffer.
        audience: []u8,
        /// Owned by the client: replacement, `deauthorize`, and `deinit`
        /// free it through the vtable.
        credential: Credential,
        /// The expiry of the token that is armed on the service, in
        /// seconds since the Unix epoch.
        expires_at: i64,
        /// The generation this entry was created with.
        generation: u64,
        /// False once the credential handed a token whose expiry did not
        /// advance: a pre-formed SAS token that cannot refresh. The refresh
        /// manager stops re-presenting such a token.
        refreshable: bool = true,
    };

    /// Build the client over `transport`. The call takes ownership of the
    /// transport and frees it in `deinit`.
    pub fn init(gpa: Allocator, io: Io, transport: Transport) Allocator.Error!*CbsClient {
        const self = try gpa.create(CbsClient);
        errdefer gpa.destroy(self);
        self.* = .{
            .gpa = gpa,
            .io = io,
            .transport = transport,
            .entries = .init(gpa),
        };
        return self;
    }

    /// Free the client: stop and join the refresh task, free every registry
    /// entry through the credential vtable, and free the transport.
    ///
    /// Call it before the `Session` ends, because the production transport
    /// holds an rpc link pair that must deinit before `Session.deinit`.
    pub fn deinit(self: *CbsClient) void {
        self.stopped = true;
        // Cancel requests cancellation of the refresh task and blocks until
        // the task has returned, so no task touches the registry or the
        // transport after this call.
        self.refresh_group.cancel(self.io);

        var it = self.entries.valueIterator();
        while (it.next()) |slot| self.freeEntry(slot.*);
        self.entries.deinit();
        self.transport.deinit();
        self.gpa.destroy(self);
    }

    // ---------------------------------------------------------------------
    // The authorization path
    // ---------------------------------------------------------------------

    /// Authorize `audience` with `cred`: fetch a token, put it on the `$cbs`
    /// node under `put_mutex`, and register the audience for refresh.
    ///
    /// The error set stays open because the credential interface reports
    /// open errors: a credential failure passes through unchanged.
    ///
    /// The client takes ownership of `cred`: it frees the credential when a
    /// later `authorize` for the same audience replaces the entry, when
    /// `deauthorize` removes it, and when `deinit` runs. On any failure of
    /// this call the client frees `cred`, and the registry is unchanged
    /// unless the failure came after the entry landed, which leaves the
    /// audience registered with its fresh token.
    ///
    /// A non-2xx reply fills `diag` when the caller passes one, with the
    /// `status-code` and the `status-description` text of the reply. The
    /// token value never reaches the diagnostic.
    pub fn authorize(
        self: *CbsClient,
        audience: []const u8,
        cred: Credential,
        diag: ?*errors.Diagnostic,
    ) anyerror!void {
        // The token value lives only for the round trip: the registry
        // stores the expiry, never the secret.
        // The credential moves into the entry only once the put landed, so
        // every failure path before that point frees it.
        var cred_owned = true;
        errdefer if (cred_owned) cred.deinit();

        var token = try cred.getToken(audience, self.gpa);
        defer token.deinit(self.gpa);

        try self.putToken(audience, token, diag);

        self.registry_mutex.lockUncancelable(self.io);
        defer self.registry_mutex.unlock(self.io);

        if (self.entries.fetchRemove(audience)) |old| self.freeEntry(old.value);
        const entry = try self.gpa.create(Entry);
        entry.* = .{
            .audience = try self.gpa.dupe(u8, audience),
            .credential = cred,
            .expires_at = token.expires_at,
            .generation = self.generation,
        };
        self.generation += 1;
        errdefer {
            self.gpa.free(entry.audience);
            self.gpa.destroy(entry);
        }
        // The entry owns the key, so the registry does not borrow the
        // caller's buffer.
        self.entries.put(entry.audience, entry) catch |err| return err;
        cred_owned = false;

        // Start the refresh task after the entry is visible, so the first
        // pass sees the registry it belongs to.
        if (!self.task_running and !self.stopped) {
            self.task_running = true;
            self.refresh_group.concurrent(self.io, refreshTask, .{self}) catch |err| {
                self.task_running = false;
                return err;
            };
        }
    }

    /// Remove `audience` from the registry and free its credential. A
    /// refresh pass that still holds a captured result for this audience
    /// finds the generation gone and discards it. The refresh task ends
    /// itself on its next pass when no refreshable audience is left.
    pub fn deauthorize(self: *CbsClient, audience: []const u8) void {
        self.registry_mutex.lockUncancelable(self.io);
        defer self.registry_mutex.unlock(self.io);
        if (self.entries.fetchRemove(audience)) |old| {
            self.freeEntry(old.value);
            self.generation += 1;
        }
    }

    /// Run one put-token round trip under `put_mutex` (owner decision D8).
    fn putToken(
        self: *CbsClient,
        audience: []const u8,
        token: Token,
        diag: ?*errors.Diagnostic,
    ) PutTokenError!void {
        self.put_mutex.lockUncancelable(self.io);
        defer self.put_mutex.unlock(self.io);

        var request = try buildPutTokenRequest(
            self.gpa,
            audience,
            token.value,
            token.kind,
            token.expires_at,
        );
        defer request.deinit();

        const reply = try self.transport.put(request.message, self.gpa);
        defer if (reply.status_description) |text| self.gpa.free(text);

        const status = reply.status_code orelse {
            // A reply with no status code is a malformed answer, not a
            // rejection. The diagnostic carries the shape, never a token.
            if (diag) |d| {
                d.description.clearRetainingCapacity();
                try d.description.appendSlice(
                    self.gpa,
                    "the put-token reply carried no status-code",
                );
            }
            return error.ServiceCommunicationProblem;
        };
        if (status >= 200 and status < 300) return;

        if (diag) |d| {
            var suffix: ?[]const u8 = null;
            if (reply.status_description) |description| {
                suffix = try std.fmt.allocPrint(
                    self.gpa,
                    "; status-description: {s}",
                    .{description},
                );
            }
            defer if (suffix) |text| self.gpa.free(text);
            const text = try std.fmt.allocPrint(
                self.gpa,
                "status-code: {d}{s}",
                .{ status, suffix orelse "" },
            );
            defer self.gpa.free(text);
            d.description.clearRetainingCapacity();
            try d.description.appendSlice(self.gpa, text);
        }
        return statusToError(status);
    }

    // ---------------------------------------------------------------------
    // The refresh task
    // ---------------------------------------------------------------------

    /// The refresh task of one connection. Each pass refreshes the due
    /// audiences, then waits: zero when another audience is due, the
    /// scheduled delay otherwise, and at least `refresh_backoff_seconds`
    /// after a failed or discarded pass. The task ends when the client
    /// stops it or no refreshable audience is left.
    fn refreshTask(self: *CbsClient) void {
        while (true) {
            const result = self.refreshOnce() catch PassResult.failed;

            self.registry_mutex.lockUncancelable(self.io);
            const delay = if (self.stopped) null else self.nextDelayLocked(result);
            self.registry_mutex.unlock(self.io);

            const wait = delay orelse break;
            if (self.stopped) break;
            if (wait > 0) {
                const jitter = jitterSeconds(Io.Timestamp.now(self.io, .boot).toNanoseconds());
                const sleep_s = @max(0, wait + jitter);
                self.io.sleep(.fromSeconds(sleep_s), .awake) catch break;
            }
        }
        self.registry_mutex.lockUncancelable(self.io);
        self.task_running = false;
        self.registry_mutex.unlock(self.io);
    }

    /// Run one refresh pass and report its outcome.
    ///
    /// The pass has three phases. It gathers the due entries and fetches a
    /// fresh token for each, under `registry_mutex`, which also keeps the
    /// credential alive for the fetch. A token whose expiry did not advance
    /// marks the entry non-refreshable and is dropped: a pre-formed SAS
    /// token cannot refresh. It then puts each fresh token under
    /// `put_mutex`, one round trip at a time. It finally commits the
    /// results under `registry_mutex`, behind the generation guard.
    fn refreshOnce(self: *CbsClient) PutError!PassResult {
        var pending: std.ArrayListUnmanaged(PendingPut) = .empty;
        defer {
            for (pending.items) |item| {
                item.token.deinit(self.gpa);
                self.gpa.free(item.audience);
            }
            pending.deinit(self.gpa);
        }

        var result: PassResult = .completed;

        // Phase 1: gather the due entries and fetch their fresh tokens.
        self.registry_mutex.lockUncancelable(self.io);
        const now = unixNowSeconds(self.io);
        var it = self.entries.valueIterator();
        while (it.next()) |slot| {
            const entry = slot.*;
            if (!entry.refreshable) continue;
            if (!refreshDue(entry.expires_at, now)) continue;
            const token = entry.credential.getToken(entry.audience, self.gpa) catch {
                // A broken credential fails the pass; the backoff floor of
                // the next pass keeps the retry from busy-spinning.
                result = .failed;
                continue;
            };
            if (token.expires_at <= entry.expires_at) {
                // The credential handed the same token back: a pre-formed
                // SAS token. Mark the entry non-refreshable and drop the
                // token; the service will drop the links at the expiry.
                entry.refreshable = false;
                token.deinit(self.gpa);
                continue;
            }
            const audience = try self.gpa.dupe(u8, entry.audience);
            pending.append(self.gpa, .{
                .audience = audience,
                .token = token,
                .generation = entry.generation,
            }) catch |err| {
                token.deinit(self.gpa);
                self.gpa.free(audience);
                return err;
            };
        }
        self.registry_mutex.unlock(self.io);

        // Phase 2: put each fresh token, one round trip at a time.
        var put_count: usize = 0;
        for (pending.items) |item| {
            self.putToken(item.audience, item.token, null) catch {
                result = .failed;
                break;
            };
            put_count += 1;
        }

        // Phase 3: commit the results behind the generation guard.
        if (put_count > 0) {
            self.registry_mutex.lockUncancelable(self.io);
            if (self.commitPendingLocked(pending.items[0..put_count]) == .discarded) {
                result = .discarded;
            }
            self.registry_mutex.unlock(self.io);
        }

        return result;
    }

    /// Commit the results of a put pass. The caller holds `registry_mutex`.
    /// A result whose entry moved past the captured generation is stale and
    /// discarded, so a slow pass can never overwrite a newer `authorize`
    /// (the generation guard of upstream issue #4454).
    fn commitPendingLocked(self: *CbsClient, items: []const PendingPut) PassResult {
        var result: PassResult = .completed;
        for (items) |item| {
            if (self.entries.get(item.audience)) |current| {
                if (current.generation == item.generation) {
                    current.expires_at = item.token.expires_at;
                } else {
                    result = .discarded;
                }
            } else {
                result = .discarded;
            }
        }
        return result;
    }

    /// Compute the wait before the next pass. The caller holds
    /// `registry_mutex`. Null means the task stops: no refreshable audience
    /// is left. A failed or discarded pass waits at least
    /// `refresh_backoff_seconds`.
    fn nextDelayLocked(self: *CbsClient, result: PassResult) ?i64 {
        const now = unixNowSeconds(self.io);
        var best: ?i64 = null;
        var any_refreshable = false;
        var it = self.entries.valueIterator();
        while (it.next()) |slot| {
            const entry = slot.*;
            if (!entry.refreshable) continue;
            any_refreshable = true;
            const delay = if (refreshDue(entry.expires_at, now))
                @as(i64, 0)
            else
                refreshDelaySeconds(entry.expires_at, now, 0);
            if (best == null or delay < best.?) best = delay;
        }
        if (!any_refreshable) return null;
        var delay = best.?;
        if (result == .failed or result == .discarded) {
            delay = @max(delay, refresh_backoff_seconds);
        }
        return delay;
    }

    // ---------------------------------------------------------------------
    // The registry helpers
    // ---------------------------------------------------------------------

    /// Free one registry entry, including its credential.
    fn freeEntry(self: *CbsClient, entry: *Entry) void {
        entry.credential.deinit();
        self.gpa.free(entry.audience);
        self.gpa.destroy(entry);
    }
};

/// The current Unix time in whole seconds, from the real clock of `io`.
/// This follows the pattern of the SAS credential of `sas.zig`.
fn unixNowSeconds(io: Io) i64 {
    return Io.Timestamp.now(io, .real).toSeconds();
}

/// The jitter of one wake, in seconds, derived from the boot clock. The
/// value stays inside `[-refresh_jitter_seconds, refresh_jitter_seconds]`.
fn jitterSeconds(now_ns: i96) i64 {
    const span: i96 = 2 * refresh_jitter_seconds + 1;
    return @intCast(@mod(now_ns, span) - refresh_jitter_seconds);
}

// -------------------------------------------------------------------------
// The tests
// -------------------------------------------------------------------------

const testing = std.testing;

const test_audience = "amqps://test.servicebus.windows.net/hub";
const test_token = "SharedAccessSignature sr=test&sig=abc&se=9999999999";

/// A credential that hands back one fixed token. The expiry never advances,
/// which is the shape of a pre-formed SAS token.
const FixedCredential = struct {
    token_value: []const u8,
    expires_at: i64,
    kind: TokenKind = .sas,
    deinit_count: usize = 0,
    get_count: usize = 0,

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
        _ = audience;
        const self: *FixedCredential = @ptrCast(@alignCast(ptr));
        self.get_count += 1;
        return .{
            .value = try gpa.dupe(u8, self.token_value),
            .expires_at = self.expires_at,
            .kind = self.kind,
        };
    }

    fn deinitImpl(ptr: *anyopaque) void {
        const self: *FixedCredential = @ptrCast(@alignCast(ptr));
        self.deinit_count += 1;
    }
};

/// A transport fake that answers with a fixed reply and records the requests.
const FakeTransport = struct {
    io: Io,
    status: ?i64 = 202,
    description: ?[]const u8 = null,
    /// The application properties and the body of the requests, copied
    /// shallowly. The slices point into static or test-owned buffers that
    /// outlive the client.
    captured_props: std.ArrayListUnmanaged(MapEntry) = .empty,
    /// A copy of the body string of the last request. The client frees the
    /// token value when the round trip returns, so the fake cannot hold the
    /// borrowed slice.
    captured_body: ?[]const u8 = null,
    requests: usize = 0,
    /// The serialization probe of owner decision D8: the fake counts the
    /// round trips that overlap.
    in_flight: usize = 0,
    max_in_flight: usize = 0,
    slow: bool = false,

    fn transport(self: *FakeTransport) Transport {
        return .{
            .ptr = self,
            .vtable = &.{
                .put = putImpl,
                .deinit = deinitImpl,
            },
        };
    }

    fn putImpl(ptr: *anyopaque, request: Message, gpa: Allocator) PutError!Reply {
        const self: *FakeTransport = @ptrCast(@alignCast(ptr));
        self.requests += 1;
        if (request.application_properties) |props| {
            try self.captured_props.appendSlice(gpa, props);
        }
        if (self.captured_body) |old| gpa.free(old);
        self.captured_body = switch (request.body) {
            .value => |value| switch (value) {
                .string => |text| try gpa.dupe(u8, text),
                else => null,
            },
            else => null,
        };
        self.in_flight += 1;
        self.max_in_flight = @max(self.max_in_flight, self.in_flight);
        if (self.slow) {
            // Yield, so a second concurrent caller would overlap this round
            // trip if the client did not serialize it.
            self.io.sleep(.fromMilliseconds(5), .awake) catch {};
        }
        self.in_flight -= 1;
        if (self.status) |code| {
            return .{
                .status_code = code,
                .status_description = if (self.description) |text|
                    try gpa.dupe(u8, text)
                else
                    null,
            };
        }
        return .{};
    }

    fn deinitImpl(ptr: *anyopaque) void {
        // The test fixture owns the fake and frees the captured properties;
        // the transport object has nothing else to release.
        _ = ptr;
    }
};

/// The parts of a client test that most cases build: a fake transport and a
/// client over it.
const Fixture = struct {
    gpa: Allocator,
    io: Io,
    transport: FakeTransport,
    client: *CbsClient,

    fn start(self: *Fixture, gpa: Allocator, io: Io) !void {
        self.gpa = gpa;
        self.io = io;
        self.transport = .{ .io = io };
        self.client = try CbsClient.init(gpa, io, self.transport.transport());
    }

    fn deinit(self: *Fixture) void {
        self.client.deinit();
        if (self.transport.captured_body) |body| self.gpa.free(body);
        self.transport.captured_props.deinit(self.gpa);
    }
};

// -------------------------------------------------------------------------
// The pure functions
// -------------------------------------------------------------------------

test "the token kind picks the CBS type string" {
    try testing.expectEqualStrings("servicebus.windows.net:sastoken", tokenTypeString(.sas));
    try testing.expectEqualStrings("jwt", tokenTypeString(.jwt));
}

test "the refresh interval math holds at the boundary values" {
    // The wake time is expires_at minus the six minute bias plus the jitter.
    // The bias boundary is exact: a token that expires in exactly the bias
    // is due now.
    try testing.expectEqual(@as(i64, 640), refreshDelaySeconds(1000, 0, 0));
    try testing.expectEqual(@as(i64, 1), refreshDelaySeconds(1000, 639, 0));
    try testing.expectEqual(@as(i64, 0), refreshDelaySeconds(1000, 640, 0));
    try testing.expectEqual(@as(i64, 0), refreshDelaySeconds(1000, 641, 0));
    // The jitter shifts the wake by plus or minus five seconds.
    try testing.expectEqual(@as(i64, 645), refreshDelaySeconds(1000, 0, 5));
    try testing.expectEqual(@as(i64, 635), refreshDelaySeconds(1000, 0, -5));
    // The due check matches the zero delay.
    try testing.expect(refreshDue(360, 0));
    try testing.expect(!refreshDue(361, 0));
}

test "the failed-pass delay never drops below the backoff floor" {
    // A token that is far from expiry keeps its scheduled delay when the
    // delay is above the floor.
    try testing.expectEqual(@as(i64, 640), retryDelaySeconds(1000, 0, 0));
    // A token that is close to expiry retries on the thirty second floor.
    try testing.expectEqual(@as(i64, 30), retryDelaySeconds(380, 0, 0));
    try testing.expectEqual(@as(i64, 30), retryDelaySeconds(370, 0, 0));
    try testing.expectEqual(@as(i64, 30), retryDelaySeconds(100, 0, 0));
    // The floor is a floor, not a cap.
    try testing.expectEqual(@as(i64, 31), retryDelaySeconds(391, 0, 0));
}

test "the status mapping names the precise codes and buckets the rest" {
    try testing.expectEqual(error.Unauthorized, statusToError(401));
    try testing.expectEqual(error.Unauthorized, statusToError(403));
    try testing.expectEqual(error.ResourceNotFound, statusToError(404));
    try testing.expectEqual(error.ServiceTimeout, statusToError(408));
    try testing.expectEqual(error.ServiceBusy, statusToError(429));
    try testing.expectEqual(error.GeneralError, statusToError(500));
    try testing.expectEqual(error.GeneralError, statusToError(503));
}

test "the jitter stays inside the window" {
    var ns: i96 = -1000;
    while (ns < 1_000_000) : (ns += 977) {
        const jitter = jitterSeconds(ns);
        try testing.expect(jitter >= -refresh_jitter_seconds);
        try testing.expect(jitter <= refresh_jitter_seconds);
    }
}

// -------------------------------------------------------------------------
// The request shape
// -------------------------------------------------------------------------

test "the put-token request matches the golden bytes" {
    const gpa = testing.allocator;

    // The request under test, built from fixed inputs.
    var request = try buildPutTokenRequest(
        gpa,
        test_audience,
        test_token,
        .sas,
        1_700_000_000,
    );
    defer request.deinit();

    // The golden message, built independently from the literal wire shape:
    // operation, type, name, and expiration as application properties, and
    // the token as an amqp-value string body.
    const expected = Message{
        .application_properties = &.{
            .{ .key = .{ .string = "operation" }, .value = .{ .string = "put-token" } },
            .{ .key = .{ .string = "type" }, .value = .{ .string = "servicebus.windows.net:sastoken" } },
            .{ .key = .{ .string = "name" }, .value = .{ .string = test_audience } },
            .{ .key = .{ .string = "expiration" }, .value = .{ .timestamp = 1_700_000_000_000 } },
        },
        .body = .{ .value = .{ .string = test_token } },
    };

    var sink_a: std.Io.Writer.Allocating = .init(gpa);
    defer sink_a.deinit();
    try request.message.encode(&sink_a.writer);

    var sink_b: std.Io.Writer.Allocating = .init(gpa);
    defer sink_b.deinit();
    try expected.encode(&sink_b.writer);

    try testing.expectEqualSlices(u8, sink_b.written(), sink_a.written());

    // The jwt kind swaps only the type string.
    var jwt_request = try buildPutTokenRequest(
        gpa,
        test_audience,
        test_token,
        .jwt,
        1_700_000_000,
    );
    defer jwt_request.deinit();
    try testing.expectEqualStrings(
        "jwt",
        jwt_request.message.application_properties.?[1].value.string,
    );
}

// -------------------------------------------------------------------------
// The authorize path
// -------------------------------------------------------------------------

test "authorize puts the token and registers the audience on a 202 reply" {
    const gpa = testing.allocator;
    const io = testing.io;
    var fixture: Fixture = undefined;
    try fixture.start(gpa, io);
    defer fixture.deinit();

    var cred = FixedCredential{
        .token_value = test_token,
        .expires_at = unixNowSeconds(io) + 3600,
    };
    try fixture.client.authorize(test_audience, cred.credential(), null);

    // One put-token round trip ran, and the registry holds the audience.
    // The expiry sits far outside the refresh bias, so the refresh task
    // that authorize started leaves the entry alone while it sleeps.
    try testing.expectEqual(@as(usize, 1), fixture.transport.requests);
    try testing.expectEqual(@as(usize, 1), fixture.client.entries.count());
    const entry = fixture.client.entries.get(test_audience).?;
    try testing.expectEqual(cred.expires_at, entry.expires_at);
    try testing.expect(entry.refreshable);

    // The captured request carries the wire shape and the token body.
    try testing.expectEqualStrings("operation", fixture.transport.captured_props.items[0].key.string);
    try testing.expectEqualStrings("put-token", fixture.transport.captured_props.items[0].value.string);
    try testing.expectEqualStrings("type", fixture.transport.captured_props.items[1].key.string);
    try testing.expectEqualStrings("servicebus.windows.net:sastoken", fixture.transport.captured_props.items[1].value.string);
    try testing.expectEqualStrings("name", fixture.transport.captured_props.items[2].key.string);
    try testing.expectEqualStrings(test_audience, fixture.transport.captured_props.items[2].value.string);
    try testing.expectEqualStrings("expiration", fixture.transport.captured_props.items[3].key.string);
    try testing.expectEqual(@as(i64, cred.expires_at * 1000), fixture.transport.captured_props.items[3].value.timestamp);
    try testing.expectEqualStrings(test_token, fixture.transport.captured_body.?);
}

test "authorize accepts any 2xx status code" {
    const gpa = testing.allocator;
    const io = testing.io;
    var fixture: Fixture = undefined;
    try fixture.start(gpa, io);
    fixture.transport.status = 200;
    defer fixture.deinit();

    var cred = FixedCredential{
        .token_value = test_token,
        .expires_at = unixNowSeconds(io) + 3600,
    };
    try fixture.client.authorize(test_audience, cred.credential(), null);
    try testing.expectEqual(@as(usize, 1), fixture.client.entries.count());
}

test "authorize maps a rejection status through the error model" {
    const gpa = testing.allocator;
    const io = testing.io;
    var fixture: Fixture = undefined;
    try fixture.start(gpa, io);
    fixture.transport.status = 403;
    fixture.transport.description = "the reply text";
    defer fixture.deinit();

    var cred = FixedCredential{
        .token_value = test_token,
        .expires_at = unixNowSeconds(io) + 3600,
    };
    var diag = errors.Diagnostic.init(gpa);
    defer diag.deinit();

    try testing.expectError(error.Unauthorized, fixture.client.authorize(test_audience, cred.credential(), &diag));

    // The registry stays empty, and the client freed the credential it
    // took ownership of.
    try testing.expectEqual(@as(usize, 0), fixture.client.entries.count());
    try testing.expectEqual(@as(usize, 1), cred.deinit_count);

    // The diagnostic carries the status text and never a token.
    const description = diag.description.items;
    try testing.expect(std.mem.indexOf(u8, description, "status-code: 403") != null);
    try testing.expect(std.mem.indexOf(u8, description, "the reply text") != null);
    try testing.expect(std.mem.indexOf(u8, description, test_token) == null);
}

test "authorize fails on a reply with no status code" {
    const gpa = testing.allocator;
    const io = testing.io;
    var fixture: Fixture = undefined;
    try fixture.start(gpa, io);
    fixture.transport.status = null;
    defer fixture.deinit();

    var cred = FixedCredential{
        .token_value = test_token,
        .expires_at = unixNowSeconds(io) + 3600,
    };
    try testing.expectError(
        error.ServiceCommunicationProblem,
        fixture.client.authorize(test_audience, cred.credential(), null),
    );
    try testing.expectEqual(@as(usize, 1), cred.deinit_count);
}

test "a second authorize replaces the entry and frees the first credential" {
    const gpa = testing.allocator;
    const io = testing.io;
    var fixture: Fixture = undefined;
    try fixture.start(gpa, io);
    defer fixture.deinit();

    var first = FixedCredential{
        .token_value = test_token,
        .expires_at = unixNowSeconds(io) + 3600,
    };
    var second = FixedCredential{
        .token_value = test_token,
        .expires_at = unixNowSeconds(io) + 7200,
    };
    try fixture.client.authorize(test_audience, first.credential(), null);
    try fixture.client.authorize(test_audience, second.credential(), null);

    try testing.expectEqual(@as(usize, 1), fixture.client.entries.count());
    try testing.expectEqual(@as(usize, 1), first.deinit_count);
    const entry = fixture.client.entries.get(test_audience).?;
    try testing.expectEqual(second.expires_at, entry.expires_at);

    fixture.client.deauthorize(test_audience);
    try testing.expectEqual(@as(usize, 0), fixture.client.entries.count());
    try testing.expectEqual(@as(usize, 1), second.deinit_count);
}

/// One authorize call that runs in its own task, so that two of them can
/// overlap and expose a missing serialization lock.
const AuthorizeTask = struct {
    client: *CbsClient,
    audience: []const u8,
    cred: *FixedCredential,
    err: ?anyerror = null,

    fn run(self: *AuthorizeTask) void {
        self.client.authorize(self.audience, self.cred.credential(), null) catch |err| {
            self.err = err;
        };
    }
};

test "two concurrent authorizes serialize the full put-token round trip" {
    const gpa = testing.allocator;
    const io = testing.io;
    var fixture: Fixture = undefined;
    try fixture.start(gpa, io);
    fixture.transport.slow = true;
    defer fixture.deinit();

    var cred_a = FixedCredential{
        .token_value = test_token,
        .expires_at = unixNowSeconds(io) + 3600,
    };
    var cred_b = FixedCredential{
        .token_value = test_token,
        .expires_at = unixNowSeconds(io) + 7200,
    };
    var task_a: AuthorizeTask = .{ .client = fixture.client, .audience = "audience-a", .cred = &cred_a };
    var task_b: AuthorizeTask = .{ .client = fixture.client, .audience = "audience-b", .cred = &cred_b };

    var future_a = try io.concurrent(AuthorizeTask.run, .{&task_a});
    defer future_a.cancel(io);
    var future_b = try io.concurrent(AuthorizeTask.run, .{&task_b});
    defer future_b.cancel(io);

    _ = future_a.await(io);
    _ = future_b.await(io);
    try testing.expect(task_a.err == null);
    try testing.expect(task_b.err == null);

    // The slow fake transport would have seen overlapping round trips if
    // the client did not hold the put-token lock across both of them.
    try testing.expectEqual(@as(usize, 1), fixture.transport.max_in_flight);
    try testing.expectEqual(@as(usize, 2), fixture.transport.requests);
}

// -------------------------------------------------------------------------
// The refresh manager
// -------------------------------------------------------------------------

test "a pre-formed token is marked non-refreshable and the task stops" {
    const gpa = testing.allocator;
    const io = testing.io;
    var fixture: Fixture = undefined;
    try fixture.start(gpa, io);
    defer fixture.deinit();

    // The expiry sits inside the refresh bias, so the entry is due at once,
    // for the refresh task and for the direct pass below alike.
    var cred = FixedCredential{
        .token_value = test_token,
        .expires_at = unixNowSeconds(io) + 60,
    };
    try fixture.client.authorize(test_audience, cred.credential(), null);

    // The pass fetches the same token back: the expiry does not advance, so
    // the entry turns non-refreshable and no second put runs. Neither the
    // task nor this direct call can put, because a non-advancing token is
    // never put.
    const result = try fixture.client.refreshOnce();
    try testing.expectEqual(PassResult.completed, result);
    try testing.expectEqual(@as(usize, 1), fixture.transport.requests);
    const entry = fixture.client.entries.get(test_audience).?;
    try testing.expect(!entry.refreshable);

    // With no refreshable audience left, the task stops.
    try testing.expectEqual(@as(?i64, null), fixture.client.nextDelayLocked(.completed));
}

test "a refresh pass puts the fresh token and commits the new expiry" {
    const gpa = testing.allocator;
    const io = testing.io;
    var fixture: Fixture = undefined;
    try fixture.start(gpa, io);
    defer fixture.deinit();

    // The entry starts far from expiry, so the refresh task that authorize
    // started computes a long wait and sleeps.
    var cred = FixedCredential{
        .token_value = test_token,
        .expires_at = unixNowSeconds(io) + 3600,
    };
    try fixture.client.authorize(test_audience, cred.credential(), null);

    // Move the entry inside the bias, the way time would, and let the
    // credential hand a far expiry back: the advance check passes.
    fixture.client.registry_mutex.lockUncancelable(io);
    fixture.client.entries.get(test_audience).?.expires_at = unixNowSeconds(io) + 60;
    fixture.client.registry_mutex.unlock(io);
    cred.expires_at = unixNowSeconds(io) + 7200;

    const result = try fixture.client.refreshOnce();
    try testing.expectEqual(PassResult.completed, result);
    // One put from authorize and at least one from the refresh. The
    // refresh task may join in while it wakes, so the count is a floor,
    // and the committed expiry below is the real assertion.
    try testing.expect(fixture.transport.requests >= 2);
    const entry = fixture.client.entries.get(test_audience).?;
    try testing.expectEqual(cred.expires_at, entry.expires_at);
    try testing.expect(entry.refreshable);

    // The entry is now far from expiry, so the next pass waits on the
    // schedule, above the backoff floor.
    const delay = fixture.client.nextDelayLocked(.completed).?;
    try testing.expect(delay > refresh_backoff_seconds);
}

test "a stale pass result is discarded by the generation guard" {
    const gpa = testing.allocator;
    const io = testing.io;
    var fixture: Fixture = undefined;
    try fixture.start(gpa, io);
    defer fixture.deinit();

    var cred = FixedCredential{
        .token_value = test_token,
        .expires_at = unixNowSeconds(io) + 3600,
    };
    try fixture.client.authorize(test_audience, cred.credential(), null);
    const entry = fixture.client.entries.get(test_audience).?;
    const stale_generation = entry.generation;

    // A concurrent authorize replaces the entry while a pass result for the
    // old generation is in flight.
    var newer = FixedCredential{
        .token_value = test_token,
        .expires_at = unixNowSeconds(io) + 7200,
    };
    try fixture.client.authorize(test_audience, newer.credential(), null);

    // The stale result: the audience, a fresh token, and the generation the
    // pass captured before the replace.
    var pending: PendingPut = .{
        .audience = try gpa.dupe(u8, test_audience),
        .token = .{
            .value = try gpa.dupe(u8, test_token),
            .expires_at = unixNowSeconds(io) + 9999,
            .kind = .sas,
        },
        .generation = stale_generation,
    };
    defer {
        gpa.free(pending.audience);
        pending.token.deinit(gpa);
    }

    // The commit finds the entry at a newer generation and discards the
    // stale expiry instead of overwriting the newer one.
    fixture.client.registry_mutex.lockUncancelable(io);
    const committed = fixture.client.commitPendingLocked(&.{pending});
    const after = fixture.client.entries.get(test_audience).?.expires_at;
    fixture.client.registry_mutex.unlock(io);

    try testing.expectEqual(PassResult.discarded, committed);
    try testing.expectEqual(newer.expires_at, after);
}

test "deinit stops the refresh task and frees every entry" {
    const gpa = testing.allocator;
    const io = testing.io;
    var fixture: Fixture = undefined;
    try fixture.start(gpa, io);

    var cred = FixedCredential{
        .token_value = test_token,
        .expires_at = unixNowSeconds(io) + 3600,
    };
    try fixture.client.authorize(test_audience, cred.credential(), null);

    // The client owns the refresh task and the credential: deinit joins the
    // task and frees the credential through the vtable.
    fixture.client.deinit();
    try testing.expectEqual(@as(usize, 1), cred.deinit_count);
    if (fixture.transport.captured_body) |body| gpa.free(body);
    fixture.transport.captured_props.deinit(gpa);
}
