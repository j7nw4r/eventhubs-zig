//! The producer client of the SDK: design.md step 18.
//!
//! `ProducerClient` is built from a `Client` and publishes events. It keeps
//! one `amqp.Sender` per destination path: `{hub}` for automatic routing,
//! and `{hub}/Partitions/{pid}` for a fixed partition, which are the two
//! target shapes of `AmqpConnectionScope.cs:47-50`. Before the first attach
//! on a path, the client authorizes the endpoint audience over CBS. The
//! attach frame carries the .NET-derived link properties
//! `com.microsoft:entity-type = 7` and `com.microsoft:timeout` in
//! milliseconds. Owner decision note r-core F10 of epic #40: a remote that
//! ignores those properties is not an error; they are a server-side hint.
//!
//! # The batch path
//!
//! `createBatch(options)` resolves the caller batch size against the link
//! `max-message-size` and returns an `EventDataBatch`. The resolution rules
//! follow the reference client (fold r-producer F4):
//!
//! - A caller `max_size` that is less than or equal to the link max is kept,
//!   and the boundary is inclusive.
//! - A caller `max_size` of zero, or one above the link max, returns
//!   `error.InvalidBatchSize` with the two numbers in the diagnostic, and is
//!   never clamped.
//! - No caller size means the link max.
//! - A link that reports no max-message-size fails `createBatch` with
//!   `error.NoLinkMaxMessageSize`, because a batch cannot be sized without
//!   it. Single sends skip the size check in that case.
//!
//! `tryAdd` measures the encoded size of each event with the message codec
//! and refuses an event that would push the batch past its max, leaving the
//! batch unchanged. An event that carries no message id gets an auto
//! generated UUID version 4 (fold r-producer F1); .NET does the same. The
//! partition key, when the batch has one, is the `x-opt-partition-key`
//! annotation on every event, and the service hashes it to pick the
//! partition (fold r-producer F6).
//!
//! # The send path
//!
//! `send(batch)` builds the envelope of step 15, marks the delivery with
//! the batch message format, and sends it through the sender of the batch
//! path inside the standard retry loop of the retry module. `sendEvents`
//! is the convenience wrapper: one batch, every event must fit, and nothing
//! goes on the wire unless the whole set fits. `sendMessage` is the raw
//! `amqp.Message` escape hatch of owner decision D34: the message goes out
//! unmodified, with message format 0.
//!
//! # The outcome policy
//!
//! Owner decision D20 of epic #40 is STRICT: an `accepted` outcome, and a
//! settled delivery that names no state, is success. A `rejected` outcome
//! maps through the error table of the errors module and re-enters the
//! retry decision. A `modified` or `released` outcome returns
//! `error.SendNotAccepted`; it is never an Ok with a warning.
//!
//! # The retry loop
//!
//! The loop consumes the retry policy and the recovery action taxonomy of
//! steps 14 and 15, and the recovery layer of design.md step 20: a
//! reconnect action detaches the failed sender, drops its map entry, and
//! re-attaches a fresh sender through the normal path, which re-authorizes
//! the audience over CBS before the attach (the invalidation matrix of
//! owner decision D28). A reconnect action carries no backoff; the batch
//! is resent on the fresh link, and the at-least-once contract means a
//! retry can duplicate an event. When the total elapsed budget runs out,
//! the call returns `error.ServiceTimeout` and the diagnostic carries the
//! delivery-may-have-occurred caveat of the errors module. Every give-up
//! emits exactly one structured lifecycle event through the recoverable
//! module (epic fold E8).
//!
//! # Targeting rules
//!
//! Partition id and partition key are mutually exclusive on both Zig paths
//! that take them, `createBatch` and `sendEvents` (owner decision D21,
//! enforced in both Zig paths, stricter than the reference SDK). Setting
//! both returns `error.ArgumentError`.
//!
//! # Ownership
//!
//! The producer borrows the client: its session, its CBS client, its
//! credential, and its copies of the endpoint and the hub name. Free the
//! producer before the client. An `EventDataBatch` owns its path copy and
//! frees it with `deinit`; the partition key slice stays the caller's.
//!
//! The sender cache owns one entry per destination path. An entry owns
//! the sender plus a pin count: every borrower of a sender pins it, and
//! the last release of a retired entry frees it (issue #83). The
//! recovery retires the failed entry instead of freeing it, so a send
//! that is still in flight on another task keeps valid memory, and the
//! address of a retired sender stays out of reach of the fresh attach.
//! Every borrow releases on the success, the error, and the retry path
//! alike; a borrow that never releases would retain the sender forever.

const std = @import("std");
const amqp = @import("amqp");
const client_mod = @import("client.zig");
const credential_mod = @import("auth/credential.zig");
const errors = @import("errors.zig");
const event_data = @import("event_data.zig");
const recoverable = @import("recoverable.zig");
const retry = @import("retry.zig");

const Allocator = std.mem.Allocator;
const Io = std.Io;

// -------------------------------------------------------------------------
// The constants
// -------------------------------------------------------------------------

/// The link property that names the entity kind of a sending link. The
/// value 7 is the event hub entity, from the .NET `AmqpConnectionScope.cs`.
pub const entity_type_property = "com.microsoft:entity-type";
/// The event hub entity type value of the `com.microsoft:entity-type` link
/// property.
pub const entity_type_value: u32 = 7;
/// The link property that gives the service the per-operation timeout hint,
/// in milliseconds.
pub const timeout_property = "com.microsoft:timeout";

/// The retry policy of the send path. The defaults of the retry module are
/// the adopted policy of the parity epic: 8 retries, a 200 ms base delay, a
/// 30 s cap, and a 60 s total elapsed budget.
const retry_options: retry.RetryOptions = .{};

// -------------------------------------------------------------------------
// The targeting and sizing rules
// -------------------------------------------------------------------------

/// The errors of the targeting rule.
pub const TargetingError = error{
    /// The partition id and the partition key are set together. Owner
    /// decision D21 makes the two mutually exclusive on both Zig paths.
    ArgumentError,
};

/// Enforces the mutual exclusion of the partition id and the partition key.
/// Both Zig paths that take the two, `createBatch` and `sendEvents`, call
/// this function before they build anything.
pub fn validateTargeting(partition_id: ?[]const u8, partition_key: ?[]const u8) TargetingError!void {
    if (partition_id != null and partition_key != null) return error.ArgumentError;
}

/// The errors of the max-size resolution.
pub const ResolveMaxSizeError = errors.EventHubsError || error{
    /// The sender link reported no max-message-size. A batch cannot be
    /// sized without the link max, so `createBatch` fails. Single sends
    /// skip the size check instead, because an unset link max means "no
    /// limit" (AMQP 1.0, and fold r-producer F4).
    NoLinkMaxMessageSize,
};

/// Resolves the caller batch size against the link max-message-size.
///
/// The rules follow the reference client (fold r-producer F4): the caller
/// max is kept when it is less than or equal to the link max, the boundary
/// is inclusive, a zero or an over-link-max request returns
/// `error.InvalidBatchSize` with the two numbers in the diagnostic and is
/// never clamped, no caller size means the link max, and a link that
/// reports no max fails with `error.NoLinkMaxMessageSize`.
pub fn resolveMaxSize(
    caller: ?u64,
    link_max: ?u64,
    diag: ?*errors.Diagnostic,
) ResolveMaxSizeError!u64 {
    const max = link_max orelse return error.NoLinkMaxMessageSize;
    const requested = caller orelse return max;
    if (requested == 0 or requested > max) {
        if (diag) |d| d.noteSizeViolation(requested, max);
        return error.InvalidBatchSize;
    }
    return requested;
}

/// Builds the destination path of one send: the hub name for automatic
/// routing, or `{hub}/Partitions/{pid}` for a fixed partition. The result
/// is owned by the caller.
fn destinationPath(gpa: Allocator, hub: []const u8, partition_id: ?[]const u8) ![]u8 {
    if (partition_id) |pid| {
        return std.fmt.allocPrint(gpa, "{s}/Partitions/{s}", .{ hub, pid });
    }
    return gpa.dupe(u8, hub);
}

/// Returns a fresh UUID version 4 in the standard 36-character hex form
/// (8-4-4-4-12). The producer stamps it as the message id of every event
/// that carries none (fold r-producer F1; .NET does the same). The caller
/// frees the result.
pub fn newMessageId(gpa: Allocator, io: Io) ![]u8 {
    var raw: [16]u8 = undefined;
    io.random(&raw);
    // The version nibble is 4, and the variant field is RFC 4122.
    raw[6] = (raw[6] & 0x0f) | 0x40;
    raw[8] = (raw[8] & 0x3f) | 0x80;

    const hex = "0123456789abcdef";
    // The raw byte indexes that a dash follows in the 8-4-4-4-12 form: the
    // dashes land at the output positions 8, 13, 18, and 23.
    const dashes = [_]usize{ 3, 5, 7, 9 };
    var text: [36]u8 = undefined;
    var ti: usize = 0;
    for (raw, 0..) |byte, i| {
        text[ti] = hex[byte >> 4];
        text[ti + 1] = hex[byte & 0x0f];
        ti += 2;
        for (dashes) |dash| {
            if (i == dash) {
                text[ti] = '-';
                ti += 1;
                break;
            }
        }
    }
    return gpa.dupe(u8, &text);
}

// -------------------------------------------------------------------------
// The outcome and failure mapping
// -------------------------------------------------------------------------

/// One classified send failure: the error the caller sees, the recovery
/// action the retry loop consumes, and the remote condition that produced
/// them, when there is one. The two size fields carry the payload of a size
/// violation.
const Failure = struct {
    err: errors.EventHubsError,
    action: errors.RecoveryAction,
    condition: ?amqp.performatives.ErrorCondition = null,
    requested: ?u64 = null,
    max_allowed: ?u64 = null,
};

/// Maps one send outcome to a failure, or returns null when the outcome is
/// a success. Owner decision D20 of epic #40 is strict: `accepted`, and a
/// settled delivery that names no state, is success; a `modified` or
/// `released` outcome is `error.SendNotAccepted`, never an Ok with a
/// warning; a `rejected` outcome maps through the error table of the errors
/// module, and its condition drives the retry decision.
pub fn outcomeFailure(outcome: amqp.Outcome) ?Failure {
    return switch (outcome) {
        .accepted, .none => null,
        .rejected => |rejected| blk: {
            const ec = rejected.error_condition orelse break :blk .{
                .err = error.ServiceCommunicationProblem,
                .action = .terminal,
            };
            const action = if (ec.condition) |symbol|
                errors.recoverAction(errors.conditionFromSymbol(symbol.text))
            else
                .terminal;
            break :blk .{
                .err = errors.classifyError(ec),
                .action = action,
                .condition = ec,
            };
        },
        .modified, .released => .{
            .err = error.SendNotAccepted,
            .action = .terminal,
        },
    };
}

/// Classifies one failed `amqp.Sender.send` call. A sticky link failure
/// that carries a condition drives both the error mapping and the recovery
/// action, exactly like a rejected outcome. A size violation is terminal,
/// because the link max will not change under the retry. A local timeout is
/// retryable, with the at-least-once caveat the loop documents. A failed
/// sender that carries no condition died with its session or connection:
/// a socket drop or an end of stream, not a link-level error, so the
/// action reconnects the connection and the recovery re-dials. Every other
/// failure without a condition is a communication problem that the retry
/// loop treats as transient; the budget bounds the retries.
fn classifySendError(err: anyerror, sender: *amqp.Sender, payload_len: usize) Failure {
    if (err == error.MessageSizeExceeded) {
        return .{
            .err = error.MessageSizeExceeded,
            .action = .terminal,
            .requested = payload_len,
            .max_allowed = sender.maxMessageSize(),
        };
    }
    if (err == error.Timeout) {
        return .{ .err = error.ServiceTimeout, .action = .retry };
    }
    if (sender.failure()) |failure| {
        if (failure.condition) |symbol| {
            const ec: amqp.performatives.ErrorCondition = .{
                .condition = amqp.Symbol.of(symbol),
                .description = failure.description,
            };
            return .{
                .err = errors.classifyError(ec),
                .action = errors.recoverAction(errors.conditionFromSymbol(symbol)),
                .condition = ec,
            };
        }
        // The link failed without a condition: the session or the
        // connection underneath it died. The connection level of the
        // recovery re-dials, so the send loop reconnects instead of
        // retrying the dead sender.
        return .{ .err = error.ServiceCommunicationProblem, .action = .reconnect_connection };
    }
    return .{ .err = error.ServiceCommunicationProblem, .action = .retry };
}

// -------------------------------------------------------------------------
// The delegated credential
// -------------------------------------------------------------------------

/// The credential shim the producer hands to the CBS client.
///
/// The CBS layer takes ownership of the credential it authorizes with, and
/// the client owns its one credential and frees it in its own teardown.
/// This shim delegates `getToken` to the client credential and frees
/// nothing, so the CBS registry can hold it for the life of the client.
/// The client credential must outlive the producer, which the free-the-
/// producer-before-the-client rule guarantees.
const DelegatedCredential = struct {
    /// A copy of the client credential value. The object behind the vtable
    /// pointer stays the client's.
    inner: credential_mod.Credential,

    /// Returns the shim as the credential interface.
    fn value(self: *DelegatedCredential) credential_mod.Credential {
        return .{ .ptr = self, .vtable = &.{
            .get_token = getToken,
            .deinit = deinitImpl,
        } };
    }

    fn getToken(
        ptr: *anyopaque,
        audience: []const u8,
        gpa: Allocator,
    ) anyerror!credential_mod.Token {
        const self: *DelegatedCredential = @ptrCast(@alignCast(ptr));
        return self.inner.getToken(audience, gpa);
    }

    /// Frees nothing: the client owns the real credential.
    fn deinitImpl(ptr: *anyopaque) void {
        _ = ptr;
    }
};

// -------------------------------------------------------------------------
// The sender cache entry
// -------------------------------------------------------------------------

/// One attached sender, keyed by its destination path in the sender map.
///
/// The map holds one heap pointer per path, and the entry owns the sender
/// plus the pin count that keeps the sender alive while any borrower holds
/// it (issue #83). The entry starts with the pin of the map, and every
/// borrower of the sender takes one more pin. The recovery retires the
/// entry: the detach runs, the entry leaves the map, and the pin of the
/// map drops. A retired entry is out of the map, so no new borrower can
/// reach it, and the sender survives until the last pin release, which
/// runs the `deinit` of the sender and frees the entry. The deferred free
/// closes both lifetime hazards of the shared sender: a send that is
/// still in flight on another task keeps valid memory, and the address of
/// the sender stays out of reach of the fresh attach while a borrow holds
/// it, so the pointer comparison of the recovery never confuses the
/// retired sender with a fresh one.
const SenderEntry = struct {
    /// The attached sender. The last pin release of a retired entry runs
    /// its `deinit` and frees the entry.
    sender: *amqp.Sender,
    /// The number of live pins: the pin of the map plus one per borrow.
    /// Mutated only under `senders_mutex`, so no atomics are needed.
    pins: usize,
};

// -------------------------------------------------------------------------
// The producer client
// -------------------------------------------------------------------------

/// The producer client: one sender per destination path, on the session of
/// the client it borrows.
///
/// Build it with `init`, free it with `deinit`. The producer borrows the
/// client, so free the producer before the client.
pub const ProducerClient = struct {
    gpa: Allocator,
    io: Io,
    /// The client the producer borrows: the session, the CBS client, the
    /// credential, and the endpoint copies.
    client: *client_mod.Client,
    /// The lock that serializes the sender map, so two tasks that build a
    /// batch for the same path never attach two senders.
    senders_mutex: Io.Mutex,
    /// One sender per destination path. The map owns every key and one
    /// pin of every entry; the value is a heap pointer, so a retired
    /// entry outlives its map slot while a borrow holds it.
    senders: std.StringHashMapUnmanaged(*SenderEntry) = .empty,
    /// The audiences the producer authorized over CBS, in attach order.
    /// `deinit` removes each one from the CBS registry before it frees the
    /// shim credential.
    audiences: std.ArrayListUnmanaged([]const u8) = .empty,
    /// The credential shim the CBS authorizations run through.
    shim: *DelegatedCredential,

    /// The errors of `init`.
    pub const InitError = Allocator.Error || error{ClientClosed};

    /// Builds a producer for the hub of `client`.
    ///
    /// The call does no I/O: the sender of a destination path attaches on
    /// the first operation that needs it, after the CBS authorization of
    /// its audience.
    pub fn init(gpa: Allocator, io: Io, client: *client_mod.Client) InitError!*ProducerClient {
        if (client.internals().closed) return error.ClientClosed;

        const self = try gpa.create(ProducerClient);
        errdefer gpa.destroy(self);
        self.* = .{
            .gpa = gpa,
            .io = io,
            .client = client,
            .senders_mutex = .init,
            .shim = undefined,
        };

        const shim = try gpa.create(DelegatedCredential);
        errdefer gpa.destroy(shim);
        shim.* = .{ .inner = client.internals().credential };
        self.shim = shim;
        return self;
    }

    /// Free the producer and every resource it owns.
    ///
    /// The call detaches every sender politely, on a best-effort basis,
    /// then removes each authorized audience from the CBS registry, then
    /// frees the shim, the sender map, and the value. Free the producer
    /// before the client: the detach and the deauthorization run on
    /// handles the client owns.
    pub fn deinit(self: *ProducerClient) void {
        var entries = self.senders.valueIterator();
        while (entries.next()) |value| {
            const entry = value.*;
            entry.sender.detach(.{}) catch {};
            entry.sender.deinit();
            self.gpa.destroy(entry);
        }
        var keys = self.senders.keyIterator();
        while (keys.next()) |key| self.gpa.free(key.*);
        self.senders.deinit(self.gpa);

        const intern = self.client.internals();
        for (self.audiences.items) |audience| intern.cbs_client.deauthorize(audience);
        for (self.audiences.items) |audience| self.gpa.free(audience);
        self.audiences.deinit(self.gpa);

        self.gpa.destroy(self.shim);
        self.gpa.destroy(self);
    }

    // ---------------------------------------------------------------------
    // The batch path
    // ---------------------------------------------------------------------

    /// Builds an empty batch for one destination.
    ///
    /// The partition id and the partition key are mutually exclusive
    /// (owner decision D21): setting both returns `error.ArgumentError`.
    /// The max size resolution follows `resolveMaxSize`: a caller size is
    /// kept when it fits the link max, a zero or an over-link-max size
    /// returns `error.InvalidBatchSize` with the two numbers in the
    /// diagnostic, no caller size means the link max, and a link that
    /// reports no max fails the call with `error.NoLinkMaxMessageSize`.
    ///
    /// The partition key slice stays the caller's and must outlive the
    /// batch. The batch owns its path copy and frees it with `deinit`.
    pub fn createBatch(
        self: *ProducerClient,
        options: BatchOptions,
        diag: ?*errors.Diagnostic,
    ) anyerror!*EventDataBatch {
        if (self.client.internals().closed) return error.ClientClosed;
        try validateTargeting(options.partition_id, options.partition_key);

        const intern = self.client.internals();
        const path = try destinationPath(self.gpa, intern.event_hub, options.partition_id);
        errdefer self.gpa.free(path);

        // The sender attaches here, on the first batch for the path, so a
        // batch that cannot be sized never reaches the caller. The borrow
        // releases when the batch is built: the sizing read is the only
        // use of the sender on this path.
        const borrow = try self.senderFor(path);
        defer self.releaseSender(borrow);
        const max = try resolveMaxSize(options.max_size, borrow.sender.maxMessageSize(), diag);

        const batch = try self.gpa.create(EventDataBatch);
        batch.* = .{
            .gpa = self.gpa,
            .io = self.io,
            .batch = event_data.Batch.init(self.gpa, max, options.partition_key),
            .path = path,
        };
        return batch;
    }

    // ---------------------------------------------------------------------
    // The send paths
    // ---------------------------------------------------------------------

    /// Sends one batch.
    ///
    /// The call takes the envelope of step 15, marks the delivery with the
    /// envelope message format, and sends it through the sender of the
    /// batch path inside the retry loop. The batch resets with the envelope,
    /// so it can accumulate the next send. The outcome policy is owner
    /// decision D20: `accepted` is success, a `rejected` outcome maps
    /// through the error table, and `modified` or `released` returns
    /// `error.SendNotAccepted`.
    pub fn send(self: *ProducerClient, batch: *EventDataBatch, diag: ?*errors.Diagnostic) anyerror!void {
        if (self.client.internals().closed) return error.ClientClosed;

        // The sender is looked up before the envelope is built, so an
        // attach failure leaves the batch untouched. The borrow releases
        // on every exit until the retry loop takes it over.
        const borrow = try self.senderFor(batch.path);
        var handed_off = false;
        defer if (!handed_off) self.releaseSender(borrow);

        var envelope = try batch.batch.takeEnvelope();
        defer envelope.deinit();

        var sink: std.Io.Writer.Allocating = .init(self.gpa);
        defer sink.deinit();
        try envelope.message.encode(&sink.writer);

        // The single-send size check: the link max refuses an oversized
        // payload before the wire does. A link that reports no max means
        // "no limit", and the check is skipped (fold r-producer F4).
        if (borrow.sender.maxMessageSize()) |max| {
            if (sink.written().len > max) {
                if (diag) |d| d.noteSizeViolation(sink.written().len, max);
                return error.MessageSizeExceeded;
            }
        }

        // The retry loop takes the borrow over: it releases the current
        // sender on every exit, the recovery swaps included.
        handed_off = true;
        try self.sendWithRetry(borrow, batch.path, sink.written(), envelope.format, diag);
    }

    /// Sends every event as one batch, and nothing goes on the wire unless
    /// the whole set fits.
    ///
    /// The call is the convenience wrapper of design.md step 18: it builds
    /// one batch with the options, adds every event, and sends it. An event
    /// that does not fit returns `error.MessageSizeExceeded`, because a
    /// convenience wrapper that drops events silently would lose data.
    pub fn sendEvents(
        self: *ProducerClient,
        events: []const event_data.EventData,
        options: BatchOptions,
        diag: ?*errors.Diagnostic,
    ) anyerror!void {
        const batch = try self.createBatch(options, diag);
        defer batch.deinit();

        for (events) |event| {
            if (!try batch.tryAdd(event)) return error.MessageSizeExceeded;
        }
        try self.send(batch, diag);
    }

    /// Sends one raw AMQP message, unmodified, with message format 0.
    ///
    /// This is the escape hatch of owner decision D34. It is the only way
    /// to attach a partition key annotation to a single event, because the
    /// typed paths carry the key only through a batch. The message goes to
    /// the service as the caller built it: no message id is generated, and
    /// no section is added. The size check follows the single-send rule:
    /// the link max refuses an oversized payload, and a link that reports
    /// no max skips the check.
    pub fn sendMessage(
        self: *ProducerClient,
        message: amqp.Message,
        partition_id: ?[]const u8,
        diag: ?*errors.Diagnostic,
    ) anyerror!void {
        if (self.client.internals().closed) return error.ClientClosed;

        const intern = self.client.internals();
        const path = try destinationPath(self.gpa, intern.event_hub, partition_id);
        defer self.gpa.free(path);

        // The borrow releases on every exit until the retry loop takes it
        // over, exactly like the batch send.
        const borrow = try self.senderFor(path);
        var handed_off = false;
        defer if (!handed_off) self.releaseSender(borrow);

        var sink: std.Io.Writer.Allocating = .init(self.gpa);
        defer sink.deinit();
        try message.encode(&sink.writer);

        if (borrow.sender.maxMessageSize()) |max| {
            if (sink.written().len > max) {
                if (diag) |d| d.noteSizeViolation(sink.written().len, max);
                return error.MessageSizeExceeded;
            }
        }

        handed_off = true;
        try self.sendWithRetry(borrow, path, sink.written(), amqp.message.message_format, diag);
    }

    // ---------------------------------------------------------------------
    // The internals
    // ---------------------------------------------------------------------

    /// Returns the borrow of the sender of `path`, attaching it on first
    /// use.
    ///
    /// The attach runs under the sender map lock, so two tasks that need
    /// the same path attach one sender. Before the attach, the call
    /// authorizes the endpoint audience `amqps://{fqdn}/{path}` over CBS
    /// with the shim credential, and records the audience so `deinit` can
    /// remove it from the registry. The attach frame carries the
    /// .NET-derived link properties (fold r-core F10: a remote that ignores
    /// them is not an error).
    ///
    /// The caller owns the borrow: it releases it with `releaseSender`
    /// when the send path is done with the sender. Every borrow releases,
    /// on the success, the error, and the retry path alike; a borrow that
    /// never releases keeps the sender of a retired entry alive forever.
    fn senderFor(self: *ProducerClient, path: []const u8) anyerror!*SenderEntry {
        self.senders_mutex.lockUncancelable(self.io);
        defer self.senders_mutex.unlock(self.io);
        return self.senderForLocked(path);
    }

    /// The body of `senderFor`: the caller holds `senders_mutex`, so the
    /// lookup, the attach, and the put form one critical section. The
    /// recovery path of `recoverSender` runs the same body under the same
    /// lock acquisition, so a recovery and a first attach never interleave
    /// on the map. A hit takes the pin of the borrow; a fresh entry starts
    /// with the pin of the map and the pin of the caller. A retired entry
    /// is never here: the recovery removes it from the map before it
    /// retires, so a lookup only reaches a live entry.
    fn senderForLocked(self: *ProducerClient, path: []const u8) anyerror!*SenderEntry {
        if (self.senders.get(path)) |entry| {
            entry.pins += 1;
            return entry;
        }

        // The connection level of the recovery of design.md step 20: a
        // dead bundle re-dials here, so the attach lands on a live
        // session. The recovery path of a failed send already ensures
        // this; the acquisition after a re-dial that failed earlier (the
        // endpoint was down then) is the other path that reaches a dead
        // bundle.
        _ = try self.client.ensureLive();

        const intern = self.client.internals();
        const audience = try std.fmt.allocPrint(
            self.gpa,
            "amqps://{s}/{s}",
            .{ intern.fqdn, path },
        );

        // The audience is recorded before the authorization runs, so an
        // authorization that lands its entry and then fails still leaves a
        // record `deinit` can clean up.
        try self.audiences.append(self.gpa, audience);
        errdefer {
            self.client.internals().cbs_client.deauthorize(audience);
            _ = self.audiences.pop();
            self.gpa.free(audience);
        }
        try intern.cbs_client.authorize(audience, self.shim.value(), null);

        var props: [2]amqp.MapEntry = undefined;
        attachProperties(&props);
        const sender = try amqp.Sender.attach(intern.session, .{
            .link = .{ .address = path, .properties = &props },
        });
        errdefer sender.deinit();

        const key = try self.gpa.dupe(u8, path);
        errdefer self.gpa.free(key);
        const entry = try self.gpa.create(SenderEntry);
        errdefer self.gpa.destroy(entry);
        entry.* = .{
            .sender = sender,
            // The map holds one pin, and the caller of this function
            // holds the second: the borrow the function returns.
            .pins = 2,
        };
        try self.senders.put(self.gpa, key, entry);
        return entry;
    }

    /// Releases one borrow of `entry`, taken with `senderFor`.
    ///
    /// The pin drops under the sender map lock. The release that drops the
    /// last pin runs the `deinit` of the sender and frees the entry: only
    /// a retired entry can reach zero, because the pin of the map holds
    /// every entry in the map above zero, and the recovery drops the map
    /// pin when it retires the entry. The last release is the single caller
    /// that frees the sender, so the `deinit` contract of the sender holds:
    /// no other call runs on it. The free runs outside the map lock, so a
    /// teardown never holds the cache. The session is still alive at the
    /// release: the producer frees before the client, and a dead session
    /// keeps its retired bundle until the client teardown.
    fn releaseSender(self: *ProducerClient, entry: *SenderEntry) void {
        self.senders_mutex.lockUncancelable(self.io);
        std.debug.assert(entry.pins > 0);
        entry.pins -= 1;
        const last = entry.pins == 0;
        self.senders_mutex.unlock(self.io);

        if (last) {
            entry.sender.deinit();
            self.gpa.destroy(entry);
        }
    }

    /// Recovers the send path after a link level failure: the failed
    /// entry retires, its map slot drops, the client ensures the
    /// connection, and a fresh sender attaches through the normal path,
    /// which re-authorizes the audience over CBS before the attach. The
    /// invalidation matrix of owner decision D28 clears the sender and
    /// session caches on every reconnect action; the producer cache is
    /// this map entry, and the CBS re-authorization covers the connection
    /// level clear. Returns the borrow of the fresh sender.
    ///
    /// The whole recovery runs under the sender map lock: the lookup of
    /// the dead entry, its retirement, and the re-attach form one critical
    /// section, so no other task observes a half recovered cache, and no
    /// second task attaches or hands out a sender for the path while the
    /// recovery runs. The lock order matches the attach path: the sender
    /// map first, then the redial mutex of `ensureLive`, then the locks
    /// of the sender. `path` is the destination the failed send targets:
    /// the caller owns it, and it lives until the call returns.
    ///
    /// The failed entry does not die here (issue #83): the recovery
    /// detaches it, drops it from the map, and releases the pin of the
    /// map, but the sender itself survives until the last borrower
    /// releases it. A send that is still in flight on another task keeps
    /// valid memory, and the address of the sender stays out of reach of
    /// the fresh attach, so the entry comparison below never confuses the
    /// retired sender with a fresh one. `failed` is the borrow of the
    /// calling task: the caller releases it after the call, alongside the
    /// fresh borrow the recovery hands back.
    fn recoverSender(
        self: *ProducerClient,
        path: []const u8,
        failed: *SenderEntry,
    ) anyerror!*SenderEntry {
        self.senders_mutex.lockUncancelable(self.io);
        defer self.senders_mutex.unlock(self.io);

        // The failed entry is the map entry of the path when this task
        // owns the recovery: the link is dead, and the entry retires with
        // it. The detach is best effort, and the link gives its handle
        // back to the session. The sender outlives the entry: the last
        // borrower release frees it. The audience stays authorized: the
        // CBS token outlives the link, and the fresh attach re-authorizes
        // it anyway.
        if (self.senders.get(path)) |entry| {
            if (entry != failed) {
                // A concurrent recovery already retired the failed entry
                // and attached the fresh one the map holds: the failed
                // sender stays alive until its last borrower releases it,
                // and no call touches it here. The caller takes the fresh
                // entry as its new borrow, so it takes a pin for it.
                entry.pins += 1;
                return entry;
            }
            failed.sender.detach(.{}) catch {};
            if (self.senders.fetchRemove(path)) |removed| self.gpa.free(removed.key);
            // The pin of the map drops with the entry leaving the map.
            failed.pins -= 1;
        }

        // The connection level of the recovery of design.md step 20: a
        // connection failure deadens the session this sender lived on,
        // and the client re-dials before the re-attach, so the fresh
        // sender attaches on a live session.
        _ = try self.client.ensureLive();

        // The re-attach runs under the same lock acquisition. When the
        // entry is gone a concurrent recovery dropped it, and when the
        // entry is fresh this task attached it. The map is whole at
        // every point a lookup can observe it.
        return self.senderForLocked(path);
    }

    /// Runs one encoded send inside the standard retry loop.
    ///
    /// The loop consumes the decision of the retry module: a retryable
    /// failure sleeps the backoff delay and runs the send again; a
    /// reconnect action runs the recovery layer of design.md step 20, which
    /// recreates the sender, and the batch goes out on the fresh link
    /// without a backoff; the count and the total elapsed budget stop the
    /// loop; and a terminal failure returns the mapped error. On budget
    /// exhaustion the diagnostic carries the delivery-may-have-occurred
    /// caveat, because the last attempt may still reach the service. Every
    /// give-up emits exactly one structured lifecycle event (fold E8).
    /// `first` is the borrow of the current sender, and the loop owns it:
    /// it releases the borrow of the current sender on every exit, success
    /// and error alike, and a recovery swaps the borrow: the retired entry
    /// releases before the fresh one takes over. `path` is the destination
    /// of the send: the recovery layer of step 20 re-attaches the sender
    /// of `path`, so the call carries it even though the send already
    /// holds the sender.
    fn sendWithRetry(
        self: *ProducerClient,
        first: *SenderEntry,
        path: []const u8,
        payload: []const u8,
        format: u32,
        diag: ?*errors.Diagnostic,
    ) anyerror!void {
        var attempt: u8 = 0;
        const start_ms = Io.Timestamp.now(self.io, .real).toMilliseconds();
        var live = first;
        // The borrow of the current sender releases on every exit of the
        // loop. The defer reads `live` when it runs, so a recovery swap
        // releases the fresh borrow at the end.
        defer self.releaseSender(live);

        while (true) {
            var failure: ?Failure = null;
            if (live.sender.send(payload, .{ .message_format = format })) |result| {
                defer result.deinit();
                failure = outcomeFailure(result.outcome);
            } else |err| {
                failure = classifySendError(err, live.sender, payload.len);
            }

            const f = failure orelse {
                if (attempt > 0) recoverable.logEvent(.{
                    .stopped = false,
                    .retries_attempted = attempt,
                    .elapsed_ms = @intCast(
                        Io.Timestamp.now(self.io, .real).toMilliseconds() - start_ms,
                    ),
                });
                return;
            };
            if (diag) |d| {
                if (f.condition) |ec| try d.fill(ec);
                if (f.requested) |requested| d.noteSizeViolation(requested, f.max_allowed orelse 0);
            }

            const elapsed_ms: u64 = @intCast(
                Io.Timestamp.now(self.io, .real).toMilliseconds() - start_ms,
            );
            switch (retry.decideRetry(retry_options, f.action, attempt, elapsed_ms)) {
                .retry => {
                    var jitter: [1]u8 = undefined;
                    self.io.random(&jitter);
                    const delay_ms = retry.backoffDelayMs(retry_options, attempt, jitter[0]);
                    self.io.sleep(.fromMilliseconds(@intCast(delay_ms)), .awake) catch {};
                    attempt += 1;
                },
                // The recovery layer of design.md step 20: the failed
                // entry retires and a fresh one attaches, with no
                // backoff. The retired borrow releases before the fresh
                // one takes over; the batch is resent on the fresh link;
                // at-least-once means a retry can duplicate an event.
                .recover => {
                    const fresh = try self.recoverSender(path, live);
                    self.releaseSender(live);
                    live = fresh;
                    attempt += 1;
                },
                .retries_exhausted => {
                    recoverable.logEvent(.{
                        .stopped = true,
                        .stop_reason = .retries_exhausted,
                        .retries_attempted = attempt,
                        .elapsed_ms = elapsed_ms,
                    });
                    return f.err;
                },
                .budget_exhausted => {
                    recoverable.logEvent(.{
                        .stopped = true,
                        .stop_reason = .elapsed_budget_exhausted,
                        .retries_attempted = attempt,
                        .elapsed_ms = elapsed_ms,
                    });
                    if (diag) |d| {
                        try d.description.appendSlice(d.gpa, errors.delivery_may_have_occurred_note);
                    }
                    return error.ServiceTimeout;
                },
                .terminal => {
                    recoverable.logEvent(.{
                        .stopped = true,
                        .stop_reason = .non_recoverable,
                        .retries_attempted = attempt,
                        .elapsed_ms = elapsed_ms,
                    });
                    return f.err;
                },
            }
        }
    }
};

/// Fills the link properties of the attach frame: the event hub entity type
/// and the timeout hint in milliseconds, the .NET-derived values of design
///.md step 18. The timeout is the sender send timeout of the amqp module,
/// read through the clock so the two never drift apart.
fn attachProperties(buf: *[2]amqp.MapEntry) void {
    const timeout_ms: u32 = @intCast(switch (amqp.sender.default_send_timeout) {
        .duration => |d| d.raw.toMilliseconds(),
        else => unreachable, // The default is a duration.
    });
    buf[0] = .{ .key = .{ .symbol = entity_type_property }, .value = .{ .uint = entity_type_value } };
    buf[1] = .{ .key = .{ .symbol = timeout_property }, .value = .{ .uint = timeout_ms } };
}

// -------------------------------------------------------------------------
// The batch and the options
// -------------------------------------------------------------------------

/// The options of `createBatch` and `sendEvents`.
///
/// The partition id and the partition key are mutually exclusive (owner
/// decision D21). The max size is resolved against the link
/// max-message-size by `resolveMaxSize`.
pub const BatchOptions = struct {
    /// The id of the fixed partition the send targets, or null for
    /// automatic routing.
    partition_id: ?[]const u8 = null,
    /// The partition key the service hashes to pick the partition, or null
    /// when the send carries no key. Mutually exclusive with `partition_id`.
    partition_key: ?[]const u8 = null,
    /// The largest encoded size of the whole batch, in bytes, or null for
    /// the link max.
    max_size: ?u64 = null,
};

/// A set of events that one send carries, on one destination path.
///
/// `tryAdd` measures the encoded size of each event and refuses an event
/// that does not fit, leaving the batch unchanged. An event that carries no
/// message id gets an auto generated UUID version 4. The batch is reusable
/// after `send`, which resets it through `takeEnvelope`.
pub const EventDataBatch = struct {
    gpa: Allocator,
    io: Io,
    /// The sizing core of step 15.
    batch: event_data.Batch,
    /// The destination path. The batch owns the copy and frees it with
    /// `deinit`.
    path: []const u8,

    /// Frees the member encodings and the path copy, and destroys the
    /// batch value itself, because `createBatch` allocates it. The
    /// partition key slice stays the caller's.
    pub fn deinit(self: *EventDataBatch) void {
        self.batch.deinit();
        self.gpa.free(self.path);
        self.gpa.destroy(self);
    }

    /// Returns the number of events the batch holds.
    pub fn len(self: *const EventDataBatch) usize {
        return self.batch.len();
    }

    /// Returns true when the batch holds no events.
    pub fn isEmpty(self: *const EventDataBatch) bool {
        return self.batch.isEmpty();
    }

    /// Returns the encoded size the batch has reached, in bytes.
    pub fn size(self: *const EventDataBatch) u64 {
        return self.batch.size();
    }

    /// Tries to add one event to the batch.
    ///
    /// Returns false when the event does not fit, and the batch stays
    /// exactly as it was. An event that carries no message id gets an auto
    /// generated UUID version 4 (fold r-producer F1); the id lives only for
    /// the encoding, and the buffer is freed before this call returns.
    pub fn tryAdd(self: *EventDataBatch, event: event_data.EventData) event_data.BatchError!bool {
        if (event.message_id != null) return self.batch.tryAdd(event);

        const id = try newMessageId(self.gpa, self.io);
        defer self.gpa.free(id);
        return self.batch.tryAdd(.{
            .body = event.body,
            .message_id = id,
            .content_type = event.content_type,
            .properties = event.properties,
            .partition_key = event.partition_key,
        });
    }
};

// -------------------------------------------------------------------------
// Tests
// -------------------------------------------------------------------------

const testing = std.testing;

test "the max size resolution keeps a caller max that fits, boundary inclusive" {
    // No caller size means the link max.
    try testing.expectEqual(@as(u64, 1_048_576), try resolveMaxSize(null, 1_048_576, null));
    // A caller max below the link max is kept.
    try testing.expectEqual(@as(u64, 1024), try resolveMaxSize(1024, 1_048_576, null));
    // The boundary is inclusive: equal to the link max is allowed.
    try testing.expectEqual(@as(u64, 1_048_576), try resolveMaxSize(1_048_576, 1_048_576, null));
}

test "the max size resolution refuses zero and over-link-max without clamping" {
    var diag = errors.Diagnostic.init(testing.allocator);
    defer diag.deinit();

    // Zero is refused, and the diagnostic carries the two numbers.
    try testing.expectError(error.InvalidBatchSize, resolveMaxSize(0, 1024, &diag));
    try testing.expectEqual(@as(?u64, 0), diag.requested);
    try testing.expectEqual(@as(?u64, 1024), diag.max_allowed);

    // An over-link-max request is refused, never clamped to the link max.
    try testing.expectError(error.InvalidBatchSize, resolveMaxSize(2048, 1024, &diag));
    try testing.expectEqual(@as(?u64, 2048), diag.requested);
    try testing.expectEqual(@as(?u64, 1024), diag.max_allowed);
}

test "the max size resolution fails a batch when the link reports no max" {
    // A batch cannot be sized without the link max. Single sends skip the
    // check instead; that rule lives in the send path, not here.
    try testing.expectError(error.NoLinkMaxMessageSize, resolveMaxSize(null, null, null));
    try testing.expectError(error.NoLinkMaxMessageSize, resolveMaxSize(1024, null, null));
}

test "the partition id and the partition key are mutually exclusive" {
    // Owner decision D21: both Zig paths enforce the rule.
    try validateTargeting(null, null);
    try validateTargeting("0", null);
    try validateTargeting(null, "key");
    try testing.expectError(error.ArgumentError, validateTargeting("0", "key"));
}

test "the generated message id is a UUID version 4 in the standard form" {
    const id = try newMessageId(testing.allocator, testing.io);
    defer testing.allocator.free(id);

    try testing.expectEqual(@as(usize, 36), id.len);
    const dash_positions = [_]usize{ 8, 13, 18, 23 };
    for (dash_positions) |at| try testing.expectEqual(@as(u8, '-'), id[at]);
    for (id, 0..) |c, i| {
        if (std.mem.indexOfScalar(usize, &dash_positions, i) != null) continue;
        try testing.expect(std.ascii.isHex(c));
    }
    // The version nibble is 4, and the variant nibble is 8, 9, a, or b.
    try testing.expectEqual(@as(u8, '4'), id[14]);
    try testing.expect(std.mem.indexOfScalar(u8, "89ab", id[19]) != null);
}

test "an accepted outcome and an unnamed settle are successes" {
    // Owner decision D20: accepted is success, and a settled delivery that
    // names no state is treated the same way.
    try testing.expectEqual(@as(?Failure, null), outcomeFailure(.{ .accepted = .{} }));
    try testing.expectEqual(@as(?Failure, null), outcomeFailure(.none));
}

test "a modified or released outcome is SendNotAccepted, never an Ok with a warning" {
    // Owner decision D20 of epic #40 is strict. This test fails a future
    // "fix" that adopts the lenient Rust rule.
    const modified = outcomeFailure(.{ .modified = .{} }).?;
    try testing.expectEqual(error.SendNotAccepted, modified.err);
    try testing.expectEqual(errors.RecoveryAction.terminal, modified.action);

    const released = outcomeFailure(.{ .released = .{} }).?;
    try testing.expectEqual(error.SendNotAccepted, released.err);
    try testing.expectEqual(errors.RecoveryAction.terminal, released.action);
}

test "a rejected outcome maps through the error table" {
    // The condition drives both the error kind and the retry action.
    const busy = outcomeFailure(.{
        .rejected = .{
            .error_condition = .{
                .condition = amqp.Symbol.of("com.microsoft:server-busy"),
                .description = "busy",
            },
        },
    }).?;
    try testing.expectEqual(error.ServiceBusy, busy.err);
    try testing.expectEqual(errors.RecoveryAction.retry, busy.action);

    const unauthorized = outcomeFailure(.{
        .rejected = .{
            .error_condition = .{
                .condition = amqp.Symbol.of("amqp:unauthorized-access"),
                .description = null,
            },
        },
    }).?;
    try testing.expectEqual(error.Unauthorized, unauthorized.err);
    try testing.expectEqual(errors.RecoveryAction.terminal, unauthorized.action);

    // A rejection that names no condition is terminal.
    const bare = outcomeFailure(.{ .rejected = .{} }).?;
    try testing.expectEqual(error.ServiceCommunicationProblem, bare.err);
    try testing.expectEqual(errors.RecoveryAction.terminal, bare.action);
}

test "tryAdd stamps a UUID v4 message id on an event that carries none" {
    const path = try testing.allocator.dupe(u8, "the-hub");
    // `createBatch` allocates the batch and `deinit` destroys it, so the
    // unit test builds the batch the same way.
    var heap = try testing.allocator.create(EventDataBatch);
    heap.* = .{
        .gpa = testing.allocator,
        .io = testing.io,
        .batch = event_data.Batch.init(testing.allocator, 4096, null),
        .path = path,
    };
    defer heap.deinit();
    const batch = heap;

    // The event carries no id, so tryAdd generates one.
    try testing.expect(try batch.tryAdd(.{ .body = "stamped" }));
    var envelope = try batch.batch.takeEnvelope();
    defer envelope.deinit();
    const id = envelope.message.properties.?.message_id.?;
    try testing.expect(id == .string);
    try testing.expectEqual(@as(usize, 36), id.string.len);
    try testing.expectEqual(@as(u8, '4'), id.string[14]);

    // An event that carries an id keeps it.
    try testing.expect(try batch.tryAdd(.{ .body = "kept", .message_id = "mine" }));
    var second = try batch.batch.takeEnvelope();
    defer second.deinit();
    const kept = second.message.properties.?.message_id.?;
    try testing.expect(kept == .string);
    try testing.expectEqualStrings("mine", kept.string);
}

test "an event that does not fit leaves the batch unchanged through tryAdd" {
    const path = try testing.allocator.dupe(u8, "the-hub");
    var heap = try testing.allocator.create(EventDataBatch);
    heap.* = .{
        .gpa = testing.allocator,
        .io = testing.io,
        .batch = event_data.Batch.init(testing.allocator, 100, null),
        .path = path,
    };
    defer heap.deinit();
    const batch = heap;

    try testing.expect(try batch.tryAdd(.{ .body = &([_]u8{'x'} ** 50) }));
    try testing.expect(!try batch.tryAdd(.{ .body = &([_]u8{'y'} ** 200) }));
    try testing.expectEqual(@as(usize, 1), batch.len());
}

test "the attach properties carry the entity type and the timeout hint" {
    var props: [2]amqp.MapEntry = undefined;
    attachProperties(&props);

    try testing.expect(props[0].key == .symbol);
    try testing.expectEqualStrings("com.microsoft:entity-type", props[0].key.symbol);
    try testing.expect(props[0].value == .uint);
    try testing.expectEqual(@as(u32, 7), props[0].value.uint);

    try testing.expect(props[1].key == .symbol);
    try testing.expectEqualStrings("com.microsoft:timeout", props[1].key.symbol);
    try testing.expect(props[1].value == .uint);
    try testing.expect(props[1].value.uint > 0);
}

test "the destination path is the hub or the hub partition path" {
    const hub = try destinationPath(testing.allocator, "the-hub", null);
    defer testing.allocator.free(hub);
    try testing.expectEqualStrings("the-hub", hub);

    const partition = try destinationPath(testing.allocator, "the-hub", "3");
    defer testing.allocator.free(partition);
    try testing.expectEqualStrings("the-hub/Partitions/3", partition);
}
