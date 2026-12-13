//! The partition receiver of the SDK: design.md step 19.
//!
//! `PartitionReceiver` is built from a `Client` and reads one partition of
//! one consumer group. It attaches an `amqp.Receiver` to the source path
//! `{hub}/ConsumerGroups/{group}/Partitions/{pid}` with a selector filter
//! that carries the start position, after the CBS authorization of the
//! endpoint audience. Every vendor name this file uses lives here: the
//! annotation keys of the filter, the link properties, the capability, and
//! the selector filter descriptor. The `amqp` module knows none of them.
//!
//! # The positions and the filter
//!
//! `EventPosition` names where the read starts. The filter expression
//! follows the reference client (fold r-receiver F1): the value is
//! single-quoted for the offset and the sequence number, the enqueued time
//! is a bare number, and the spacing is normalized to one space between the
//! operator and the value. `earliest` is the offset `-1`, exclusive, and
//! `latest` is the offset `@latest`, exclusive. The `inclusive` flag
//! belongs to the offset, the sequence number, and the enqueued time
//! (owner decision D25). The unit tests pin the exact strings.
//!
//! # The attach
//!
//! The attach is EAGER (owner decision D24): `init` runs the CBS
//! authorization and the attach before it returns, so an authorization
//! failure or an unknown consumer group or partition surfaces where the
//! caller is, and not on a later receive. The link settles on receipt: the
//! receiver asks for the settled settlement mode and accepts each
//! unsettled delivery as it arrives, so a consumer that crashes after the
//! prefetch has buffered events loses them. The delivery model is
//! at-most-once per in-flight window, and users must not expect
//! redelivery.
//!
//! The attach frame carries the .NET-derived link properties
//! `com.microsoft:entity-type = 8`, `com.microsoft:receiver-name` set to
//! the link identifier, and `com.microsoft:epoch` set to the owner level
//! when one is given. When tracking is on, the attach adds the desired
//! capability `com.microsoft:enable-receiver-runtime-metric`. That
//! capability is a .NET-protocol feature with no Rust SDK counterpart
//! (owner decision D12): do not remove it for lacking one. The fallback
//! when a service does not honor it is the management read
//! `getPartitionProperties`.
//!
//! # The receive path
//!
//! `receiveBatch(max_count, max_wait_ms)` drains up to `max_count` events.
//! `max_wait_ms` waits for the FIRST event only: once an event arrives,
//! the remaining events are taken from the queue without a wait, so
//! available events are included regardless of the timeout (owner
//! decision D9). An empty result after `max_wait_ms` is a normal return
//! and never an error, which matches `AmqpConsumer.cs:313-319`. This is a
//! deliberate divergence from the Rust SDK, where a receive timeout is a
//! terminal stream error.
//!
//! # The recovery path
//!
//! The drain runs inside the recovery engine of design.md step 20
//! (`recoverable.zig`). A link level failure classifies through the
//! recovery action taxonomy: a terminal failure surfaces without retry, and
//! a reconnect action re-attaches the link with the source filter rewritten
//! from the tracked cursor and resumes the drain. A connection level
//! failure deadens the session: the dead link dies first, the client
//! re-dials (`Client.ensureLive`, the connection level of step 20), and the
//! re-attach lands on the fresh session with its CBS audience
//! re-authorized. The episode rules of owner decision D18 apply: the
//! delivery wait is excluded from the total elapsed budget, a failure after
//! a ten second healthy wait resets the episode, and every receive call
//! gets a fresh budget. The engine emits the structured lifecycle events of
//! fold E8: one terminal event per give-up and one info event on a success
//! after retries.
//!
//! Events that the drain settled before a failure are lost with it: the
//! link settles on receipt, and the delivery model is at-most-once per
//! in-flight window. The re-attach resumes after the cursor, so no event
//! is re-read.
//!
//! # The resume cursor
//!
//! The receiver tracks its current position so that the recovery layer of
//! design.md step 20 can reattach and resume (owner decision D23: the
//! cursor is per receiver, with no shared per-path cell). The update rule:
//! the offset of a received event, exclusive, is preferred; a sequence
//! number, exclusive, comes next; and when an event carries neither, the
//! previous cursor is retained. An explicit `close` resets the tracked
//! position.
//!
//! # The close races
//!
//! Closing the receiver cancels a pending receive: the close detaches the
//! link, the link ends, the wait wakes, and the wake maps to
//! `error.ReceiverClosed`, a terminal error. A delivery that becomes ready
//! after close is discarded, not surfaced. A second close is a no-op.
//!
//! # The stolen link
//!
//! An epoch displacement detaches the link with `amqp:link:stolen`. The
//! receiver walks the condition of the link failure and maps it to
//! `error.ConsumerDisconnected`. The error is terminal: the recovery layer
//! must never retry a stolen receiver (fold r-receiver F6; step 20 owns
//! the recovery side, and the receive path override in `receiveAction`
//! makes the displacement terminal on this path).
//!
//! # Ownership
//!
//! The receiver borrows the client: its session and its CBS client. Free
//! the receiver before the client. A `ReceivedEventBatch` owns the
//! deliveries that keep the decoded events alive; free it after the caller
//! is done reading the events.

const std = @import("std");
const amqp = @import("amqp");
const client_mod = @import("client.zig");
const credential_mod = @import("auth/credential.zig");
const cbs = @import("auth/cbs.zig");
const errors = @import("errors.zig");
const event_data = @import("event_data.zig");
const recoverable = @import("recoverable.zig");

const Allocator = std.mem.Allocator;
const Io = std.Io;

// -------------------------------------------------------------------------
// The wire names
// -------------------------------------------------------------------------

/// The number of messages the receiver asks for when the caller names no
/// prefetch. The reference client overrides the AMQP default of 100 with
/// 300 (fold r-receiver F4).
pub const default_prefetch: u32 = 300;

/// The consumer group the receiver reads when the caller names none.
pub const default_consumer_group = "$Default";

/// The filter annotation that carries the offset of an event.
pub const annotation_offset = "amqp.annotation.x-opt-offset";
/// The filter annotation that carries the sequence number of an event.
pub const annotation_sequence_number = "amqp.annotation.x-opt-sequence-number";
/// The filter annotation that carries the enqueued time of an event.
pub const annotation_enqueued_time = "amqp.annotation.x-opt-enqueued-time";

/// The descriptor of the selector filter entry of the source. The filter
/// entry is built through the generic `amqp.StringFilter` helper, and this
/// is the one vendor name the helper needs.
pub const selector_filter_descriptor = "apache.org:selector-filter:string";

/// The link property that names the entity kind of a receiving link. The
/// value 8 is the event hub consumer entity, from the .NET
/// `AmqpConnectionScope.cs`.
pub const entity_type_property = "com.microsoft:entity-type";
/// The event hub consumer entity type value of the
/// `com.microsoft:entity-type` link property.
pub const entity_type_value: u32 = 8;
/// The link property that names the receiver link.
pub const receiver_name_property = "com.microsoft:receiver-name";
/// The link property that carries the owner level, so a receiver with a
/// higher level displaces a receiver with a lower one.
pub const epoch_property = "com.microsoft:epoch";

/// The desired capability that turns on the last-enqueued runtime metrics
/// on the delivery annotations. A .NET-protocol feature with no Rust SDK
/// counterpart (owner decision D12): keep it.
pub const runtime_metric_capability = "com.microsoft:enable-receiver-runtime-metric";

// -------------------------------------------------------------------------
// The start position
// -------------------------------------------------------------------------

/// Where a partition read starts.
///
/// The `inclusive` flag switches the filter operator between `>` and
/// `>=`. It belongs to the offset, the sequence number, and the enqueued
/// time (owner decision D25). The enqueued time is milliseconds after the
/// Unix epoch.
pub const EventPosition = union(enum) {
    /// The start of the partition: the offset `-1`, exclusive.
    earliest,
    /// The end of the partition at attach time: the offset `@latest`,
    /// exclusive. This is the default start position.
    latest,
    /// A named offset, as the service spelled it in an earlier event.
    offset: struct { value: []const u8, inclusive: bool },
    /// A named sequence number.
    sequence_number: struct { value: i64, inclusive: bool },
    /// A named enqueued time, in milliseconds after the Unix epoch.
    enqueued_time: struct { value: i64, inclusive: bool },
};

/// Resolves the start position: a null position means `.latest`, the
/// documented default, exclusive.
pub fn resolveStartPosition(position: ?EventPosition) EventPosition {
    return position orelse .latest;
}

/// Resolves the consumer group: a null group means `"$Default"`, the
/// documented default.
pub fn resolveConsumerGroup(group: ?[]const u8) []const u8 {
    return group orelse default_consumer_group;
}

/// Builds the selector filter expression of one start position.
///
/// The exact strings follow the reference client with the spacing
/// normalized (fold r-receiver F1): the operator, one space, then the
/// value. The offset and the sequence number values are single-quoted;
/// the enqueued time is a bare number. `earliest` is the offset `-1`,
/// exclusive, and `latest` is the offset `@latest`, exclusive. The caller
/// owns the result; `init` frees it when the attach returns.
pub fn filterExpression(gpa: Allocator, position: EventPosition) Allocator.Error![]u8 {
    return switch (position) {
        .earliest => gpa.dupe(u8, annotation_offset ++ " > '-1'"),
        .latest => gpa.dupe(u8, annotation_offset ++ " > '@latest'"),
        .offset => |o| std.fmt.allocPrint(
            gpa,
            "{s} {s} '{s}'",
            .{ annotation_offset, if (o.inclusive) ">=" else ">", o.value },
        ),
        .sequence_number => |s| std.fmt.allocPrint(
            gpa,
            "{s} {s} '{d}'",
            .{ annotation_sequence_number, if (s.inclusive) ">=" else ">", s.value },
        ),
        .enqueued_time => |t| std.fmt.allocPrint(
            gpa,
            "{s} {s} {d}",
            .{ annotation_enqueued_time, if (t.inclusive) ">=" else ">", t.value },
        ),
    };
}

/// Builds the source path of one partition of one consumer group:
/// `{hub}/ConsumerGroups/{group}/Partitions/{pid}`. The caller owns the
/// result.
pub fn sourcePath(
    gpa: Allocator,
    hub: []const u8,
    group: []const u8,
    partition_id: []const u8,
) Allocator.Error![]u8 {
    return std.fmt.allocPrint(
        gpa,
        "{s}/ConsumerGroups/{s}/Partitions/{s}",
        .{ hub, group, partition_id },
    );
}

// -------------------------------------------------------------------------
// The delegated credential
// -------------------------------------------------------------------------

/// The credential shim the receiver hands to the CBS client.
///
/// The CBS layer takes ownership of the credential it authorizes with, and
/// the client owns its one credential and frees it in its own teardown.
/// This shim delegates `getToken` to the client credential and frees
/// nothing. The producer client of design.md step 18 carries the same
/// shim for its own senders.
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
// The receiver
// -------------------------------------------------------------------------

/// The kind of the tracked resume position.
const PositionKind = enum {
    /// No event carried a position yet.
    none,
    /// The offset of the last positioned event, exclusive.
    offset,
    /// The sequence number of the last positioned event, exclusive.
    sequence_number,
};

/// The errors of `amqp.Receiver.attach`: the link registration and attach
/// reasons, the session reasons, cancelation, and allocation.
const ReceiverAttachError = amqp.link.RegisterError ||
    amqp.link.AttachError ||
    Io.ConcurrentError ||
    Allocator.Error;

/// The errors of `receiveBatch`. `ReceiverClosed` is the terminal error of
/// the close races, and `ConsumerDisconnected` is the terminal error of an
/// epoch displacement.
pub const ReceiveBatchError = Allocator.Error ||
    event_data.ReceiveError ||
    errors.EventHubsError ||
    error{ReceiverClosed};

/// One batch of events a receiver got back, with the last enqueued
/// properties when tracking is on.
///
/// Every event borrows from the deliveries the batch holds: the decoded
/// message of a delivery keeps the slices of its event alive. Read the
/// events, copy what you keep, and free the batch. `last_enqueued.offset`
/// borrows from the same deliveries.
pub const ReceivedEventBatch = struct {
    /// The events of the batch, in arrival order. Empty when `max_wait`
    /// passed with no event, which is a normal return and not an error.
    events: []const event_data.ReceivedEventData = &.{},
    /// The last enqueued position of the partition, from the delivery
    /// annotations, when tracking is on. Null otherwise.
    last_enqueued: ?event_data.LastEnqueuedProperties = null,
    /// The deliveries that keep the decoded events alive. The batch owns
    /// them and frees them with `deinit`.
    deliveries: []amqp.Delivery = &.{},
    /// The allocator that owns the slices above.
    gpa: Allocator,

    /// Frees the deliveries and the two slices. Call it after the caller
    /// is done reading the events.
    pub fn deinit(self: *ReceivedEventBatch) void {
        for (self.deliveries) |delivery| delivery.deinit();
        if (self.events.len > 0) self.gpa.free(self.events);
        if (self.deliveries.len > 0) self.gpa.free(self.deliveries);
        self.* = undefined;
    }
};

/// The partition receiver: one attached receiving link on the session of
/// the client it borrows.
///
/// Build it with `init`, end the link with `close`, and free it with
/// `deinit`. Free the receiver before the client.
pub const PartitionReceiver = struct {
    gpa: Allocator,
    io: Io,
    /// The client the receiver borrows: the session and the CBS client.
    client: *client_mod.Client,
    /// The attached receiving link, or null when the link died and the
    /// recovery re-attach has not landed yet: the dead link dies before
    /// the client re-dials, so a failed re-attach leaves the receiver
    /// without a link, and the next receive re-attaches through the
    /// engine.
    receiver: ?*amqp.Receiver,
    /// The link identifier, carried by the `com.microsoft:receiver-name`
    /// link property. The receiver owns the copy.
    identifier: []u8,
    /// The source path. The receiver owns the copy.
    source: []u8,
    /// The CBS audience of the source path. The receiver owns the copy,
    /// and `deinit` removes it from the CBS registry.
    audience: []u8,
    /// The credential shim the CBS authorization runs through.
    shim: *DelegatedCredential,
    /// The CBS client the audience was last authorized against. A re-dial
    /// replaces the CBS client, and the fresh registry holds no token, so
    /// the re-attach re-authorizes whenever this pointer differs from the
    /// live one. The comparison is a pointer value: the retired bundles
    /// stay allocated until the client teardown, so a freed CBS client is
    /// never reused and the pointer never aliases a live one.
    authorized_cbs: ?*cbs.CbsClient = null,
    /// True when the attach asked for the last-enqueued runtime metrics.
    track_last_enqueued: bool,

    /// The sticky closed flag of the close races. `close` sets it before
    /// the detach, and a second `close` is a no-op.
    closed: std.atomic.Value(bool),

    /// The attach options the recovery re-attach reuses.
    options: Options = .{},
    /// The start position the receiver was built with. The recovery
    /// re-attach falls back to it when no event carried a position yet.
    initial_position: EventPosition = .latest,

    /// The kind of the tracked resume position.
    position_kind: PositionKind = .none,
    /// The tracked offset, exclusive. The receiver owns the copy.
    position_offset: ?[]u8 = null,
    /// The tracked sequence number, exclusive.
    position_sequence: ?i64 = null,

    /// Builds a receiver for one partition of one consumer group.
    ///
    /// The call is eager (owner decision D24): it authorizes the endpoint
    /// audience over CBS, attaches the receiving link with the filter of
    /// `starting_position`, and returns only when the link is attached. An
    /// authorization failure or an unknown consumer group or partition
    /// surfaces here, where the caller is. A null `consumer_group` means
    /// `"$Default"`, and a null `starting_position` means `.latest`.
    ///
    /// The call returns `anyerror`, like the producer paths of step 18:
    /// the CBS authorization is an `anyerror` call, and the attach errors
    /// carry the reasons of the `amqp` receiver.
    ///
    /// The slices are copied: the caller frees none of them.
    pub fn init(
        gpa: Allocator,
        io: Io,
        client: *client_mod.Client,
        consumer_group: ?[]const u8,
        partition_id: []const u8,
        starting_position: ?EventPosition,
        options: Options,
        diag: ?*errors.Diagnostic,
    ) anyerror!*PartitionReceiver {
        const intern = client.internals();
        if (intern.closed) return error.ClientClosed;

        const group = resolveConsumerGroup(consumer_group);
        const position = resolveStartPosition(starting_position);

        const source = try sourcePath(gpa, intern.event_hub, group, partition_id);
        errdefer gpa.free(source);

        const audience = try std.fmt.allocPrint(
            gpa,
            "amqps://{s}/{s}",
            .{ intern.fqdn, source },
        );
        errdefer gpa.free(audience);

        const shim = try gpa.create(DelegatedCredential);
        shim.* = .{ .inner = intern.credential };
        errdefer gpa.destroy(shim);

        // The audience is authorized before the attach, so the service has
        // armed it for the link that names it.
        try intern.cbs_client.authorize(audience, shim.value(), diag);

        // The authorization landed, so every failure from here on must
        // remove the audience from the registry.
        errdefer intern.cbs_client.deauthorize(audience);

        const filter = try filterExpression(gpa, position);
        // The filter text lives until the attach returns: the attach frame
        // carries its own copy. The flag keeps the defer below from
        // double-freeing it on the success path.
        var filter_live = true;
        defer if (filter_live) gpa.free(filter);

        var name_buf: [amqp.link.name_len]u8 = undefined;
        const identifier = try gpa.dupe(u8, amqp.link.generateName(io, &name_buf));
        errdefer gpa.free(identifier);

        const receiver = try attachReceiver(.{
            .session = intern.session,
            .source = source,
            .identifier = identifier,
            .filter_expression = filter,
            .options = options,
        });
        filter_live = false;
        gpa.free(filter);

        const self = try gpa.create(PartitionReceiver);
        self.* = .{
            .gpa = gpa,
            .io = io,
            .client = client,
            .receiver = receiver,
            .identifier = identifier,
            .source = source,
            .audience = audience,
            .shim = shim,
            .authorized_cbs = intern.cbs_client,
            .track_last_enqueued = options.track_last_enqueued,
            .closed = .init(false),
            .options = options,
            .initial_position = position,
        };
        return self;
    }

    /// Closes the receiver and ends its link.
    ///
    /// The call is the first half of the close races: it sets the sticky
    /// closed flag, resets the tracked position (the resume-cursor rule:
    /// an explicit close resets), and detaches the link. A pending receive
    /// wakes on the end of the link and returns `error.ReceiverClosed`, a
    /// terminal error. A delivery that becomes ready after close is
    /// discarded, not surfaced. A second close is a no-op.
    ///
    /// Call `deinit` after `close` to free the value.
    pub fn close(self: *PartitionReceiver) void {
        // A second close is a no-op: the flag was already set.
        if (self.closed.swap(true, .acq_rel)) return;
        // An explicit close resets the tracked position. A receive that is
        // still in flight discards its delivery on the closed flag below,
        // so no update races with this reset in the supported use.
        self.freePosition();
        // The detach ends the link: a pending receive wakes on the end and
        // maps to `error.ReceiverClosed`. The handshake is best effort. A
        // receiver without a link (a failed re-attach) has nothing to end.
        if (self.receiver) |receiver| receiver.detach(.{ .closed = true }) catch {};
    }

    /// Free the receiver and every resource it owns.
    ///
    /// The call detaches the link politely, on a best-effort basis, then
    /// removes the audience from the CBS registry and frees the shim, the
    /// copies, and the value. Free the receiver before the client: the
    /// detach runs on a handle the client owns. Call `close` first for an
    /// orderly end; `deinit` after `close` only frees the value.
    pub fn deinit(self: *PartitionReceiver) void {
        // A receiver without a link (a failed re-attach) frees nothing on
        // the wire.
        if (self.receiver) |receiver| {
            receiver.detach(.{}) catch {};
            receiver.deinit();
            self.receiver = null;
        }

        self.client.internals().cbs_client.deauthorize(self.audience);
        self.gpa.free(self.audience);
        self.gpa.free(self.identifier);
        self.gpa.free(self.source);
        self.freePosition();
        self.gpa.destroy(self.shim);
        self.gpa.destroy(self);
    }

    /// Drains up to `max_count` events, blocking up to `max_wait_ms` for
    /// the first one.
    ///
    /// `max_wait_ms` waits for the FIRST event only (owner decision D9):
    /// once an event arrives, the rest of the window is taken without a
    /// wait, so available events are included regardless of the timeout.
    /// An empty result after `max_wait_ms` is a normal return and never an
    /// error, which matches `AmqpConsumer.cs:313-319` and diverges from
    /// the Rust SDK, where a receive timeout is a terminal error.
    ///
    /// Each received event advances the tracked position: the offset,
    /// exclusive, is preferred; the sequence number, exclusive, comes
    /// next; and an event that carries neither retains the previous
    /// position. When tracking is on, the batch carries the last enqueued
    /// properties from the delivery annotations.
    ///
    /// The batch owns the deliveries that keep the events alive. Free it
    /// with `deinit` after reading the events.
    pub fn receiveBatch(
        self: *PartitionReceiver,
        max_count: u32,
        max_wait_ms: u64,
        diag: ?*errors.Diagnostic,
    ) ReceiveBatchError!ReceivedEventBatch {
        if (max_count == 0) return .{ .gpa = self.gpa };
        if (self.closed.load(.acquire)) return error.ReceiverClosed;
        if (self.client.internals().closed) return error.ClientClosed;
        // A link failure that arrived before the call surfaces at once
        // when it is terminal: a stolen link is a displacement, and the
        // receiver never re-attaches one. A connection level failure
        // carries no condition and reconnects: it falls through to the
        // recovery engine below, which re-dials through the client and
        // re-attaches with the cursor.
        if (self.receiver) |receiver| {
            if (receiver.failure() != null and self.receiveAction() == .terminal) {
                return self.receiveFailed(diag);
            }
        }

        // The drain runs inside the recovery engine of design.md step 20.
        // A link level failure classifies through the recovery action
        // taxonomy: a terminal failure surfaces without retry, and a
        // reconnect action re-attaches with the source filter rewritten
        // from the tracked cursor and resumes the drain. The episode rules
        // of owner decision D18 apply: the delivery wait is excluded from
        // the budget, a failure after a healthy wait resets the episode,
        // and every receive call gets a fresh budget.
        var state = DrainState{};
        errdefer state.free(self.gpa);

        var op = DrainOp{
            .rcv = self,
            .max_count = max_count,
            .max_wait_ms = max_wait_ms,
            .diag = diag,
            .state = &state,
        };
        var factory_ctx = ReceiverFactoryCtx{ .rcv = self };
        var engine = recoverable.Recoverable(amqp.Receiver).init(
            recoverable.systemConfig(&self.io),
            self.io,
            &factory_ctx,
            createReceiverLink,
            null,
            null,
        );
        // The live link is the first acquisition: the engine starts from
        // it instead of re-attaching.
        engine.current = self.receiver;

        engine.run(DrainOp, &op, classifyDrain, &op, .receive) catch |err| {
            return mapReceiveError(err, &op);
        };

        const owned_events = try state.events.toOwnedSlice(self.gpa);
        const owned_deliveries = try state.deliveries.toOwnedSlice(self.gpa);
        return .{
            .events = owned_events,
            .last_enqueued = state.last_enqueued,
            .deliveries = owned_deliveries,
            .gpa = self.gpa,
        };
    }

    /// Returns the tracked resume position, or null when no event has
    /// carried a position yet or an explicit `close` reset it. The offset
    /// slice lives until the next update, a `close`, or `deinit`.
    pub fn currentPosition(self: *const PartitionReceiver) ?EventPosition {
        return switch (self.position_kind) {
            .none => null,
            .offset => .{ .offset = .{
                .value = self.position_offset.?,
                .inclusive = false,
            } },
            .sequence_number => .{ .sequence_number = .{
                .value = self.position_sequence.?,
                .inclusive = false,
            } },
        };
    }

    // ---------------------------------------------------------------------
    // The internals
    // ---------------------------------------------------------------------

    /// Advances the tracked position from one received event: the offset,
    /// exclusive, is preferred; the sequence number, exclusive, comes
    /// next; and an event that carries neither retains the previous
    /// position (resume-cursor rule). An offset that cannot be copied
    /// leaves the previous position in place.
    fn updatePosition(self: *PartitionReceiver, event: event_data.ReceivedEventData) void {
        if (event.offset) |offset| {
            const copy = self.gpa.dupe(u8, offset) catch return;
            if (self.position_offset) |old| self.gpa.free(old);
            self.position_offset = copy;
            self.position_sequence = null;
            self.position_kind = .offset;
        } else if (event.sequence_number) |sequence| {
            if (self.position_offset) |old| self.gpa.free(old);
            self.position_offset = null;
            self.position_sequence = sequence;
            self.position_kind = .sequence_number;
        }
    }

    /// Frees the tracked position and resets it to none.
    fn freePosition(self: *PartitionReceiver) void {
        if (self.position_offset) |offset| self.gpa.free(offset);
        self.position_offset = null;
        self.position_sequence = null;
        self.position_kind = .none;
    }

    /// Maps a failed receive to the error the caller sees. A closed
    /// receiver is terminal `ReceiverClosed`. A link failure that carries
    /// a condition walks that condition: `amqp:link:stolen` maps to
    /// `ConsumerDisconnected`, a terminal error the recovery layer must
    /// never retry, and every other condition maps through the error
    /// table. A failure without a condition is a communication problem.
    fn receiveFailed(self: *PartitionReceiver, diag: ?*errors.Diagnostic) ReceiveBatchError {
        if (self.closed.load(.acquire)) return error.ReceiverClosed;
        const receiver = self.receiver orelse return error.ServiceCommunicationProblem;
        const failure = receiver.failure() orelse return error.ServiceCommunicationProblem;
        const symbol = failure.condition orelse return error.ServiceCommunicationProblem;

        const condition: amqp.performatives.ErrorCondition = .{
            .condition = amqp.Symbol.of(symbol),
            .description = failure.description,
        };
        if (diag) |d| d.fill(condition) catch return error.OutOfMemory;

        // The error table maps `amqp:link:stolen` to
        // `ConsumerDisconnected`; the table is the single spelling of the
        // rule that a displaced receiver is terminal.
        return errors.classifyError(condition);
    }

    /// Classifies the current link failure for the recovery layer. The
    /// receive-path override of the taxonomy: `amqp:link:stolen` is
    /// terminal, so a displaced receiver surfaces
    /// `error.ConsumerDisconnected` instead of silently re-attaching. The
    /// condition check reads the link failure condition directly: the Zig
    /// error model has no wrapper chains, so the condition the link
    /// reports is the condition that arrived (wrapper discipline of step
    /// 14). A failure that carries no condition is a transport level
    /// failure and reconnects the link.
    fn receiveAction(self: *PartitionReceiver) errors.RecoveryAction {
        // An explicit close ends all recovery (owner decision D26): a
        // closed receiver never re-attaches. A receiver without a link
        // carries no failure to read: the engine re-attaches it.
        if (self.closed.load(.acquire)) return .terminal;
        const receiver = self.receiver orelse return .reconnect_link;
        const failure = receiver.failure() orelse return .reconnect_link;
        const symbol = failure.condition orelse return .reconnect_link;
        const cond = errors.conditionFromSymbol(symbol);
        if (cond == .link_stolen) return .terminal;
        return errors.recoverAction(cond);
    }

    /// Re-attaches the receiving link after a recovery action, with the
    /// source filter rewritten from the tracked cursor: the offset,
    /// exclusive, is preferred; the sequence number, exclusive, comes
    /// next; and when no event carried a position, the start position the
    /// receiver was built with is retained.
    ///
    /// The dead link dies first, while its session is still alive: the
    /// local free of a link gives the handle back to the session, so the
    /// link cannot outlive the session it was built on. The client then
    /// ensures the connection, which is the connection level of the
    /// recovery of design.md step 20: a connection failure deadens the
    /// session this link lived on, and the client re-dials before the
    /// re-attach. A re-dial replaces the CBS client, and its registry is
    /// empty, so the audience is re-authorized before the attach (the CBS
    /// re-authorization of the reconnect_connection row of owner decision
    /// D28). A re-attach that fails leaves the receiver without a link:
    /// the next receive re-attaches through the engine, and the teardown
    /// path is safe.
    fn reattachForRecovery(self: *PartitionReceiver) anyerror!*amqp.Receiver {
        const intern = self.client.internals();
        if (intern.closed) return error.ClientClosed;

        // The dead link dies before the client re-dials: the detach is
        // best effort, and the local free runs on the live session.
        if (self.receiver) |dead| {
            dead.detach(.{}) catch {};
            dead.deinit();
            self.receiver = null;
        }

        // The connection level of the recovery: a dead bundle re-dials
        // here, so the re-attach lands on a fresh session.
        _ = try self.client.ensureLive();
        const fresh = self.client.internals();
        if (fresh.closed) return error.ClientClosed;

        // A re-dial replaces the CBS client, and the fresh registry holds
        // no token: the audience is re-authorized before the attach (the
        // CBS re-authorization of the reconnect_connection row of owner
        // decision D28). The check compares the CBS client the audience
        // was last authorized against, so a re-dial that another path
        // triggered also re-authorizes, and a failed authorization
        // retries on the next re-attach. The shim frees nothing, so the
        // re-authorization cannot free the credential state of the
        // receiver.
        if (self.authorized_cbs != fresh.cbs_client) {
            try fresh.cbs_client.authorize(self.audience, self.shim.value(), null);
            self.authorized_cbs = fresh.cbs_client;
        }

        // The source filter is rewritten from the cursor on every attach,
        // so the resume position survives the recovery.
        const position = self.currentPosition() orelse self.initial_position;
        const filter = try filterExpression(self.gpa, position);
        const receiver = attachReceiver(.{
            .session = fresh.session,
            .source = self.source,
            .identifier = self.identifier,
            .filter_expression = filter,
            .options = self.options,
        }) catch |err| {
            self.gpa.free(filter);
            return err;
        };
        self.gpa.free(filter);

        self.receiver = receiver;
        return receiver;
    }
};

// -------------------------------------------------------------------------
// The recovery internals of the receive path
// -------------------------------------------------------------------------

/// The drain accumulators of one `receiveBatch` call. The error exits free
/// them; the success path moves both buffers out with `toOwnedSlice`.
const DrainState = struct {
    deliveries: std.ArrayListUnmanaged(amqp.Delivery) = .empty,
    events: std.ArrayListUnmanaged(event_data.ReceivedEventData) = .empty,
    last_enqueued: ?event_data.LastEnqueuedProperties = null,

    /// Frees the deliveries collected so far and the two buffers.
    fn free(self: *DrainState, gpa: Allocator) void {
        for (self.deliveries.items) |delivery| delivery.deinit();
        self.deliveries.deinit(gpa);
        self.events.deinit(gpa);
    }
};

/// The drain operation the recovery engine runs. One `call` drains the
/// window on the live link; a failure records its mapped error and recovery
/// action, and the engine decides whether to re-attach or surface.
const DrainOp = struct {
    rcv: *PartitionReceiver,
    max_count: u32,
    max_wait_ms: u64,
    diag: ?*errors.Diagnostic,
    state: *DrainState,
    /// The recovery action of the last failure, read by `classifyDrain`.
    recorded: errors.RecoveryAction = .terminal,
    /// The mapped error of the last failure, what the caller sees when the
    /// engine gives up.
    last_error: ReceiveBatchError = error.ServiceCommunicationProblem,

    /// Drain one receive window: pull deliveries up to `max_count` within
    /// the wait budget, settle each delivery, and let the recovery engine
    /// classify any failure through the recorded action and error.
    pub fn call(self: *DrainOp, receiver: *amqp.Receiver, episode: *recoverable.Episode) anyerror!void {
        var received: u32 = 0;
        while (received < self.max_count) {
            // The wait belongs to the first event only; the rest of the
            // window drains without a wait.
            const timeout: Io.Timeout = if (received == 0)
                .{ .duration = .{ .raw = .fromMilliseconds(@intCast(self.max_wait_ms)), .clock = .awake } }
            else
                .{ .duration = .{ .raw = .fromMilliseconds(0), .clock = .awake } };

            const wait_start = Io.Timestamp.now(self.rcv.io, .real).toMilliseconds();
            const delivery = receiver.receive(timeout) catch |err| {
                if (err == error.OutOfMemory) return error.OutOfMemory;
                // Map the failure for the caller and classify it for the
                // engine: a terminal failure surfaces, a reconnect
                // re-attaches with the cursor filter.
                self.last_error = self.rcv.receiveFailed(self.diag);
                self.recorded = self.rcv.receiveAction();
                return self.last_error;
            } orelse break;

            // The delivery wait is excluded from the receive budget
            // (owner decision D18).
            if (received == 0) {
                const wait_end = Io.Timestamp.now(self.rcv.io, .real).toMilliseconds();
                episode.addDeliveryWait(@intCast(wait_end -| wait_start));
            }

            // A delivery that becomes ready after close is discarded, not
            // surfaced.
            if (self.rcv.closed.load(.acquire)) {
                delivery.deinit();
                self.last_error = error.ReceiverClosed;
                self.recorded = .terminal;
                return error.ReceiverClosed;
            }

            if (self.rcv.track_last_enqueued) {
                self.state.last_enqueued = event_data.LastEnqueuedProperties
                    .fromDeliveryAnnotations(delivery.message);
            }

            const event = event_data.ReceivedEventData.fromMessage(delivery.message) catch |err| {
                delivery.deinit();
                self.last_error = err;
                self.recorded = .terminal;
                return err;
            };
            self.rcv.updatePosition(event);

            self.state.deliveries.append(self.rcv.gpa, delivery) catch return error.OutOfMemory;
            self.state.events.append(self.rcv.gpa, event) catch return error.OutOfMemory;
            received += 1;
        }
    }
};

/// The classify function the engine calls: it reads the action the drain
/// operation recorded for the failure it just hit.
fn classifyDrain(ctx: *anyopaque, err: anyerror) errors.RecoveryAction {
    // The classify function reads the action the operation recorded; the
    // raw error value is only a hint.
    _ = @errorName(err);
    const op: *DrainOp = @ptrCast(@alignCast(ctx));
    return op.recorded;
}

/// Maps the engine error of a give-up to the caller error. The budget
/// exhaustion is the service timeout; every other give-up surfaces the
/// error the drain operation recorded.
fn mapReceiveError(err: anyerror, op: *const DrainOp) ReceiveBatchError {
    if (err == error.RecoveryBudgetExhausted) return error.ServiceTimeout;
    if (err == error.ClientClosed) return error.ClientClosed;
    return op.last_error;
}

/// The factory context of the recovery re-attach.
const ReceiverFactoryCtx = struct {
    rcv: *PartitionReceiver,
};

/// The recovery factory: re-attaches the receiving link with the source
/// filter rewritten from the tracked cursor. The dead link dies first, on a
/// best-effort basis.
fn createReceiverLink(ctx: *anyopaque) anyerror!*amqp.Receiver {
    const c: *ReceiverFactoryCtx = @ptrCast(@alignCast(ctx));
    return c.rcv.reattachForRecovery();
}

// -------------------------------------------------------------------------
// The receive-path classification override
// -------------------------------------------------------------------------

/// The options of `init`.
pub const Options = struct {
    /// The number of messages the receiver asks for. The default 300
    /// matches the reference client.
    prefetch: u32 = default_prefetch,
    /// The owner level, sent as `com.microsoft:epoch`. A receiver with a
    /// higher level displaces a receiver with a lower one, and the
    /// displaced receiver gets `error.ConsumerDisconnected`.
    owner_level: ?i64 = null,
    /// True when the attach asks for the last-enqueued runtime metrics
    /// through `com.microsoft:enable-receiver-runtime-metric`, a
    /// .NET-protocol feature with no Rust SDK counterpart (owner
    /// decision D12). The batch then carries `last_enqueued`.
    track_last_enqueued: bool = false,
};

/// The arguments of `attachReceiver`. Every slice must outlive the call.
const AttachArgs = struct {
    session: *amqp.Session,
    source: []const u8,
    identifier: []const u8,
    filter_expression: []const u8,
    options: Options,
};

/// Attaches the receiving link with the vendor values of this file.
///
/// The source carries the selector filter of the start position, built
/// through the generic `amqp.StringFilter` helper with the descriptor of
/// this file. The link properties carry the entity type, the receiver
/// name, and the epoch when the owner level is set. The desired capability
/// turns on the runtime metrics when tracking is on. The settlement mode
/// is settled and the receiver accepts each unsettled delivery on receipt,
/// which is the at-most-once model documented at the top of this file.
fn attachReceiver(args: AttachArgs) ReceiverAttachError!*amqp.Receiver {
    var props: [3]amqp.MapEntry = undefined;
    const prop_count = attachProperties(&props, args.identifier, args.options.owner_level);

    // The capability and the filter entry live on this frame for the whole
    // call, which is how long the attach frame needs them.
    const capabilities = [_]amqp.Symbol{amqp.Symbol.of(runtime_metric_capability)};
    const filter = amqp.StringFilter.init(selector_filter_descriptor, args.filter_expression);
    const filters = [_]amqp.MapEntry{filter.entry()};

    return amqp.Receiver.attach(args.session, .{
        .link = .{
            .address = args.source,
            .name = args.identifier,
            .properties = props[0..prop_count],
            .desired_capabilities = if (args.options.track_last_enqueued) &capabilities else null,
        },
        // The settled settlement mode and the accept on receipt are the
        // at-most-once model of this file.
        .snd_settle_mode = .settled,
        .filter = &filters,
        .prefetch = args.options.prefetch,
        .auto_accept = true,
    });
}

/// Fills the link properties of the attach frame: the consumer entity
/// type, the receiver name, and the epoch when the owner level is set.
/// Returns the number of entries.
fn attachProperties(
    buf: *[3]amqp.MapEntry,
    identifier: []const u8,
    owner_level: ?i64,
) usize {
    buf[0] = .{ .key = .{ .symbol = entity_type_property }, .value = .{ .uint = entity_type_value } };
    buf[1] = .{ .key = .{ .symbol = receiver_name_property }, .value = .{ .string = identifier } };
    if (owner_level) |level| {
        buf[2] = .{ .key = .{ .symbol = epoch_property }, .value = .{ .long = level } };
        return 3;
    }
    return 2;
}
// -------------------------------------------------------------------------
// The tests
// -------------------------------------------------------------------------

const testing = std.testing;

const management = @import("management.zig");
const Writer = std.Io.Writer;

/// The test hub name and the test namespace of the injected-wire clients.
const test_fqdn = "example.servicebus.windows.net";
const test_hub = "the-hub";

/// The short handshake timeouts of the fixture. The scripted peer answers
/// no end frame and no close frame, so a polite close runs both handshakes
/// to their timeouts and the test stays bounded.
const short_timeout: Io.Timeout = .{
    .duration = .{ .raw = .fromMilliseconds(100), .clock = .awake },
};

/// The 32-octet placeholder the scripted attach answer carries in place of
/// the link name. The generated name is 32 hex characters, so the test
/// patches the placeholder in place and the frame size stays valid.
const name_placeholder = "00000000000000000000000000000000";

// -------------------------------------------------------------------------
// The pure unit tests
// -------------------------------------------------------------------------

test "the filter expression pins the exact string of every position variant" {
    const gpa = testing.allocator;

    // The cases pair a position with the exact filter string. The spacing
    // is normalized to one space between the operator and the value, the
    // offset and the sequence number values are single-quoted, and the
    // enqueued time is a bare number (fold r-receiver F1).
    const cases = [_]struct { position: EventPosition, expected: []const u8 }{
        .{ .position = .earliest, .expected = "amqp.annotation.x-opt-offset > '-1'" },
        .{ .position = .latest, .expected = "amqp.annotation.x-opt-offset > '@latest'" },
        .{
            .position = .{ .offset = .{ .value = "12345", .inclusive = false } },
            .expected = "amqp.annotation.x-opt-offset > '12345'",
        },
        .{
            .position = .{ .offset = .{ .value = "12345", .inclusive = true } },
            .expected = "amqp.annotation.x-opt-offset >= '12345'",
        },
        .{
            .position = .{ .sequence_number = .{ .value = 42, .inclusive = false } },
            .expected = "amqp.annotation.x-opt-sequence-number > '42'",
        },
        .{
            .position = .{ .sequence_number = .{ .value = 42, .inclusive = true } },
            .expected = "amqp.annotation.x-opt-sequence-number >= '42'",
        },
        .{
            .position = .{ .enqueued_time = .{ .value = 1700000000000, .inclusive = false } },
            .expected = "amqp.annotation.x-opt-enqueued-time > 1700000000000",
        },
        .{
            .position = .{ .enqueued_time = .{ .value = 1700000000000, .inclusive = true } },
            .expected = "amqp.annotation.x-opt-enqueued-time >= 1700000000000",
        },
    };

    for (cases) |case| {
        const text = try filterExpression(gpa, case.position);
        defer gpa.free(text);
        try testing.expectEqualStrings(case.expected, text);
    }
}

test "the defaults are the latest exclusive position, the $Default group, and the prefetch 300" {
    // A null start position means latest, exclusive: the offset
    // `@latest` with the exclusive operator.
    const resolved = resolveStartPosition(null);
    try testing.expectEqual(EventPosition.latest, resolved);
    const text = try filterExpression(testing.allocator, resolved);
    defer testing.allocator.free(text);
    try testing.expectEqualStrings("amqp.annotation.x-opt-offset > '@latest'", text);

    // A null consumer group means $Default.
    try testing.expectEqualStrings("$Default", resolveConsumerGroup(null));

    // The prefetch default is 300, the reference client value.
    const defaults = Options{};
    try testing.expectEqual(@as(u32, 300), defaults.prefetch);
    // The settle and accept defaults carry the at-most-once model: the
    // options bag itself exposes no settle knob.
    try testing.expect(!defaults.track_last_enqueued);
    try testing.expectEqual(@as(?i64, null), defaults.owner_level);
}

test "the source path is the consumer group partition path" {
    const path = try sourcePath(testing.allocator, "the-hub", "$Default", "3");
    defer testing.allocator.free(path);
    try testing.expectEqualStrings(
        "the-hub/ConsumerGroups/$Default/Partitions/3",
        path,
    );
}

test "the attach properties carry entity type 8, the receiver name, and the epoch only when set" {
    var props: [3]amqp.MapEntry = undefined;

    // Without an owner level the attach carries two properties.
    try testing.expectEqual(@as(usize, 2), attachProperties(&props, "the-id", null));
    try testing.expect(props[0].key == .symbol);
    try testing.expectEqualStrings("com.microsoft:entity-type", props[0].key.symbol);
    try testing.expect(props[0].value == .uint);
    try testing.expectEqual(@as(u32, 8), props[0].value.uint);
    try testing.expect(props[1].key == .symbol);
    try testing.expectEqualStrings("com.microsoft:receiver-name", props[1].key.symbol);
    try testing.expect(props[1].value == .string);
    try testing.expectEqualStrings("the-id", props[1].value.string);

    // With an owner level the epoch joins the map as a long.
    try testing.expectEqual(@as(usize, 3), attachProperties(&props, "the-id", 7));
    try testing.expect(props[2].key == .symbol);
    try testing.expectEqualStrings("com.microsoft:epoch", props[2].key.symbol);
    try testing.expect(props[2].value == .long);
    try testing.expectEqual(@as(i64, 7), props[2].value.long);
}

test "the cursor prefers the offset, then the sequence number, and otherwise retains" {
    // A bare receiver value exercises the cursor storage without a wire.
    // The pointer fields stay undefined: the cursor paths never touch
    // them.
    var rcv: PartitionReceiver = .{
        .gpa = testing.allocator,
        .io = testing.io,
        .client = undefined,
        .receiver = null,
        .identifier = undefined,
        .source = undefined,
        .audience = undefined,
        .shim = undefined,
        .track_last_enqueued = false,
        .closed = .init(false),
    };

    // No position yet.
    try testing.expectEqual(@as(?EventPosition, null), rcv.currentPosition());

    // An event with no position retains the previous cursor, which is
    // still none.
    rcv.updatePosition(.{ .body = "bare" });
    try testing.expectEqual(@as(?EventPosition, null), rcv.currentPosition());

    // The offset wins over the sequence number, and it is exclusive.
    rcv.updatePosition(.{ .offset = "0xA", .sequence_number = 100 });
    try testing.expectEqualDeep(EventPosition{
        .offset = .{ .value = "0xA", .inclusive = false },
    }, rcv.currentPosition());

    // The sequence number takes over when the offset is absent, and it is
    // exclusive too.
    rcv.updatePosition(.{ .sequence_number = 101 });
    try testing.expectEqualDeep(EventPosition{
        .sequence_number = .{ .value = 101, .inclusive = false },
    }, rcv.currentPosition());

    // An event with neither retains the sequence cursor.
    rcv.updatePosition(.{ .body = "unpositioned" });
    try testing.expectEqualDeep(EventPosition{
        .sequence_number = .{ .value = 101, .inclusive = false },
    }, rcv.currentPosition());

    // An explicit reset clears the tracked position.
    rcv.freePosition();
    try testing.expectEqual(@as(?EventPosition, null), rcv.currentPosition());
}

// -------------------------------------------------------------------------
// The fixture: a scripted peer, a fake CBS and management transport, and a
// client over a real session on the scripted wire
// -------------------------------------------------------------------------

/// One hold point in the script of the remote peer.
const Gate = struct {
    /// The offset in the script where the reader stops.
    at: usize,
    /// The number of frames that opens the gate.
    after_frames: u32,
    /// The event that opens the gate.
    event: Io.Event = .unset,

    /// An `after_frames` value that no frame count reaches. A test opens
    /// such a gate itself, at the point where the test is ready for the
    /// next frame of the remote peer.
    const manual: u32 = std.math.maxInt(u32);
};

/// A reader that gives the scripted octets to the code under test, holds
/// them back at the gates, and then waits after the last octet, so the
/// script never ends the stream under a test.
const ScriptedPeer = struct {
    interface: std.Io.Reader = undefined,
    io: Io,
    script: []const u8,
    pos: usize = 0,
    gates: []Gate = &.{},
    next_gate: usize = 0,
    hold: Io.Event = .unset,
    buf: [4096]u8 = undefined,

    const vtable: std.Io.Reader.VTable = .{ .stream = stream };

    /// Points the reader at its own buffer. Call it after the value reached
    /// its final address.
    fn ready(self: *ScriptedPeer) *std.Io.Reader {
        self.interface = .{ .vtable = &vtable, .buffer = &self.buf, .seek = 0, .end = 0 };
        return &self.interface;
    }

    fn stream(
        r: *std.Io.Reader,
        w: *Writer,
        limit: Io.Limit,
    ) std.Io.Reader.StreamError!usize {
        const self: *ScriptedPeer = @alignCast(@fieldParentPtr("interface", r));
        while (self.next_gate < self.gates.len and self.pos >= self.gates[self.next_gate].at) {
            self.gates[self.next_gate].event.wait(self.io) catch return error.ReadFailed;
            self.next_gate += 1;
        }
        // The reader never serves past the next gate: one `stream` call
        // may fill the whole buffer, and a frame that rides along in one
        // buffer never meets the gate.
        const end = if (self.next_gate < self.gates.len)
            @min(self.gates[self.next_gate].at, self.script.len)
        else
            self.script.len;
        if (self.pos == end) {
            self.hold.wait(self.io) catch return error.ReadFailed;
            return error.EndOfStream;
        }
        const n = try w.write(limit.sliceConst(self.script[self.pos..end]));
        self.pos += n;
        return n;
    }
};

/// A writer that counts the frames that pass through it and opens the
/// gates of the peer reader.
const FrameCounter = struct {
    interface: std.Io.Writer,
    io: Io,
    inner: *std.Io.Writer,
    /// The number of frames that this writer saw.
    frames: std.atomic.Value(u32),
    gates: []Gate,
    buf: [4096]u8 = undefined,

    const vtable: std.Io.Writer.VTable = .{ .drain = drain, .flush = flush };

    fn init(io: Io, inner: *std.Io.Writer, gates: []Gate) FrameCounter {
        return .{
            .interface = .{ .vtable = &vtable, .buffer = undefined },
            .io = io,
            .inner = inner,
            .frames = .init(0),
            .gates = gates,
        };
    }

    /// Points the writer at its own buffer. Call it after the value reached
    /// its final address.
    fn ready(self: *FrameCounter) *std.Io.Writer {
        self.interface.buffer = &self.buf;
        return &self.interface;
    }

    fn drain(w: *std.Io.Writer, data: []const []const u8, splat: usize) std.Io.Writer.Error!usize {
        const self: *FrameCounter = @alignCast(@fieldParentPtr("interface", w));
        try self.inner.writeAll(w.buffered());
        _ = w.consumeAll();
        return self.inner.writeSplat(data, splat);
    }

    fn flush(w: *std.Io.Writer) std.Io.Writer.Error!void {
        const self: *FrameCounter = @alignCast(@fieldParentPtr("interface", w));
        const bytes = w.buffered();
        if (bytes.len != 0) {
            // The octets reach the sink before the counter advances: the
            // readers that wait on the count parse the sink octets, so the
            // count must never announce a frame whose octets are not
            // visible in the sink yet (issue #58). The release order lets
            // the acquire load of `waitForFrames` publish the completed
            // write on weak memory models too.
            try self.inner.writeAll(bytes);
            _ = w.consumeAll();
            const count = self.frames.fetchAdd(1, .release) + 1;
            for (self.gates) |*gate| {
                if (gate.after_frames == count) gate.event.set(self.io);
            }
        }
        try self.inner.flush();
    }
};

/// The frames the code under test wrote, parsed back from the bytes.
const SentFrames = struct {
    gpa: Allocator,
    buf: []u8,
    frames: std.ArrayListUnmanaged(amqp.Frame),

    fn parse(gpa: Allocator, bytes: []const u8) !SentFrames {
        var self: SentFrames = .{
            .gpa = gpa,
            .buf = try gpa.alloc(u8, amqp.connection.default_max_frame_size),
            .frames = .empty,
        };
        errdefer self.deinit();

        var reader: std.Io.Reader = .fixed(bytes);
        while (true) {
            const frame = amqp.readFrame(
                gpa,
                &reader,
                self.buf,
                amqp.connection.default_max_frame_size,
            ) catch |err| switch (err) {
                error.EndOfStream => break,
                else => return err,
            };
            errdefer frame.deinit();
            try self.frames.append(gpa, frame);
        }
        return self;
    }

    fn deinit(self: *SentFrames) void {
        for (self.frames.items) |*frame| frame.deinit();
        self.frames.deinit(self.gpa);
        self.gpa.free(self.buf);
    }

    /// Returns the number of frames whose body holds `tag`.
    fn count(self: *const SentFrames, comptime tag: std.meta.Tag(amqp.Body)) usize {
        var found: usize = 0;
        for (self.frames.items) |frame| {
            if (frame.body) |body| {
                if (body == tag) found += 1;
            }
        }
        return found;
    }
};

/// A CBS transport fake that answers with a scripted status code.
const FakeCbsTransport = struct {
    puts: usize = 0,
    status_code: i64 = 202,

    fn transport(self: *FakeCbsTransport) cbs.Transport {
        return .{ .ptr = self, .vtable = &.{ .put = putImpl, .deinit = deinitImpl } };
    }

    fn putImpl(ptr: *anyopaque, request: amqp.Message, gpa: Allocator) cbs.PutError!cbs.Reply {
        _ = request;
        _ = gpa;
        const self: *FakeCbsTransport = @ptrCast(@alignCast(ptr));
        self.puts += 1;
        return .{ .status_code = self.status_code };
    }

    fn deinitImpl(ptr: *anyopaque) void {
        _ = ptr;
    }
};

/// A management transport fake that answers with a plain 200.
const FakeMgmtTransport = struct {
    fn transport(self: *FakeMgmtTransport) management.Transport {
        return .{ .ptr = self, .vtable = &.{ .call = callImpl, .deinit = deinitImpl } };
    }

    fn callImpl(
        ptr: *anyopaque,
        request: amqp.Message,
        gpa: Allocator,
    ) management.CallError!management.Reply {
        _ = ptr;
        _ = request;
        _ = gpa;
        return .{ .status_code = 200 };
    }

    fn deinitImpl(ptr: *anyopaque) void {
        _ = ptr;
    }
};

/// A credential that frees nothing: the fixture tests own no secret.
const FakeCredential = struct {
    fn credential() credential_mod.Credential {
        return .{
            .ptr = undefined,
            .vtable = &.{ .get_token = getTokenImpl, .deinit = deinitImpl },
        };
    }

    fn getTokenImpl(
        ptr: *anyopaque,
        audience: []const u8,
        gpa: Allocator,
    ) anyerror!credential_mod.Token {
        _ = ptr;
        _ = audience;
        return .{ .value = try gpa.dupe(u8, "not-a-secret"), .expires_at = 0, .kind = .sas };
    }

    fn deinitImpl(ptr: *anyopaque) void {
        _ = ptr;
    }
};

/// The test double stack: the scripted wire and the client over it, with
/// the fake CBS and management transports.
///
/// The value must not move: the connection holds the reader and writer of
/// the fixture.
const Fixture = struct {
    peer: ScriptedPeer,
    counter: FrameCounter,
    mock: amqp.transport.MockTransport,
    script: []u8,
    gates: []Gate,
    cbs_transport: FakeCbsTransport,
    mgmt_transport: FakeMgmtTransport,
    client: *client_mod.Client,

    fn start(self: *Fixture, gpa: Allocator, io: Io, script: []u8, gates: []Gate) !void {
        // The fixture starts as undefined, which skips the field defaults,
        // so the two fakes get an explicit assignment here.
        self.cbs_transport = .{};
        self.mgmt_transport = .{};
        self.script = script;
        self.gates = gates;
        self.peer = .{
            .io = io,
            .script = script,
            .gates = gates,
        };
        self.mock = amqp.transport.MockTransport.init(gpa, "");
        self.counter = FrameCounter.init(io, self.mock.writer(), gates);

        const stream = amqp.connection.Stream{
            .reader = self.peer.ready(),
            .writer = self.counter.ready(),
        };
        const connection = try amqp.connection.Connection.open(gpa, io, stream, .{
            .hostname = test_fqdn,
            .close_timeout = short_timeout,
        });
        errdefer connection.deinit();

        const cbs_client = try cbs.CbsClient.init(gpa, io, self.cbs_transport.transport());
        errdefer cbs_client.deinit();

        const mgmt_client = try management.ManagementClient.init(
            gpa,
            io,
            self.mgmt_transport.transport(),
            FakeCredential.credential(),
            test_fqdn,
            test_hub,
        );
        errdefer mgmt_client.deinit();

        const fqdn = try gpa.dupe(u8, test_fqdn);
        errdefer gpa.free(fqdn);
        const event_hub = try gpa.dupe(u8, test_hub);
        errdefer gpa.free(event_hub);

        // The bundle is heap memory that the session borrows: the queue
        // storage sits inside it, and the session holds a pointer to that
        // queue, so the storage is filled before `Session.begin` and never
        // moves after.
        const bundle = try gpa.create(client_mod.Bundle);
        errdefer gpa.destroy(bundle);
        bundle.* = .{
            .transport = null,
            .connection = connection,
            .storage = undefined,
            .session = undefined,
            .cbs_client = cbs_client,
            .management_client = mgmt_client,
        };

        const client = try gpa.create(client_mod.Client);
        errdefer gpa.destroy(client);
        client.* = .{
            .gpa = gpa,
            .io = io,
            .bundle = bundle,
            .fqdn = fqdn,
            .event_hub = event_hub,
            .credential = FakeCredential.credential(),
            .port = client_mod.default_port,
            .tls = true,
        };

        bundle.storage = try amqp.session.Storage.init(gpa, 10);
        errdefer bundle.storage.deinit(gpa);

        bundle.session = try amqp.session.Session.begin(connection, &bundle.storage, .{
            .incoming_window = 10,
            .end_timeout = short_timeout,
        });
        errdefer bundle.session.deinit();

        self.client = client;
    }

    /// Free the client and the injected wire. A test that closed the
    /// client leaves the value alive with every resource released; this
    /// call frees the value alone in that case.
    fn deinit(self: *Fixture, gpa: Allocator) void {
        if (self.client.closed) {
            self.client.gpa.destroy(self.client);
        } else {
            self.client.deinit();
        }
        gpa.free(self.script);
        self.mock.deinit();
    }
};

/// Stops the process when a test blocks. A hung test suite is worse than a
/// failing one.
fn watchdogRun(io: Io, seconds: i64) void {
    io.sleep(.fromSeconds(seconds), .awake) catch return;
    std.debug.panic("the test did not finish within {d} seconds", .{seconds});
}

fn startWatchdog(io: Io) ?Io.Future(void) {
    return io.concurrent(watchdogRun, .{ io, 60 }) catch null;
}

fn stopWatchdog(io: Io, future: *?Io.Future(void)) void {
    if (future.*) |*f| f.cancel(io);
}

/// Waits until the code under test wrote `count` frames.
fn waitForFrames(io: Io, counter: *const FrameCounter, count: u32) !void {
    var waited: usize = 0;
    while (counter.frames.load(.acquire) < count) : (waited += 1) {
        if (waited == 5000) return error.Timeout;
        try io.sleep(.fromMilliseconds(1), .awake);
    }
}

// -------------------------------------------------------------------------
// The script pieces
// -------------------------------------------------------------------------

/// Appends one frame on channel 0 to the script.
fn appendFrame(
    list: *std.ArrayList(u8),
    gpa: Allocator,
    body: amqp.Body,
    payload: []const u8,
) !void {
    // The frame is encoded into a scratch buffer first: the script list
    // grows by whole frames, and the offsets of the gates stay stable.
    var scratch: Writer.Allocating = .init(gpa);
    defer scratch.deinit();
    try amqp.writeFrame(
        &scratch.writer,
        0,
        body,
        payload,
        amqp.connection.default_max_frame_size,
    );
    try list.appendSlice(gpa, scratch.written());
}

/// The open answer and the begin answer that every fixture script starts
/// with, plus the offsets of the gates that follow them.
const Script = struct {
    gpa: Allocator,
    list: std.ArrayList(u8) = .empty,
    /// The offset of the begin answer: the gate that holds it opens after
    /// the code under test wrote its own begin frame.
    begin_at: usize = 0,
    /// The offset of the detach answer, when the script carries one. The
    /// gate for it holds until the close detach of the code under test is
    /// written, or until the test opens it by hand.
    detach_at: usize = 0,

    fn init(gpa: Allocator) Script {
        return .{ .gpa = gpa };
    }

    fn add(self: *Script, body: amqp.Body, payload: []const u8) !void {
        try appendFrame(&self.list, self.gpa, body, payload);
    }

    /// Writes the open answer and the begin answer of the peer.
    fn addHandshake(self: *Script) !void {
        try self.add(.{ .open = .{ .container_id = "the-peer" } }, "");
        self.begin_at = self.list.items.len;
        try self.add(.{ .begin = .{
            .remote_channel = 0,
            .next_outgoing_id = 0,
            .incoming_window = 100,
            .outgoing_window = 100,
        } }, "");
    }

    /// Writes the attach answer of the peer. The name is the placeholder;
    /// the test patches it with the generated name before it opens the
    /// gate. `no_source` makes the peer refuse the link (section 2.6.3).
    fn addAttachAnswer(self: *Script, no_source: bool) !void {
        try self.add(.{ .attach = .{
            .name = name_placeholder,
            .handle = 7,
            .role = .sender,
            .snd_settle_mode = .unsettled,
            .rcv_settle_mode = .first,
            .source = if (no_source) null else .{ .address = .{ .string = "the-node" } },
            .target = .{ .address = .{ .string = "the-peer-target" } },
        } }, "");
    }

    /// Writes a clean detach answer of the peer.
    fn addDetachAnswer(self: *Script) !void {
        self.detach_at = self.list.items.len;
        try self.add(.{ .detach = .{ .handle = 7, .closed = true } }, "");
    }

    /// Writes a detach answer that carries the stolen condition.
    fn addStolenDetach(self: *Script) !void {
        self.detach_at = self.list.items.len;
        try self.add(.{ .detach = .{
            .handle = 7,
            .closed = true,
            .error_condition = .{
                .condition = amqp.Symbol.of("amqp:link:stolen"),
                .description = "a receiver with a higher epoch owns the link",
            },
        } }, "");
    }

    /// Writes one transfer frame that carries one encoded event message.
    /// The delivery arrives settled, which is the shape of the settled
    /// settlement mode the receiver asks for, and it keeps the frame count
    /// of the code under test free of accept dispositions.
    fn addTransfer(self: *Script, delivery_id: u32, encoded: []const u8) !void {
        try self.add(.{ .transfer = .{
            .handle = 7,
            .delivery_id = delivery_id,
            .message_format = 0,
            .settled = true,
        } }, encoded);
    }

    /// Hands the script to the peer. The fixture owns the result.
    fn bytes(self: *Script) ![]u8 {
        return self.list.toOwnedSlice(self.gpa);
    }
};

/// Encodes one event message with the system annotations, for the transfer
/// frames of the script. The caller owns the result.
fn encodeEvent(
    gpa: Allocator,
    body: []const u8,
    offset: ?[]const u8,
    sequence: ?i64,
    enqueued: ?i64,
    last_enqueued_sequence: ?i64,
) ![]u8 {
    var annotations: std.ArrayListUnmanaged(amqp.MapEntry) = .empty;
    defer annotations.deinit(gpa);
    if (offset) |value| {
        try annotations.append(gpa, .{
            .key = .{ .symbol = event_data.key_offset },
            .value = .{ .string = value },
        });
    }
    if (sequence) |value| {
        try annotations.append(gpa, .{
            .key = .{ .symbol = event_data.key_sequence_number },
            .value = .{ .long = value },
        });
    }
    if (enqueued) |value| {
        try annotations.append(gpa, .{
            .key = .{ .symbol = event_data.key_enqueued_time },
            .value = .{ .timestamp = value },
        });
    }

    var delivery_annotations: std.ArrayListUnmanaged(amqp.MapEntry) = .empty;
    defer delivery_annotations.deinit(gpa);
    if (last_enqueued_sequence) |value| {
        try delivery_annotations.append(gpa, .{
            .key = .{ .symbol = "last_enqueued_sequence_number" },
            .value = .{ .long = value },
        });
    }

    const body_sections = [_][]const u8{body};
    const message: amqp.Message = .{
        .message_annotations = if (annotations.items.len == 0) null else annotations.items,
        .delivery_annotations = if (delivery_annotations.items.len == 0) null else delivery_annotations.items,
        .body = .{ .data = &body_sections },
    };

    var sink: Writer.Allocating = .init(gpa);
    errdefer sink.deinit();
    try message.encode(&sink.writer);
    return sink.toOwnedSlice();
}

// -------------------------------------------------------------------------
// The init worker: the test drives `init` while it waits for the attach
// answer, patches the placeholder name, and opens the gate
// -------------------------------------------------------------------------

/// The arguments and the result of one `init` that runs in a worker task.
const InitRun = struct {
    gpa: Allocator,
    io: Io,
    client: *client_mod.Client,
    group: ?[]const u8,
    partition: []const u8,
    position: ?EventPosition,
    options: Options,
    receiver: ?*PartitionReceiver = null,
    result: ?anyerror = null,

    fn run(self: *InitRun) void {
        const rcv = PartitionReceiver.init(
            self.gpa,
            self.io,
            self.client,
            self.group,
            self.partition,
            self.position,
            self.options,
            null,
        ) catch |err| {
            self.result = err;
            return;
        };
        self.receiver = rcv;
    }
};

/// Returns the link name that the code under test put on the wire.
fn attachNameOnWire(gpa: Allocator, fixture: *Fixture) ![]const u8 {
    var sent = try SentFrames.parse(gpa, fixture.mock.sent());
    defer sent.deinit();
    for (sent.frames.items) |frame| {
        const body = frame.body orelse continue;
        switch (body) {
            .attach => |attach| {
                return gpa.dupe(u8, attach.name orelse return error.TestUnexpectedResult);
            },
            else => {},
        }
    }
    return error.TestUnexpectedResult;
}

/// Replaces the placeholder name in the script with the generated name.
/// The lengths are equal, so the frame size stays valid.
fn patchAttachName(fixture: *Fixture, name: []const u8) !void {
    if (name.len != name_placeholder.len) return error.TestUnexpectedResult;
    const at = std.mem.indexOf(u8, fixture.script, name_placeholder) orelse
        return error.TestUnexpectedResult;
    @memcpy(fixture.script[at..][0..name.len], name);
}

/// Runs `PartitionReceiver.init` in a worker task, patches the scripted
/// attach answer with the generated link name, opens the gate, and returns
/// the receiver or the error that `init` surfaced.
fn initReceiver(
    gpa: Allocator,
    io: Io,
    fixture: *Fixture,
    attach_gate: *Gate,
    group: ?[]const u8,
    partition: []const u8,
    position: ?EventPosition,
    options: Options,
) anyerror!*PartitionReceiver {
    var run: InitRun = .{
        .gpa = gpa,
        .io = io,
        .client = fixture.client,
        .group = group,
        .partition = partition,
        .position = position,
        .options = options,
    };
    var future = try io.concurrent(InitRun.run, .{&run});

    // The worker can wait for the attach answer when the bookkeeping below
    // fails, and the fixture teardown frees the client the worker still
    // holds. Open the gate and join the worker on every error path, so the
    // teardown never races a running `init` (issue #58). The unpatched
    // placeholder name makes the session refuse the answer, which wakes the
    // worker with an error.
    errdefer {
        attach_gate.event.set(io);
        _ = future.await(io);
    }

    // The attach frame is the third frame the code under test writes: the
    // open frame, the begin frame, and then the attach frame.
    try waitForFrames(io, &fixture.counter, 3);
    const name = try attachNameOnWire(gpa, fixture);
    defer gpa.free(name);
    try patchAttachName(fixture, name);
    attach_gate.event.set(io);

    _ = future.await(io);
    if (run.result) |err| return err;
    return run.receiver.?;
}

// -------------------------------------------------------------------------
// The eager attach of owner decision D24
// -------------------------------------------------------------------------

test "init attaches eagerly and the attach frame carries the vendor values on the wire" {
    const gpa = testing.allocator;
    const io = testing.io;
    var watchdog = startWatchdog(io);
    defer stopWatchdog(io, &watchdog);

    var script = Script.init(gpa);
    defer script.list.deinit(gpa);
    try script.addHandshake();
    try script.addAttachAnswer(false);
    // The detach answer of the peer: the fifth frame the code under
    // test writes is the deinit detach.
    try script.addDetachAnswer();

    var gates = gatesFor(&script, script.list.items, true);
    var fixture: Fixture = undefined;
    try fixture.start(gpa, io, try script.bytes(), &gates);
    defer fixture.deinit(gpa);

    const rcv = try initReceiver(
        gpa,
        io,
        &fixture,
        &gates[1],
        null,
        "2",
        .{ .offset = .{ .value = "12345", .inclusive = true } },
        .{ .owner_level = 7, .track_last_enqueued = true },
    );
    defer rcv.deinit();

    // The attach frame is the third frame the code under test wrote.
    var sent = try SentFrames.parse(gpa, fixture.mock.sent());
    defer sent.deinit();
    const attach = blk: {
        for (sent.frames.items) |frame| {
            const body = frame.body orelse continue;
            switch (body) {
                .attach => |a| break :blk a,
                else => continue,
            }
        }
        return error.TestUnexpectedResult;
    };

    // The source is the consumer group partition path of the hub.
    try testing.expect(attach.source != null);
    try testing.expect(attach.source.?.address.? == .string);
    try testing.expectEqualStrings(
        "the-hub/ConsumerGroups/$Default/Partitions/2",
        attach.source.?.address.?.string,
    );

    // The link name is the generated identifier, and the receiver-name
    // property carries the same value.
    try testing.expect(attach.name != null);
    try testing.expectEqualStrings(rcv.identifier, attach.name.?);

    // The settlement mode is settled and the receiver settles on arrival.
    try testing.expectEqual(
        amqp.performatives.SenderSettleMode.settled,
        attach.snd_settle_mode.?,
    );
    try testing.expectEqual(
        amqp.performatives.ReceiverSettleMode.first,
        attach.rcv_settle_mode.?,
    );

    // The filter is one selector entry with the descriptor and the exact
    // filter string of the start position.
    const filter = attach.source.?.filter orelse return error.TestUnexpectedResult;
    try testing.expectEqual(@as(usize, 1), filter.len);
    try testing.expect(filter[0].key == .symbol);
    try testing.expectEqualStrings(
        "apache.org:selector-filter:string",
        filter[0].key.symbol,
    );
    try testing.expect(filter[0].value == .described);
    try testing.expect(filter[0].value.described.descriptor.* == .symbol);
    try testing.expectEqualStrings(
        "apache.org:selector-filter:string",
        filter[0].value.described.descriptor.symbol,
    );
    try testing.expect(filter[0].value.described.value.* == .string);
    try testing.expectEqualStrings(
        "amqp.annotation.x-opt-offset >= '12345'",
        filter[0].value.described.value.string,
    );

    // The link properties carry the entity type, the receiver name, and
    // the epoch.
    const props = attach.properties orelse return error.TestUnexpectedResult;
    try testing.expectEqual(@as(usize, 3), props.len);
    try testing.expectEqualStrings("com.microsoft:entity-type", props[0].key.symbol);
    try testing.expectEqual(@as(u32, 8), props[0].value.uint);
    try testing.expectEqualStrings("com.microsoft:receiver-name", props[1].key.symbol);
    try testing.expectEqualStrings(rcv.identifier, props[1].value.string);
    try testing.expectEqualStrings("com.microsoft:epoch", props[2].key.symbol);
    try testing.expectEqual(@as(i64, 7), props[2].value.long);

    // The tracking option adds the runtime metric capability.
    const caps = attach.desired_capabilities orelse return error.TestUnexpectedResult;
    try testing.expectEqual(@as(usize, 1), caps.len);
    try testing.expectEqualStrings(
        "com.microsoft:enable-receiver-runtime-metric",
        caps[0].text,
    );

    // The first flow frame grants the prefetch.
    const flow = blk: {
        for (sent.frames.items) |frame| {
            const body = frame.body orelse continue;
            switch (body) {
                .flow => |f| break :blk f,
                else => continue,
            }
        }
        return error.TestUnexpectedResult;
    };
    try testing.expectEqual(@as(u32, 300), flow.link_credit.?);

    // The CBS audience of the source path was authorized once.
    try testing.expectEqual(@as(usize, 1), fixture.cbs_transport.puts);
}

/// Returns the offset of the attach answer: the frame that starts right
/// after the begin answer at `begin_at`.
fn attachAnswerOffset(script: []const u8, begin_at: usize) usize {
    // The begin answer frame starts at `begin_at` and carries its size in
    // the first four octets (section 2.3.1).
    const size = std.mem.readInt(u32, script[begin_at..][0..4], .big);
    return begin_at + size;
}

/// Builds the gate list of a fixture script. The begin gate opens after
/// the begin frame of the code under test; the attach gate is manual and
/// holds at the attach answer until the test opens it; and when the
/// script carries a detach answer, its gate opens after the fifth frame,
/// which is the first local detach of the code under test.
fn gatesFor(script: *const Script, buf: []const u8, with_detach: bool) [3]Gate {
    return .{
        .{ .at = script.begin_at, .after_frames = 2 },
        .{ .at = attachAnswerOffset(buf, script.begin_at), .after_frames = Gate.manual },
        // Without a detach answer the third gate sits past the end of the
        // script, where no frame ever reaches it.
        .{
            .at = if (with_detach) script.detach_at else std.math.maxInt(usize),
            .after_frames = if (with_detach) 5 else Gate.manual,
        },
    };
}

test "init surfaces an authorization failure before the attach" {
    const gpa = testing.allocator;
    const io = testing.io;
    var watchdog = startWatchdog(io);
    defer stopWatchdog(io, &watchdog);

    var script = Script.init(gpa);
    defer script.list.deinit(gpa);
    try script.addHandshake();
    // No attach answer: the authorization must fail first.

    var gates = [_]Gate{.{ .at = script.begin_at, .after_frames = 2 }};
    var fixture: Fixture = undefined;
    try fixture.start(gpa, io, try script.bytes(), &gates);
    defer fixture.deinit(gpa);
    fixture.cbs_transport.status_code = 401;

    // The authorization failure surfaces from `init`, where the caller
    // is, and no attach frame reaches the wire (owner decision D24).
    try testing.expectError(
        error.Unauthorized,
        PartitionReceiver.init(gpa, io, fixture.client, null, "0", null, .{}, null),
    );

    var sent = try SentFrames.parse(gpa, fixture.mock.sent());
    defer sent.deinit();
    try testing.expectEqual(@as(usize, 2), sent.frames.items.len);
    try testing.expectEqual(@as(usize, 0), sent.count(.attach));
    // The one put-token round trip happened and failed.
    try testing.expectEqual(@as(usize, 1), fixture.cbs_transport.puts);
}

test "init surfaces a refused attach for an unknown consumer group or partition" {
    const gpa = testing.allocator;
    const io = testing.io;
    var watchdog = startWatchdog(io);
    defer stopWatchdog(io, &watchdog);

    var script = Script.init(gpa);
    defer script.list.deinit(gpa);
    try script.addHandshake();
    // Section 2.6.3: a peer that will not create a terminus answers with
    // a null local terminus and then detaches. This is the shape of the
    // unknown consumer group or partition refusal.
    try script.addAttachAnswer(true);

    var gates = gatesFor(&script, script.list.items, false);
    var fixture: Fixture = undefined;
    try fixture.start(gpa, io, try script.bytes(), &gates);
    defer fixture.deinit(gpa);

    // The refusal surfaces from `init` (owner decision D24): the attach
    // fails where the caller is, and no receive ever sees it.
    try testing.expectError(
        error.LinkRefused,
        initReceiver(gpa, io, &fixture, &gates[1], null, "99", null, .{}),
    );
}

// -------------------------------------------------------------------------
// The receive path
// -------------------------------------------------------------------------

test "receiveBatch returns an empty result after max_wait without an error" {
    const gpa = testing.allocator;
    const io = testing.io;
    var watchdog = startWatchdog(io);
    defer stopWatchdog(io, &watchdog);

    var script = Script.init(gpa);
    defer script.list.deinit(gpa);
    try script.addHandshake();
    try script.addAttachAnswer(false);
    try script.addDetachAnswer();

    var gates = gatesFor(&script, script.list.items, true);
    var fixture: Fixture = undefined;
    try fixture.start(gpa, io, try script.bytes(), &gates);
    defer fixture.deinit(gpa);

    const rcv = try initReceiver(gpa, io, &fixture, &gates[1], null, "0", null, .{});
    defer rcv.deinit();

    // Owner decision D9: an empty result after `max_wait` is a normal
    // return and not an error. The Rust SDK would surface a timeout error;
    // this SDK follows `AmqpConsumer.cs:313-319`.
    var batch = try rcv.receiveBatch(5, 40, null);
    defer batch.deinit();
    try testing.expectEqual(@as(usize, 0), batch.events.len);
    try testing.expectEqual(@as(?event_data.LastEnqueuedProperties, null), batch.last_enqueued);
}

test "receiveBatch drains the window, caps at max_count, and advances the cursor" {
    const gpa = testing.allocator;
    const io = testing.io;
    var watchdog = startWatchdog(io);
    defer stopWatchdog(io, &watchdog);

    var script = Script.init(gpa);
    defer script.list.deinit(gpa);
    try script.addHandshake();
    try script.addAttachAnswer(false);
    // The first two events carry an offset and a sequence number, the
    // third carries only a sequence number, and the fourth carries no
    // position at all.
    const first = try encodeEvent(gpa, "one", "0xA", 100, 1700000000001, null);
    defer gpa.free(first);
    const second = try encodeEvent(gpa, "two", "0xB", 101, 1700000000002, null);
    defer gpa.free(second);
    const third = try encodeEvent(gpa, "three", null, 102, null, null);
    defer gpa.free(third);
    const fourth = try encodeEvent(gpa, "four", null, null, null, null);
    defer gpa.free(fourth);
    try script.addTransfer(1, first);
    try script.addTransfer(2, second);
    try script.addTransfer(3, third);
    try script.addTransfer(4, fourth);
    try script.addDetachAnswer();

    var gates = gatesFor(&script, script.list.items, true);
    var fixture: Fixture = undefined;
    try fixture.start(gpa, io, try script.bytes(), &gates);
    defer fixture.deinit(gpa);

    const rcv = try initReceiver(gpa, io, &fixture, &gates[1], null, "0", null, .{});
    defer rcv.deinit();

    // Drain the four events in batches of two. The transfers arrive on
    // their own schedule, so the loop runs until all four are read or a
    // bounded deadline passes.
    var bodies: [4][]const u8 = undefined;
    var received: usize = 0;
    var deadline_ms: i64 = 0;
    while (received < 4) {
        if (deadline_ms == 0) {
            deadline_ms = @as(i64, @intCast(Io.Timestamp.now(io, .real).toMilliseconds())) + 10_000;
        }
        var batch = try rcv.receiveBatch(2, 2000, null);
        defer batch.deinit();
        for (batch.events) |event| {
            bodies[received] = event.body;
            received += 1;
        }
        try testing.expect(
            Io.Timestamp.now(io, .real).toMilliseconds() < deadline_ms,
        );
    }
    // The bodies arrive in delivery order.
    const expected = [_][]const u8{ "one", "two", "three", "four" };
    try testing.expectEqualDeep(&expected, bodies[0..received]);

    // The cursor follows the update rule: the offset of the last event
    // that carried one is replaced by the sequence number of the third
    // event, and the fourth event, which carries no position, retains it.
    try testing.expectEqual(EventPosition{
        .sequence_number = .{ .value = 102, .inclusive = false },
    }, rcv.currentPosition());
}

test "the tracking receiver surfaces the last enqueued properties" {
    const gpa = testing.allocator;
    const io = testing.io;
    var watchdog = startWatchdog(io);
    defer stopWatchdog(io, &watchdog);

    var script = Script.init(gpa);
    defer script.list.deinit(gpa);
    try script.addHandshake();
    try script.addAttachAnswer(false);
    const event = try encodeEvent(gpa, "tracked", "0xC", 200, 1700000000003, 199);
    defer gpa.free(event);
    try script.addTransfer(1, event);
    try script.addDetachAnswer();

    var gates = gatesFor(&script, script.list.items, true);
    var fixture: Fixture = undefined;
    try fixture.start(gpa, io, try script.bytes(), &gates);
    defer fixture.deinit(gpa);

    const rcv = try initReceiver(
        gpa,
        io,
        &fixture,
        &gates[1],
        null,
        "0",
        null,
        .{ .track_last_enqueued = true },
    );
    defer rcv.deinit();

    var batch = try rcv.receiveBatch(1, 5000, null);
    defer batch.deinit();
    try testing.expectEqual(@as(usize, 1), batch.events.len);
    try testing.expectEqualStrings("tracked", batch.events[0].body);
    try testing.expectEqualStrings("0xC", batch.events[0].offset.?);
    try testing.expectEqual(@as(?i64, 200), batch.events[0].sequence_number);
    try testing.expectEqual(@as(?i64, 1700000000003), batch.events[0].enqueued_time);

    // The delivery annotations surfaced the last enqueued position. The
    // offset of the properties borrows from the delivery, so read it
    // before `deinit`.
    const last = batch.last_enqueued orelse return error.TestUnexpectedResult;
    try testing.expectEqual(@as(?i64, 199), last.sequence_number);
}

// -------------------------------------------------------------------------
// The stolen link
// -------------------------------------------------------------------------

test "a stolen link surfaces ConsumerDisconnected on the receive path" {
    const gpa = testing.allocator;
    const io = testing.io;
    var watchdog = startWatchdog(io);
    defer stopWatchdog(io, &watchdog);

    var script = Script.init(gpa);
    defer script.list.deinit(gpa);
    try script.addHandshake();
    try script.addAttachAnswer(false);
    try script.addStolenDetach();

    var gates = [_]Gate{
        .{ .at = script.begin_at, .after_frames = 2 },
        .{ .at = 0, .after_frames = Gate.manual },
        .{ .at = 0, .after_frames = Gate.manual },
    };
    gates[1].at = attachAnswerOffset(script.list.items, script.begin_at);
    gates[2].at = script.detach_at;
    var fixture: Fixture = undefined;
    try fixture.start(gpa, io, try script.bytes(), &gates);
    defer fixture.deinit(gpa);

    const rcv = try initReceiver(gpa, io, &fixture, &gates[1], null, "0", null, .{
        .owner_level = 1,
    });
    defer rcv.deinit();

    // The displacement: the peer detaches the link with the stolen
    // condition. Open the gate, then read: the receive path walks the
    // condition and maps it to the terminal `ConsumerDisconnected`.
    gates[2].event.set(io);

    var diag = errors.Diagnostic.init(gpa);
    defer diag.deinit();
    try testing.expectError(error.ConsumerDisconnected, rcv.receiveBatch(1, 5000, &diag));
    try testing.expectEqualStrings("amqp:link:stolen", diag.condition.?);
}

// -------------------------------------------------------------------------
// The close races
// -------------------------------------------------------------------------

test "close detaches once, a second close is a no-op, and the cursor resets" {
    const gpa = testing.allocator;
    const io = testing.io;
    var watchdog = startWatchdog(io);
    defer stopWatchdog(io, &watchdog);

    var script = Script.init(gpa);
    defer script.list.deinit(gpa);
    try script.addHandshake();
    try script.addAttachAnswer(false);
    const event = try encodeEvent(gpa, "close-race", "0xD", 300, 1700000000004, null);
    defer gpa.free(event);
    try script.addTransfer(1, event);
    // The detach answer of the peer: the fifth frame the code under test
    // writes is the close detach.
    try script.addDetachAnswer();

    var gates = [_]Gate{
        .{ .at = script.begin_at, .after_frames = 2 },
        .{ .at = 0, .after_frames = Gate.manual },
        .{ .at = script.detach_at, .after_frames = 5 },
    };
    gates[1].at = attachAnswerOffset(script.list.items, script.begin_at);
    var fixture: Fixture = undefined;
    try fixture.start(gpa, io, try script.bytes(), &gates);
    defer fixture.deinit(gpa);

    const rcv = try initReceiver(gpa, io, &fixture, &gates[1], null, "0", null, .{});

    // Receive one event so the cursor holds a position.
    var batch = try rcv.receiveBatch(1, 5000, null);
    defer batch.deinit();
    try testing.expectEqual(@as(usize, 1), batch.events.len);
    try testing.expect(rcv.currentPosition() != null);

    // The close detaches the link once.
    rcv.close();
    var sent = try SentFrames.parse(gpa, fixture.mock.sent());
    defer sent.deinit();
    try testing.expectEqual(@as(usize, 1), sent.count(.detach));

    // A second close is a no-op: no second detach frame reaches the wire.
    rcv.close();
    var second = try SentFrames.parse(gpa, fixture.mock.sent());
    defer second.deinit();
    try testing.expectEqual(@as(usize, 1), second.count(.detach));

    // The explicit close reset the tracked position.
    try testing.expectEqual(@as(?EventPosition, null), rcv.currentPosition());

    // A receive after the close reports the terminal closed error and
    // never surfaces a delivery.
    try testing.expectError(error.ReceiverClosed, rcv.receiveBatch(1, 10, null));

    rcv.deinit();
}

test "close cancels a pending receive with the terminal ReceiverClosed error" {
    const gpa = testing.allocator;
    const io = testing.io;
    var watchdog = startWatchdog(io);
    defer stopWatchdog(io, &watchdog);

    var script = Script.init(gpa);
    defer script.list.deinit(gpa);
    try script.addHandshake();
    try script.addAttachAnswer(false);
    // No delivery ever arrives: the pending receive waits out its
    // `max_wait` until the close cancels it.
    try script.addDetachAnswer();

    var gates = [_]Gate{
        .{ .at = script.begin_at, .after_frames = 2 },
        .{ .at = 0, .after_frames = Gate.manual },
        .{ .at = script.detach_at, .after_frames = 5 },
    };
    gates[1].at = attachAnswerOffset(script.list.items, script.begin_at);
    var fixture: Fixture = undefined;
    try fixture.start(gpa, io, try script.bytes(), &gates);
    defer fixture.deinit(gpa);

    const rcv = try initReceiver(gpa, io, &fixture, &gates[1], null, "0", null, .{});
    defer rcv.deinit();

    // The pending receive runs in a worker task and waits for a delivery
    // that never comes.
    const ReceiveRun = struct {
        receiver: *PartitionReceiver,
        result: ?anyerror = null,

        fn run(self: *@This()) void {
            var batch = self.receiver.receiveBatch(1, 60_000, null) catch |err| {
                self.result = err;
                return;
            };
            batch.deinit();
        }
    };
    var run: ReceiveRun = .{ .receiver = rcv };
    var future = try io.concurrent(ReceiveRun.run, .{&run});

    // Give the receive task time to park in the wait, then close. The
    // close detaches the link, the link ends, and the wait wakes with the
    // terminal closed error.
    try io.sleep(.fromMilliseconds(100), .awake);
    rcv.close();

    _ = future.await(io);
    try testing.expectEqual(@as(?anyerror, error.ReceiverClosed), run.result);
}

// -------------------------------------------------------------------------
// The frame counter ordering: the regression guard of issue #58
// -------------------------------------------------------------------------

/// A sink that holds every write until the test releases it, and signals
/// the test when a write has begun. It holds the sink inside a frame
/// write, so a test can read the frame counter while the frame's octets
/// are still in flight.
const GatedSink = struct {
    io: Io,
    interface: std.Io.Writer = undefined,
    /// Set when a write has begun and the sink holds it.
    entered: Io.Event = .unset,
    /// The test sets it to release the held write.
    release: Io.Event = .unset,
    /// The octets the sink received, in write order.
    received: std.ArrayListUnmanaged(u8) = .empty,

    const vtable: std.Io.Writer.VTable = .{ .drain = drain };

    /// Points the writer at its own state. Call it after the value
    /// reached its final address.
    fn writer(self: *GatedSink) *std.Io.Writer {
        self.interface = .{ .vtable = &vtable, .buffer = &.{} };
        return &self.interface;
    }

    fn drain(
        w: *std.Io.Writer,
        data: []const []const u8,
        splat: usize,
    ) std.Io.Writer.Error!usize {
        const self: *GatedSink = @alignCast(@fieldParentPtr("interface", w));
        self.entered.set(self.io);
        self.release.wait(self.io) catch return error.WriteFailed;
        for (data[0 .. data.len - 1]) |bytes| {
            self.received.appendSlice(std.testing.allocator, bytes) catch
                return error.WriteFailed;
        }
        const pattern = data[data.len - 1];
        for (0..splat) |_| {
            self.received.appendSlice(std.testing.allocator, pattern) catch
                return error.WriteFailed;
        }
        return std.Io.Writer.countSplat(data, splat);
    }
};

// The frame counter is the signal `waitForFrames` waits on, and the wire
// readers of the fixture parse the sink octets after that signal. The
// counter must therefore advance only once the frame's octets are
// visible in the sink: a reader that wakes on the count and parses too
// early reads a partial wire and fails at random (issue #58). This test
// holds the sink inside the frame write and reads the counter while the
// octets are still in flight.
test "the frame counter counts a frame only after its octets reached the sink" {
    const io = testing.io;
    var watchdog = startWatchdog(io);
    defer stopWatchdog(io, &watchdog);

    var sink = GatedSink{ .io = io };
    defer sink.received.deinit(testing.allocator);

    var counter = FrameCounter.init(io, sink.writer(), &[_]Gate{});

    const payload = "the octets of one frame";
    const WriteTask = struct {
        writer: *std.Io.Writer,
        payload: []const u8,

        fn run(self: *@This()) void {
            self.writer.writeAll(self.payload) catch {};
            self.writer.flush() catch {};
        }
    };
    var task = WriteTask{ .writer = counter.ready(), .payload = payload };
    var future = try io.concurrent(WriteTask.run, .{&task});
    defer future.cancel(io);

    // The sink holds the write: the frame's octets are in flight.
    try sink.entered.wait(io);

    // The counter must still read zero while the octets have not reached
    // the sink.
    try testing.expectEqual(@as(u32, 0), counter.frames.load(.acquire));

    // The write completes, and the counter now counts the frame.
    sink.release.set(io);
    _ = future.await(io);
    try testing.expectEqual(@as(u32, 1), counter.frames.load(.acquire));
    try testing.expectEqualStrings(payload, sink.received.items);
}
