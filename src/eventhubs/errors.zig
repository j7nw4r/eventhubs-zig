//! The error model of the Event Hubs SDK.
//!
//! This module holds the error set, the inventory of AMQP condition symbols,
//! the condition mapping tables, and the recovery action taxonomy. Every
//! operation in the SDK classifies its failures through the tables here and
//! decides its next step from the result.
//!
//! Two rules shape this module.
//!
//! 1. A Zig error value carries no payload. The `Diagnostic` struct carries
//!    the payload: the condition symbol, the description text, and the two
//!    numbers of a size violation. Public operations take a `?*Diagnostic`
//!    out parameter and fill it when they fail.
//! 2. Wrapper discipline. A wrapper must never flatten a remote condition
//!    into a message string. Every wrapper keeps the `amqp` error condition
//!    attached to the wrapper, or it classifies the condition before it
//!    wraps. A caller that receives a wrapped error must still be able to
//!    reach the original condition, because only the condition carries the
//!    classification. This module has no source chains to walk, so the rule
//!    is the invariant itself: classify early, or pass the condition on.

const std = @import("std");
const amqp = @import("amqp");

/// The AMQP error condition type that the classification functions and the
/// `Diagnostic` read. It is the described type of specification section
/// 2.8.14.
pub const AmqpErrorCondition = amqp.performatives.ErrorCondition;

/// The error set of the SDK. The names mirror the `FailureReason` values of
/// the .NET client, plus the non-exception mappings. `InvalidBatchSize` and
/// `SendNotAccepted` are payload or outcome kinds that the .NET set carries
/// as separate exception or outcome types.
pub const EventHubsError = error{
    GeneralError,
    ClientClosed,
    ConsumerDisconnected,
    ProducerDisconnected,
    ResourceNotFound,
    MessageSizeExceeded,
    InvalidBatchSize,
    SendNotAccepted,
    QuotaExceeded,
    ServiceBusy,
    ServiceTimeout,
    ServiceCommunicationProblem,
    InvalidClientState,
    Unauthorized,
    ArgumentError,
};

/// The action that the retry and recovery layer takes after a failure. The
/// taxonomy replaces a transient boolean, because a boolean cannot express
/// "reconnect at the link level". The recovery layer of design.md step 20
/// consumes this enum. A reconnect action carries no backoff delay; the
/// caller runs the recovery first and retries after it.
pub const RecoveryAction = enum {
    /// The failure is transient. Sleep the backoff delay, then run the
    /// operation again on the existing resources.
    retry,
    /// The link is the suspect. Re-attach the link, then retry. Credit
    /// resets on re-attach.
    reconnect_link,
    /// The session is the suspect. Begin a new session, then retry.
    reconnect_session,
    /// The connection is the suspect. Open a new connection, then retry.
    reconnect_connection,
    /// No recovery can help. Stop and surface the error.
    terminal,
};

/// The inventory of AMQP condition symbols that this SDK knows. A symbol
/// outside the inventory is not an error: it decodes as `unknown` and the raw
/// text stays available to the caller. The list is the union of the
/// condition inventory of the reference AMQP error taxonomy and
/// `com.microsoft:producer-epoch-stolen`, which the condition mapping table
/// below requires.
pub const Condition = enum {
    decode_error,
    frame_size_too_small,
    illegal_state,
    internal_error,
    invalid_field,
    not_allowed,
    not_found,
    not_implemented,
    precondition_failed,
    resource_deleted,
    resource_limit_exceeded,
    resource_locked,
    unauthorized_access,
    link_stolen,
    link_message_size_exceeded,
    link_detach_forced,
    connection_forced,
    connection_framing_error,
    connection_redirect,
    dead_letter,
    server_busy,
    argument_error,
    argument_out_of_range,
    entity_disabled,
    entity_updated,
    entity_already_exists,
    partition_not_owned,
    store_lock_lost,
    publisher_revoked,
    timeout,
    tracking_id,
    operation_cancelled,
    message_lock_lost,
    message_not_found,
    session_lock_lost,
    session_cannot_be_locked,
    session_not_found,
    session_window_violation,
    session_errant_link,
    session_handle_in_use,
    session_unattached_handle,
    transfer_limit_exceeded,
    link_redirect,
    producer_epoch_stolen,
    proton_io,
    unknown,
};

/// The pairs of known condition variants and their wire symbols.
const condition_table = [_]struct { cond: Condition, symbol: []const u8 }{
    .{ .cond = .decode_error, .symbol = "amqp:decode-error" },
    .{ .cond = .frame_size_too_small, .symbol = "amqp:frame-size-too-small" },
    .{ .cond = .illegal_state, .symbol = "amqp:illegal-state" },
    .{ .cond = .internal_error, .symbol = "amqp:internal-error" },
    .{ .cond = .invalid_field, .symbol = "amqp:invalid-field" },
    .{ .cond = .not_allowed, .symbol = "amqp:not-allowed" },
    .{ .cond = .not_found, .symbol = "amqp:not-found" },
    .{ .cond = .not_implemented, .symbol = "amqp:not-implemented" },
    .{ .cond = .precondition_failed, .symbol = "amqp:precondition-failed" },
    .{ .cond = .resource_deleted, .symbol = "amqp:resource-deleted" },
    .{ .cond = .resource_limit_exceeded, .symbol = "amqp:resource-limit-exceeded" },
    .{ .cond = .resource_locked, .symbol = "amqp:resource-locked" },
    .{ .cond = .unauthorized_access, .symbol = "amqp:unauthorized-access" },
    .{ .cond = .link_stolen, .symbol = "amqp:link:stolen" },
    .{ .cond = .link_message_size_exceeded, .symbol = "amqp:link:message-size-exceeded" },
    .{ .cond = .link_detach_forced, .symbol = "amqp:link:detach-forced" },
    .{ .cond = .connection_forced, .symbol = "amqp:connection:forced" },
    .{ .cond = .connection_framing_error, .symbol = "amqp:connection:framing-error" },
    .{ .cond = .connection_redirect, .symbol = "amqp:connection:redirect" },
    .{ .cond = .dead_letter, .symbol = "com.microsoft:dead-letter" },
    .{ .cond = .server_busy, .symbol = "com.microsoft:server-busy" },
    .{ .cond = .argument_error, .symbol = "com.microsoft:argument-error" },
    .{ .cond = .argument_out_of_range, .symbol = "com.microsoft:argument-out-of-range" },
    .{ .cond = .entity_disabled, .symbol = "com.microsoft:entity-disabled" },
    .{ .cond = .entity_updated, .symbol = "com.microsoft:entity-updated" },
    .{ .cond = .entity_already_exists, .symbol = "com.microsoft:entity-already-exists" },
    .{ .cond = .partition_not_owned, .symbol = "com.microsoft:partition-not-owned" },
    .{ .cond = .store_lock_lost, .symbol = "com.microsoft:store-lock-lost" },
    .{ .cond = .publisher_revoked, .symbol = "com.microsoft:publisher-revoked" },
    .{ .cond = .timeout, .symbol = "com.microsoft:timeout" },
    .{ .cond = .tracking_id, .symbol = "com.microsoft:tracking-id" },
    .{ .cond = .operation_cancelled, .symbol = "com.microsoft:operation-cancelled" },
    .{ .cond = .message_lock_lost, .symbol = "com.microsoft:message-lock-lost" },
    .{ .cond = .message_not_found, .symbol = "com.microsoft:message-not-found" },
    .{ .cond = .session_lock_lost, .symbol = "com.microsoft:session-lock-lost" },
    .{ .cond = .session_cannot_be_locked, .symbol = "com.microsoft:session-cannot-be-locked" },
    .{ .cond = .session_not_found, .symbol = "com.microsoft:session-not-found" },
    .{ .cond = .session_window_violation, .symbol = "amqp:session:window-violation" },
    .{ .cond = .session_errant_link, .symbol = "amqp:session:errant-link" },
    .{ .cond = .session_handle_in_use, .symbol = "amqp:session:handle-in-use" },
    .{ .cond = .session_unattached_handle, .symbol = "amqp:session:unattached-handle" },
    .{ .cond = .transfer_limit_exceeded, .symbol = "amqp:link:transfer-limit-exceeded" },
    .{ .cond = .link_redirect, .symbol = "amqp:link:redirect" },
    .{ .cond = .producer_epoch_stolen, .symbol = "com.microsoft:producer-epoch-stolen" },
    .{ .cond = .proton_io, .symbol = "proton:io" },
};

/// Map a condition symbol to the known inventory. A symbol outside the
/// inventory returns `unknown`. The raw text is data, not an error: the
/// caller keeps it in `Diagnostic.condition`.
pub fn conditionFromSymbol(text: []const u8) Condition {
    for (condition_table) |entry| {
        if (std.mem.eql(u8, entry.symbol, text)) return entry.cond;
    }
    return .unknown;
}

/// The wire symbol of a known condition. It returns null for `unknown`,
/// because an unknown symbol has no inventory spelling.
pub fn conditionSymbol(cond: Condition) ?[]const u8 {
    for (condition_table) |entry| {
        if (entry.cond == cond) return entry.symbol;
    }
    return null;
}

/// The payload of a failed operation. A Zig error value carries no payload,
/// so the public operations take a `?*Diagnostic` out parameter and fill it
/// before they return their error.
pub const Diagnostic = struct {
    /// The allocator that owns the copied texts.
    gpa: std.mem.Allocator,
    /// The raw condition symbol text, copied from the `amqp` error. It is
    /// null when the error carries no condition. An unknown symbol stays
    /// here as raw text.
    condition: ?[]const u8 = null,
    /// The description text of the error, copied from the `amqp` error.
    description: std.ArrayList(u8) = .empty,
    /// The size that the caller asked for, when the failure is a size
    /// violation. The producer sizing logic of design.md step 18 reads it.
    requested: ?u64 = null,
    /// The size that the service or the link allows, when the failure is a
    /// size violation.
    max_allowed: ?u64 = null,

    /// Start an empty diagnostic that owns `gpa`.
    pub fn init(gpa: std.mem.Allocator) Diagnostic {
        return .{ .gpa = gpa };
    }

    /// Free the copied texts.
    pub fn deinit(self: *Diagnostic) void {
        if (self.condition) |c| self.gpa.free(c);
        self.description.deinit(self.gpa);
        self.condition = null;
        self.requested = null;
        self.max_allowed = null;
    }

    /// Fill the diagnostic from a decoded `amqp` error condition. Both texts
    /// are copied, so the diagnostic outlives the `amqp` value. The call
    /// replaces any earlier content and clears the size fields.
    pub fn fill(self: *Diagnostic, ec: AmqpErrorCondition) !void {
        if (self.condition) |c| self.gpa.free(c);
        self.condition = null;
        self.description.clearRetainingCapacity();
        self.requested = null;
        self.max_allowed = null;

        if (ec.condition) |symbol| {
            self.condition = try self.gpa.dupe(u8, symbol.text);
        }
        if (ec.description) |description| {
            try self.description.appendSlice(self.gpa, description);
        }
    }

    /// Record a size violation. The two numbers are the values that the
    /// producer sizing logic needs, and the display text alone does not
    /// carry them.
    pub fn noteSizeViolation(self: *Diagnostic, requested: u64, max_allowed: u64) void {
        self.requested = requested;
        self.max_allowed = max_allowed;
    }
};

/// Map an `amqp` error condition to the error set. The table follows the
/// design contract of step 14. Two decisions of the parity epic shape it.
/// `com.microsoft:entity-disabled` keeps the documented `ResourceNotFound`
/// mapping, and the recovery action table below classifies it as retryable.
/// The `amqp:not-found` symbol splits two ways: when the description names
/// the missing messaging entity, or carries the `status-code: 404` status
/// text, the mapping is `ResourceNotFound`; any other `amqp:not-found` is a
/// `ServiceCommunicationProblem`. A condition with no table entry, including
/// an unknown symbol, maps to `ServiceCommunicationProblem`, which is the
/// fallback of the .NET reference table. The raw symbol text stays available
/// in `Diagnostic.condition`.
pub fn classifyError(ec: AmqpErrorCondition) EventHubsError {
    const condition = ec.condition orelse return error.ServiceCommunicationProblem;
    const symbol = condition.text;

    if (std.mem.eql(u8, symbol, "com.microsoft:timeout")) return error.ServiceTimeout;
    if (std.mem.eql(u8, symbol, "com.microsoft:server-busy")) return error.ServiceBusy;
    if (std.mem.eql(u8, symbol, "com.microsoft:entity-disabled")) return error.ResourceNotFound;
    if (std.mem.eql(u8, symbol, "amqp:not-found")) {
        return if (notFoundNamesEntity(ec.description)) error.ResourceNotFound else error.ServiceCommunicationProblem;
    }
    if (std.mem.eql(u8, symbol, "amqp:link:stolen")) return error.ConsumerDisconnected;
    if (std.mem.eql(u8, symbol, "com.microsoft:producer-epoch-stolen")) return error.ProducerDisconnected;
    if (std.mem.eql(u8, symbol, "amqp:resource-limit-exceeded")) return error.QuotaExceeded;
    if (std.mem.eql(u8, symbol, "amqp:unauthorized-access")) return error.Unauthorized;
    if (std.mem.eql(u8, symbol, "com.microsoft:argument-error")) return error.ArgumentError;
    if (std.mem.eql(u8, symbol, "com.microsoft:argument-out-of-range")) return error.ArgumentError;
    if (std.mem.eql(u8, symbol, "amqp:internal-error")) return error.ServiceCommunicationProblem;
    return error.ServiceCommunicationProblem;
}

/// True when an `amqp:not-found` description names the missing messaging
/// entity. The check mirrors the .NET reference: the description contains
/// "The messaging entity ... could not be found" (case insensitive), or it
/// contains the status text "status-code: 404".
fn notFoundNamesEntity(description: ?[]const u8) bool {
    const text = description orelse return false;
    if (std.ascii.indexOfIgnoreCase(text, "status-code: 404") != null) return true;
    const entity = std.ascii.indexOfIgnoreCase(text, "the messaging entity") orelse return false;
    return std.ascii.indexOfIgnoreCase(text[entity..], "could not be found") != null;
}

/// Map a known condition to the recovery action. The retryable set is the
/// transient set of the design contract plus the conditions that the parity
/// epic adds: `com.microsoft:entity-disabled` (retryable, even though the
/// error mapping is `ResourceNotFound`), `com.microsoft:entity-updated`, and
/// `com.microsoft:operation-cancelled`. `amqp:link:detach-forced` and
/// `amqp:link:stolen` reconnect the link, and the receive path of the
/// recovery layer overrides `amqp:link:stolen` to terminal so that a
/// displaced receiver surfaces instead of re-attaching. `amqp:unauthorized-access`
/// fails fast. Every other condition, including an unknown symbol and
/// `amqp:resource-limit-exceeded`, is terminal. No condition maps to
/// `reconnect_session`; that action comes from a transport level session
/// failure that carries no condition.
pub fn recoverAction(cond: Condition) RecoveryAction {
    return switch (cond) {
        .server_busy,
        .timeout,
        .entity_disabled,
        .entity_updated,
        .operation_cancelled,
        .internal_error,
        => .retry,
        .connection_forced, .connection_framing_error => .reconnect_connection,
        .link_stolen, .link_detach_forced => .reconnect_link,
        else => .terminal,
    };
}

/// The action for the status code of a management response. The service
/// answers a transient fault with these codes; every other code is terminal.
pub fn managementStatusAction(status: u16) RecoveryAction {
    return switch (status) {
        408, 429, 500, 502, 503, 504 => .retry,
        else => .terminal,
    };
}

/// The caveat that the producer layer attaches to a timeout. When the total
/// elapsed budget runs out, the last send may still reach the service. The
/// text pins the at-least-once contract for the caller.
pub const delivery_may_have_occurred_note =
    \\Delivery may have occurred. The operation timed out before the service confirmed the send, and a retry can duplicate the message.
;

// -------------------------------------------------------------------------
// Tests
// -------------------------------------------------------------------------

const testing = std.testing;

fn errorCondition(symbol: ?[]const u8, description: ?[]const u8) AmqpErrorCondition {
    return .{
        .condition = if (symbol) |s| amqp.Symbol.of(s) else null,
        .description = description,
    };
}

test "every condition in the inventory maps back to its wire symbol" {
    for (condition_table) |entry| {
        try testing.expectEqual(entry.cond, conditionFromSymbol(entry.symbol));
        try testing.expectEqualStrings(entry.symbol, (conditionSymbol(entry.cond) orelse "missing"));
    }
}

test "an unknown condition symbol decodes as data, not as an error" {
    try testing.expectEqual(Condition.unknown, conditionFromSymbol("com.example:brand-new"));
    try testing.expectEqual(@as(?[]const u8, null), conditionSymbol(.unknown));
}

test "the condition table maps every documented condition" {
    const Case = struct { symbol: []const u8, expected: EventHubsError };
    const cases = [_]Case{
        .{ .symbol = "com.microsoft:timeout", .expected = error.ServiceTimeout },
        .{ .symbol = "com.microsoft:server-busy", .expected = error.ServiceBusy },
        .{ .symbol = "com.microsoft:entity-disabled", .expected = error.ResourceNotFound },
        .{ .symbol = "amqp:link:stolen", .expected = error.ConsumerDisconnected },
        .{ .symbol = "com.microsoft:producer-epoch-stolen", .expected = error.ProducerDisconnected },
        .{ .symbol = "amqp:resource-limit-exceeded", .expected = error.QuotaExceeded },
        .{ .symbol = "amqp:unauthorized-access", .expected = error.Unauthorized },
        .{ .symbol = "com.microsoft:argument-error", .expected = error.ArgumentError },
        .{ .symbol = "com.microsoft:argument-out-of-range", .expected = error.ArgumentError },
        .{ .symbol = "amqp:internal-error", .expected = error.ServiceCommunicationProblem },
    };
    for (cases) |case| {
        const ec = errorCondition(case.symbol, "no entity text here");
        try testing.expectEqual(case.expected, classifyError(ec));
    }
}

test "amqp:not-found splits on the entity text of the description" {
    // The entity text, in the shape of the .NET reference expression.
    const entity = "The messaging entity azure:eventhub/ns/eh could not be found";
    try testing.expectEqual(
        error.ResourceNotFound,
        classifyError(errorCondition("amqp:not-found", entity)),
    );
    // The status text carries the same meaning without the entity phrase.
    try testing.expectEqual(
        error.ResourceNotFound,
        classifyError(errorCondition("amqp:not-found", "operation failed. status-code: 404")),
    );
    // Any other description is a communication problem.
    try testing.expectEqual(
        error.ServiceCommunicationProblem,
        classifyError(errorCondition("amqp:not-found", "the link is gone")),
    );
    try testing.expectEqual(
        error.ServiceCommunicationProblem,
        classifyError(errorCondition("amqp:not-found", null)),
    );
}

test "an unmapped or absent condition falls back to a communication problem" {
    try testing.expectEqual(
        error.ServiceCommunicationProblem,
        classifyError(errorCondition("amqp:not-allowed", "x")),
    );
    try testing.expectEqual(
        error.ServiceCommunicationProblem,
        classifyError(errorCondition("com.example:brand-new", "x")),
    );
    try testing.expectEqual(
        error.ServiceCommunicationProblem,
        classifyError(errorCondition(null, null)),
    );
}

test "the recovery action table covers the retry, reconnect, and terminal sets" {
    const Case = struct { cond: Condition, expected: RecoveryAction };
    const cases = [_]Case{
        .{ .cond = .server_busy, .expected = .retry },
        .{ .cond = .timeout, .expected = .retry },
        .{ .cond = .entity_disabled, .expected = .retry },
        .{ .cond = .entity_updated, .expected = .retry },
        .{ .cond = .operation_cancelled, .expected = .retry },
        .{ .cond = .internal_error, .expected = .retry },
        .{ .cond = .connection_forced, .expected = .reconnect_connection },
        .{ .cond = .connection_framing_error, .expected = .reconnect_connection },
        .{ .cond = .link_stolen, .expected = .reconnect_link },
        .{ .cond = .link_detach_forced, .expected = .reconnect_link },
        .{ .cond = .unauthorized_access, .expected = .terminal },
        .{ .cond = .resource_limit_exceeded, .expected = .terminal },
        .{ .cond = .not_found, .expected = .terminal },
        .{ .cond = .unknown, .expected = .terminal },
    };
    for (cases) |case| {
        try testing.expectEqual(case.expected, recoverAction(case.cond));
    }
}

test "the management status code table retries the transient codes only" {
    for ([_]u16{ 408, 429, 500, 502, 503, 504 }) |status| {
        try testing.expectEqual(RecoveryAction.retry, managementStatusAction(status));
    }
    for ([_]u16{ 200, 201, 202, 400, 401, 403, 404, 409, 501 }) |status| {
        try testing.expectEqual(RecoveryAction.terminal, managementStatusAction(status));
    }
}

test "the diagnostic copies the condition and the description of an amqp error" {
    var diag = Diagnostic.init(testing.allocator);
    defer diag.deinit();

    try diag.fill(errorCondition("com.microsoft:server-busy", "the service is busy, retry later"));
    try testing.expectEqualStrings("com.microsoft:server-busy", diag.condition.?);
    try testing.expectEqualStrings("the service is busy, retry later", diag.description.items);

    // A second fill replaces the earlier content and clears the size fields.
    diag.noteSizeViolation(1024 * 1024, 256 * 1024);
    try diag.fill(errorCondition(null, null));
    try testing.expectEqual(@as(?[]const u8, null), diag.condition);
    try testing.expectEqual(@as(usize, 0), diag.description.items.len);
    try testing.expectEqual(@as(?u64, null), diag.requested);
    try testing.expectEqual(@as(?u64, null), diag.max_allowed);
}

test "the size violation fields carry the two numbers for the sizing logic" {
    var diag = Diagnostic.init(testing.allocator);
    defer diag.deinit();

    diag.noteSizeViolation(300_000, 256_000);
    try testing.expectEqual(@as(?u64, 300_000), diag.requested);
    try testing.expectEqual(@as(?u64, 256_000), diag.max_allowed);
}
