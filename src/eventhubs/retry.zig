//! The retry policy of the Event Hubs SDK.
//!
//! This module holds the retry options and the delay math. It is pure code:
//! no I/O, no timers, and no randomness source of its own. The caller runs
//! the loop, measures the elapsed time, and injects the jitter value, so the
//! whole policy is testable with a deterministic random.
//!
//! The defaults and the formula follow the retry policy of the reference
//! Rust SDK, which the parity epic adopted in place of the .NET numbers:
//!
//! - `max_retries` 8, `initial_delay_ms` 200, `max_delay_ms` 30 s, and a
//!   total elapsed budget `max_total_elapsed_ms` of 60 s. The budget
//!   replaces the per-try timeout of the design draft.
//! - The delay of retry number `attempt` (starting at 0) is
//!   `initial_delay_ms * 2^attempt + random_ms`, where `random_ms` is a
//!   value in 0..=255 injected by the caller. The cap applies after the
//!   jitter is added.
//!
//! The loop order is part of the contract: the retry count and the elapsed
//! budget checks run before the classification. An exhausted budget stops a
//! retryable error, and a terminal error still consumes its attempt number.
//! The recovery layer of design.md step 20 consumes `decideRetry` and
//! `RecoveryAction` from the errors module. A reconnect action carries no
//! backoff: the caller runs the recovery first, then retries.

const std = @import("std");
const errors = @import("errors.zig");

/// The retry options of an operation. The defaults match the reference Rust
/// SDK; the parity epic adopted them over the .NET numbers.
pub const RetryOptions = struct {
    /// The largest number of retries for one operation. The first attempt is
    /// not a retry, so the loop runs the operation at most
    /// `max_retries + 1` times.
    max_retries: u8 = 8,
    /// The delay of the first retry, in milliseconds. The delay doubles with
    /// every later retry.
    initial_delay_ms: u64 = 200,
    /// The cap of one delay, in milliseconds. The cap applies after the
    /// jitter is added.
    max_delay_ms: u64 = 30_000,
    /// The total elapsed budget of one operation, in milliseconds. The
    /// budget covers the first attempt, every retry, and every backoff
    /// delay. When the budget is spent, the operation stops even if retries
    /// remain.
    max_total_elapsed_ms: u64 = 60_000,
};

/// The outcome of one step of the retry loop.
pub const Decision = enum {
    /// Sleep the backoff delay, then run the operation again.
    retry,
    /// Run the recovery action without a backoff, then run the operation
    /// again.
    recover,
    /// The retry count reached `max_retries`. Stop.
    retries_exhausted,
    /// The elapsed time reached `max_total_elapsed_ms`. Stop. The producer
    /// layer attaches the delivery caveat from the errors module to this
    /// stop.
    budget_exhausted,
    /// The classifier said the failure is terminal. Stop.
    terminal,
};

/// Decide the next step of the retry loop.
///
/// - `action` is the recovery action that the caller classified for the
///   failure.
/// - `attempt` is the number of retries already made. It starts at 0.
/// - `elapsed_ms` is the time that the operation has consumed, including
///   the first attempt.
///
/// The retry count and the budget checks run before the classification, so
/// the stop reason reflects the loop state even for a terminal action.
pub fn decideRetry(options: RetryOptions, action: errors.RecoveryAction, attempt: u8, elapsed_ms: u64) Decision {
    if (attempt >= options.max_retries) return .retries_exhausted;
    if (elapsed_ms >= options.max_total_elapsed_ms) return .budget_exhausted;
    return switch (action) {
        .retry => .retry,
        .reconnect_link, .reconnect_session, .reconnect_connection => .recover,
        .terminal => .terminal,
    };
}

/// The backoff delay for retry number `attempt`, in milliseconds:
/// `initial_delay_ms * 2^attempt + random_ms`, capped at `max_delay_ms`.
/// The cap applies after the jitter. `random_ms` is the jitter that the
/// caller injects; a production caller draws one byte per delay. The
/// exponent starts at 0, so the first retry sleeps one base delay.
pub fn backoffDelayMs(options: RetryOptions, attempt: u8, random_ms: u8) u64 {
    var delay = options.initial_delay_ms;
    var n: u8 = 0;
    while (n < attempt and delay < options.max_delay_ms) : (n += 1) {
        // The guard keeps the doubling inside the cap, so the multiply
        // cannot overflow for any option values.
        delay = if (delay > options.max_delay_ms / 2) options.max_delay_ms else delay * 2;
    }
    delay += random_ms;
    return @min(delay, options.max_delay_ms);
}

/// The delay before the next attempt, or null when the loop must stop or
/// must run a recovery action instead. A recovery action carries no backoff.
pub fn nextDelayMs(
    options: RetryOptions,
    action: errors.RecoveryAction,
    attempt: u8,
    elapsed_ms: u64,
    random_ms: u8,
) ?u64 {
    return switch (decideRetry(options, action, attempt, elapsed_ms)) {
        .retry => backoffDelayMs(options, attempt, random_ms),
        else => null,
    };
}

// -------------------------------------------------------------------------
// Tests
// -------------------------------------------------------------------------

const testing = std.testing;

test "the defaults match the adopted retry policy" {
    const options: RetryOptions = .{};
    try testing.expectEqual(@as(u8, 8), options.max_retries);
    try testing.expectEqual(@as(u64, 200), options.initial_delay_ms);
    try testing.expectEqual(@as(u64, 30_000), options.max_delay_ms);
    try testing.expectEqual(@as(u64, 60_000), options.max_total_elapsed_ms);
}

test "the delay doubles from the base and adds the jitter" {
    const options: RetryOptions = .{};
    // The exponent starts at 0: the first retry sleeps one base delay.
    try testing.expectEqual(@as(u64, 200), backoffDelayMs(options, 0, 0));
    try testing.expectEqual(@as(u64, 400), backoffDelayMs(options, 1, 0));
    try testing.expectEqual(@as(u64, 800), backoffDelayMs(options, 2, 0));
    try testing.expectEqual(@as(u64, 25_600), backoffDelayMs(options, 7, 0));
    // The jitter is additive.
    try testing.expectEqual(@as(u64, 455), backoffDelayMs(options, 1, 55));
    try testing.expectEqual(@as(u64, 25_855), backoffDelayMs(options, 7, 255));
}

test "the cap applies after the jitter" {
    // The base is below the cap, the base plus the jitter is above it.
    const options: RetryOptions = .{ .initial_delay_ms = 29_900 };
    try testing.expectEqual(@as(u64, 30_000), backoffDelayMs(options, 0, 200));
    // A deep attempt saturates at the cap and the jitter stays under it.
    const deep: RetryOptions = .{};
    try testing.expectEqual(@as(u64, 30_000), backoffDelayMs(deep, 40, 255));
}

test "the retry count check runs before the classification" {
    const options: RetryOptions = .{ .max_retries = 3 };
    // A retryable failure at the count limit stops on the count.
    try testing.expectEqual(Decision.retries_exhausted, decideRetry(options, .retry, 3, 0));
    // A terminal failure at the count limit still reports the count, not
    // the classification.
    try testing.expectEqual(Decision.retries_exhausted, decideRetry(options, .terminal, 3, 0));
    // One retry below the limit retries.
    try testing.expectEqual(Decision.retry, decideRetry(options, .retry, 2, 0));
}

test "the budget check runs before the classification" {
    const options: RetryOptions = .{ .max_total_elapsed_ms = 60_000 };
    // A retryable failure with a spent budget stops on the budget.
    try testing.expectEqual(Decision.budget_exhausted, decideRetry(options, .retry, 0, 60_000));
    try testing.expectEqual(Decision.budget_exhausted, decideRetry(options, .retry, 0, 60_001));
    // One millisecond below the budget retries.
    try testing.expectEqual(Decision.retry, decideRetry(options, .retry, 0, 59_999));
}

test "a terminal action stops the loop and a reconnect action recovers" {
    const options: RetryOptions = .{};
    try testing.expectEqual(Decision.terminal, decideRetry(options, .terminal, 0, 0));
    try testing.expectEqual(Decision.recover, decideRetry(options, .reconnect_link, 0, 0));
    try testing.expectEqual(Decision.recover, decideRetry(options, .reconnect_session, 0, 0));
    try testing.expectEqual(Decision.recover, decideRetry(options, .reconnect_connection, 0, 0));
}

test "nextDelayMs returns a delay for a retry and null for every stop" {
    const options: RetryOptions = .{};
    try testing.expectEqual(@as(?u64, 200), nextDelayMs(options, .retry, 0, 0, 0));
    try testing.expectEqual(@as(?u64, null), nextDelayMs(options, .terminal, 0, 0, 0));
    try testing.expectEqual(@as(?u64, null), nextDelayMs(options, .reconnect_link, 0, 0, 0));
    try testing.expectEqual(@as(?u64, null), nextDelayMs(options, .retry, 8, 0, 0));
    try testing.expectEqual(@as(?u64, null), nextDelayMs(options, .retry, 0, 60_000, 0));
}
