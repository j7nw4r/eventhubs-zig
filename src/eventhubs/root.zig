//! An Azure Event Hubs client SDK for Zig.
//!
//! This module builds on the `amqp` module. It supplies the Event Hubs
//! protocol details, and the `amqp` module stays free of them.
//!
//! Import it with `@import("eventhubs")`.

const std = @import("std");

/// The AMQP 1.0 client library that this SDK builds on. This module re-exports
/// it, so that a caller can reach the message types through one dependency.
pub const amqp = @import("amqp");

/// The error model: the error set, the condition inventory, the mapping
/// tables, and the recovery action taxonomy.
pub const errors = @import("errors.zig");

/// The retry policy: the retry options, the loop decision, and the backoff
/// delay math.
pub const retry = @import("retry.zig");

/// The connection string parser: the key and value grammar, the endpoint
/// and credential checks, and the hub name resolution rule.
pub const connection_string = @import("connection_string.zig");

/// The credential interface: the `Credential` vtable and the `Token` type.
pub const credential = @import("auth/credential.zig");

/// The SAS signer: the token builder, the shared access key credential, and
/// the pre-formed signature credential.
pub const sas = @import("auth/sas.zig");

test "the amqp module is wired in" {
    try std.testing.expectEqualStrings("1.0", amqp.protocol_version);
}

test {
    std.testing.refAllDecls(@This());
    _ = errors;
    _ = retry;
    _ = connection_string;
    _ = credential;
    _ = sas;
}
