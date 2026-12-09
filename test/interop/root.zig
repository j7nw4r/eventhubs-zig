//! The root of the interoperability tier.
//!
//! The tier imports the amqp module alone and drives it against a real
//! Apache ActiveMQ Artemis broker. Read the harness for the environment
//! variables and the skip rule.

const std = @import("std");

test {
    _ = @import("connection_test.zig");
    _ = @import("send_receive_test.zig");
    _ = @import("large_message_test.zig");
}
