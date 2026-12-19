//! The root of the live test tier.
//!
//! The tier imports the eventhubs module and drives it against a real Azure
//! Event Hubs namespace. Read the harness for the environment variables and
//! the skip rule.

const std = @import("std");

test {
    _ = @import("harness.zig");
    _ = @import("management_test.zig");
    _ = @import("blob_test.zig");
    _ = @import("checkpoint_store_blob_test.zig");
    _ = @import("producer_test.zig");
    _ = @import("buffered_producer_test.zig");
    _ = @import("consumer_test.zig");
    _ = @import("round_trip_test.zig");
    _ = @import("limits_test.zig");
    _ = @import("stress_test.zig");
    _ = @import("entra_test.zig");
}
