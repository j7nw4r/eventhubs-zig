//! The shared pieces of the live test tier.
//!
//! The tier drives the eventhubs module against a real Azure Event Hubs
//! namespace, so that the SDK is proven against the service and not only
//! against a reading of the specification.
//!
//! Every test reads the connection string from the environment through
//! `std.testing.environ`, and it returns `error.SkipZigTest` when the
//! variable is absent, so a developer with no credentials still gets a green
//! build. The connection string is a secret: the harness never prints it,
//! never puts it in an error text, and erases it when the run ends.
//!
//! The live namespace is a Dedicated cluster. Tests must not depend on
//! Dedicated-only limits, and every limit a test reads comes from the
//! service, never from a tier constant.
//!
//! Isolation from concurrent runs works like this: a test captures the
//! partition `last_enqueued_sequence_number` first, reads only from that
//! position, and stamps every published event with the run id in the
//! application properties, then filters received events by that id. Cleanup
//! is the retention policy of the hub, so there is nothing to delete.

const std = @import("std");
const eventhubs = @import("eventhubs");

const Allocator = std.mem.Allocator;
const Io = std.Io;
const testing = std.testing;

/// The environment variable that holds the connection string. The value is
/// a secret and never reaches a log line, an error text, or a test name.
pub const connection_string_var = "EVENTHUB_CONNECTION_STRING";

/// The environment variable that holds the optional hub name. When the
/// variable is absent, the hub name comes from the `EntityPath` of the
/// connection string.
pub const hub_name_var = "EVENTHUB_NAME";

/// The environment variable that marks the run as targeting the Azure
/// Event Hubs emulator. The CI emulator tier and the local emulator
/// walkthrough set it to `1`. It carries no secret and drives the
/// capability skip below.
pub const emulator_var = "EVENTHUB_EMULATOR";

/// The environment variable that marks the run as a stress run. The value
/// `1` turns on the tests that a normal run must skip, such as the reconnect
/// soak of design.md step 23. It carries no secret.
pub const stress_var = "EVENTHUB_STRESS";

/// The connection string and the optional hub name of one test run.
pub const Config = struct {
    /// The connection string, owned. `deinit` erases and frees it.
    connection_string: []u8,
    /// The `EVENTHUB_NAME` value, or null when the variable is absent.
    hub_name: ?[]u8 = null,

    /// Erase and free the connection string, and free the hub name.
    pub fn deinit(self: *Config, gpa: Allocator) void {
        std.crypto.secureZero(u8, self.connection_string);
        gpa.free(self.connection_string);
        if (self.hub_name) |name| gpa.free(name);
        self.* = undefined;
    }

    /// Resolve the hub name for a parsed connection string: the
    /// `EVENTHUB_NAME` value when the variable is present, else the
    /// `EntityPath`. The parser rejects a conflict between the two, so a
    /// caller never has to choose between them.
    pub fn resolveHubName(
        self: Config,
        conn: eventhubs.connection_string.ConnectionString,
    ) ![]const u8 {
        return eventhubs.connection_string.resolveHubName(conn, self.hub_name);
    }
};

/// Reads the environment variables.
///
/// The call returns `error.SkipZigTest` when `EVENTHUB_CONNECTION_STRING` is
/// absent. A malformed value is a configuration error, not a skip: the
/// caller asked for the live tier and gave a broken connection string.
pub fn config(gpa: Allocator) !Config {
    const conn_str = try envAlloc(gpa, connection_string_var) orelse return error.SkipZigTest;
    errdefer gpa.free(conn_str);
    // The hub name is optional: a null result is not an error.
    const hub_name = try envAlloc(gpa, hub_name_var);

    return .{
        .connection_string = conn_str,
        .hub_name = hub_name,
    };
}

/// Returns the value of `name`, or null when the variable is absent. The
/// caller frees the result.
fn envAlloc(gpa: Allocator, name: []const u8) !?[]u8 {
    return testing.environ.getAlloc(gpa, name) catch |err| switch (err) {
        error.EnvironmentVariableMissing => null,
        else => |e| return e,
    };
}

// -------------------------------------------------------------------------
// The capability skip
// -------------------------------------------------------------------------

/// Returns true when the run targets the Azure Event Hubs emulator, which
/// is marked with `EVENTHUB_EMULATOR=1`.
pub fn isEmulator() bool {
    const value = testing.environ.getPosix(emulator_var) orelse return false;
    return std.mem.eql(u8, value, "1");
}

/// Skips the current test when the run targets the emulator, because the
/// named capability is one the emulator lacks. The emulator is not a
/// Dedicated cluster: it has no geo-disaster recovery, no Entra ID, and no
/// autoscale, so a test that asserts on one of those must call this before
/// it asserts. The known case is the geo- replication assertions. When the
/// capability has a management fallback, the fallback is the management
/// read, `getPartitionProperties`, which the emulator serves.
pub fn skipOnEmulator(comptime capability: []const u8) !void {
    if (isEmulator()) return error.SkipZigTest;
    _ = capability;
}

/// Returns true when the run asked for the stress tier, which the
/// `EVENTHUB_STRESS=1` value marks.
pub fn isStress() bool {
    const value = testing.environ.getPosix(stress_var) orelse return false;
    return std.mem.eql(u8, value, "1");
}

/// Skips the current test unless the run asked for the stress tier. The
/// reconnect soak of step 23 calls this before it does any work, so a
/// normal run stays fast.
pub fn skipUnlessStress() !void {
    if (!isStress()) return error.SkipZigTest;
}

// -------------------------------------------------------------------------
// The run id
// -------------------------------------------------------------------------

/// Returns a fresh UUID version 7 run id in the standard 36-character hex
/// form (8-4-4-4-12).
///
/// Live tests stamp every event they publish with the id in the application
/// properties and filter received events by it, so two concurrent runs never
/// read each other's events. The timestamp prefix makes the id time-ordered,
/// which keeps the random suffix from colliding across runs. The caller
/// frees the result.
pub fn runId(gpa: Allocator, io: Io) ![]u8 {
    var raw: [16]u8 = undefined;
    io.random(raw[6..]);

    // The first 48 bits are the Unix timestamp in milliseconds, big endian.
    const millis: u48 = @intCast(Io.Timestamp.now(io, .real).toMilliseconds());
    std.mem.writeInt(u48, raw[0..6], millis, .big);
    // The version nibble is 7, and the variant field is RFC 4122.
    raw[6] = (raw[6] & 0x0f) | 0x70;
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
// The tests
// -------------------------------------------------------------------------

test "the run id is a UUID version 7 in the standard hex form" {
    const gpa = testing.allocator;
    const io = testing.io;

    const id = try runId(gpa, io);
    defer gpa.free(id);

    try testing.expectEqual(@as(usize, 36), id.len);
    const dash_positions = [_]usize{ 8, 13, 18, 23 };
    for (dash_positions) |at| {
        try testing.expectEqual(@as(u8, '-'), id[at]);
    }
    for (id, 0..) |c, i| {
        if (std.mem.indexOfScalar(usize, &dash_positions, i) != null) continue;
        try testing.expect(std.ascii.isHex(c));
    }
    // The version nibble is 7.
    try testing.expectEqual(@as(u8, '7'), id[14]);
    // The variant nibble is 8, 9, a, or b.
    try testing.expect(std.mem.indexOfScalar(u8, "89ab", id[19]) != null);
}

test "the run ids are unique and time-ordered" {
    const gpa = testing.allocator;
    const io = testing.io;

    const first = try runId(gpa, io);
    defer gpa.free(first);
    const second = try runId(gpa, io);
    defer gpa.free(second);

    try testing.expect(!std.mem.eql(u8, first, second));
    // The timestamp prefix dominates the comparison: the second id was
    // minted at the same millisecond at the worst, and the random suffix
    // makes an exact collision negligible.
    try testing.expect(std.mem.order(u8, first[0..14], second[0..14]) != .gt);
}
