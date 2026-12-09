//! The connection string parser.
//!
//! A connection string is a semicolon-delimited list of `key=value` pairs.
//! The recognized keys are `Endpoint` (scheme `sb://`), `EntityPath`,
//! `SharedAccessKeyName`, `SharedAccessKey`, `SharedAccessSignature`, and
//! `UseDevelopmentEmulator`. Unknown keys are ignored, so a newer service
//! that adds a key does not break an older client.
//!
//! The grammar rules follow the reference Rust SDK parser
//! (`azure_messaging_eventhubs`, `src/common/connection_string.rs`), and the
//! parity epic folded them into design.md step 12:
//!
//! - Each segment splits on the first `=` only, so base64 padding in a key
//!   and the several `=` inside a pre-formed `SharedAccessSignature` survive.
//! - Keys match case-insensitively (owner decision D6).
//! - A recognized key with an empty value is rejected up front. An empty key
//!   would otherwise sign successfully and produce an opaque broker 401.
//! - Empty segments (a trailing `;`) are skipped. A segment with no `=` is
//!   an error.
//! - The credential pair `(SharedAccessKeyName, SharedAccessKey)` is
//!   mutually exclusive with a pre-formed `SharedAccessSignature`, per the
//!   step 12 contract.
//!
//! `UseDevelopmentEmulator` stays in the Zig parser even though the Rust SDK
//! lacks it: the emulator tier of design.md step 21 needs it. It implies TLS
//! off and port 5672. Without it, the endpoint uses TLS and port 5671.

const std = @import("std");

/// The parsed connection string. Every text field is owned by the returned
/// value and must be freed with `deinit`.
pub const ConnectionString = struct {
    /// The endpoint value as written, copied verbatim.
    endpoint: []const u8,
    /// The host of the endpoint, without the scheme and without any port.
    /// This is the fully qualified namespace of the namespace.
    fully_qualified_namespace: []const u8,
    /// The `EntityPath` value, when the string carries one.
    entity_path: ?[]const u8 = null,
    /// The `SharedAccessKeyName` value, when present.
    shared_access_key_name: ?[]const u8 = null,
    /// The `SharedAccessKey` value, when present. This is a secret.
    shared_access_key: ?[]const u8 = null,
    /// The pre-formed `SharedAccessSignature` value, when present.
    shared_access_signature: ?[]const u8 = null,
    /// Whether `UseDevelopmentEmulator=true` was present.
    use_development_emulator: bool = false,
    /// Derived from the emulator flag: TLS is off only for the emulator.
    use_tls: bool = true,
    /// The derived default port: 5672 for the emulator, 5671 for the
    /// service. An explicit port inside the endpoint URL is not read here.
    port: u16 = 5671,

    /// Free every owned text field.
    pub fn deinit(self: ConnectionString, gpa: std.mem.Allocator) void {
        gpa.free(self.endpoint);
        gpa.free(self.fully_qualified_namespace);
        if (self.entity_path) |v| gpa.free(v);
        if (self.shared_access_key_name) |v| gpa.free(v);
        if (self.shared_access_key) |v| gpa.free(v);
        if (self.shared_access_signature) |v| gpa.free(v);
    }
};

/// The reasons a connection string is rejected. The parser reports the first
/// rule it breaks.
pub const ParseError = error{
    /// The whole string is empty.
    EmptyConnectionString,
    /// A segment carries text but no `=`.
    MissingEquals,
    /// A recognized key has an empty value.
    EmptyValue,
    /// The `Endpoint` key is absent.
    MissingEndpoint,
    /// The endpoint is not a URI, its scheme is not `sb://`, or it has no
    /// host.
    InvalidEndpoint,
    /// Neither a credential pair nor a signature is present.
    MissingCredentials,
    /// Only one of `SharedAccessKeyName` and `SharedAccessKey` is present.
    IncompleteKeyPair,
    /// A credential pair and a pre-formed signature are present together.
    /// The two forms are mutually exclusive.
    ConflictingCredentials,
    /// `UseDevelopmentEmulator` carries a value that is not `true` or
    /// `false`, ignoring case.
    InvalidEmulatorValue,
};

/// Parse a connection string. Every returned text is copied into `gpa`; the
/// caller frees it with `ConnectionString.deinit`. When a key appears more
/// than once, the last value wins.
pub fn parse(gpa: std.mem.Allocator, input: []const u8) (std.mem.Allocator.Error || ParseError)!ConnectionString {
    if (input.len == 0) return error.EmptyConnectionString;

    var endpoint: ?[]const u8 = null;
    var entity_path: ?[]const u8 = null;
    var key_name: ?[]const u8 = null;
    var key: ?[]const u8 = null;
    var signature: ?[]const u8 = null;
    var emulator: ?[]const u8 = null; // Borrowed from the input; parse reads it in place.
    var namespace: ?[]const u8 = null;

    // Every error return below must free the fields already copied, so
    // the cleanup runs for any error, not only the last checks.
    errdefer {
        if (endpoint) |v| gpa.free(v);
        if (entity_path) |v| gpa.free(v);
        if (key_name) |v| gpa.free(v);
        if (key) |v| gpa.free(v);
        if (signature) |v| gpa.free(v);
        if (namespace) |v| gpa.free(v);
    }

    var segments = std.mem.splitScalar(u8, input, ';');
    while (segments.next()) |raw_segment| {
        const segment = std.mem.trim(u8, raw_segment, " \t\r\n");
        // Empty segments carry no information. A trailing semicolon is fine.
        if (segment.len == 0) continue;

        // Split on the first `=` only. A base64 key ends in `=` or `==`, and
        // a pre-formed signature carries `=` inside `sr=`, `sig=`, `se=`,
        // and `skn=`.
        const equals = std.mem.indexOfScalar(u8, segment, '=') orelse return error.MissingEquals;
        const name = segment[0..equals];
        const value = segment[equals + 1 ..];

        if (std.ascii.eqlIgnoreCase(name, "Endpoint")) {
            endpoint = try setSlot(gpa, &endpoint, value);
        } else if (std.ascii.eqlIgnoreCase(name, "EntityPath")) {
            entity_path = try setSlot(gpa, &entity_path, value);
        } else if (std.ascii.eqlIgnoreCase(name, "SharedAccessKeyName")) {
            key_name = try setSlot(gpa, &key_name, value);
        } else if (std.ascii.eqlIgnoreCase(name, "SharedAccessKey")) {
            key = try setSlot(gpa, &key, value);
        } else if (std.ascii.eqlIgnoreCase(name, "SharedAccessSignature")) {
            signature = try setSlot(gpa, &signature, value);
        } else if (std.ascii.eqlIgnoreCase(name, "UseDevelopmentEmulator")) {
            // The emulator flag carries no secret, so the value is read in
            // place and never copied.
            if (value.len == 0) return error.EmptyValue;
            emulator = value;
        }
        // Unknown keys are ignored, for forward compatibility.
    }

    const endpoint_value = endpoint orelse return error.MissingEndpoint;

    // The credential rules. The pair and the signature are mutually
    // exclusive; one half of a pair is an error, because a half pair signs
    // nothing and only defers the failure to the broker.
    const has_pair = key_name != null and key != null;
    if ((key_name == null) != (key == null)) return error.IncompleteKeyPair;
    if (signature != null and has_pair) return error.ConflictingCredentials;
    if (signature == null and !has_pair) return error.MissingCredentials;

    const use_development_emulator = if (emulator) |value| blk: {
        if (std.ascii.eqlIgnoreCase(value, "true")) break :blk true;
        if (std.ascii.eqlIgnoreCase(value, "false")) break :blk false;
        return error.InvalidEmulatorValue;
    } else false;

    // The endpoint is a URI with the scheme `sb://`. The fully qualified
    // namespace is the host of that URI, without port.
    const uri = std.Uri.parse(endpoint_value) catch return error.InvalidEndpoint;
    if (!std.ascii.eqlIgnoreCase("sb", uri.scheme)) return error.InvalidEndpoint;
    const host = uri.host orelse return error.InvalidEndpoint;
    const host_text = switch (host) {
        .raw, .percent_encoded => |text| text,
    };
    if (host_text.len == 0) return error.InvalidEndpoint;
    namespace = try gpa.dupe(u8, host_text);

    return .{
        .endpoint = endpoint_value,
        .fully_qualified_namespace = namespace.?,
        .entity_path = entity_path,
        .shared_access_key_name = key_name,
        .shared_access_key = key,
        .shared_access_signature = signature,
        .use_development_emulator = use_development_emulator,
        .use_tls = !use_development_emulator,
        .port = if (use_development_emulator) 5672 else 5671,
    };
}

/// Copy a non-empty value. An empty value for a recognized key is rejected
/// up front: it would satisfy the presence checks below and defer the
/// failure to an opaque broker 401.
fn takeValue(gpa: std.mem.Allocator, value: []const u8) (std.mem.Allocator.Error || ParseError)![]const u8 {
    if (value.len == 0) return error.EmptyValue;
    return try gpa.dupe(u8, value);
}

/// Store the value in `slot`, freeing the value the slot already held.
/// When a key repeats, the last value wins, and the earlier copy must not
/// leak.
fn setSlot(gpa: std.mem.Allocator, slot: *?[]const u8, value: []const u8) (std.mem.Allocator.Error || ParseError)![]const u8 {
    if (slot.*) |old| gpa.free(old);
    const copied = try takeValue(gpa, value);
    slot.* = copied;
    return copied;
}

/// The reasons the hub name resolution fails.
pub const HubNameError = error{
    /// The explicit name is an empty string.
    EmptyHubName,
    /// The explicit name and the `EntityPath` differ. A silent precedence
    /// rule would hide copy and paste bugs, so the two must be equal.
    HubNameConflict,
    /// Neither an explicit name nor an `EntityPath` is available.
    MissingHubName,
};

/// Resolve the Event Hubs name. `explicit` is the name the caller passed;
/// `EntityPath` comes from the connection string. The rule: explicit only,
/// use it; `EntityPath` only, use it; both and equal, use either; both and
/// different, error; neither, error. There is no silent precedence. The
/// result borrows from `conn` or from `explicit` and allocates nothing.
pub fn resolveHubName(conn: ConnectionString, explicit: ?[]const u8) HubNameError![]const u8 {
    if (explicit) |name| {
        if (name.len == 0) return error.EmptyHubName;
        if (conn.entity_path) |entity| {
            if (!std.mem.eql(u8, name, entity)) return error.HubNameConflict;
        }
        return name;
    }
    if (conn.entity_path) |entity| return entity;
    return error.MissingHubName;
}

// -------------------------------------------------------------------------
// Tests
// -------------------------------------------------------------------------

const testing = std.testing;

const base = "Endpoint=sb://example.servicebus.windows.net;EntityPath=myhub;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=bXlrZXk=";

test "the parser reads a full key-value connection string" {
    var conn = try parse(testing.allocator, base);
    defer conn.deinit(testing.allocator);

    try testing.expectEqualStrings("sb://example.servicebus.windows.net", conn.endpoint);
    try testing.expectEqualStrings("example.servicebus.windows.net", conn.fully_qualified_namespace);
    try testing.expectEqualStrings("myhub", conn.entity_path.?);
    try testing.expectEqualStrings("RootManageSharedAccessKey", conn.shared_access_key_name.?);
    try testing.expectEqualStrings("bXlrZXk=", conn.shared_access_key.?);
    try testing.expectEqual(@as(?[]const u8, null), conn.shared_access_signature);
    try testing.expect(!conn.use_development_emulator);
    try testing.expect(conn.use_tls);
    try testing.expectEqual(@as(u16, 5671), conn.port);
}

test "the parser accepts a pre-formed signature without a key pair" {
    var conn = try parse(testing.allocator, "Endpoint=sb://example.servicebus.windows.net;SharedAccessSignature=SharedAccessSignature%20sr%3dabc");
    defer conn.deinit(testing.allocator);

    try testing.expectEqualStrings("SharedAccessSignature%20sr%3dabc", conn.shared_access_signature.?);
    try testing.expectEqual(@as(?[]const u8, null), conn.shared_access_key_name);
    try testing.expectEqual(@as(?[]const u8, null), conn.shared_access_key);
}

test "the segments split on the first equals sign only" {
    // A base64 key ends in `=`, which must not break the split.
    var conn = try parse(testing.allocator, "Endpoint=sb://ns.example.servicebus.windows.net;SharedAccessKeyName=policy;SharedAccessKey=aGVsbG8=");
    defer conn.deinit(testing.allocator);
    try testing.expectEqualStrings("aGVsbG8=", conn.shared_access_key.?);

    // A pre-formed signature carries several `=` of its own inside `sr=`,
    // `sig=`, `se=`, and `skn=`, and the whole value survives verbatim.
    var signed = try parse(testing.allocator, "Endpoint=sb://ns.example.servicebus.windows.net;SharedAccessSignature=SharedAccessSignature sr=abc&sig=def=&se=1700000000&skn=policy");
    defer signed.deinit(testing.allocator);
    try testing.expectEqualStrings(
        "SharedAccessSignature sr=abc&sig=def=&se=1700000000&skn=policy",
        signed.shared_access_signature.?,
    );
}

test "the keys match case-insensitively" {
    var conn = try parse(testing.allocator, "endpoint=sb://ns.example.servicebus.windows.net;ENTITYPATH=myhub;sharedaccesskeyname=policy;sharedaccesskey=mykey");
    defer conn.deinit(testing.allocator);

    try testing.expectEqualStrings("myhub", conn.entity_path.?);
    try testing.expectEqualStrings("policy", conn.shared_access_key_name.?);
    try testing.expectEqualStrings("mykey", conn.shared_access_key.?);
}

test "empty segments are skipped and empty values are rejected" {
    // A trailing semicolon and doubled semicolons carry no information.
    var conn = try parse(testing.allocator, base ++ ";;");
    defer conn.deinit(testing.allocator);
    try testing.expectEqualStrings("myhub", conn.entity_path.?);

    // A segment with text but no `=` is an error.
    try testing.expectError(error.MissingEquals, parse(testing.allocator, "garbage"));

    // An empty value for a recognized key is an error, because an empty key
    // would otherwise sign successfully and produce an opaque broker 401.
    try testing.expectError(error.EmptyValue, parse(testing.allocator, "Endpoint=sb://ns;SharedAccessKeyName=policy;SharedAccessKey="));
    try testing.expectError(error.EmptyValue, parse(testing.allocator, "Endpoint=;SharedAccessKeyName=policy;SharedAccessKey=mykey"));
    try testing.expectError(error.EmptyValue, parse(testing.allocator, "Endpoint=sb://ns;EntityPath=;SharedAccessKeyName=policy;SharedAccessKey=mykey"));

    // An empty whole string is an error.
    try testing.expectError(error.EmptyConnectionString, parse(testing.allocator, ""));
}

test "unknown keys are ignored for forward compatibility" {
    var conn = try parse(testing.allocator, base ++ ";SomeFutureKey=future-value");
    defer conn.deinit(testing.allocator);
    try testing.expectEqualStrings("myhub", conn.entity_path.?);
}

test "the endpoint must be an sb URI with a host" {
    const with_pair = ";SharedAccessKeyName=policy;SharedAccessKey=mykey";
    try testing.expectError(error.MissingEndpoint, parse(testing.allocator, "EntityPath=myhub" ++ with_pair));
    try testing.expectError(error.InvalidEndpoint, parse(testing.allocator, "Endpoint=https://example.com" ++ with_pair));
    try testing.expectError(error.InvalidEndpoint, parse(testing.allocator, "Endpoint=not a uri at all" ++ with_pair));
    try testing.expectError(error.InvalidEndpoint, parse(testing.allocator, "Endpoint=sb://" ++ with_pair));
}

test "the credential pair and the signature are mutually exclusive" {
    const prefix = "Endpoint=sb://ns.example.servicebus.windows.net;";
    // Neither form: error.
    try testing.expectError(error.MissingCredentials, parse(testing.allocator, prefix ++ "EntityPath=myhub"));
    // One half of a pair: error.
    try testing.expectError(error.IncompleteKeyPair, parse(testing.allocator, prefix ++ "SharedAccessKeyName=policy"));
    try testing.expectError(error.IncompleteKeyPair, parse(testing.allocator, prefix ++ "SharedAccessKey=mykey"));
    // Both forms together: error.
    try testing.expectError(error.ConflictingCredentials, parse(testing.allocator, prefix ++ "SharedAccessKeyName=policy;SharedAccessKey=mykey;SharedAccessSignature=SharedAccessSignature%20sr%3dabc"));
}

test "the emulator flag turns TLS off and moves the port to 5672" {
    var conn = try parse(testing.allocator, "Endpoint=sb://localhost;EntityPath=eh1;SharedAccessKeyName=policy;SharedAccessKey=mykey;UseDevelopmentEmulator=true");
    defer conn.deinit(testing.allocator);

    try testing.expect(conn.use_development_emulator);
    try testing.expect(!conn.use_tls);
    try testing.expectEqual(@as(u16, 5672), conn.port);

    // The value parses ignoring case, and `false` keeps the service shape.
    var off = try parse(testing.allocator, "Endpoint=sb://localhost;SharedAccessKeyName=policy;SharedAccessKey=mykey;usedevelopmentemulator=FALSE");
    defer off.deinit(testing.allocator);
    try testing.expect(!off.use_development_emulator);
    try testing.expect(off.use_tls);
    try testing.expectEqual(@as(u16, 5671), off.port);

    try testing.expectError(error.InvalidEmulatorValue, parse(testing.allocator, "Endpoint=sb://localhost;SharedAccessKeyName=policy;SharedAccessKey=mykey;UseDevelopmentEmulator=yes"));
}

test "when a key repeats, the last value wins" {
    var conn = try parse(testing.allocator, "Endpoint=sb://first.servicebus.windows.net;Endpoint=sb://second.servicebus.windows.net;SharedAccessKeyName=policy;SharedAccessKey=mykey");
    defer conn.deinit(testing.allocator);
    try testing.expectEqualStrings("second.servicebus.windows.net", conn.fully_qualified_namespace);
}

test "the hub name resolution rejects a conflict and a silent precedence" {
    var conn = try parse(testing.allocator, base);
    defer conn.deinit(testing.allocator);
    var standalone = try parse(testing.allocator, "Endpoint=sb://ns.example.servicebus.windows.net;SharedAccessKeyName=policy;SharedAccessKey=mykey");
    defer standalone.deinit(testing.allocator);

    // Explicit only, EntityPath only, both present and equal.
    try testing.expectEqualStrings("explicit", (try resolveHubName(standalone, "explicit")));
    try testing.expectEqualStrings("myhub", (try resolveHubName(conn, null)));
    try testing.expectEqualStrings("myhub", (try resolveHubName(conn, "myhub")));

    // Both present and different: error, no silent precedence.
    try testing.expectError(error.HubNameConflict, resolveHubName(conn, "other"));
    // An empty explicit name: error.
    try testing.expectError(error.EmptyHubName, resolveHubName(conn, ""));
    // Neither present: error.
    try testing.expectError(error.MissingHubName, resolveHubName(standalone, null));
}
