//! The shared access signature signer.
//!
//! The token builder follows the reference signer of the Azure SDK for Rust
//! (`azure_messaging_eventhubs`, `src/common/sas_credential.rs`), which the
//! parity epic adopted over the .NET shape in owner decisions D4 and D5:
//!
//! ```text
//! SharedAccessSignature sr={enc_resource}&sig={enc_sig}&se={expiry}&skn={key_name}
//! ```
//!
//! The string to sign is `{enc_resource}\n{expiry}`. The HMAC-SHA256 runs
//! over the raw key bytes: the `SharedAccessKey` is NOT base64-decoded first.
//! The audience is entity-scoped, `amqps://{fqdn}/{hub}`, because one
//! entity-scoped token authorizes every partition and consumer group under
//! the hub.
//!
//! The percent-encoding set escapes every byte that is not alphanumeric,
//! except the four unreserved marks `-`, `_`, `.`, and `~`, matching Go's
//! `url.QueryEscape`. The casing rule (owner decision D5, and the r-core
//! finding W1) is an asymmetry, and it is deliberate:
//!
//! - The resource is lowercased after encoding, including the escape hex
//!   digits (`%3a`, `%2f`, not `%3A`, `%2F`).
//! - The signature is NOT lowercased.
//!
//! The broker recomputes the HMAC over whatever `sr` it receives, so case
//! only has to be self-consistent between the string to sign and the
//! emitted `sr`, and this signer uses the one spelling in both places. The
//! golden vector below and the casing test pin the asymmetry, so a future
//! "cleanup" that lowercases both fails CI.
//!
//! The default token validity is 1 hour (owner decision D4, matching the
//! Rust SDK), not the 30 minutes of the .NET default.

const std = @import("std");
const credential = @import("credential.zig");

// Hoist the interface type to the top level. Inside the credential
// structs, the method name `credential` would shadow the module name.
const Credential = credential.Credential;
const Token = credential.Token;

/// The default validity window of a generated token, in seconds: 1 hour.
pub const default_validity_seconds: i64 = 60 * 60;

/// Percent-encode `text` for a SAS field. Every byte that is not
/// alphanumeric and not one of `-`, `_`, `.`, `~` becomes `%XX` with
/// uppercase hex digits. The resource lowercasing in `signSas` happens
/// after this step, so the uppercase digits here are correct: the signature
/// path keeps them.
pub fn sasEncode(gpa: std.mem.Allocator, text: []const u8) ![]u8 {
    const hex = "0123456789ABCDEF";
    // Every byte becomes one byte or a three byte escape, so the output
    // length is exact and the allocation needs no growth.
    var len: usize = 0;
    for (text) |c| len += if (isSasUnreserved(c)) @as(usize, 1) else 3;
    const out = try gpa.alloc(u8, len);
    var i: usize = 0;
    for (text) |c| {
        if (isSasUnreserved(c)) {
            out[i] = c;
            i += 1;
        } else {
            out[i] = '%';
            out[i + 1] = hex[c >> 4];
            out[i + 2] = hex[c & 0x0f];
            i += 3;
        }
    }
    return out;
}

/// True for the unreserved marks of the SAS encoding set: the alphanumeric
/// bytes plus `-`, `_`, `.`, and `~`.
fn isSasUnreserved(c: u8) bool {
    return (c >= 'a' and c <= 'z') or
        (c >= 'A' and c <= 'Z') or
        (c >= '0' and c <= '9') or
        c == '-' or c == '_' or c == '.' or c == '~';
}

/// Build the entity-scoped audience `amqps://{fqdn}/{hub}`. One token for
/// this audience authorizes every partition and consumer group beneath the
/// hub, so a single token covers all links.
pub fn entityAudience(gpa: std.mem.Allocator, fqdn: []const u8, hub: []const u8) ![]u8 {
    return std.fmt.allocPrint(gpa, "amqps://{s}/{s}", .{ fqdn, hub });
}

/// Build a SAS token for `audience`, valid until `expiry` (Unix seconds),
/// signed with `key` used as raw HMAC-SHA256 key bytes. The caller owns the
/// returned string.
pub fn signSas(
    gpa: std.mem.Allocator,
    audience: []const u8,
    key_name: []const u8,
    key: []const u8,
    expiry: i64,
) ![]u8 {
    // The resource: percent-encoded, then fully lowercased, including the
    // escape hex digits. The lowercased form is the only spelling: it goes
    // into the string to sign and into the emitted `sr` alike. The
    // lowercase loop mutates through pointers, so the variable is const;
    // the slice type `[]u8` carries mutable elements.
    const resource = try sasEncode(gpa, audience);
    defer gpa.free(resource);
    for (resource) |*c| c.* = std.ascii.toLower(c.*);

    const string_to_sign = try std.fmt.allocPrint(gpa, "{s}\n{d}", .{ resource, expiry });
    defer gpa.free(string_to_sign);

    var mac: [std.crypto.auth.hmac.sha2.HmacSha256.mac_length]u8 = undefined;
    std.crypto.auth.hmac.sha2.HmacSha256.create(&mac, string_to_sign, key);

    const b64 = try gpa.alloc(u8, std.base64.standard.Encoder.calcSize(mac.len));
    defer gpa.free(b64);
    const signature_b64 = std.base64.standard.Encoder.encode(b64, &mac);

    // The signature is percent-encoded but NOT lowercased.
    const signature = try sasEncode(gpa, signature_b64);
    defer gpa.free(signature);

    return std.fmt.allocPrint(
        gpa,
        "SharedAccessSignature sr={s}&sig={s}&se={d}&skn={s}",
        .{ resource, signature, expiry, key_name },
    );
}

// -------------------------------------------------------------------------
// SasKeyCredential
// -------------------------------------------------------------------------

/// A credential that signs a fresh token for every `getToken` call with a
/// shared access key. The constructor copies both secrets, so the credential
/// owns them until `deinit`.
pub const SasKeyCredential = struct {
    io: std.Io,
    gpa: std.mem.Allocator,
    key_name: []const u8,
    key: []const u8,
    validity_seconds: i64,

    const Self = @This();

    /// Build the credential with the default validity of 1 hour. The
    /// constructor copies `key_name` and `key` into `gpa`.
    pub fn init(gpa: std.mem.Allocator, io: std.Io, key_name: []const u8, key: []const u8) !*Self {
        return initWithValidity(gpa, io, key_name, key, default_validity_seconds);
    }

    /// Build the credential with an explicit validity window, for callers
    /// that want a shorter or longer token than the default.
    pub fn initWithValidity(
        gpa: std.mem.Allocator,
        io: std.Io,
        key_name: []const u8,
        key: []const u8,
        validity_seconds: i64,
    ) !*Self {
        const self = try gpa.create(Self);
        errdefer gpa.destroy(self);
        self.* = .{
            .io = io,
            .gpa = gpa,
            .key_name = try gpa.dupe(u8, key_name),
            .key = try gpa.dupe(u8, key),
            .validity_seconds = validity_seconds,
        };
        return self;
    }

    /// Box the credential into the `Credential` interface. The interface
    /// owns the heap object and frees it in `deinit`.
    pub fn credential(self: *Self) Credential {
        return .{
            .ptr = self,
            .vtable = &.{
                .get_token = getTokenImpl,
                .deinit = deinitImpl,
            },
        };
    }

    /// Free the credential and the heap object itself.
    pub fn deinit(self: *Self) void {
        self.gpa.free(self.key_name);
        self.gpa.free(self.key);
        self.gpa.destroy(self);
    }

    fn getTokenImpl(ptr: *anyopaque, audience: []const u8, gpa: std.mem.Allocator) anyerror!Token {
        const self: *Self = @ptrCast(@alignCast(ptr));
        const expiry = unixNowSeconds(self.io) + self.validity_seconds;
        const value = try signSas(gpa, audience, self.key_name, self.key, expiry);
        return .{ .value = value, .expires_at = expiry, .kind = .sas };
    }

    fn deinitImpl(ptr: *anyopaque) void {
        const self: *Self = @ptrCast(@alignCast(ptr));
        self.deinit();
    }
};

// -------------------------------------------------------------------------
// SasTokenCredential
// -------------------------------------------------------------------------

/// The reasons a pre-formed `SharedAccessSignature` fails validation. The
/// credential validates the token at construction, so a malformed or
/// truncated signature surfaces as an open-time error instead of an opaque
/// broker 401 later.
pub const PreformedTokenError = error{
    /// The token does not start with `SharedAccessSignature `.
    BadTokenPrefix,
    /// The token carries no `se` field.
    MissingExpiry,
    /// The `se` field is not a number.
    InvalidExpiry,
};

/// A credential that returns a pre-formed `SharedAccessSignature` verbatim.
/// A pre-formed token cannot be re-signed, so the lifecycle is fixed
/// (owner-approved fold from the r-core finding F5): the token is validated
/// at construction (prefix plus a numeric `se`), `getToken` returns it
/// verbatim with the token's own `se` as the expiry, and after the expiry
/// `getToken` fails with `error.TokenExpired` because there is nothing to
/// re-sign. The CBS refresh layer of design.md step 13 must treat this
/// credential as non-refreshable: the expiry never advances.
pub const SasTokenCredential = struct {
    io: std.Io,
    gpa: std.mem.Allocator,
    token: []u8,
    expires_at: i64,

    const Self = @This();

    /// Validate `token` and build the credential. The constructor copies
    /// the token into `gpa`.
    pub fn init(gpa: std.mem.Allocator, io: std.Io, token: []const u8) (PreformedTokenError || std.mem.Allocator.Error)!*Self {
        const expires_at = try parseExpiry(token);
        const self = try gpa.create(Self);
        errdefer gpa.destroy(self);
        self.* = .{
            .io = io,
            .gpa = gpa,
            .token = try gpa.dupe(u8, token),
            .expires_at = expires_at,
        };
        return self;
    }

    /// Box the credential into the `Credential` interface. The interface
    /// owns the heap object and frees it in `deinit`.
    pub fn credential(self: *Self) Credential {
        return .{
            .ptr = self,
            .vtable = &.{
                .get_token = getTokenImpl,
                .deinit = deinitImpl,
            },
        };
    }

    /// Free the credential and the heap object itself.
    pub fn deinit(self: *Self) void {
        self.gpa.free(self.token);
        self.gpa.destroy(self);
    }

    fn getTokenImpl(ptr: *anyopaque, audience: []const u8, gpa: std.mem.Allocator) anyerror!Token {
        _ = audience; // A pre-formed token is bound to the audience it was minted for.
        const self: *Self = @ptrCast(@alignCast(ptr));
        if (unixNowSeconds(self.io) >= self.expires_at) return error.TokenExpired;
        return .{
            .value = try gpa.dupe(u8, self.token),
            .expires_at = self.expires_at,
            .kind = .sas,
        };
    }

    fn deinitImpl(ptr: *anyopaque) void {
        const self: *Self = @ptrCast(@alignCast(ptr));
        self.deinit();
    }
};

/// Validate a pre-formed token and extract its `se` expiry. The token must
/// start with `SharedAccessSignature ` and carry an `se` field whose value
/// is a number. A negative `se` parses and fails at `getToken` as expired.
fn parseExpiry(token: []const u8) PreformedTokenError!i64 {
    const prefix = "SharedAccessSignature ";
    if (!std.mem.startsWith(u8, token, prefix)) return error.BadTokenPrefix;
    var fields = std.mem.splitScalar(u8, token[prefix.len..], '&');
    while (fields.next()) |field| {
        if (std.mem.startsWith(u8, field, "se=")) {
            return std.fmt.parseInt(i64, field["se=".len..], 10) catch return error.InvalidExpiry;
        }
    }
    return error.MissingExpiry;
}

/// The current Unix time in whole seconds, from the real clock of `io`.
fn unixNowSeconds(io: std.Io) i64 {
    return std.Io.Timestamp.now(io, .real).toSeconds();
}

// -------------------------------------------------------------------------
// Tests
// -------------------------------------------------------------------------

const testing = std.testing;

// The golden vector was produced with an independent Python computation of
// the reference algorithm (raw-key HMAC-SHA256, Go `url.QueryEscape` casing,
// lowercased resource, non-lowercased signature) and cross-checked against
// the golden-vector test of the reference signer in `azure-sdk-for-rust`,
// `sdk/eventhubs/azure_messaging_eventhubs/src/common/sas_credential.rs`.
// It pins the encoding set, the raw-key rule, the field order, and the
// casing asymmetry: the `sr` field carries lowercase escape hex, the `sig`
// field carries uppercase escape hex.
const golden_audience = "amqps://example.servicebus.windows.net/myhub";
const golden_token =
    "SharedAccessSignature " ++
    "sr=amqps%3a%2f%2fexample.servicebus.windows.net%2fmyhub" ++
    "&sig=SgJoMn7K6nWDCF6e1%2BfsxrmJLsorqPeZ3B8N1uQ31dc%3D" ++
    "&se=1700000000" ++
    "&skn=RootManageSharedAccessKey";

test "the signer matches the golden vector byte for byte" {
    const token = try signSas(testing.allocator, golden_audience, "RootManageSharedAccessKey", "mykey", 1_700_000_000);
    defer testing.allocator.free(token);
    try testing.expectEqualStrings(golden_token, token);
}

test "the casing asymmetry is pinned: resource lowercased, signature not" {
    const token = try signSas(testing.allocator, golden_audience, "RootManageSharedAccessKey", "mykey", 1_700_000_000);
    defer testing.allocator.free(token);

    // Extract the `sr` and `sig` field values.
    const after_sr = std.mem.indexOf(u8, token, "sr=").? + "sr=".len;
    const sr_end = std.mem.indexOf(u8, token[after_sr..], "&sig=").? + after_sr;
    const sr = token[after_sr..sr_end];
    const after_sig = sr_end + "&sig=".len;
    const sig_end = std.mem.indexOf(u8, token[after_sig..], "&se=").? + after_sig;
    const sig = token[after_sig..sig_end];

    // The resource lowercased its escape hex: `%2f` and `%3a` are there,
    // and no uppercase-hex escape survives.
    try testing.expect(std.mem.indexOf(u8, sr, "%2f") != null);
    try testing.expect(std.mem.indexOf(u8, sr, "%3a") != null);
    try testing.expect(std.mem.indexOf(u8, sr, "%2F") == null);
    try testing.expect(std.mem.indexOf(u8, sr, "%3A") == null);

    // The signature kept its uppercase-hex escapes: the base64 `+` and `=`
    // of the HMAC became `%2B` and `%3D`. A cleanup that lowercases both
    // fields fails here.
    try testing.expect(std.mem.indexOf(u8, sig, "%2B") != null);
    try testing.expect(std.mem.indexOf(u8, sig, "%3D") != null);
}

test "the key is used as raw bytes and not base64-decoded" {
    // "bXlrZXk=" is the base64 of "mykey". Signing with it must not equal
    // signing with "mykey".
    const raw = try signSas(testing.allocator, "amqps://ns/hub", "policy", "mykey", 100);
    defer testing.allocator.free(raw);
    const as_b64 = try signSas(testing.allocator, "amqps://ns/hub", "policy", "bXlrZXk=", 100);
    defer testing.allocator.free(as_b64);
    try testing.expect(!std.mem.eql(u8, raw, as_b64));
}

test "the sas encoder escapes everything outside the unreserved marks" {
    // The escapes carry uppercase hex digits here. The resource lowercasing
    // happens later, in signSas, and only for the resource.
    const encoded = try sasEncode(testing.allocator, "aZ0-_.~/ \n");
    defer testing.allocator.free(encoded);
    try testing.expectEqualStrings("aZ0-_.~%2F%20%0A", encoded);
}

test "the audience is entity-scoped" {
    const audience = try entityAudience(testing.allocator, "example.servicebus.windows.net", "myhub");
    defer testing.allocator.free(audience);
    try testing.expectEqualStrings("amqps://example.servicebus.windows.net/myhub", audience);
}

test "the default validity is one hour" {
    try testing.expectEqual(@as(i64, 3600), default_validity_seconds);
}

test "the shared access key credential signs a fresh token through the interface" {
    const cred = try SasKeyCredential.init(testing.allocator, testing.io, "RootManageSharedAccessKey", "mykey");
    defer cred.deinit();

    const audience = try entityAudience(testing.allocator, "example.servicebus.windows.net", "myhub");
    defer testing.allocator.free(audience);

    var token = try cred.credential().getToken(audience, testing.allocator);
    defer token.deinit(testing.allocator);

    try testing.expectEqual(credential.TokenKind.sas, token.kind);
    try testing.expect(token.value.len > "SharedAccessSignature sr=".len);
    try testing.expect(std.mem.startsWith(u8, token.value, "SharedAccessSignature sr="));
    try testing.expect(std.mem.indexOf(u8, token.value, "&skn=RootManageSharedAccessKey") != null);
    // The expiry is about one hour ahead of now.
    const now = unixNowSeconds(testing.io);
    try testing.expect(token.expires_at >= now + default_validity_seconds - 2);
    try testing.expect(token.expires_at <= now + default_validity_seconds + 2);
}

test "the pre-formed signature credential validates at construction" {
    // Wrong prefix.
    try testing.expectError(error.BadTokenPrefix, SasTokenCredential.init(testing.allocator, testing.io, "se=4102444800"));
    // Missing `se`.
    try testing.expectError(error.MissingExpiry, SasTokenCredential.init(testing.allocator, testing.io, "SharedAccessSignature sr=amqps%3a%2f%2fns%2fhub&sig=abc%3d&skn=policy"));
    // Non-numeric `se`.
    try testing.expectError(error.InvalidExpiry, SasTokenCredential.init(testing.allocator, testing.io, "SharedAccessSignature sr=amqps%3a%2f%2fns%2fhub&sig=abc%3d&se=abc&skn=policy"));
}

test "the pre-formed token is returned verbatim with its own expiry" {
    // `se` far in the future, so the token is still valid.
    const sig = "SharedAccessSignature sr=amqps%3a%2f%2fns%2fhub&sig=abc%3d&se=4102444800&skn=policy";
    const cred = try SasTokenCredential.init(testing.allocator, testing.io, sig);
    defer cred.deinit();

    var token = try cred.credential().getToken("amqps://ns/hub", testing.allocator);
    defer token.deinit(testing.allocator);

    try testing.expectEqualStrings(sig, token.value);
    try testing.expectEqual(@as(i64, 4_102_444_800), token.expires_at);
    try testing.expectEqual(credential.TokenKind.sas, token.kind);
}

test "an expired pre-formed token errors instead of re-presenting itself" {
    // `se` in the past: the shape is valid, so construction succeeds, but
    // `getToken` refuses to hand back an expired token. The credential
    // cannot re-sign it.
    const cred = try SasTokenCredential.init(testing.allocator, testing.io, "SharedAccessSignature sr=amqps%3a%2f%2fns%2fhub&sig=abc%3d&se=1700000000&skn=policy");
    defer cred.deinit();

    try testing.expectError(error.TokenExpired, cred.credential().getToken("amqps://ns/hub", testing.allocator));
}
