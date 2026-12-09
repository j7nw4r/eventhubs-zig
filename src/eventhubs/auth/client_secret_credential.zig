//! The Entra ID client secret credential.
//!
//! `ClientSecretCredential` implements the `Credential` interface with a
//! service principal: it POSTs the OAuth2 `client_credentials` grant to
//! `https://login.microsoftonline.com/{tenant}/oauth2/v2.0/token` with the
//! scope `https://eventhubs.azure.net/.default` (the scope .NET pins in
//! `EventHubTokenCredential.cs:19`), parses `access_token` and `expires_in`
//! from the JSON reply, and caches the token until less than five minutes
//! of its life remain. `EnvironmentCredential` builds the same credential
//! from `AZURE_TENANT_ID`, `AZURE_CLIENT_ID`, and `AZURE_CLIENT_SECRET`.
//!
//! The token kind is `jwt`, which makes the CBS authorization layer send
//! `type = "jwt"` (`cbs.zig` branches on `Token.kind`), so no change is
//! needed there.
//!
//! The client secret and the bearer token are secrets: the credential never
//! prints them, never puts them in an error text, and erases the cached
//! token when it frees. The clock and the token fetch are injectable
//! function pointers, so the unit tests exercise the cache and the response
//! parse without a network.

const std = @import("std");

const credential_mod = @import("credential.zig");

const Allocator = std.mem.Allocator;
const Credential = credential_mod.Credential;
const Token = credential_mod.Token;

/// The OAuth2 scope of an Event Hubs token: the resource the service
/// accepts, with the `.default` suffix that asks the tenant for every
/// permission the service principal holds on it.
pub const default_scope = "https://eventhubs.azure.net/.default";

/// The Microsoft Entra token host. The token endpoint is
/// `{token_host}/{tenant_id}/oauth2/v2.0/token`.
pub const token_host = "https://login.microsoftonline.com";

/// Refresh a cached token when less than this many seconds of its life
/// remain, so a token never expires mid-flight on a slow link.
pub const refresh_margin_seconds: i64 = 5 * 60;

/// The errors of the token exchange that are not allocation failures.
/// Neither error carries the token or the client secret.
pub const TokenExchangeError = error{
    /// The token endpoint answered with a status other than 200.
    TokenRequestFailed,
    /// The reply body did not carry a usable `access_token` and
    /// `expires_in`.
    InvalidTokenResponse,
};

/// One fetched token before it lands in the cache: the owned value and the
/// lifetime the service reported, in seconds.
pub const FetchedToken = struct {
    token: []u8,
    expires_in: i64,
};

// -------------------------------------------------------------------------
// ClientSecretCredential
// -------------------------------------------------------------------------

/// A credential that buys Entra ID tokens with a service principal secret.
/// The constructor copies every secret, so the credential owns them until
/// `deinit`. The cache is guarded by a mutex, and `getToken` may run from
/// any task.
pub const ClientSecretCredential = struct {
    gpa: Allocator,
    io: std.Io,
    http: std.http.Client,
    tenant_id: []const u8,
    client_id: []const u8,
    client_secret: []const u8,
    scope: []const u8,

    /// The cached token, or null before the first fetch. `cache_mutex`
    /// guards both fields and serializes the fetch, so concurrent `getToken`
    /// calls perform one token request per expiry window.
    cache_mutex: std.Io.Mutex = .init,
    cached: ?CachedToken = null,

    /// The clock seam. Tests replace it with a fake clock; the default is
    /// the real clock of `io`.
    now_fn: *const fn (io: std.Io) i64 = unixNowSeconds,
    /// The fetch seam. Tests replace it with a fake endpoint; the default
    /// is the HTTPS token exchange against the Entra endpoint.
    fetch_token: *const fn (*Self, Allocator) anyerror!FetchedToken = httpFetchToken,

    const CachedToken = struct {
        token: []u8,
        expires_at: i64,
    };

    const Self = @This();

    /// Build the credential for the service principal `client_id` in the
    /// tenant `tenant_id`, authenticated with `client_secret`, asking for
    /// `scope`. The constructor copies all four strings, so the caller may
    /// free its copies immediately.
    pub fn init(
        gpa: Allocator,
        io: std.Io,
        tenant_id: []const u8,
        client_id: []const u8,
        client_secret: []const u8,
        scope: []const u8,
    ) !*Self {
        const self = try gpa.create(Self);
        errdefer gpa.destroy(self);
        self.* = .{
            .gpa = gpa,
            .io = io,
            .http = .{ .allocator = gpa, .io = io },
            .tenant_id = try gpa.dupe(u8, tenant_id),
            .client_id = try gpa.dupe(u8, client_id),
            .client_secret = try gpa.dupe(u8, client_secret),
            .scope = try gpa.dupe(u8, scope),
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

    /// Free the credential, the secrets, the cached token, and the HTTP
    /// client. The cached token value is zeroed before it is freed.
    pub fn deinit(self: *Self) void {
        if (self.cached) |cached| {
            std.crypto.secureZero(u8, cached.token);
            self.gpa.free(cached.token);
        }
        std.crypto.secureZero(u8, @constCast(self.client_secret));
        self.gpa.free(self.tenant_id);
        self.gpa.free(self.client_id);
        self.gpa.free(self.client_secret);
        self.gpa.free(self.scope);
        self.http.deinit();
        self.gpa.destroy(self);
    }

    /// Fetch the cached token or buy a fresh one. A cached token is handed
    /// back while at least `refresh_margin_seconds` of its life remain; at
    /// the boundary, and past it, the credential refreshes. The returned
    /// value is owned by the caller.
    pub fn getToken(self: *Self, gpa: Allocator) !Token {
        self.cache_mutex.lockUncancelable(self.io);
        defer self.cache_mutex.unlock(self.io);

        const now = self.now_fn(self.io);
        if (self.cached) |cached| {
            if (cached.expires_at - now >= refresh_margin_seconds) {
                return .{
                    .value = try gpa.dupe(u8, cached.token),
                    .expires_at = cached.expires_at,
                    .kind = .jwt,
                };
            }
        }

        const fetched = try self.fetch_token(self, gpa);
        // A failed fetch leaves the stale cache in place: the next call
        // retries, and a token that already expired past the margin is
        // simply refreshed again.
        if (self.cached) |old| {
            std.crypto.secureZero(u8, old.token);
            self.gpa.free(old.token);
        }
        const expires_at = now + fetched.expires_in;
        self.cached = .{ .token = fetched.token, .expires_at = expires_at };

        return .{
            .value = try gpa.dupe(u8, fetched.token),
            .expires_at = expires_at,
            .kind = .jwt,
        };
    }

    fn getTokenImpl(ptr: *anyopaque, _audience: []const u8, gpa: Allocator) anyerror!Token {
        // The token is tenant-scoped, not audience-scoped: one token for
        // the service principal serves every audience of the tenant.
        _ = _audience;
        const self: *Self = @ptrCast(@alignCast(ptr));
        return self.getToken(gpa);
    }

    fn deinitImpl(ptr: *anyopaque) void {
        const self: *Self = @ptrCast(@alignCast(ptr));
        self.deinit();
    }

    /// The real token exchange: POST the `client_credentials` grant as form
    /// data to the tenant token endpoint and parse the reply. The errors
    /// carry neither the secret nor the token.
    fn httpFetchToken(self: *Self, gpa: Allocator) !FetchedToken {
        const url = try std.fmt.allocPrint(
            gpa,
            "{s}/{s}/oauth2/v2.0/token",
            .{ token_host, self.tenant_id },
        );
        defer gpa.free(url);

        const body = try buildFormBody(gpa, self.client_id, self.client_secret, self.scope);
        defer gpa.free(body);

        var response: std.Io.Writer.Allocating = .init(gpa);
        defer response.deinit();

        const result = try self.http.fetch(.{
            .location = .{ .url = url },
            .method = .POST,
            .payload = body,
            .response_writer = &response.writer,
        });
        if (result.status != .ok) return error.TokenRequestFailed;

        return parseTokenResponse(gpa, response.written());
    }
};

// -------------------------------------------------------------------------
// EnvironmentCredential
// -------------------------------------------------------------------------

/// The environment variable that holds the tenant id.
pub const tenant_id_var = "AZURE_TENANT_ID";
/// The environment variable that holds the client id.
pub const client_id_var = "AZURE_CLIENT_ID";
/// The environment variable that holds the client secret. The value is a
/// secret and never reaches a log line or an error text.
pub const client_secret_var = "AZURE_CLIENT_SECRET";

/// Builds a `ClientSecretCredential` from the three environment variables.
/// A missing variable is a configuration error, not a skip: the live tier
/// checks the variables itself and returns `error.SkipZigTest`.
pub const EnvironmentCredential = struct {
    /// Build the credential with the default scope. Each of the three
    /// variables is required, and the resulting credential owns copies of
    /// the values, so the environment may change after this call. Zig 0.16
    /// hands the process environment to the program, not to libraries, so
    /// the caller passes it in; the live tier passes `std.testing.environ`,
    /// which wraps the process environment.
    pub fn init(
        gpa: Allocator,
        io: std.Io,
        environ: std.process.Environ,
    ) !*ClientSecretCredential {
        const tenant_id = try getEnv(environ, gpa, tenant_id_var) orelse return error.MissingTenantId;
        const client_id = try getEnv(environ, gpa, client_id_var) orelse return error.MissingClientId;
        const client_secret = try getEnv(environ, gpa, client_secret_var) orelse return error.MissingClientSecret;
        return ClientSecretCredential.init(
            gpa,
            io,
            tenant_id,
            client_id,
            client_secret,
            default_scope,
        );
    }

    /// Return the value of `name`, or null when the variable is absent.
    /// The caller frees the result.
    fn getEnv(
        environ: std.process.Environ,
        gpa: Allocator,
        name: []const u8,
    ) !?[]u8 {
        return std.process.Environ.getAlloc(environ, gpa, name) catch |err| switch (err) {
            error.EnvironmentVariableMissing => null,
            else => |e| return e,
        };
    }
};

// -------------------------------------------------------------------------
// The exchange pieces
// -------------------------------------------------------------------------

/// Parse the token reply of the OAuth2 endpoint. The reply must carry a
/// string `access_token` and a positive integer `expires_in`.
pub fn parseTokenResponse(gpa: Allocator, body: []const u8) !FetchedToken {
    const Reply = struct {
        access_token: []const u8,
        expires_in: i64,
    };
    const parsed = std.json.parseFromSlice(Reply, gpa, body, .{
        // The tenant adds fields the SDK does not read, such as
        // `token_type` and `ext_expires_in`.
        .ignore_unknown_fields = true,
    }) catch return error.InvalidTokenResponse;
    defer parsed.deinit();

    if (parsed.value.expires_in <= 0) return error.InvalidTokenResponse;
    return .{
        .token = try gpa.dupe(u8, parsed.value.access_token),
        .expires_in = parsed.value.expires_in,
    };
}

/// Build the `client_credentials` form body:
/// `grant_type=client_credentials&client_id=...&client_secret=...&scope=...`
/// with every value percent-encoded. The body is a secret: the caller frees
/// it and never prints it.
fn buildFormBody(gpa: Allocator, client_id: []const u8, client_secret: []const u8, scope: []const u8) ![]u8 {
    const enc_client_id = try formEncode(gpa, client_id);
    defer gpa.free(enc_client_id);
    const enc_client_secret = try formEncode(gpa, client_secret);
    defer gpa.free(enc_client_secret);
    const enc_scope = try formEncode(gpa, scope);
    defer gpa.free(enc_scope);

    return std.fmt.allocPrint(
        gpa,
        "grant_type=client_credentials&client_id={s}&client_secret={s}&scope={s}",
        .{ enc_client_id, enc_client_secret, enc_scope },
    );
}

/// Percent-encode `text` for an `application/x-www-form-urlencoded` value:
/// every byte that is not alphanumeric and not one of `-`, `_`, `.`, `~`
/// becomes `%XX` with uppercase hex digits.
fn formEncode(gpa: Allocator, text: []const u8) ![]u8 {
    const hex = "0123456789ABCDEF";
    // Every byte becomes one byte or a three byte escape, so the output
    // length is exact and the allocation needs no growth.
    var len: usize = 0;
    for (text) |c| len += if (isFormUnreserved(c)) @as(usize, 1) else 3;
    const out = try gpa.alloc(u8, len);
    var i: usize = 0;
    for (text) |c| {
        if (isFormUnreserved(c)) {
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

/// True for the unreserved marks of the form encoding set: the alphanumeric
/// bytes plus `-`, `_`, `.`, and `~`.
fn isFormUnreserved(c: u8) bool {
    return (c >= 'a' and c <= 'z') or
        (c >= 'A' and c <= 'Z') or
        (c >= '0' and c <= '9') or
        c == '-' or c == '_' or c == '.' or c == '~';
}

/// The current Unix time in whole seconds, from the real clock of `io`.
fn unixNowSeconds(io: std.Io) i64 {
    return std.Io.Timestamp.now(io, .real).toSeconds();
}

// -------------------------------------------------------------------------
// Tests
// -------------------------------------------------------------------------

const testing = std.testing;

/// The fixture of a token reply, as the Entra endpoint answers it.
const fixture_token_response =
    \\{
    \\    "token_type": "Bearer",
    \\    "expires_in": 3600,
    \\    "ext_expires_in": 3600,
    \\    "access_token": "fixture.jwt.value"
    \\}
;

test "parse the fixture token response" {
    const gpa = testing.allocator;

    const fetched = try parseTokenResponse(gpa, fixture_token_response);
    defer gpa.free(fetched.token);

    try testing.expectEqualStrings("fixture.jwt.value", fetched.token);
    try testing.expectEqual(@as(i64, 3600), fetched.expires_in);
}

test "parse a token response with a negative lifetime is invalid" {
    const bad =
        \\{"access_token": "x", "expires_in": -1}
    ;
    try testing.expectError(error.InvalidTokenResponse, parseTokenResponse(testing.allocator, bad));
}

test "parse a token response without access_token is invalid" {
    const bad =
        \\{"expires_in": 3600}
    ;
    try testing.expectError(error.InvalidTokenResponse, parseTokenResponse(testing.allocator, bad));
}

test "parse a token response that is not JSON is invalid" {
    try testing.expectError(
        error.InvalidTokenResponse,
        parseTokenResponse(testing.allocator, "not json"),
    );
}

// -------------------------------------------------------------------------
// The fake clock and the fake endpoint of the cache tests
// -------------------------------------------------------------------------

/// The fake clock of the cache tests. Zig function pointers cannot capture,
/// so the seams read this file-scope state. The tests run in order, so one
/// pair of globals serves all of them; each test resets both at its start.
var fake_now: i64 = 1_000_000;

/// The fake endpoint of the cache tests: it hands out a fresh token per
/// fetch and counts the fetches, so the tests tell a cache hit from a
/// refresh. The tokens are synthetic and never real credentials.
var fake_endpoint_calls: usize = 0;

fn fakeNow(io: std.Io) i64 {
    _ = io;
    return fake_now;
}

fn fakeFetch(
    _cred: *ClientSecretCredential,
    gpa: Allocator,
) !FetchedToken {
    _ = _cred;
    fake_endpoint_calls += 1;
    return .{
        .token = try std.fmt.allocPrint(gpa, "fake-token-{d}", .{fake_endpoint_calls}),
        .expires_in = 3600,
    };
}

fn fakeCredential() !*ClientSecretCredential {
    fake_now = 1_000_000;
    fake_endpoint_calls = 0;
    const cred = try ClientSecretCredential.init(
        testing.allocator,
        testing.io,
        "tenant",
        "client",
        "secret",
        default_scope,
    );
    cred.now_fn = fakeNow;
    cred.fetch_token = fakeFetch;
    return cred;
}

test "the first getToken fetches a token of kind jwt" {
    const cred = try fakeCredential();
    defer cred.deinit();

    var token = try cred.credential().getToken("amqps://ns/hub", testing.allocator);
    defer token.deinit(testing.allocator);

    try testing.expectEqual(@as(usize, 1), fake_endpoint_calls);
    try testing.expectEqualStrings("fake-token-1", token.value);
    try testing.expectEqual(@as(i64, 1_000_000 + 3600), token.expires_at);
    try testing.expectEqual(credential_mod.TokenKind.jwt, token.kind);
}

test "the cache serves the token while at least five minutes remain" {
    const cred = try fakeCredential();
    defer cred.deinit();

    var token = try cred.getToken(testing.allocator);
    defer token.deinit(testing.allocator);
    try testing.expectEqual(@as(usize, 1), fake_endpoint_calls);

    // One second inside the margin: the cached token is still served.
    fake_now += refresh_margin_seconds - 1;
    var second = try cred.getToken(testing.allocator);
    defer second.deinit(testing.allocator);
    try testing.expectEqual(@as(usize, 1), fake_endpoint_calls);
    try testing.expectEqualStrings("fake-token-1", second.value);
    try testing.expectEqual(token.expires_at, second.expires_at);
}

test "the cache refreshes once less than five minutes remain" {
    const cred = try fakeCredential();
    defer cred.deinit();

    var token = try cred.getToken(testing.allocator);
    defer token.deinit(testing.allocator);

    // The fake endpoint hands out tokens with a one hour life, so the
    // clock must advance past (3600 - margin) seconds before the
    // remaining life reaches the margin.
    const lifetime: i64 = 3600;

    // Exactly five minutes remain: the rule is to refresh when LESS than
    // five minutes remain, so the cached token is still served.
    fake_now += lifetime - refresh_margin_seconds;
    var at_boundary = try cred.getToken(testing.allocator);
    defer at_boundary.deinit(testing.allocator);
    try testing.expectEqual(@as(usize, 1), fake_endpoint_calls);
    try testing.expectEqualStrings("fake-token-1", at_boundary.value);

    // One second past the boundary: the credential refreshes.
    fake_now += 1;
    var second = try cred.getToken(testing.allocator);
    defer second.deinit(testing.allocator);

    try testing.expectEqual(@as(usize, 2), fake_endpoint_calls);
    try testing.expectEqualStrings("fake-token-2", second.value);
    try testing.expectEqual(fake_now + lifetime, second.expires_at);

    // The refreshed token is now cached: the next call is a hit.
    var third = try cred.getToken(testing.allocator);
    defer third.deinit(testing.allocator);
    try testing.expectEqual(@as(usize, 2), fake_endpoint_calls);
    try testing.expectEqualStrings("fake-token-2", third.value);
}

test "the form body percent-encodes the secret and carries the grant type" {
    const body = try buildFormBody(
        testing.allocator,
        "client id",
        "s3cr#t",
        default_scope,
    );
    defer testing.allocator.free(body);

    try testing.expect(std.mem.indexOf(u8, body, "grant_type=client_credentials") != null);
    try testing.expect(std.mem.indexOf(u8, body, "client_id=client%20id") != null);
    try testing.expect(std.mem.indexOf(u8, body, "client_secret=s3cr%23t") != null);
    try testing.expect(std.mem.indexOf(u8, body, "scope=https%3A%2F%2Feventhubs.azure.net%2F.default") != null);
}
