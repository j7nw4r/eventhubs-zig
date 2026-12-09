//! The live Entra ID test.
//!
//! The test builds a client from `EnvironmentCredential`, plus
//! `EVENTHUBS_FQDN` and `EVENTHUB_NAME`, and fetches the hub properties
//! over CBS authorization with a `jwt` token. It is the proof that the
//! service-principal path works against the real service end to end: the
//! OAuth2 exchange, the token cache, and the `type = "jwt"` put-token
//! request.
//!
//! The test returns `error.SkipZigTest` when any of the five variables is
//! absent, so a developer without a service principal still gets a green
//! build. The client secret and the bearer token never reach a log line or
//! an error text: the test prints only variable names and hub properties.

const std = @import("std");
const eventhubs = @import("eventhubs");
const harness = @import("harness.zig");

const testing = std.testing;

/// The environment variable that holds the namespace FQDN of the run.
pub const fqdn_var = "EVENTHUBS_FQDN";
/// The service principal variables come from the credential module: one
/// spelling per concept.
const tenant_var = eventhubs.client_secret_credential.tenant_id_var;
const client_id_var = eventhubs.client_secret_credential.client_id_var;
const client_secret_var = eventhubs.client_secret_credential.client_secret_var;

/// Returns the value of `name`, or null when the variable is absent. The
/// caller frees the result.
fn envAlloc(gpa: std.mem.Allocator, name: []const u8) !?[]u8 {
    return testing.environ.getAlloc(gpa, name) catch |err| switch (err) {
        error.EnvironmentVariableMissing => null,
        else => |e| return e,
    };
}

test "the Entra client reads the hub properties with a service principal token" {
    const gpa = testing.allocator;
    const io = testing.io;

    // All five variables are required: the test skips cleanly when any of
    // them is absent. The error text names only the variable that is
    // missing, never a value.
    const tenant_id = try envAlloc(gpa, tenant_var) orelse return error.SkipZigTest;
    defer gpa.free(tenant_id);
    const client_id = try envAlloc(gpa, client_id_var) orelse return error.SkipZigTest;
    defer gpa.free(client_id);
    // The secret is a secret: erase it when the test ends.
    const client_secret = try envAlloc(gpa, client_secret_var) orelse return error.SkipZigTest;
    defer {
        std.crypto.secureZero(u8, client_secret);
        gpa.free(client_secret);
    }
    const fqdn = try envAlloc(gpa, fqdn_var) orelse return error.SkipZigTest;
    defer gpa.free(fqdn);
    const hub_name = try envAlloc(gpa, harness.hub_name_var) orelse return error.SkipZigTest;
    defer gpa.free(hub_name);

    // Build the credential from the environment, as the design prescribes.
    // The skip check above and the credential read the same process
    // environment, so a present variable always yields a value here.
    var cred = try eventhubs.client_secret_credential.EnvironmentCredential.init(
        gpa,
        io,
        testing.environ,
    );
    defer cred.deinit();

    // The client owns the credential: `client.deinit` frees it, and a
    // failed `Client.init` frees it too, so the test defers neither.
    var client = try eventhubs.Client.init(gpa, io, fqdn, hub_name, cred.credential(), .{});
    defer client.deinit();

    // The hub properties: the name matches, and the hub carries at least
    // one partition. Reading them proves the whole path: the OAuth2
    // exchange, the `type = "jwt"` CBS authorization, and the management
    // read under the bearer token.
    var props = try client.getEventHubProperties(null);
    defer props.deinit(gpa);
    try testing.expectEqualStrings(hub_name, props.name);
    try testing.expect(props.partition_ids.len > 0);
}
