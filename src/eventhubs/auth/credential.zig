//! The credential interface.
//!
//! A credential turns an audience into a bearer token. This module defines
//! the interface as a vtable struct, so that the SAS credential and the
//! Entra ID credential of `client_secret_credential.zig` share one seam.
//! The CBS authorization layer of design.md step 13 consumes this interface
//! and picks the wire token type from `Token.kind`.
//!
//! A `Token.value` is always owned by the caller: `getToken` allocates it
//! from the allocator the caller passes, and the caller frees it with
//! `Token.deinit`. The token is a secret: it must never reach a log or an
//! error text.

const std = @import("std");

/// The wire token type. The CBS authorization layer sends `sas` as the
/// token type `servicebus.windows.net:sastoken` and `jwt` as `jwt`.
pub const TokenKind = enum { sas, jwt };

/// A bearer token with its expiry. `expires_at` is seconds since the Unix
/// epoch. The value is owned by the caller and freed with `deinit`.
pub const Token = struct {
    value: []u8,
    expires_at: i64,
    kind: TokenKind,

    /// Free the token value. The credential must never print the value.
    pub fn deinit(self: Token, gpa: std.mem.Allocator) void {
        gpa.free(self.value);
    }
};

/// The error a credential can report that is not an allocation failure.
pub const CredentialError = error{
    /// A pre-formed token has passed its own `se` expiry and cannot be
    /// re-signed, so the credential refuses to hand it back. Supply a fresh
    /// token or a shared access key.
    TokenExpired,
};

/// The credential interface: a vtable struct over an owned credential
/// object. `sas.zig` implements two of them, `SasKeyCredential` and
/// `SasTokenCredential`. A credential is read-only after construction;
/// `getToken` may run from any task.
pub const Credential = struct {
    ptr: *anyopaque,
    vtable: *const VTable,

    /// The function table of the credential interface.
    pub const VTable = struct {
        /// Sign or wrap a token for `audience`. The returned `Token.value`
        /// is allocated from `gpa`.
        get_token: *const fn (ptr: *anyopaque, audience: []const u8, gpa: std.mem.Allocator) anyerror!Token,
        /// Free the credential object.
        deinit: *const fn (ptr: *anyopaque) void,
    };

    /// Obtain a token for `audience`. The caller owns the returned value.
    pub fn getToken(self: Credential, audience: []const u8, gpa: std.mem.Allocator) anyerror!Token {
        return self.vtable.get_token(self.ptr, audience, gpa);
    }

    /// Free the credential object. After this call the credential is dead.
    pub fn deinit(self: Credential) void {
        self.vtable.deinit(self.ptr);
    }
};
