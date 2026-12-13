//! The client facade of the SDK: design.md step 17.
//!
//! One `Client` owns one connection: the transport, the AMQP connection, one
//! session, the CBS authorization client, and the management client. The two
//! entry points, `fromConnectionString` and `init`, parse or take the
//! endpoint, connect the transport with TLS or with plain TCP for the
//! emulator, open the connection with the Event Hubs properties map, begin
//! the session, and start the CBS client. The facade exposes the two
//! management reads; the producer and receiver of the later steps build on
//! the session this client holds.
//!
//! # The connection open frame
//!
//! The open frame carries the folded property map of the parity epic:
//! `product`, `version`, `platform`, and `user-agent`, with the user-agent
//! template modeled on the Rust reference `src/common/user_agent.rs`. The
//! desired capability is the colon form `com.microsoft:georeplication`
//! (owner decision D11); the dot form of the Rust reference is a suspected
//! upstream typo and is never sent.
//!
//! # The close semantics
//!
//! Owner decision D26 of epic #40, adopted from the Rust reference:
//!
//! - `close` sets a sticky `closed` flag before the teardown and never
//!   clears it, so a handle that outlives the client cannot reopen. A second
//!   `close` is a no-op, and an operation after `close` returns
//!   `error.ClientClosed` without touching the wire.
//! - Dropping the client, which is `deinit` here, does not close the
//!   connection: `deinit` frees the resources without the close handshake.
//!
//! # The connection recovery
//!
//! Design.md step 20 applies the recovery layer at three levels:
//! transport+connection, session, and link. The producer and receiver
//! paths carry the link level (steps 18 and 19); this facade carries the
//! connection level. A connection failure deadens the bundle: the
//! connection and the session carry a sticky failure, and every handle
//! below them is dead with it. The next operation re-dials:
//! `ensureLive` detects the dead bundle and recreates the transport, the
//! connection, the session, the CBS client, and the management client as
//! one unit, which is the reconnect_connection row of the invalidation
//! matrix of owner decision D28. The producer and receiver caches drop on
//! their own: their next operation attaches through the fresh handles,
//! and the receiver paths re-authorize their CBS audiences, because the
//! fresh CBS client holds an empty registry.
//!
//! # The secrets
//!
//! The client never prints a connection string, a token, or a shared access
//! key. The credential value reaches the wire through the CBS and management
//! layers only, and those layers keep it out of every error and log text.

const std = @import("std");
const amqp = @import("amqp");
const errors = @import("errors.zig");
const models = @import("models.zig");
const connection_string = @import("connection_string.zig");
const credential_mod = @import("auth/credential.zig");
const cbs = @import("auth/cbs.zig");
const sas = @import("auth/sas.zig");
const management = @import("management.zig");
const recoverable = @import("recoverable.zig");

const Allocator = std.mem.Allocator;
const Io = std.Io;
const Credential = credential_mod.Credential;

// -------------------------------------------------------------------------
// The identity of this library
// -------------------------------------------------------------------------

/// The name of this library. It matches the package name of `build.zig.zon`.
pub const library_name = "eventhubs";

/// The version of this library. It matches the version of `build.zig.zon`;
/// design.md step 26 sets the GA version, and the two must move together.
pub const library_version = "0.0.0";

/// The geo-DR desired capability of the connection open frame, in the colon
/// form of .NET and of the AMQP convention (owner decision D11 of epic #40).
/// The dot form of the Rust reference is a suspected upstream typo.
pub const georeplication_capability = "com.microsoft:georeplication";

/// The desired capabilities of the connection open frame. The list is
/// static, so the open frame can borrow it for the duration of the call.
const desired_capabilities: []const amqp.Symbol =
    &[_]amqp.Symbol{amqp.Symbol.of(georeplication_capability)};

/// The default port of the service endpoint. The emulator port comes from
/// the connection string parser instead.
pub const default_port: u16 = 5671;

/// Builds the user-agent string of the connection open frame.
///
/// The template follows the Rust reference `src/common/user_agent.rs:L9-24`
/// with the Zig equivalents: the library name and version, the Zig version,
/// the operating system, and the architecture. The result is owned by the
/// caller.
pub fn userAgent(gpa: Allocator) Allocator.Error![]u8 {
    const builtin = @import("builtin");
    return std.fmt.allocPrint(
        gpa,
        "{s}/{s} ({s}; {s}; {s})",
        .{
            library_name,
            library_version,
            builtin.zig_version_string,
            @tagName(builtin.os.tag),
            @tagName(builtin.cpu.arch),
        },
    );
}

// -------------------------------------------------------------------------
// The open arguments
// -------------------------------------------------------------------------

/// The arguments of the connection open frame: the folded property map of
/// the parity epic and the colon-form geo-DR desired capability. The
/// `user_agent` text is owned by the value; the property entries borrow it.
const OpenArgs = struct {
    gpa: Allocator,
    options: amqp.connection.Options,
    user_agent: []u8,

    /// Free the property map and the user-agent text. The entries borrow
    /// the text, so the order matters.
    fn deinit(self: OpenArgs) void {
        self.gpa.free(self.options.properties.?);
        self.gpa.free(self.user_agent);
    }
};

/// Builds the connection open arguments for `fqdn`.
fn openArgs(gpa: Allocator, fqdn: []const u8) !OpenArgs {
    const user_agent = try userAgent(gpa);
    errdefer gpa.free(user_agent);

    const entries = try gpa.alloc(amqp.MapEntry, 4);
    errdefer gpa.free(entries);
    entries[0] = .{ .key = .{ .string = "user-agent" }, .value = .{ .string = user_agent } };
    entries[1] = .{ .key = .{ .string = "version" }, .value = .{ .string = library_version } };
    entries[2] = .{
        .key = .{ .string = "platform" },
        .value = .{ .string = @tagName(@import("builtin").os.tag) },
    };
    entries[3] = .{ .key = .{ .string = "product" }, .value = .{ .string = library_name } };

    return .{
        .gpa = gpa,
        .user_agent = user_agent,
        .options = .{
            .hostname = fqdn,
            .desired_capabilities = desired_capabilities,
            .properties = entries,
        },
    };
}

// -------------------------------------------------------------------------
// The options
// -------------------------------------------------------------------------

/// The options of the client facade. The facade needs no knob at step 17;
/// the type exists so both entry points carry the options bag that design.md
/// step 17 names, and the later issues add their fields here.
pub const Options = struct {};

// -------------------------------------------------------------------------
// The client
// -------------------------------------------------------------------------

/// The errors of the two entry points.
pub const InitError = connection_string.ParseError ||
    connection_string.HubNameError ||
    sas.PreformedTokenError ||
    amqp.transport.ConnectError ||
    amqp.connection.OpenError ||
    amqp.session.BeginError ||
    Allocator.Error;

/// The client facade: one connection, one session, the CBS client, and the
/// management client.
///
/// Build it with `fromConnectionString` or `init`, free it with `deinit`, or
/// shut it down politely with `close`. The client owns the copies of the
/// endpoint and the hub name, and it owns the credential: every path frees
/// them.
pub const Client = struct {
    gpa: Allocator,
    io: Io,

    /// The connection bundle: the transport, the connection, the session
    /// storage, the session, the CBS client, and the management client.
    /// The bundle is heap memory that never moves while the session lives:
    /// the session borrows the queue of the storage inside it. The bundle
    /// is the granularity of the connection-level recovery: `ensureLive`
    /// recreates it as one unit on a connection re-dial.
    bundle: *Bundle,

    /// The fully qualified namespace. The client owns the copy.
    fqdn: []const u8,
    /// The name of the event hub. The client owns the copy.
    event_hub: []const u8,
    /// The credential of the hub. The client owns it and frees it in the
    /// teardown. The management client borrows the same object, so the
    /// management client dies first.
    credential: Credential,

    /// The service port and the TLS flag of the endpoint: the re-dial
    /// reconnects with the target the client opened with.
    port: u16,
    tls: bool,

    /// The bundle seam of a re-dial, for the tests. Null dials the
    /// endpoint with the production path.
    bundle_source: ?BundleSource = null,

    /// The bundles retired by re-dials: a dead bundle stays allocated
    /// until the client teardown, because the producer and receiver links
    /// that died with it free their handles on their session (the local
    /// free of a link gives the handle back), and those frees can land
    /// after the re-dial. The ownership contract frees the producer and
    /// the receiver before the client, so no link outlives the teardown.
    retired: std.ArrayListUnmanaged(*Bundle) = .empty,

    /// The mutex that serializes the re-dial: two tasks that find the
    /// bundle dead re-dial once, and a close cannot race a re-dial.
    redial_mutex: Io.Mutex = .init,

    /// The sticky closed flag of owner decision D26: `close` sets it before
    /// the teardown and never clears it.
    closed: bool = false,

    /// Build a client from a connection string.
    ///
    /// The call parses the string, resolves the hub name from `EntityPath`,
    /// builds the credential from the key pair or the pre-formed signature,
    /// connects the transport with TLS, or with plain TCP on port 5672 for
    /// the emulator, and opens the connection. The connection string itself
    /// is read for the duration of the call only and is never stored.
    pub fn fromConnectionString(
        gpa: Allocator,
        io: Io,
        input: []const u8,
        options: Options,
    ) InitError!*Client {
        var conn = try connection_string.parse(gpa, input);
        errdefer conn.deinit(gpa);

        // The hub name borrows the connection string, and the connection
        // string is copied into the client below, so the borrow is safe
        // until `openClient` returns.
        const hub = try connection_string.resolveHubName(conn, null);

        const cred: Credential = if (conn.shared_access_signature) |token|
            (try sas.SasTokenCredential.init(gpa, io, token)).credential()
        else blk: {
            // The parser rejects a string without a complete credential,
            // so the key pair is present here. The fallback keeps the
            // unwrap honest.
            const key_name = conn.shared_access_key_name orelse return error.MissingCredentials;
            const key = conn.shared_access_key orelse return error.MissingCredentials;
            break :blk (try sas.SasKeyCredential.init(gpa, io, key_name, key)).credential();
        };

        // The options bag is empty at step 17, so the entry points do not
        // read it.
        _ = options;
        const client = try openClient(gpa, io, .{
            .fqdn = conn.fully_qualified_namespace,
            .port = conn.port,
            .tls = conn.use_tls,
            .event_hub = hub,
            .credential = cred,
        });
        // The open copied the endpoint and the hub name, and the credential
        // copied the key pair, so the parse result is dead once the client
        // exists.
        conn.deinit(gpa);
        return client;
    }

    /// Build a client for one hub of one namespace.
    ///
    /// The call connects the transport with TLS on the service port, opens
    /// the connection, begins the session, and starts the CBS client. The
    /// endpoint and the hub name are copied, and the credential moves into
    /// the client: the caller frees neither.
    pub fn init(
        gpa: Allocator,
        io: Io,
        fqdn: []const u8,
        event_hub: []const u8,
        cred: Credential,
        options: Options,
    ) InitError!*Client {
        // The options bag is empty at step 17, so the entry points do not
        // read it.
        _ = options;
        return openClient(gpa, io, .{
            .fqdn = fqdn,
            .port = default_port,
            .tls = true,
            .event_hub = event_hub,
            .credential = cred,
        });
    }

    /// Fetch the properties of the event hub. The call delegates to the
    /// management client and passes the diagnostic through.
    pub fn getEventHubProperties(
        self: *Client,
        diag: ?*errors.Diagnostic,
    ) anyerror!models.EventHubProperties {
        if (self.closed) return error.ClientClosed;
        // The connection level of the recovery of design.md step 20: a
        // connection failure deadens the bundle, and the next facade
        // operation re-dials before it reads. The re-dial error surfaces
        // when the endpoint is down; the read runs on a live bundle.
        _ = try self.ensureLive();
        return self.bundle.management_client.getEventHubProperties(diag);
    }

    /// Fetch the properties of one partition of the event hub. The call
    /// delegates to the management client and passes the diagnostic through.
    pub fn getPartitionProperties(
        self: *Client,
        partition_id: []const u8,
        diag: ?*errors.Diagnostic,
    ) anyerror!models.PartitionProperties {
        if (self.closed) return error.ClientClosed;
        _ = try self.ensureLive();
        return self.bundle.management_client.getPartitionProperties(partition_id, diag);
    }

    /// Ensure the connection bundle is live: the connection-level half of
    /// the recovery of design.md step 20.
    ///
    /// A connection failure deadens the bundle: the connection and the
    /// session carry a sticky failure, and every handle below them is dead
    /// with it. The call detects the dead bundle and re-dials: the
    /// transport, the connection, the session storage, the session, the
    /// CBS client, and the management client are recreated as one unit,
    /// which is the reconnect_connection row of the invalidation matrix of
    /// owner decision D28. While the bundle is live the call is a no-op.
    ///
    /// The call returns true when a re-dial ran, so a caller that holds
    /// per-connection state knows to rebuild it: the receiver paths
    /// re-authorize their CBS audience, because the fresh CBS client holds
    /// an empty registry.
    ///
    /// A closed client refuses the call (owner decision D26): an explicit
    /// close ends all recovery. The re-dial serializes on the client
    /// mutex, and a re-dial that fails surfaces its error: the client
    /// keeps its previous (dead) bundle, and the next operation tries
    /// again.
    pub fn ensureLive(self: *Client) EnsureError!bool {
        self.redial_mutex.lockUncancelable(self.io);
        defer self.redial_mutex.unlock(self.io);

        if (self.closed) return error.ClientClosed;
        if (!self.bundleDead()) return false;

        try self.redialLocked();
        return true;
    }

    /// True when the connection or the session under the bundle has ended.
    /// The failure of both layers is sticky, so the check reads the first
    /// reason either layer recorded.
    fn bundleDead(self: *Client) bool {
        return self.bundle.connection.failure() != null or
            self.bundle.session.failure() != null;
    }

    /// Re-dial under the client mutex: build the fresh bundle before the
    /// dead one dies, so a failed re-dial leaves the client in its
    /// previous state instead of a dangling handle.
    fn redialLocked(self: *Client) EnsureError!void {
        // The reconnect_connection row of the invalidation matrix of
        // owner decision D28 drives the re-dial: it clears the CBS tokens,
        // the sessions, the senders, the receivers, and the management
        // client, so the facade recreates the transport, the connection,
        // the session, the CBS client, and the management client as one
        // unit. The assert pins the code to the matrix: if the row ever
        // changes, the re-dial has to change with it. The producer and
        // receiver caches drop on their own: their next operation attaches
        // through the fresh handles of this client, and a re-dial
        // re-authorizes the CBS audiences of the links that rebuild
        // themselves.
        const row = recoverable.Invalidation.forAction(.reconnect_connection) orelse unreachable;
        std.debug.assert(row.clears_cbs_tokens and
            row.clears_sessions and
            row.clears_senders and
            row.clears_receivers and
            row.clears_mgmt_client);

        const fresh = if (self.bundle_source) |source|
            try source.call(source.ctx, self.gpa, self.io)
        else blk: {
            break :blk try buildBundle(self.gpa, self.io, .{
                .fqdn = self.fqdn,
                .port = self.port,
                .tls = self.tls,
                .event_hub = self.event_hub,
                .credential = self.credential,
            });
        };

        const old = self.bundle;
        self.bundle = fresh;
        // The dead bundle retires instead of dying here: the links that
        // died with it free their handles on their session, and those
        // frees can land after the re-dial (a cached sender or receiver
        // of another path, or the teardown of the layer itself). The
        // bundle stays allocated until the client teardown, which runs
        // after every layer is freed by the ownership contract. The
        // handshakes never run on a dead bundle: the connection is gone.
        self.retired.append(self.gpa, old) catch {
            // The retirement list itself is out of memory: the bundle
            // frees now, the best effort the failure allows.
            old.deinit(self.gpa, false);
            self.gpa.destroy(old);
        };
    }

    /// Close the client politely and free every resource it owns.
    ///
    /// The call sets the sticky `closed` flag before the teardown and never
    /// clears it (owner decision D26): the management and CBS links die, the
    /// session and the connection run their end and close handshakes, and
    /// the transport closes. Wire failures during the handshake are
    /// tolerated: the local resources are freed either way, and the close is
    /// complete.
    ///
    /// A second call is a no-op, and an operation after the close returns
    /// `error.ClientClosed`. The client value itself stays valid for the
    /// closed check, but no resource survives, so `deinit` after `close`
    /// only frees the value.
    pub fn close(self: *Client) void {
        if (self.closed) return;
        // The flag is set before the teardown and never cleared: a handle
        // that outlives the client cannot reopen the connection.
        self.closed = true;
        self.release(true);
    }

    /// Free the client without the close handshake.
    ///
    /// This is the drop of owner decision D26: dropping the client does not
    /// close the connection. The resources are freed, the transport socket
    /// closes, and the remote peer sees the socket end, but no close frame
    /// goes on the wire. Call `close` first for a polite shutdown; calling
    /// `deinit` after `close` only frees the client value.
    pub fn deinit(self: *Client) void {
        if (!self.closed) self.release(false);
        self.gpa.destroy(self);
    }

    /// Free every resource the client owns, in the order the amqp module
    /// requires: the links first, then the session, the connection, the
    /// storage, and the transport. The `graceful` flag runs the end and
    /// close handshakes before the local frees.
    fn release(self: *Client, graceful: bool) void {
        // The re-dial mutex serializes the teardown against a re-dial: the
        // close sets the sticky flag before it, so a re-dial that starts
        // after it refuses, and a re-dial already running finishes before
        // the teardown starts.
        self.redial_mutex.lockUncancelable(self.io);
        defer self.redial_mutex.unlock(self.io);

        self.closed = true;
        self.bundle.deinit(self.gpa, graceful);
        self.gpa.destroy(self.bundle);

        // The retired bundles free here: the ownership contract frees the
        // producer and the receiver before the client, so no dead link
        // references them any more.
        for (self.retired.items) |bundle| {
            bundle.deinit(self.gpa, false);
            self.gpa.destroy(bundle);
        }
        self.retired.deinit(self.gpa);

        self.gpa.free(self.fqdn);
        self.gpa.free(self.event_hub);
        self.credential.deinit();
    }

    /// Returns the internal handles for the layers that build links on the
    /// session of this client. See `Internals` for the ownership rules.
    ///
    /// A closed client has no live bundle: the handles come back
    /// undefined, and every caller checks the closed flag before it uses
    /// them. The call never touches the freed bundle, so the closed check
    /// of the entry points runs on a valid value.
    pub fn internals(self: *Client) Internals {
        if (self.closed) return .{
            .gpa = self.gpa,
            .io = self.io,
            .session = undefined,
            .cbs_client = undefined,
            .fqdn = undefined,
            .event_hub = undefined,
            .credential = undefined,
            .closed = true,
        };
        return .{
            .gpa = self.gpa,
            .io = self.io,
            .session = self.bundle.session,
            .cbs_client = self.bundle.cbs_client,
            .fqdn = self.fqdn,
            .event_hub = self.event_hub,
            .credential = self.credential,
            .closed = self.closed,
        };
    }
};

/// The internal handles that the producer and the receiver build on.
///
/// The producer client of design.md step 18 and the partition receiver of
/// step 19 attach their links to the session of the client and authorize
/// their audiences through its CBS client. The handles are borrows: the
/// client owns them, and every handle dies with the client. A caller that
/// frees the producer or the receiver must do it before the client.
pub const Internals = struct {
    gpa: Allocator,
    io: Io,
    session: *amqp.session.Session,
    cbs_client: *cbs.CbsClient,
    /// The fully qualified namespace. The client owns the copy.
    fqdn: []const u8,
    /// The name of the event hub. The client owns the copy.
    event_hub: []const u8,
    /// The credential of the hub. The client owns it.
    credential: Credential,
    /// The sticky closed flag of owner decision D26.
    closed: bool,
};

/// The endpoint and the credential of one client, as the two entry points
/// hand them to `openClient`. The `Options` bag is empty at step 17, so it
/// does not travel this far.
const Target = struct {
    fqdn: []const u8,
    port: u16,
    tls: bool,
    event_hub: []const u8,
    credential: Credential,
};

// -------------------------------------------------------------------------
// The connection bundle and the re-dial
// -------------------------------------------------------------------------

/// The errors of one bundle build: the dial, the connection open, the
/// session begin, and the allocations of the recreation.
pub const BuildError = amqp.transport.ConnectError ||
    amqp.connection.OpenError ||
    amqp.session.BeginError ||
    Allocator.Error;

/// The errors of `ensureLive`: the build errors, plus the closed client of
/// owner decision D26.
pub const EnsureError = error{ClientClosed} || BuildError;

/// The connection bundle of the facade: the transport, the connection, the
/// session storage, the session, the CBS client, and the management client,
/// owned and rebuilt as one unit.
///
/// The bundle is the granularity of the connection-level recovery of
/// design.md step 20: the reconnect_connection row of the invalidation
/// matrix of owner decision D28 invalidates all six resources, so the
/// facade recreates all six on a connection re-dial. The storage sits
/// inside the bundle: the session borrows the queue, and the bundle is
/// heap memory that never moves while the session lives.
pub const Bundle = struct {
    /// The transport of the connection. Null when the bundle was built
    /// over an injected stream, which the caller owns and closes.
    transport: ?*amqp.transport.Transport,
    connection: *amqp.connection.Connection,
    /// The queue storage of the session. The session borrows the queue,
    /// so the storage outlives the session.
    storage: amqp.session.Storage,
    session: *amqp.session.Session,
    /// The CBS authorization client. The producer and receiver paths
    /// authorize their audiences through it.
    cbs_client: *cbs.CbsClient,
    management_client: *management.ManagementClient,

    /// Free the bundle: the management and CBS clients die first, because
    /// their rpc link pairs must deinit before the session ends, then the
    /// session, the connection, the storage, and the transport. The
    /// `graceful` flag runs the end and close handshakes before the local
    /// frees; a re-dial passes false, because the connection is already
    /// dead and the handshakes cannot run.
    fn deinit(self: *Bundle, gpa: Allocator, graceful: bool) void {
        self.management_client.deinit();
        self.cbs_client.deinit();

        if (graceful) {
            // The handshakes are best effort: the remote peer may be gone,
            // and the local teardown below frees the resources either way.
            self.session.end(null) catch {};
            self.connection.close(null) catch {};
        }

        self.session.deinit();
        self.connection.deinit();
        self.storage.deinit(gpa);
        if (self.transport) |transport| transport.close();
    }
};

/// The seam that rebuilds the connection bundle of a re-dial, for the
/// tests. Production rebuilds the bundle with the dial of the endpoint;
/// a test installs a seam that builds the bundle over an injected wire.
/// The seam returns the fresh bundle, which the facade swaps in before the
/// dead bundle dies.
pub const BundleSource = struct {
    ctx: *anyopaque,
    call: *const fn (ctx: *anyopaque, gpa: Allocator, io: Io) BuildError!*Bundle,
};

/// Connect, open, begin, and build. Every failure path frees the pieces it
/// already built; on success the client owns all of them, including the
/// credential.
fn openClient(gpa: Allocator, io: Io, target: Target) InitError!*Client {
    // The credential moves into the client only once the client exists, and
    // every failure path below frees it.
    errdefer target.credential.deinit();

    const fqdn = try gpa.dupe(u8, target.fqdn);
    errdefer gpa.free(fqdn);
    const event_hub = try gpa.dupe(u8, target.event_hub);
    errdefer gpa.free(event_hub);

    // The bundle build runs before the client exists: a failed build or a
    // failed client allocation leaves no client behind, and the errdefers
    // free the endpoint copies and the bundle on those paths. One cleanup
    // per resource, in the reverse order of the registrations.
    const bundle = try buildBundle(gpa, io, .{
        .fqdn = fqdn,
        .port = target.port,
        .tls = target.tls,
        .event_hub = event_hub,
        .credential = target.credential,
    });
    errdefer gpa.destroy(bundle);
    errdefer bundle.deinit(gpa, false);

    const self = try gpa.create(Client);
    errdefer gpa.destroy(self);
    self.* = .{
        .gpa = gpa,
        .io = io,
        .bundle = bundle,
        .fqdn = fqdn,
        .event_hub = event_hub,
        .credential = target.credential,
        .port = target.port,
        .tls = target.tls,
    };
    return self;
}

/// Connect, open, begin, and build one connection bundle. Every failure
/// path frees the pieces it already built; on success the caller owns the
/// bundle, the storage inside it, and the pieces the management client
/// borrows.
fn buildBundle(
    gpa: Allocator,
    io: Io,
    target: Target,
) BuildError!*Bundle {
    const transport = try amqp.transport.Transport.connect(
        gpa,
        io,
        target.fqdn,
        target.port,
        .{
            .tls = if (target.tls) .required else .disabled,
            .sasl = .anonymous,
        },
    );
    errdefer transport.close();

    var open = try openArgs(gpa, target.fqdn);
    // The open frame is the only consumer of these values: the connection
    // encodes them into the open frame and keeps no reference, so the
    // build releases them on every path, success and failure alike.
    defer open.deinit();

    const connection = try amqp.connection.Connection.open(
        gpa,
        io,
        .of(transport),
        open.options,
    );
    errdefer connection.deinit();

    // The bundle is heap memory that the session borrows: the queue storage
    // sits inside it, and the session holds a pointer to that queue, so the
    // storage must be filled before `Session.begin` and must never move.
    const bundle = try gpa.create(Bundle);
    errdefer gpa.destroy(bundle);
    bundle.* = .{
        .transport = transport,
        .connection = connection,
        .storage = undefined,
        .session = undefined,
        .cbs_client = undefined,
        .management_client = undefined,
    };

    bundle.storage = try amqp.session.Storage.init(gpa, amqp.session.default_incoming_window);
    errdefer bundle.storage.deinit(gpa);

    bundle.session = try amqp.session.Session.begin(connection, &bundle.storage, .{});
    errdefer bundle.session.deinit();

    const cbs_transport = try cbs.RpcTransport.init(bundle.session, gpa);
    bundle.cbs_client = cbs.CbsClient.init(gpa, io, cbs_transport.transport()) catch |err| {
        cbs_transport.deinit();
        return err;
    };
    errdefer bundle.cbs_client.deinit();

    const mgmt_transport = try management.RpcTransport.init(bundle.session, gpa);
    bundle.management_client = try management.ManagementClient.init(
        gpa,
        io,
        mgmt_transport.transport(),
        target.credential,
        target.fqdn,
        target.event_hub,
    );
    errdefer bundle.management_client.deinit();

    return bundle;
}

// -------------------------------------------------------------------------
// The tests
// -------------------------------------------------------------------------

const testing = std.testing;

/// The test hub name and the test namespace of the injected-wire clients.
const test_fqdn = "example.servicebus.windows.net";
const test_hub = "the-hub";

/// The short handshake timeouts of the fixture. The scripted peer answers no
/// end frame and no close frame, so a polite close runs both handshakes to
/// their timeouts and the test stays bounded.
const short_timeout: Io.Timeout = .{
    .duration = .{ .raw = .fromMilliseconds(100), .clock = .awake },
};

/// The frame the scripted peer answers the connection open with: its open
/// frame. After the last octet the peer reader holds the demultiplexer
/// inside a read, so the stream never ends under a test.
fn openAnswer(gpa: Allocator) ![]u8 {
    var sink: std.Io.Writer.Allocating = .init(gpa);
    errdefer sink.deinit();
    try amqp.writeFrame(
        &sink.writer,
        0,
        .{ .open = .{ .container_id = "the-peer" } },
        "",
        amqp.connection.default_max_frame_size,
    );
    return sink.toOwnedSlice();
}

/// The script of the fixture: the open answer of the peer and its begin
/// answer on channel 0, which the session reads during `Session.begin`. The
/// offset of the begin answer is the gate position of the fixture.
const FixtureScript = struct {
    bytes: []u8,
    begin_at: usize,
};

fn fixtureScript(gpa: Allocator) !FixtureScript {
    var sink: std.Io.Writer.Allocating = .init(gpa);
    errdefer sink.deinit();
    try amqp.writeFrame(
        &sink.writer,
        0,
        .{ .open = .{ .container_id = "the-peer" } },
        "",
        amqp.connection.default_max_frame_size,
    );
    const begin_at = sink.written().len;
    try amqp.writeFrame(
        &sink.writer,
        0,
        .{ .begin = .{
            .remote_channel = 0,
            .next_outgoing_id = 0,
            .incoming_window = 100,
            .outgoing_window = 100,
        } },
        "",
        amqp.connection.default_max_frame_size,
    );
    return .{ .bytes = try sink.toOwnedSlice(), .begin_at = begin_at };
}

/// One point of the script where the peer holds the next octets back until
/// the code under test has written `after_frames` frames.
const Gate = struct {
    /// The offset in the script where the gate holds.
    at: usize,
    /// The number of written frames that opens the gate.
    after_frames: u32,
    /// The event that opens the gate.
    event: Io.Event = .unset,
};

/// A reader that gives the scripted octets to the code under test, holds
/// them back at the gates, and then waits after the last octet, so the
/// script never ends the stream under a test. A cancel request ends a wait,
/// which is what `Connection.deinit` sends through the task group.
const ScriptedPeer = struct {
    interface: std.Io.Reader = undefined,
    io: Io,
    script: []const u8,
    pos: usize = 0,
    gates: []Gate = &.{},
    next_gate: usize = 0,
    hold: Io.Event = .unset,
    buf: [4096]u8 = undefined,

    const vtable: std.Io.Reader.VTable = .{ .stream = stream };

    /// Points the reader at its own buffer. Call it after the value reached
    /// its final address.
    fn ready(self: *ScriptedPeer) *std.Io.Reader {
        self.interface = .{ .vtable = &vtable, .buffer = &self.buf, .seek = 0, .end = 0 };
        return &self.interface;
    }

    fn stream(
        r: *std.Io.Reader,
        w: *std.Io.Writer,
        limit: Io.Limit,
    ) std.Io.Reader.StreamError!usize {
        const self: *ScriptedPeer = @alignCast(@fieldParentPtr("interface", r));
        while (self.next_gate < self.gates.len and self.pos >= self.gates[self.next_gate].at) {
            self.gates[self.next_gate].event.wait(self.io) catch return error.ReadFailed;
            self.next_gate += 1;
        }
        // The reader never serves past the next gate: one `stream` call may
        // fill the whole buffer, and a frame that rides along in one buffer
        // never meets the gate.
        const end = if (self.next_gate < self.gates.len)
            self.gates[self.next_gate].at
        else
            self.script.len;
        if (self.pos == end) {
            self.hold.wait(self.io) catch return error.ReadFailed;
            return error.EndOfStream;
        }
        const n = try w.write(limit.sliceConst(self.script[self.pos..end]));
        self.pos += n;
        return n;
    }
};

/// A writer that counts the frames that pass through it and opens the gates
/// of the peer reader. Every write path of the connection writes one frame
/// and then flushes, so each flush carries one whole frame.
const FrameCounter = struct {
    interface: std.Io.Writer,
    io: Io,
    inner: *std.Io.Writer,
    /// The number of frames that this writer saw.
    frames: std.atomic.Value(u32),
    gates: []Gate,
    buf: [4096]u8 = undefined,

    const vtable: std.Io.Writer.VTable = .{ .drain = drain, .flush = flush };

    fn init(io: Io, inner: *std.Io.Writer, gates: []Gate) FrameCounter {
        return .{
            .interface = .{ .vtable = &vtable, .buffer = undefined },
            .io = io,
            .inner = inner,
            .frames = .init(0),
            .gates = gates,
        };
    }

    /// Points the writer at its own buffer. Call it after the value reached
    /// its final address.
    fn ready(self: *FrameCounter) *std.Io.Writer {
        self.interface.buffer = &self.buf;
        return &self.interface;
    }

    fn drain(w: *std.Io.Writer, data: []const []const u8, splat: usize) std.Io.Writer.Error!usize {
        const self: *FrameCounter = @alignCast(@fieldParentPtr("interface", w));
        try self.inner.writeAll(w.buffered());
        _ = w.consumeAll();
        return self.inner.writeSplat(data, splat);
    }

    fn flush(w: *std.Io.Writer) std.Io.Writer.Error!void {
        const self: *FrameCounter = @alignCast(@fieldParentPtr("interface", w));
        const bytes = w.buffered();
        if (bytes.len != 0) {
            // The octets reach the sink before the counter advances, so a
            // reader that waits on the count never parses a sink that is
            // missing the frame the count announces (issue #58). The
            // release order publishes the completed write to an acquire
            // load on weak memory models too.
            try self.inner.writeAll(bytes);
            _ = w.consumeAll();
            const count = self.frames.fetchAdd(1, .release) + 1;
            for (self.gates) |*gate| {
                if (gate.after_frames == count) gate.event.set(self.io);
            }
        }
        try self.inner.flush();
    }
};

/// A CBS transport fake that counts the put-token calls. The fake never
/// reaches the wire, and the client tests drive the client without one.
const FakeCbsTransport = struct {
    puts: usize = 0,

    fn transport(self: *FakeCbsTransport) cbs.Transport {
        return .{ .ptr = self, .vtable = &.{ .put = putImpl, .deinit = deinitImpl } };
    }

    fn putImpl(ptr: *anyopaque, request: amqp.Message, gpa: Allocator) cbs.PutError!cbs.Reply {
        _ = request;
        _ = gpa;
        const self: *FakeCbsTransport = @ptrCast(@alignCast(ptr));
        self.puts += 1;
        return .{ .status_code = 202 };
    }

    fn deinitImpl(ptr: *anyopaque) void {
        _ = ptr;
    }
};

/// A management transport fake that counts the calls and answers with a
/// scripted hub attribute map.
const FakeMgmtTransport = struct {
    calls: usize = 0,
    status_code: i64 = 200,

    fn transport(self: *FakeMgmtTransport) management.Transport {
        return .{ .ptr = self, .vtable = &.{ .call = callImpl, .deinit = deinitImpl } };
    }

    fn callImpl(
        ptr: *anyopaque,
        request: amqp.Message,
        gpa: Allocator,
    ) management.CallError!management.Reply {
        _ = request;
        const self: *FakeMgmtTransport = @ptrCast(@alignCast(ptr));
        self.calls += 1;
        if (self.status_code != 200) return .{ .status_code = self.status_code };

        // The hub attribute map, copied into the caller's allocator, the
        // rule the management reply follows: every string below the map is
        // allocated, keys included.
        const attrs = try gpa.alloc(amqp.MapEntry, 3);
        attrs[0] = .{
            .key = .{ .string = try gpa.dupe(u8, "name") },
            .value = .{ .string = try gpa.dupe(u8, test_hub) },
        };
        attrs[1] = .{
            .key = .{ .string = try gpa.dupe(u8, "created_at") },
            .value = .{ .timestamp = 1_700_000_000_000 },
        };
        // The items slice is heap memory too: the reply contract frees it.
        const items = try gpa.alloc(amqp.Value, 1);
        items[0] = .{ .string = try gpa.dupe(u8, "0") };
        attrs[2] = .{
            .key = .{ .string = try gpa.dupe(u8, "partition_ids") },
            .value = .{ .array = .{
                .element = .str32,
                .items = items,
            } },
        };
        return .{ .status_code = 200, .attributes = attrs };
    }

    fn deinitImpl(ptr: *anyopaque) void {
        _ = ptr;
    }
};

/// A credential that frees nothing: the client tests own no secret.
const FakeCredential = struct {
    fn credential() Credential {
        return .{
            .ptr = undefined,
            .vtable = &.{ .get_token = getTokenImpl, .deinit = deinitImpl },
        };
    }

    fn getTokenImpl(
        ptr: *anyopaque,
        audience: []const u8,
        gpa: Allocator,
    ) anyerror!credential_mod.Token {
        _ = ptr;
        _ = audience;
        return .{ .value = try gpa.dupe(u8, "not-a-secret"), .expires_at = 0, .kind = .sas };
    }

    fn deinitImpl(ptr: *anyopaque) void {
        _ = ptr;
    }
};

/// The frames the code under test wrote, parsed back from the bytes.
const SentFrames = struct {
    gpa: Allocator,
    buf: []u8,
    frames: std.ArrayListUnmanaged(amqp.Frame),

    fn parse(gpa: Allocator, bytes: []const u8) !SentFrames {
        var self: SentFrames = .{
            .gpa = gpa,
            .buf = try gpa.alloc(u8, amqp.connection.default_max_frame_size),
            .frames = .empty,
        };
        errdefer self.deinit();

        var reader: std.Io.Reader = .fixed(bytes);
        while (true) {
            const frame = amqp.readFrame(
                gpa,
                &reader,
                self.buf,
                amqp.connection.default_max_frame_size,
            ) catch |err| switch (err) {
                error.EndOfStream => break,
                else => return err,
            };
            errdefer frame.deinit();
            try self.frames.append(gpa, frame);
        }
        return self;
    }

    fn deinit(self: *SentFrames) void {
        for (self.frames.items) |*frame| frame.deinit();
        self.frames.deinit(self.gpa);
        self.gpa.free(self.buf);
    }
};

/// The parts of one client test that most cases build: the injected wire,
/// the fake CBS and management transports, and the client over them.
///
/// The injected wire belongs to the fixture, so the client carries no
/// transport of its own. The value must not move: the connection holds the
/// reader and writer of the fixture.
const Fixture = struct {
    peer: ScriptedPeer,
    counter: FrameCounter,
    mock: amqp.transport.MockTransport,
    script: []u8,
    gate_storage: [1]Gate,
    cbs_transport: FakeCbsTransport,
    mgmt_transport: FakeMgmtTransport,
    client: *Client,

    fn start(self: *Fixture, gpa: Allocator, io: Io) !void {
        // The fixture starts as undefined, which skips the field defaults,
        // so the two fakes get an explicit assignment here.
        self.cbs_transport = .{};
        self.mgmt_transport = .{};

        const fixture_script = try fixtureScript(gpa);
        self.script = fixture_script.bytes;
        errdefer gpa.free(self.script);
        self.peer = .{
            .io = io,
            .script = self.script,
            .gates = &self.gate_storage,
        };
        // The gate holds the begin answer of the peer until the code under
        // test has written its own begin frame. That write is the moment
        // the session registered its channel, so the answer can never race
        // ahead of the registration.
        self.gate_storage = .{.{
            .at = fixture_script.begin_at,
            .after_frames = 2,
        }};
        self.mock = amqp.transport.MockTransport.init(gpa, "");
        self.counter = FrameCounter.init(io, self.mock.writer(), &self.gate_storage);

        const stream = amqp.connection.Stream{
            .reader = self.peer.ready(),
            .writer = self.counter.ready(),
        };
        const connection = try amqp.connection.Connection.open(gpa, io, stream, .{
            .hostname = test_fqdn,
            .close_timeout = short_timeout,
        });
        errdefer connection.deinit();

        const cbs_client = try cbs.CbsClient.init(gpa, io, self.cbs_transport.transport());
        errdefer cbs_client.deinit();

        const mgmt_client = try management.ManagementClient.init(
            gpa,
            io,
            self.mgmt_transport.transport(),
            FakeCredential.credential(),
            test_fqdn,
            test_hub,
        );
        errdefer mgmt_client.deinit();

        const fqdn = try gpa.dupe(u8, test_fqdn);
        errdefer gpa.free(fqdn);
        const event_hub = try gpa.dupe(u8, test_hub);
        errdefer gpa.free(event_hub);

        // The bundle is heap memory that the session borrows: the queue
        // storage sits inside it, and the session holds a pointer to that
        // queue, so the storage is filled before `Session.begin` and never
        // moves after.
        const bundle = try gpa.create(Bundle);
        errdefer gpa.destroy(bundle);
        bundle.* = .{
            .transport = null,
            .connection = connection,
            .storage = undefined,
            .session = undefined,
            .cbs_client = cbs_client,
            .management_client = mgmt_client,
        };

        const client = try gpa.create(Client);
        errdefer gpa.destroy(client);
        client.* = .{
            .gpa = gpa,
            .io = io,
            .bundle = bundle,
            .fqdn = fqdn,
            .event_hub = event_hub,
            .credential = FakeCredential.credential(),
            .port = default_port,
            .tls = true,
        };

        bundle.storage = try amqp.session.Storage.init(gpa, 10);
        errdefer bundle.storage.deinit(gpa);

        bundle.session = try amqp.session.Session.begin(connection, &bundle.storage, .{
            .incoming_window = 10,
            .end_timeout = short_timeout,
        });
        errdefer bundle.session.deinit();

        self.client = client;
    }

    /// Free the client and the injected wire. A test that closed the client
    /// leaves the value alive with every resource released; this call frees
    /// the value alone in that case.
    fn deinit(self: *Fixture, gpa: Allocator) void {
        if (self.client.closed) {
            self.client.gpa.destroy(self.client);
        } else {
            self.client.deinit();
        }
        gpa.free(self.script);
        self.mock.deinit();
    }
};

/// Stops the process when a test blocks. A hung test suite is worse than a
/// failing one.
fn watchdogRun(io: Io, seconds: i64) void {
    io.sleep(.fromSeconds(seconds), .awake) catch return;
    std.debug.panic("the test did not finish within {d} seconds", .{seconds});
}

fn startWatchdog(io: Io) ?Io.Future(void) {
    return io.concurrent(watchdogRun, .{ io, 60 }) catch null;
}

fn stopWatchdog(io: Io, future: *?Io.Future(void)) void {
    if (future.*) |*f| f.cancel(io);
}

// -------------------------------------------------------------------------
// The identity tests
// -------------------------------------------------------------------------

test "the user agent carries the library, the Zig version, the OS, and the arch" {
    const gpa = testing.allocator;
    const text = try userAgent(gpa);
    defer gpa.free(text);

    const builtin = @import("builtin");
    try testing.expect(std.mem.startsWith(u8, text, library_name ++ "/" ++ library_version));
    try testing.expect(std.mem.indexOf(u8, text, builtin.zig_version_string) != null);
    try testing.expect(std.mem.indexOf(u8, text, @tagName(builtin.os.tag)) != null);
    try testing.expect(std.mem.indexOf(u8, text, @tagName(builtin.cpu.arch)) != null);
}

test "the geo-DR capability uses the colon form and never the dot form" {
    // Owner decision D11 of epic #40: the Rust reference sends a dot, and
    // the service ignores it. This test fails a future "fix" that copies
    // the dot spelling.
    try testing.expectEqualStrings("com.microsoft:georeplication", georeplication_capability);
    try testing.expectEqual(@as(usize, 1), desired_capabilities.len);
    try testing.expectEqualStrings(
        "com.microsoft:georeplication",
        desired_capabilities[0].text,
    );
}

test "the open frame carries the folded properties and the capability on the wire" {
    const gpa = testing.allocator;
    const io = testing.io;
    var watchdog = startWatchdog(io);
    defer stopWatchdog(io, &watchdog);

    var open = try openArgs(gpa, test_fqdn);
    defer open.deinit();

    const script = try openAnswer(gpa);
    defer gpa.free(script);
    var peer: ScriptedPeer = .{ .io = io, .script = script };
    var mock = amqp.transport.MockTransport.init(gpa, "");
    defer mock.deinit();

    const stream = amqp.connection.Stream{
        .reader = peer.ready(),
        .writer = mock.writer(),
    };
    const connection = try amqp.connection.Connection.open(gpa, io, stream, open.options);
    defer connection.deinit();

    // The first frame on the wire is the open frame, and it carries the four
    // folded properties and the colon-form desired capability.
    var sent = try SentFrames.parse(gpa, mock.sent());
    defer sent.deinit();
    try testing.expect(sent.frames.items.len >= 1);
    const open_body = sent.frames.items[0].body orelse return error.TestUnexpectedResult;
    const open_frame = switch (open_body) {
        .open => |frame| frame,
        else => return error.TestUnexpectedResult,
    };
    try testing.expectEqualStrings(test_fqdn, open_frame.hostname.?);
    try testing.expectEqual(@as(usize, 1), open_frame.desired_capabilities.?.len);
    try testing.expectEqualStrings(
        "com.microsoft:georeplication",
        open_frame.desired_capabilities.?[0].text,
    );

    const props = open_frame.properties.?;
    try testing.expectEqual(@as(usize, 4), props.len);
    var found_user_agent = false;
    var found_version = false;
    var found_platform = false;
    var found_product = false;
    for (props) |entry| {
        if (entry.key != .string) return error.TestUnexpectedResult;
        if (std.mem.eql(u8, entry.key.string, "user-agent")) {
            found_user_agent = true;
            try testing.expect(entry.value == .string);
            try testing.expect(std.mem.startsWith(u8, entry.value.string, library_name));
        } else if (std.mem.eql(u8, entry.key.string, "version")) {
            found_version = true;
            try testing.expectEqualStrings(library_version, entry.value.string);
        } else if (std.mem.eql(u8, entry.key.string, "platform")) {
            found_platform = true;
        } else if (std.mem.eql(u8, entry.key.string, "product")) {
            found_product = true;
            try testing.expectEqualStrings(library_name, entry.value.string);
        }
    }
    try testing.expect(found_user_agent);
    try testing.expect(found_version);
    try testing.expect(found_platform);
    try testing.expect(found_product);
}

// -------------------------------------------------------------------------
// The close semantics of owner decision D26
// -------------------------------------------------------------------------

test "close runs the handshakes once and a second close is a no-op" {
    const gpa = testing.allocator;
    const io = testing.io;
    var watchdog = startWatchdog(io);
    defer stopWatchdog(io, &watchdog);

    var fixture: Fixture = undefined;
    try fixture.start(gpa, io);

    fixture.client.close();
    try testing.expect(fixture.client.closed);

    // The wire holds the session end frame and the connection close frame,
    // and exactly one of each. The end and close guards of the amqp layer
    // make the count deterministic even when the router task answers the
    // inbound end frame first.
    var sent = try SentFrames.parse(gpa, fixture.mock.sent());
    defer sent.deinit();
    var ends: usize = 0;
    var closes: usize = 0;
    for (sent.frames.items) |frame| {
        if (frame.body) |body| {
            if (body == .end) ends += 1;
            if (body == .close) closes += 1;
        }
    }
    try testing.expectEqual(@as(usize, 1), ends);
    try testing.expectEqual(@as(usize, 1), closes);

    // The second close changes nothing on the wire and reports no error.
    const sent_len = fixture.mock.sent().len;
    fixture.client.close();
    try testing.expectEqual(sent_len, fixture.mock.sent().len);

    // The value stays valid for the closed check, and `deinit` after
    // `close` only frees the value.
    fixture.deinit(gpa);
}

test "an operation after close returns ClientClosed and never touches the wire" {
    const gpa = testing.allocator;
    const io = testing.io;
    var watchdog = startWatchdog(io);
    defer stopWatchdog(io, &watchdog);

    var fixture: Fixture = undefined;
    try fixture.start(gpa, io);
    fixture.client.close();

    // The sticky flag blocks the reopen: the operation fails at the client
    // boundary, and the management transport is never reached.
    try testing.expectError(error.ClientClosed, fixture.client.getEventHubProperties(null));
    try testing.expectError(
        error.ClientClosed,
        fixture.client.getPartitionProperties("0", null),
    );
    try testing.expectEqual(@as(usize, 0), fixture.mgmt_transport.calls);
    try testing.expectEqual(@as(usize, 0), fixture.cbs_transport.puts);

    fixture.deinit(gpa);
}

test "deinit does not close the connection" {
    const gpa = testing.allocator;
    const io = testing.io;
    var watchdog = startWatchdog(io);
    defer stopWatchdog(io, &watchdog);

    var fixture: Fixture = undefined;
    try fixture.start(gpa, io);

    // The drop of owner decision D26: no end frame and no close frame go on
    // the wire. The local resources are freed, the transport socket would
    // close, and the remote peer sees the socket end, not a handshake.
    // The client dies first; the mock outlives it, so the test reads the
    // wire bytes after the drop.
    fixture.client.deinit();

    var sent = try SentFrames.parse(gpa, fixture.mock.sent());
    defer sent.deinit();
    // The code under test wrote the open frame and the begin frame of the
    // handshake, and no end frame and no close frame.
    try testing.expectEqual(@as(usize, 2), sent.frames.items.len);
    const first = sent.frames.items[0].body orelse return error.TestUnexpectedResult;
    try testing.expect(first == .open);
    const second = sent.frames.items[1].body orelse return error.TestUnexpectedResult;
    try testing.expect(second == .begin);

    gpa.free(fixture.script);
    fixture.mock.deinit();
}

// -------------------------------------------------------------------------
// The management delegation
// -------------------------------------------------------------------------

test "the client reads the hub properties through the management client" {
    const gpa = testing.allocator;
    const io = testing.io;
    var watchdog = startWatchdog(io);
    defer stopWatchdog(io, &watchdog);

    var fixture: Fixture = undefined;
    try fixture.start(gpa, io);

    var props = try fixture.client.getEventHubProperties(null);
    defer props.deinit(gpa);
    try testing.expectEqualStrings(test_hub, props.name);
    try testing.expectEqual(@as(usize, 1), props.partition_ids.len);
    try testing.expectEqual(@as(usize, 1), fixture.mgmt_transport.calls);

    fixture.deinit(gpa);
}
