//! The shared pieces of the interoperability tier.
//!
//! The tier drives the amqp module against a real Apache ActiveMQ Artemis
//! broker, so that the module is proven to be a general AMQP 1.0 client and
//! not an Event Hubs transport with a general name.
//!
//! Every test reads the broker address and the SASL PLAIN credential from the
//! environment through `std.testing.environ`, and it returns
//! `error.SkipZigTest` when any of the three variables is absent, so a
//! developer with no broker still gets a green build. The harness never prints
//! the password.
//!
//! Every test body runs under `run`, a watchdog that fails the test with
//! `error.Timeout` when a broker that never answers would otherwise hold the
//! suite.

const std = @import("std");
const amqp = @import("amqp");

const Allocator = std.mem.Allocator;
const Io = std.Io;
const testing = std.testing;

/// The environment variable that holds the broker address as `host:port`.
pub const addr_var = "AMQP_INTEROP_ADDR";
/// The environment variable that holds the SASL PLAIN identity.
pub const user_var = "AMQP_INTEROP_USER";
/// The environment variable that holds the SASL PLAIN secret. The value never
/// reaches an error, a log line, or a test name.
pub const password_var = "AMQP_INTEROP_PASSWORD";

/// The number of seconds that one test body may take before `run` fails it
/// with `error.Timeout`.
pub const run_timeout_seconds: i64 = 180;

/// The errors of the harness.
pub const Error = error{
    /// `AMQP_INTEROP_ADDR` holds no `host:port` pair, or its port is not a
    /// number.
    InvalidAddr,
};

/// The broker address and the SASL PLAIN credential of one test run.
pub const Config = struct {
    /// The three allocations, in the order `config` takes them. `deinit` frees
    /// them, and the derived fields point into `addr`.
    addr: []u8,
    user: []u8,
    password: []u8,

    /// The host name of the broker, a slice of `addr`.
    host: []const u8,
    /// The port of the broker.
    port: u16,

    /// Frees the three allocations and erases the password.
    pub fn deinit(self: *Config, gpa: Allocator) void {
        std.crypto.secureZero(u8, self.password);
        gpa.free(self.password);
        gpa.free(self.user);
        gpa.free(self.addr);
    }

    /// Returns the SASL PLAIN credential of this configuration. The slices
    /// borrow from the configuration, so they live until `deinit`.
    pub fn sasl(self: Config) amqp.transport.Sasl {
        return .{ .plain = .{ .authcid = self.user, .password = self.password } };
    }
};

/// Reads the three environment variables and parses the address.
///
/// The call returns `error.SkipZigTest` when any of the three variables is
/// absent. A malformed `AMQP_INTEROP_ADDR` is a configuration error, not a
/// skip, because the caller asked for a broker and gave a broken address.
pub fn config(gpa: Allocator) !Config {
    const addr = try envOrNull(gpa, addr_var) orelse return error.SkipZigTest;
    errdefer gpa.free(addr);
    const user = try envOrNull(gpa, user_var) orelse {
        gpa.free(addr);
        return error.SkipZigTest;
    };
    errdefer gpa.free(user);
    const password = try envOrNull(gpa, password_var) orelse {
        gpa.free(addr);
        gpa.free(user);
        return error.SkipZigTest;
    };

    const colon = std.mem.lastIndexOfScalar(u8, addr, ':') orelse {
        gpa.free(addr);
        gpa.free(user);
        gpa.free(password);
        return Error.InvalidAddr;
    };
    const port = std.fmt.parseInt(u16, addr[colon + 1 ..], 10) catch {
        gpa.free(addr);
        gpa.free(user);
        gpa.free(password);
        return Error.InvalidAddr;
    };

    return .{
        .addr = addr,
        .user = user,
        .password = password,
        .host = addr[0..colon],
        .port = port,
    };
}

/// Returns the value of `name`, or null when the variable is absent. The
/// caller frees the result.
fn envOrNull(gpa: Allocator, name: []const u8) !?[]u8 {
    return testing.environ.getAlloc(gpa, name) catch |err| switch (err) {
        error.EnvironmentVariableMissing => null,
        else => |e| return e,
    };
}

/// Returns a fresh random name for one queue or link, as `prefix-<hex>`.
///
/// Two concurrent runs of the tier must not read each other's messages, so
/// every run works on a queue no other run names. The caller frees the result.
pub fn runId(gpa: Allocator, io: Io, prefix: []const u8) ![]u8 {
    var raw: [16]u8 = undefined;
    io.random(&raw);
    return std.fmt.allocPrint(gpa, "{s}-{s}", .{ prefix, std.fmt.bytesToHex(&raw, .lower) });
}

// -------------------------------------------------------------------------
// The watchdog
// -------------------------------------------------------------------------

/// The result of one test body or of the watchdog timer.
const RunResult = union(enum) {
    work: anyerror!void,
    timer: void,
};

/// Sleeps for `run_timeout_seconds` and returns.
fn runTimer(io: Io) void {
    const duration: Io.Clock.Duration = .{
        .raw = .fromSeconds(run_timeout_seconds),
        .clock = .awake,
    };
    duration.sleep(io) catch {};
}

/// Runs `function` with `args` and fails with `error.Timeout` when it does not
/// return within `run_timeout_seconds`.
///
/// `function` must return `anyerror!void` and must own every resource that it
/// takes, because a timeout cancels it and discards its result. The test that
/// calls this takes its defers inside `function`, not around it.
pub fn run(io: Io, function: anytype, args: anytype) !void {
    var buffer: [2]RunResult = undefined;
    var select: Io.Select(RunResult) = .init(io, &buffer);
    try select.concurrent(.work, function, args);
    select.async(.timer, runTimer, .{io});

    const first = try select.await();
    select.cancelDiscard();
    return switch (first) {
        .work => |result| result,
        .timer => error.Timeout,
    };
}

// -------------------------------------------------------------------------
// The stack
// -------------------------------------------------------------------------

/// The connection, the session, and the transport of one test, in the order
/// that `deinit` frees them.
///
/// A test that attaches links defers `link.deinit` after the stack defer, so
/// the links die first, and the stack dies in the order that the module
/// requires: session, connection, queue storage, transport.
pub const Stack = struct {
    gpa: Allocator,
    io: Io,
    storage: amqp.session.Storage,
    transport: *amqp.transport.Transport,
    connection: *amqp.connection.Connection,
    session: *amqp.session.Session,

    /// Connects with plain TCP and the SASL PLAIN credential of `cfg`, opens
    /// the connection, and begins one session.
    ///
    /// The value must not move after this call, so a test holds it in a `var`
    /// and takes its address at once.
    pub fn start(
        self: *Stack,
        gpa: Allocator,
        io: Io,
        cfg: Config,
        connection_options: amqp.connection.Options,
        session_options: amqp.session.Options,
    ) !void {
        self.gpa = gpa;
        self.io = io;

        self.transport = try amqp.transport.Transport.connect(gpa, io, cfg.host, cfg.port, .{
            .tls = .disabled,
            .sasl = cfg.sasl(),
        });
        errdefer self.transport.close();

        self.connection = try amqp.connection.Connection.open(
            gpa,
            io,
            .of(self.transport),
            connection_options,
        );
        errdefer self.connection.deinit();

        self.storage = try amqp.session.Storage.init(
            gpa,
            @intCast(session_options.incoming_window),
        );
        errdefer self.storage.deinit(gpa);

        self.session = try amqp.session.Session.begin(self.connection, &self.storage, session_options);
    }

    /// Frees the stack in the order that the amqp module requires. A test
    /// that attached links must free them before this call runs.
    pub fn deinit(self: *Stack) void {
        self.session.deinit();
        self.connection.deinit();
        self.storage.deinit(self.gpa);
        self.transport.close();
    }
};

// -------------------------------------------------------------------------
// The small helpers
// -------------------------------------------------------------------------

/// Returns a timeout of `seconds` whole seconds on the awake clock.
pub fn timeout(seconds: i64) Io.Timeout {
    return .{ .duration = .{ .raw = .fromSeconds(seconds), .clock = .awake } };
}

// -------------------------------------------------------------------------
// The message builder
// -------------------------------------------------------------------------

/// Encodes one message of format 0 that carries `body` as a data section and
/// `app_properties` as the application properties.
///
/// The result owns its memory. Free it with `gpa.free`.
pub fn encodeMessage(
    gpa: Allocator,
    body: []const u8,
    app_properties: ?[]const amqp.MapEntry,
) ![]u8 {
    const message: amqp.message.Message = .{
        .application_properties = app_properties,
        .body = .{ .data = &.{body} },
    };
    const bytes = try gpa.alloc(u8, try message.encodedSize());
    var writer: std.Io.Writer = .fixed(bytes);
    try message.encode(&writer);
    return bytes;
}
