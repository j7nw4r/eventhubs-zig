//! The wire-level recovery tests of design.md step 20 (issue #57).
//!
//! The engine-level tests of `recoverable.zig` drive the recovery loop
//! with a mock factory and a fake clock. This file drives the done-when
//! scenarios of step 20 over a real AMQP wire: a scripted remote peer,
//! the client facade, and the producer and receiver paths of the SDK.
//!
//! - A scripted connection drop mid-receive recovers and resumes at the
//!   next offset: the drop deadens the session, the client re-dials
//!   (`Client.ensureLive`, the connection level of the recovery), the
//!   receiver re-attaches with the cursor filter on the fresh session,
//!   and the drain resumes after the tracked offset.
//! - A scripted link detach during send recovers and the batch lands
//!   once in the script: the sender path re-attaches the fresh link and
//!   resends the batch, and the scripted peer settles it once.
//! - A terminal detach surfaces without retry: a stolen link surfaces
//!   `error.ConsumerDisconnected`, and no re-attach reaches the wire.
//! - The recovery of a failed send serializes on the sender map lock
//!   (issue #81): a concurrent attach waits for the recovery, and two
//!   sends that die on one link recover together without racing the
//!   cache.
//!
//! The re-dial runs over an injected wire through the bundle seam of the
//! client (`client.BundleSource`): the production dial needs a broker,
//! which the live tier of `test/live/` covers against the emulator and
//! the real namespace. The scripted peer holds the stream after the last
//! octet, and the drop ends the stream the way a peer crash does: an end
//! of stream, not a close handshake.
//!
//! The file follows the fixture convention of `client.zig` and
//! `consumer.zig`: one scripted peer per wire, a frame counter that opens
//! the gates, and the fake CBS and management transports. The value must
//! not move after `ready`.

const std = @import("std");
const amqp = @import("amqp");
const client_mod = @import("client.zig");
const consumer_mod = @import("consumer.zig");
const producer_mod = @import("producer.zig");
const credential_mod = @import("auth/credential.zig");
const cbs = @import("auth/cbs.zig");
const errors = @import("errors.zig");
const event_data = @import("event_data.zig");
const management = @import("management.zig");

const Allocator = std.mem.Allocator;
const Io = std.Io;
const Writer = std.Io.Writer;
const testing = std.testing;

/// The test hub name and the test namespace of the injected-wire clients.
const test_fqdn = "example.servicebus.windows.net";
const test_hub = "the-hub";

/// The short handshake timeouts of the fixture. The scripted peer answers
/// no end frame and no close frame, so a polite close runs both handshakes
/// to their timeouts and the test stays bounded.
const short_timeout: Io.Timeout = .{
    .duration = .{ .raw = .fromMilliseconds(100), .clock = .awake },
};

/// The 32-octet placeholder of the link name in the scripted attach
/// answers. The generated link name is 32 lowercase hex octets, so the
/// patch swaps the placeholder without changing a frame size.
const name_placeholder = "00000000000000000000000000000000";

// -------------------------------------------------------------------------
// The scripted wire: the peer reader, the frame counter, and the sent frames
// -------------------------------------------------------------------------

/// One hold point in the script of the remote peer.
const Gate = struct {
    /// The offset in the script where the reader stops.
    at: usize,
    /// The number of frames that opens the gate.
    after_frames: u32,
    /// The event that opens the gate.
    event: Io.Event = .unset,

    /// An `after_frames` value that no frame count reaches. A test opens
    /// such a gate itself, at the point where the code under test is ready
    /// for the next frame of the remote peer.
    const manual: u32 = std.math.maxInt(u32);
};

/// A reader that gives the scripted octets to the code under test, holds
/// them back at the gates, and then waits after the last octet, so the
/// script never ends the stream under a test. Setting `hold` ends the wait
/// with an end of stream: that is the shape of a connection drop.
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
        w: *Writer,
        limit: Io.Limit,
    ) std.Io.Reader.StreamError!usize {
        const self: *ScriptedPeer = @alignCast(@fieldParentPtr("interface", r));
        while (self.next_gate < self.gates.len and self.pos >= self.gates[self.next_gate].at) {
            self.gates[self.next_gate].event.wait(self.io) catch return error.ReadFailed;
            self.next_gate += 1;
        }
        // The reader never serves past the next gate: one `stream` call
        // may fill the whole buffer, and a frame that rides along in one
        // buffer never meets the gate.
        const end = if (self.next_gate < self.gates.len)
            @min(self.gates[self.next_gate].at, self.script.len)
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

/// A writer that counts the frames that pass through it and opens the
/// gates of the peer reader.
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
            // The frame lands in the sink before the count publishes it:
            // a reader that sees the count sees the bytes too. The count
            // is the publication point, so it stores with release ordering
            // and `waitForFrames` loads with acquire ordering.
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

/// The frames the code under test wrote, parsed back from the bytes.
///
/// The payload of a frame borrows the scratch buffer the parser reads
/// into, and the next frame overwrites it, so every payload gets an owned
/// copy during the parse.
const SentFrames = struct {
    gpa: Allocator,
    buf: []u8,
    frames: std.ArrayListUnmanaged(amqp.Frame),
    payloads: std.ArrayListUnmanaged([]const u8),

    fn parse(gpa: Allocator, bytes: []const u8) !SentFrames {
        var self: SentFrames = .{
            .gpa = gpa,
            .buf = try gpa.alloc(u8, amqp.connection.default_max_frame_size),
            .frames = .empty,
            .payloads = .empty,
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
            const payload = try gpa.dupe(u8, frame.payload);
            errdefer gpa.free(payload);
            try self.payloads.append(gpa, payload);
            try self.frames.append(gpa, frame);
        }
        return self;
    }

    fn deinit(self: *SentFrames) void {
        for (self.frames.items) |*frame| frame.deinit();
        for (self.payloads.items) |payload| self.gpa.free(payload);
        self.frames.deinit(self.gpa);
        self.payloads.deinit(self.gpa);
        self.gpa.free(self.buf);
    }

    /// Returns the number of frames whose body holds `tag`.
    fn count(self: *const SentFrames, comptime tag: std.meta.Tag(amqp.Body)) usize {
        var found: usize = 0;
        for (self.frames.items) |frame| {
            if (frame.body) |body| {
                if (body == tag) found += 1;
            }
        }
        return found;
    }
};

// -------------------------------------------------------------------------
// The fakes: the CBS and management transports and the credential
// -------------------------------------------------------------------------

/// A CBS transport fake that counts the put-token calls. The fake never
/// reaches the wire, and the recovery tests drive the client without one.
const FakeCbsTransport = struct {
    puts: usize = 0,
    status_code: i64 = 202,

    fn transport(self: *FakeCbsTransport) cbs.Transport {
        return .{ .ptr = self, .vtable = &.{ .put = putImpl, .deinit = deinitImpl } };
    }

    fn putImpl(ptr: *anyopaque, request: amqp.Message, gpa: Allocator) cbs.PutError!cbs.Reply {
        _ = request;
        _ = gpa;
        const self: *FakeCbsTransport = @ptrCast(@alignCast(ptr));
        self.puts += 1;
        return .{ .status_code = self.status_code };
    }

    fn deinitImpl(ptr: *anyopaque) void {
        _ = ptr;
    }
};

/// A management transport fake that answers with a plain 200 and a hub
/// attribute map.
const FakeMgmtTransport = struct {
    calls: usize = 0,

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

        // The hub attribute map, copied into the caller's allocator, the
        // rule the management reply follows.
        const attrs = try gpa.alloc(amqp.MapEntry, 1);
        attrs[0] = .{
            .key = .{ .string = try gpa.dupe(u8, "name") },
            .value = .{ .string = try gpa.dupe(u8, test_hub) },
        };
        return .{ .status_code = 200, .attributes = attrs };
    }

    fn deinitImpl(ptr: *anyopaque) void {
        _ = ptr;
    }
};

/// A credential that frees nothing: the recovery tests own no secret.
const FakeCredential = struct {
    fn credential() credential_mod.Credential {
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

// -------------------------------------------------------------------------
// The fixture: two scripted wires, the fakes, and the client over them
// -------------------------------------------------------------------------

/// The context of the bundle seam: the fixture the seam rebuilds the
/// bundle of a re-dial for.
const RedialCtx = struct {
    fixture: *Fixture,
};

/// The bundle seam of the fixture: builds the fresh bundle of a re-dial
/// over the second scripted wire, with the fake CBS and management
/// transports of the fixture. The production dial needs a broker, which
/// the live tier covers; the seam keeps the wire-level tests on the same
/// recreation path the facade runs (`Client.redialLocked` swaps the
/// bundle and frees the dead one).
fn redialBundle(ctx: *anyopaque, gpa: Allocator, io: Io) client_mod.BuildError!*client_mod.Bundle {
    const c: *RedialCtx = @ptrCast(@alignCast(ctx));
    const f = c.fixture;

    const stream = amqp.connection.Stream{
        .reader = f.peer2.ready(),
        .writer = f.counter2.ready(),
    };
    const connection = try amqp.connection.Connection.open(gpa, io, stream, .{
        .hostname = test_fqdn,
        .close_timeout = short_timeout,
    });
    errdefer connection.deinit();

    const bundle = try gpa.create(client_mod.Bundle);
    errdefer gpa.destroy(bundle);
    bundle.* = .{
        .transport = null,
        .connection = connection,
        .storage = undefined,
        .session = undefined,
        .cbs_client = undefined,
        .management_client = undefined,
    };

    bundle.storage = try amqp.session.Storage.init(gpa, 10);
    errdefer bundle.storage.deinit(gpa);

    bundle.session = try amqp.session.Session.begin(connection, &bundle.storage, .{
        .incoming_window = 10,
        .end_timeout = short_timeout,
    });
    errdefer bundle.session.deinit();

    // The CBS and management clients run over the fixture fakes: the
    // re-dial tests own no CBS or management wire. Both bundles share the
    // fake transports, so the put-token and call counts cover the whole
    // test.
    const cbs_client = try cbs.CbsClient.init(gpa, io, f.cbs_transport.transport());
    errdefer cbs_client.deinit();
    bundle.cbs_client = cbs_client;

    bundle.management_client = try management.ManagementClient.init(
        gpa,
        io,
        f.mgmt_transport.transport(),
        FakeCredential.credential(),
        test_fqdn,
        test_hub,
    );
    errdefer bundle.management_client.deinit();

    return bundle;
}

/// The test double stack: two scripted wires and the client over the
/// first one, with the fake CBS and management transports and the bundle
/// seam over the second wire.
///
/// The value must not move: the connections hold the readers and writers
/// of the fixture.
const Fixture = struct {
    peer: ScriptedPeer,
    counter: FrameCounter,
    mock: amqp.transport.MockTransport,
    script: []u8,
    gates: []Gate,
    peer2: ScriptedPeer,
    counter2: FrameCounter,
    mock2: amqp.transport.MockTransport,
    script2: []u8,
    gates2: []Gate,
    cbs_transport: FakeCbsTransport,
    mgmt_transport: FakeMgmtTransport,
    redial_ctx: RedialCtx,
    client: *client_mod.Client,

    fn start(
        self: *Fixture,
        gpa: Allocator,
        io: Io,
        script: []u8,
        gates: []Gate,
        script2: []u8,
        gates2: []Gate,
    ) !void {
        // The fixture starts as undefined, which skips the field defaults,
        // so the two fakes get an explicit assignment here.
        self.cbs_transport = .{};
        self.mgmt_transport = .{};
        self.script = script;
        self.gates = gates;
        self.script2 = script2;
        self.gates2 = gates2;
        self.peer = .{ .io = io, .script = script, .gates = gates };
        self.peer2 = .{ .io = io, .script = script2, .gates = gates2 };
        self.mock = amqp.transport.MockTransport.init(gpa, "");
        self.counter = FrameCounter.init(io, self.mock.writer(), gates);
        self.mock2 = amqp.transport.MockTransport.init(gpa, "");
        self.counter2 = FrameCounter.init(io, self.mock2.writer(), gates2);

        // Wire one: the initial connection.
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
        const bundle = try gpa.create(client_mod.Bundle);
        errdefer gpa.destroy(bundle);
        bundle.* = .{
            .transport = null,
            .connection = connection,
            .storage = undefined,
            .session = undefined,
            .cbs_client = cbs_client,
            .management_client = mgmt_client,
        };

        const client = try gpa.create(client_mod.Client);
        errdefer gpa.destroy(client);
        client.* = .{
            .gpa = gpa,
            .io = io,
            .bundle = bundle,
            .fqdn = fqdn,
            .event_hub = event_hub,
            .credential = FakeCredential.credential(),
            .port = client_mod.default_port,
            .tls = true,
            .bundle_source = .{ .ctx = &self.redial_ctx, .call = redialBundle },
        };

        bundle.storage = try amqp.session.Storage.init(gpa, 10);
        errdefer bundle.storage.deinit(gpa);

        bundle.session = try amqp.session.Session.begin(connection, &bundle.storage, .{
            .incoming_window = 10,
            .end_timeout = short_timeout,
        });
        errdefer bundle.session.deinit();

        self.redial_ctx = .{ .fixture = self };
        self.client = client;
    }

    /// Free the client and the injected wires. A test that closed the
    /// client leaves the value alive with every resource released; this
    /// call frees the value alone in that case.
    fn deinit(self: *Fixture, gpa: Allocator) void {
        if (self.client.closed) {
            self.client.gpa.destroy(self.client);
        } else {
            self.client.deinit();
        }
        gpa.free(self.script);
        gpa.free(self.script2);
        self.mock.deinit();
        self.mock2.deinit();
    }
};

// -------------------------------------------------------------------------
// The script pieces
// -------------------------------------------------------------------------

/// Appends one frame on channel 0 to the script.
fn appendFrame(
    list: *std.ArrayList(u8),
    gpa: Allocator,
    body: amqp.Body,
    payload: []const u8,
) !void {
    // The frame is encoded into a scratch buffer first: the script list
    // grows by whole frames, and the offsets of the gates stay stable.
    var scratch: Writer.Allocating = .init(gpa);
    defer scratch.deinit();
    try amqp.writeFrame(
        &scratch.writer,
        0,
        body,
        payload,
        amqp.connection.default_max_frame_size,
    );
    try list.appendSlice(gpa, scratch.written());
}

/// The script builder of one scripted peer.
const Script = struct {
    gpa: Allocator,
    list: std.ArrayList(u8) = .empty,
    /// The offset of the begin answer: the gate that holds it opens after
    /// the code under test wrote its own begin frame.
    begin_at: usize = 0,
    /// The offset of a detach answer, when the script carries one.
    detach_at: usize = 0,

    fn init(gpa: Allocator) Script {
        return .{ .gpa = gpa };
    }

    fn add(self: *Script, body: amqp.Body, payload: []const u8) !void {
        try appendFrame(&self.list, self.gpa, body, payload);
    }

    /// The offset where the next frame lands: the gate position of the
    /// frame the caller adds next.
    fn here(self: *const Script) usize {
        return self.list.items.len;
    }

    /// Writes the open answer and the begin answer of the peer.
    fn addHandshake(self: *Script) !void {
        try self.add(.{ .open = .{ .container_id = "the-peer" } }, "");
        self.begin_at = self.list.items.len;
        try self.add(.{ .begin = .{
            .remote_channel = 0,
            .next_outgoing_id = 0,
            .incoming_window = 100,
            .outgoing_window = 100,
        } }, "");
    }

    /// Writes the attach answer of the peer for a receiving link. The
    /// name is the placeholder; the test patches it with the generated
    /// name before it opens the gate. `no_source` makes the peer refuse
    /// the link (section 2.6.3).
    fn addAttachAnswer(self: *Script, no_source: bool) !void {
        try self.add(.{ .attach = .{
            .name = name_placeholder,
            .handle = 7,
            .role = .sender,
            .snd_settle_mode = .unsettled,
            .rcv_settle_mode = .first,
            .source = if (no_source) null else .{ .address = .{ .string = "the-node" } },
            .target = .{ .address = .{ .string = "the-peer-target" } },
        } }, "");
    }

    /// Writes the attach answer of the peer for a sending link, with the
    /// max message size the producer sizes its batches against. The name
    /// is the placeholder; the test patches it with the generated name.
    fn addSenderAttachAnswer(self: *Script) !void {
        try self.add(.{ .attach = .{
            .name = name_placeholder,
            .handle = 7,
            .role = .receiver,
            .snd_settle_mode = .unsettled,
            .rcv_settle_mode = .first,
            .source = .{ .address = .{ .string = "the-node" } },
            .target = .{ .address = .{ .string = "the-node" } },
            .max_message_size = 1024,
        } }, "");
    }

    /// Writes a clean detach answer of the peer.
    fn addDetachAnswer(self: *Script) !void {
        self.detach_at = self.list.items.len;
        try self.add(.{ .detach = .{ .handle = 7, .closed = true } }, "");
    }

    /// Writes a detach answer that carries the stolen condition.
    fn addStolenDetach(self: *Script) !void {
        self.detach_at = self.list.items.len;
        try self.add(.{ .detach = .{
            .handle = 7,
            .closed = true,
            .error_condition = .{
                .condition = amqp.Symbol.of("amqp:link:stolen"),
                .description = "a receiver with a higher epoch owns the link",
            },
        } }, "");
    }

    /// Writes a detach answer that carries the forced-detach condition:
    /// the link-level failure that the send path recovers from.
    fn addForcedDetach(self: *Script) !void {
        try self.add(.{ .detach = .{
            .handle = 7,
            .closed = true,
            .error_condition = .{
                .condition = amqp.Symbol.of("amqp:link:detach-forced"),
                .description = "the peer forced the detach",
            },
        } }, "");
    }

    /// Writes a flow frame that grants `credit` to the link of handle 7.
    fn addRemoteFlow(self: *Script, credit: u32) !void {
        try self.add(.{ .flow = .{
            .next_incoming_id = 0,
            .incoming_window = 100,
            .next_outgoing_id = 0,
            .outgoing_window = 200,
            .handle = 7,
            .link_credit = credit,
        } }, "");
    }

    /// Writes a disposition frame that accepts delivery id `first`. The
    /// session stamps the delivery ids of every link it carries, so the
    /// resend on a fresh link takes the id after the one the first link
    /// consumed.
    fn addAcceptedDisposition(self: *Script, first: u32) !void {
        try self.add(.{ .disposition = .{
            .role = .receiver,
            .first = first,
            .settled = true,
            .state = .{ .accepted = .{} },
        } }, "");
    }

    /// Writes one transfer frame that carries one encoded event message.
    /// The delivery arrives settled, which is the shape of the settled
    /// settlement mode the receiver asks for.
    fn addTransfer(self: *Script, delivery_id: u32, encoded: []const u8) !void {
        try self.add(.{ .transfer = .{
            .handle = 7,
            .delivery_id = delivery_id,
            .message_format = 0,
            .settled = true,
        } }, encoded);
    }

    /// Hands the script to the peer. The fixture owns the result.
    fn bytes(self: *Script) ![]u8 {
        return self.list.toOwnedSlice(self.gpa);
    }
};

/// Encodes one event message with the system annotations, for the transfer
/// frames of the script. The caller owns the result.
fn encodeEvent(
    gpa: Allocator,
    body: []const u8,
    offset: ?[]const u8,
    sequence: ?i64,
) ![]u8 {
    var annotations: std.ArrayListUnmanaged(amqp.MapEntry) = .empty;
    defer annotations.deinit(gpa);
    if (offset) |value| {
        try annotations.append(gpa, .{
            .key = .{ .symbol = event_data.key_offset },
            .value = .{ .string = value },
        });
    }
    if (sequence) |value| {
        try annotations.append(gpa, .{
            .key = .{ .symbol = event_data.key_sequence_number },
            .value = .{ .long = value },
        });
    }

    const body_sections = [_][]const u8{body};
    const message: amqp.Message = .{
        .message_annotations = if (annotations.items.len == 0) null else annotations.items,
        .body = .{ .data = &body_sections },
    };

    var sink: Writer.Allocating = .init(gpa);
    errdefer sink.deinit();
    try message.encode(&sink.writer);
    return sink.toOwnedSlice();
}

/// Returns the offset of the attach answer: the frame that starts right
/// after the begin answer at `begin_at`.
fn attachAnswerOffset(script: []const u8, begin_at: usize) usize {
    // The begin answer frame starts at `begin_at` and carries its size in
    // the first four octets (section 2.3.1).
    const size = std.mem.readInt(u32, script[begin_at..][0..4], .big);
    return begin_at + size;
}

/// Replaces the first placeholder left in `script` with the generated
/// link name. Each patch consumes one placeholder, so a script that
/// carries two attach answers patches the second name after the first:
/// the first placeholder is gone, and the next one is the first again.
/// The lengths are equal, so the frame size stays valid.
fn patchAttachName(script: []u8, name: []const u8) !void {
    if (name.len != name_placeholder.len) return error.TestUnexpectedResult;
    const pos = std.mem.indexOf(u8, script, name_placeholder) orelse
        return error.TestUnexpectedResult;
    @memcpy(script[pos..][0..name.len], name);
}

/// Returns the link name of the `occurrence`-th attach frame that the code
/// under test wrote, parsed from the bytes it wrote on one wire.
fn attachNameOnWire(gpa: Allocator, bytes: []const u8, occurrence: usize) ![]const u8 {
    var sent = try SentFrames.parse(gpa, bytes);
    defer sent.deinit();
    var seen: usize = 0;
    for (sent.frames.items) |frame| {
        const body = frame.body orelse continue;
        switch (body) {
            .attach => |attach| {
                seen += 1;
                if (seen == occurrence) return gpa.dupe(u8, attach.name orelse return error.TestUnexpectedResult);
            },
            else => {},
        }
    }
    return error.TestUnexpectedResult;
}

// -------------------------------------------------------------------------
// The wait helpers
// -------------------------------------------------------------------------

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

/// Waits until the code under test wrote `count` frames. The load reads
/// the count with acquire ordering, which publishes the sink writes that
/// happened before the matching release store in the flush.
fn waitForFrames(io: Io, counter: *const FrameCounter, count: u32) !void {
    var waited: usize = 0;
    while (counter.frames.load(.acquire) < count) : (waited += 1) {
        if (waited == 5000) return error.Timeout;
        try io.sleep(.fromMilliseconds(1), .awake);
    }
}

/// Waits until the connection under the client failed: the drop is an
/// end of stream, and the connection router task records the failure
/// asynchronously.
fn waitForConnectionDead(io: Io, client: *client_mod.Client) !void {
    var waited: usize = 0;
    while (client.bundle.connection.failure() == null) : (waited += 1) {
        if (waited == 5000) return error.Timeout;
        try io.sleep(.fromMilliseconds(1), .awake);
    }
}

// -------------------------------------------------------------------------
// The init worker: the test drives `init` while it waits for the attach
// answer, patches the placeholder name, and opens the gate
// -------------------------------------------------------------------------

/// The arguments and the result of one `init` that runs in a worker task.
const InitRun = struct {
    gpa: Allocator,
    io: Io,
    client: *client_mod.Client,
    partition: []const u8,
    position: ?consumer_mod.EventPosition,
    receiver: ?*consumer_mod.PartitionReceiver = null,
    result: ?anyerror = null,

    fn run(self: *InitRun) void {
        const rcv = consumer_mod.PartitionReceiver.init(
            self.gpa,
            self.io,
            self.client,
            null,
            self.partition,
            self.position,
            .{},
            null,
        ) catch |err| {
            self.result = err;
            return;
        };
        self.receiver = rcv;
    }
};

/// Runs `PartitionReceiver.init` in a worker task, patches the scripted
/// attach answer with the generated link name, opens the gate, and returns
/// the receiver or the error that `init` surfaced.
fn initReceiver(
    gpa: Allocator,
    io: Io,
    fixture: *Fixture,
    attach_gate: *Gate,
    partition: []const u8,
    position: ?consumer_mod.EventPosition,
) anyerror!*consumer_mod.PartitionReceiver {
    var run: InitRun = .{
        .gpa = gpa,
        .io = io,
        .client = fixture.client,
        .partition = partition,
        .position = position,
    };
    var future = try io.concurrent(InitRun.run, .{&run});

    // The attach frame is the third frame the code under test writes: the
    // open frame, the begin frame, and then the attach frame.
    try waitForFrames(io, &fixture.counter, 3);
    const name = try attachNameOnWire(gpa, fixture.mock.sent(), 1);
    defer gpa.free(name);
    try patchAttachName(fixture.script, name);
    attach_gate.event.set(io);

    _ = future.await(io);
    if (run.result) |err| return err;
    return run.receiver.?;
}

// -------------------------------------------------------------------------
// The connection drop mid-receive
// -------------------------------------------------------------------------

test "a connection drop mid-receive recovers and resumes at the next offset" {
    const gpa = testing.allocator;
    const io = testing.io;
    var watchdog = startWatchdog(io);
    defer stopWatchdog(io, &watchdog);

    // Wire one: the handshake, the attach answer, and one event. The drop
    // ends the stream after the last octet.
    var script = Script.init(gpa);
    defer script.list.deinit(gpa);
    try script.addHandshake();
    try script.addAttachAnswer(false);
    const first = try encodeEvent(gpa, "one", "0xA", 100);
    defer gpa.free(first);
    try script.addTransfer(1, first);

    // Wire two: the re-dial handshake, the re-attach answer with the
    // placeholder name, the second event, and the detach answer of the
    // deinit detach.
    var script2 = Script.init(gpa);
    defer script2.list.deinit(gpa);
    try script2.addHandshake();
    try script2.addAttachAnswer(false);
    const second = try encodeEvent(gpa, "two", "0xB", 101);
    defer gpa.free(second);
    const transfer2_at = script2.here();
    try script2.addTransfer(1, second);
    try script2.addDetachAnswer();

    var gates1 = [_]Gate{
        .{ .at = script.begin_at, .after_frames = 2 },
        .{ .at = attachAnswerOffset(script.list.items, script.begin_at), .after_frames = Gate.manual },
    };
    var gates2 = [_]Gate{
        .{ .at = script2.begin_at, .after_frames = 2 },
        .{ .at = attachAnswerOffset(script2.list.items, script2.begin_at), .after_frames = Gate.manual },
        // The transfer of the second event waits for the re-attach: the
        // code under test writes the open, the begin, the attach, and the
        // flow frame of the fresh link before the event may arrive.
        .{ .at = transfer2_at, .after_frames = 4 },
        // The detach answer waits for the deinit detach, the fifth frame.
        .{ .at = script2.detach_at, .after_frames = 5 },
    };

    var fixture: Fixture = undefined;
    try fixture.start(gpa, io, try script.bytes(), &gates1, try script2.bytes(), &gates2);
    defer fixture.deinit(gpa);

    const rcv = try initReceiver(gpa, io, &fixture, &gates1[1], "0", null);
    defer rcv.deinit();

    // The first receive gets the first event, and the cursor holds its
    // offset, exclusive.
    var batch1 = try rcv.receiveBatch(1, 5000, null);
    defer batch1.deinit();
    try testing.expectEqual(@as(usize, 1), batch1.events.len);
    try testing.expectEqualStrings("one", batch1.events[0].body);
    try testing.expectEqualDeep(consumer_mod.EventPosition{
        .offset = .{ .value = "0xA", .inclusive = false },
    }, rcv.currentPosition());

    // The drop: the scripted peer ends the stream, the connection fails,
    // and the session and the link fail with it.
    fixture.peer.hold.set(io);
    try waitForConnectionDead(io, fixture.client);
    try io.sleep(.fromMilliseconds(50), .awake);

    // The second receive runs in a worker task: the recovery re-dials and
    // re-attaches, and the re-attach writes its attach frame on wire two,
    // which the test patches with the generated name. The batch stays
    // alive until the test reads it: the event slices borrow from it.
    const ReceiveRun = struct {
        receiver: *consumer_mod.PartitionReceiver,
        result: ?anyerror = null,
        batch: ?consumer_mod.ReceivedEventBatch = null,

        fn run(self: *@This()) void {
            const batch = self.receiver.receiveBatch(1, 5000, null) catch |err| {
                self.result = err;
                return;
            };
            self.batch = batch;
        }
    };
    var run: ReceiveRun = .{ .receiver = rcv };
    var future = try io.concurrent(ReceiveRun.run, .{&run});

    // The re-dial handshake: the code under test writes the open and the
    // begin frame on wire two, and the re-attach writes its attach frame
    // as the third frame.
    try waitForFrames(io, &fixture.counter2, 3);
    const name2 = try attachNameOnWire(gpa, fixture.mock2.sent(), 1);
    defer gpa.free(name2);
    try patchAttachName(fixture.script2, name2);
    gates2[1].event.set(io);

    _ = future.await(io);

    // The drop recovered: the call succeeded, and the drain resumed at
    // the next offset after the cursor.
    try testing.expectEqual(@as(?anyerror, null), run.result);
    var batch2 = run.batch orelse return error.TestUnexpectedResult;
    defer batch2.deinit();
    try testing.expectEqual(@as(usize, 1), batch2.events.len);
    try testing.expectEqualStrings("two", batch2.events[0].body);
    try testing.expectEqualStrings("0xB", batch2.events[0].offset.?);

    // The re-attach filter carries the resumed cursor: the offset of the
    // first event, exclusive.
    var wire2 = try SentFrames.parse(gpa, fixture.mock2.sent());
    defer wire2.deinit();
    const reattach = blk: {
        for (wire2.frames.items) |frame| {
            const body = frame.body orelse continue;
            switch (body) {
                .attach => |a| break :blk a,
                else => continue,
            }
        }
        return error.TestUnexpectedResult;
    };
    const filter = reattach.source.?.filter orelse return error.TestUnexpectedResult;
    try testing.expectEqual(@as(usize, 1), filter.len);
    try testing.expect(filter[0].value == .described);
    try testing.expectEqualStrings(
        "amqp.annotation.x-opt-offset > '0xA'",
        filter[0].value.described.value.string,
    );

    // The re-dial ran: wire two carries the fresh handshake, and wire one
    // carries no close handshake: the drop was an end of stream, and the
    // dead bundle died without handshakes.
    try testing.expectEqual(@as(usize, 1), wire2.count(.open));
    try testing.expectEqual(@as(usize, 1), wire2.count(.begin));
    var wire1 = try SentFrames.parse(gpa, fixture.mock.sent());
    defer wire1.deinit();
    try testing.expectEqual(@as(usize, 1), wire1.count(.open));
    try testing.expectEqual(@as(usize, 0), wire1.count(.end));
    try testing.expectEqual(@as(usize, 0), wire1.count(.close));

    // The CBS audience was re-authorized after the re-dial: the fresh CBS
    // client holds an empty registry, and the re-attach put the token
    // before it attached.
    try testing.expectEqual(@as(usize, 2), fixture.cbs_transport.puts);
}

// -------------------------------------------------------------------------
// The failed re-authorization after a re-dial
// -------------------------------------------------------------------------

test "a failed re-authorization after a re-dial retries on the next receive" {
    const gpa = testing.allocator;
    const io = testing.io;
    var watchdog = startWatchdog(io);
    defer stopWatchdog(io, &watchdog);

    // Wire one: the handshake, the attach answer, and one event.
    var script = Script.init(gpa);
    defer script.list.deinit(gpa);
    try script.addHandshake();
    try script.addAttachAnswer(false);
    const first = try encodeEvent(gpa, "one", "0xA", 100);
    defer gpa.free(first);
    try script.addTransfer(1, first);

    // Wire two: the re-dial handshake, the re-attach answer, the second
    // event, and the detach answer of the deinit detach.
    var script2 = Script.init(gpa);
    defer script2.list.deinit(gpa);
    try script2.addHandshake();
    try script2.addAttachAnswer(false);
    const second = try encodeEvent(gpa, "two", "0xB", 101);
    defer gpa.free(second);
    const transfer2_at = script2.here();
    try script2.addTransfer(1, second);
    try script2.addDetachAnswer();

    var gates1 = [_]Gate{
        .{ .at = script.begin_at, .after_frames = 2 },
        .{ .at = attachAnswerOffset(script.list.items, script.begin_at), .after_frames = Gate.manual },
    };
    var gates2 = [_]Gate{
        .{ .at = script2.begin_at, .after_frames = 2 },
        .{ .at = attachAnswerOffset(script2.list.items, script2.begin_at), .after_frames = Gate.manual },
        .{ .at = transfer2_at, .after_frames = 4 },
        .{ .at = script2.detach_at, .after_frames = 5 },
    };

    var fixture: Fixture = undefined;
    try fixture.start(gpa, io, try script.bytes(), &gates1, try script2.bytes(), &gates2);
    defer fixture.deinit(gpa);

    const rcv = try initReceiver(gpa, io, &fixture, &gates1[1], "0", null);
    defer rcv.deinit();

    // The first receive gets the first event, and the cursor holds its
    // offset, exclusive.
    var batch1 = try rcv.receiveBatch(1, 5000, null);
    defer batch1.deinit();
    try testing.expectEqual(@as(usize, 1), batch1.events.len);

    // The drop: the scripted peer ends the stream.
    fixture.peer.hold.set(io);
    try waitForConnectionDead(io, fixture.client);
    try io.sleep(.fromMilliseconds(50), .awake);

    // The CBS fake refuses the token: the re-dial of the recovery runs,
    // and the re-authorization of the fresh CBS client fails. The receive
    // surfaces the error, and the receiver stays without a link.
    fixture.cbs_transport.status_code = 401;

    const ReceiveRun = struct {
        receiver: *consumer_mod.PartitionReceiver,
        result: ?anyerror = null,
        batch: ?consumer_mod.ReceivedEventBatch = null,

        fn run(self: *@This()) void {
            const batch = self.receiver.receiveBatch(1, 5000, null) catch |err| {
                self.result = err;
                return;
            };
            self.batch = batch;
        }
    };
    var run2: ReceiveRun = .{ .receiver = rcv };
    var future2 = try io.concurrent(ReceiveRun.run, .{&run2});
    _ = future2.await(io);
    try testing.expect(run2.result != null);
    try testing.expect(run2.batch == null);

    // The endpoint is well again: the next receive re-dials nothing (the
    // bundle is live), re-authorizes the audience against the fresh CBS
    // client, and the re-attach lands on it. The re-attach runs in a
    // worker task, and the test patches its attach answer.
    fixture.cbs_transport.status_code = 202;

    var run3: ReceiveRun = .{ .receiver = rcv };
    var future3 = try io.concurrent(ReceiveRun.run, .{&run3});

    // The re-attach writes its attach frame on wire two as the third
    // frame: the re-dial of the failed receive already wrote the open and
    // the begin frame.
    try waitForFrames(io, &fixture.counter2, 3);
    const name2 = try attachNameOnWire(gpa, fixture.mock2.sent(), 1);
    defer gpa.free(name2);
    try patchAttachName(fixture.script2, name2);
    gates2[1].event.set(io);

    _ = future3.await(io);

    // The receive recovered: the batch carries the second event, and the
    // cursor advanced to its offset.
    try testing.expectEqual(@as(?anyerror, null), run3.result);
    var batch3 = run3.batch orelse return error.TestUnexpectedResult;
    defer batch3.deinit();
    try testing.expectEqual(@as(usize, 1), batch3.events.len);
    try testing.expectEqualStrings("two", batch3.events[0].body);
    try testing.expectEqualDeep(consumer_mod.EventPosition{
        .offset = .{ .value = "0xB", .inclusive = false },
    }, rcv.currentPosition());

    // Three put-token round trips: the init authorization, the failed
    // re-authorization of the fresh client, and the retry of the next
    // receive. The re-attach filter carries the resumed cursor.
    try testing.expectEqual(@as(usize, 3), fixture.cbs_transport.puts);
    var wire2 = try SentFrames.parse(gpa, fixture.mock2.sent());
    defer wire2.deinit();
    const reattach = blk: {
        for (wire2.frames.items) |frame| {
            const body = frame.body orelse continue;
            switch (body) {
                .attach => |a| break :blk a,
                else => continue,
            }
        }
        return error.TestUnexpectedResult;
    };
    const filter = reattach.source.?.filter orelse return error.TestUnexpectedResult;
    try testing.expect(filter[0].value == .described);
    try testing.expectEqualStrings(
        "amqp.annotation.x-opt-offset > '0xA'",
        filter[0].value.described.value.string,
    );
}

// -------------------------------------------------------------------------
// The terminal detach
// -------------------------------------------------------------------------

test "a terminal detach surfaces without retry" {
    const gpa = testing.allocator;
    const io = testing.io;
    var watchdog = startWatchdog(io);
    defer stopWatchdog(io, &watchdog);

    // Wire one: the handshake, the attach answer, and the stolen detach.
    var script = Script.init(gpa);
    defer script.list.deinit(gpa);
    try script.addHandshake();
    try script.addAttachAnswer(false);
    try script.addStolenDetach();

    var gates1 = [_]Gate{
        .{ .at = script.begin_at, .after_frames = 2 },
        .{ .at = attachAnswerOffset(script.list.items, script.begin_at), .after_frames = Gate.manual },
        .{ .at = script.detach_at, .after_frames = Gate.manual },
    };
    // Wire two: unused by this test, but the fixture needs it.
    var script2 = Script.init(gpa);
    defer script2.list.deinit(gpa);
    try script2.addHandshake();
    var gates2 = [_]Gate{.{ .at = script2.begin_at, .after_frames = 2 }};

    var fixture: Fixture = undefined;
    try fixture.start(gpa, io, try script.bytes(), &gates1, try script2.bytes(), &gates2);
    defer fixture.deinit(gpa);

    const rcv = try initReceiver(gpa, io, &fixture, &gates1[1], "0", null);
    defer rcv.deinit();

    // The displacement: the peer detaches the link with the stolen
    // condition. Open the gate, then read: the receive path walks the
    // condition and maps it to the terminal `ConsumerDisconnected`.
    gates1[2].event.set(io);

    var diag = errors.Diagnostic.init(gpa);
    defer diag.deinit();
    try testing.expectError(
        error.ConsumerDisconnected,
        rcv.receiveBatch(1, 5000, &diag),
    );
    try testing.expectEqualStrings("amqp:link:stolen", diag.condition.?);

    // Without retry: no re-attach reached the wire. The single attach
    // frame of the initial attach is the whole attach history, and the
    // recovery engine never ran a reconnect action.
    var sent = try SentFrames.parse(gpa, fixture.mock.sent());
    defer sent.deinit();
    try testing.expectEqual(@as(usize, 1), sent.count(.attach));
    // The second wire never opened: the terminal failure re-dials nothing.
    try testing.expectEqual(@as(usize, 0), fixture.mock2.sent().len);
}

// -------------------------------------------------------------------------
// The link detach during send
// -------------------------------------------------------------------------

test "a link detach during send recovers and the batch lands once" {
    const gpa = testing.allocator;
    const io = testing.io;
    var watchdog = startWatchdog(io);
    defer stopWatchdog(io, &watchdog);

    // The script of the send: the handshake, the first attach answer, the
    // credit flow, the forced detach that kills the first link, the second
    // attach answer, the second credit flow, the accepted disposition of
    // the resend, and the detach answer of the deinit detach.
    var script = Script.init(gpa);
    defer script.list.deinit(gpa);
    try script.addHandshake();
    const attach1_at = script.here();
    try script.addSenderAttachAnswer();
    try script.addRemoteFlow(10);
    const forced_detach_at = script.here();
    try script.addForcedDetach();
    const attach2_at = script.here();
    try script.addSenderAttachAnswer();
    try script.addRemoteFlow(10);
    const disposition_at = script.here();
    // The first sender consumed delivery id 0; the resend on the fresh
    // link carries id 1, the next id the session stamps.
    try script.addAcceptedDisposition(1);
    // The detach answer of the peer for the deinit detach of the fresh
    // sender: the eighth frame the code under test writes.
    try script.addDetachAnswer();

    // The gates, in script order: the begin answer opens after the open
    // and begin frames; the two attach answers are manual (the test
    // patches the generated names); the detach opens after the first
    // transfer (the fourth frame); the disposition opens after the second
    // transfer (the seventh frame); the final detach answer opens after
    // the deinit detach (the eighth frame). The frame model of the code
    // under test: open, begin, the first attach, the first transfer, the
    // detach the recovery sends for the dead link, the second attach, the
    // second transfer, and the deinit detach. The dead sender link runs
    // on a live session, so its best-effort detach reaches the wire.
    var gates = [_]Gate{
        .{ .at = script.begin_at, .after_frames = 2 },
        .{ .at = attach1_at, .after_frames = Gate.manual },
        .{ .at = forced_detach_at, .after_frames = 4 },
        .{ .at = attach2_at, .after_frames = Gate.manual },
        .{ .at = disposition_at, .after_frames = 7 },
        .{ .at = script.detach_at, .after_frames = 8 },
    };
    var script2 = Script.init(gpa);
    defer script2.list.deinit(gpa);
    try script2.addHandshake();
    var gates2 = [_]Gate{.{ .at = script2.begin_at, .after_frames = 2 }};

    var fixture: Fixture = undefined;
    try fixture.start(gpa, io, try script.bytes(), &gates, try script2.bytes(), &gates2);
    defer fixture.deinit(gpa);

    // The send runs in a worker task: it attaches the sender, sends the
    // batch, and recovers through the re-attach when the detach kills the
    // first link.
    const SendRun = struct {
        gpa: Allocator,
        io: Io,
        producer: *producer_mod.ProducerClient,
        result: ?anyerror = null,

        fn run(self: *@This()) void {
            var batch = self.producer.createBatch(.{}, null) catch |err| {
                self.result = err;
                return;
            };
            defer batch.deinit();
            const added = batch.tryAdd(.{ .body = "the-batch" }) catch |err| {
                self.result = err;
                return;
            };
            if (!added) {
                self.result = error.TestUnexpectedResult;
                return;
            }
            self.producer.send(batch, null) catch |err| {
                self.result = err;
            };
        }
    };

    const producer = try producer_mod.ProducerClient.init(gpa, io, fixture.client);
    defer producer.deinit();

    var run: SendRun = .{ .gpa = gpa, .io = io, .producer = producer };
    var future = try io.concurrent(SendRun.run, .{&run});

    // The first attach: patch the scripted answer with the name the code
    // under test generated.
    try waitForFrames(io, &fixture.counter, 3);
    const name1 = try attachNameOnWire(gpa, fixture.mock.sent(), 1);
    defer gpa.free(name1);
    try patchAttachName(fixture.script, name1);
    gates[1].event.set(io);

    // The recovery re-attach: the second attach frame is the sixth frame
    // the code under test writes (open, begin, attach, transfer, the
    // recovery detach, attach). The first transfer never landed: the
    // detach arrived before the peer settled it, and the resend carries
    // the same batch.
    try waitForFrames(io, &fixture.counter, 6);
    const name2 = try attachNameOnWire(gpa, fixture.mock.sent(), 2);
    defer gpa.free(name2);
    try patchAttachName(fixture.script, name2);
    gates[3].event.set(io);

    _ = future.await(io);

    // The send recovered and succeeded: the batch landed once, settled
    // accepted on the fresh link.
    try testing.expectEqual(@as(?anyerror, null), run.result);

    // The recovery re-attached: two attach frames and two CBS
    // authorizations, one per sender.
    var sent = try SentFrames.parse(gpa, fixture.mock.sent());
    defer sent.deinit();
    try testing.expectEqual(@as(usize, 2), sent.count(.attach));
    try testing.expectEqual(@as(usize, 2), fixture.cbs_transport.puts);

    // The batch went out twice on the wire: the first transfer died with
    // the forced detach before it settled, and the resend carried the
    // same payload. The scripted peer settled it once: the single
    // accepted disposition of the script is the whole settlement history,
    // so the batch landed exactly once.
    var transfers: usize = 0;
    var first_payload: ?[]const u8 = null;
    for (sent.frames.items, sent.payloads.items) |frame, payload| {
        const body = frame.body orelse continue;
        switch (body) {
            .transfer => {
                transfers += 1;
                if (transfers == 1) {
                    first_payload = payload;
                } else {
                    try testing.expectEqualStrings(first_payload.?, payload);
                }
            },
            else => {},
        }
    }
    try testing.expectEqual(@as(usize, 2), transfers);

    // The connection stayed alive: no re-dial ran, and wire two never
    // opened.
    try testing.expectEqual(@as(usize, 0), fixture.mock2.sent().len);
    try testing.expect(fixture.client.bundle.connection.failure() == null);
}

// -------------------------------------------------------------------------
// The recovery against a concurrent attach
// -------------------------------------------------------------------------

test "a recovery holds the sender cache against a concurrent attach" {
    const gpa = testing.allocator;
    const io = testing.io;
    var watchdog = startWatchdog(io);
    defer stopWatchdog(io, &watchdog);

    // The script of the wire: the handshake, the first attach answer, the
    // credit flow, the forced detach that kills the first link, the second
    // attach answer, the second credit flow, the accepted disposition of
    // the resend, the accepted disposition of the second task, and the
    // detach answer of the deinit detach.
    var script = Script.init(gpa);
    defer script.list.deinit(gpa);
    try script.addHandshake();
    const attach1_at = script.here();
    try script.addSenderAttachAnswer();
    try script.addRemoteFlow(10);
    const forced_detach_at = script.here();
    try script.addForcedDetach();
    const attach2_at = script.here();
    try script.addSenderAttachAnswer();
    try script.addRemoteFlow(10);
    const disposition1_at = script.here();
    try script.addAcceptedDisposition(1);
    const disposition2_at = script.here();
    try script.addAcceptedDisposition(2);
    try script.addDetachAnswer();

    // The gates, in script order: the begin answer opens after the open
    // and begin frames; the two attach answers are manual (the test
    // patches the generated names); the detach opens after the first
    // transfer (the fourth frame); the two dispositions open after the
    // two sends on the fresh link (the seventh and eighth frames, in
    // either order); the final detach answer opens after the deinit
    // detach (the ninth frame).
    var gates = [_]Gate{
        .{ .at = script.begin_at, .after_frames = 2 },
        .{ .at = attach1_at, .after_frames = Gate.manual },
        .{ .at = forced_detach_at, .after_frames = 4 },
        .{ .at = attach2_at, .after_frames = Gate.manual },
        .{ .at = disposition1_at, .after_frames = 7 },
        .{ .at = disposition2_at, .after_frames = 8 },
        .{ .at = script.detach_at, .after_frames = 9 },
    };
    // Wire two: unused by this test, but the fixture needs it.
    var script2 = Script.init(gpa);
    defer script2.list.deinit(gpa);
    try script2.addHandshake();
    var gates2 = [_]Gate{.{ .at = script2.begin_at, .after_frames = 2 }};

    var fixture: Fixture = undefined;
    try fixture.start(gpa, io, try script.bytes(), &gates, try script2.bytes(), &gates2);
    defer fixture.deinit(gpa);

    const producer = try producer_mod.ProducerClient.init(gpa, io, fixture.client);
    defer producer.deinit();

    // The two tasks: both target the hub path, so both borrow the one
    // sender of the path. The first send dies with the forced detach and
    // recovers; the second task reaches the sender map while the recovery
    // runs.
    const SendRun = struct {
        producer: *producer_mod.ProducerClient,
        result: ?anyerror = null,

        fn run(self: *@This()) void {
            var batch = self.producer.createBatch(.{}, null) catch |err| {
                self.result = err;
                return;
            };
            defer batch.deinit();
            const added = batch.tryAdd(.{ .body = "the-batch" }) catch |err| {
                self.result = err;
                return;
            };
            if (!added) {
                self.result = error.TestUnexpectedResult;
                return;
            }
            self.producer.send(batch, null) catch |err| {
                self.result = err;
            };
        }
    };

    var run_a: SendRun = .{ .producer = producer };
    var future_a = try io.concurrent(SendRun.run, .{&run_a});

    // The first attach: patch the scripted answer with the name the code
    // under test generated.
    try waitForFrames(io, &fixture.counter, 3);
    const name1 = try attachNameOnWire(gpa, fixture.mock.sent(), 1);
    defer gpa.free(name1);
    try patchAttachName(fixture.script, name1);
    gates[1].event.set(io);

    // The forced detach lands after the first transfer: the first send
    // fails, and the recovery removes the dead entry and re-attaches.
    // The re-attach stays gated, so the recovery holds the cache open.
    try waitForFrames(io, &fixture.counter, 6);
    const name2 = try attachNameOnWire(gpa, fixture.mock.sent(), 2);
    defer gpa.free(name2);
    try patchAttachName(fixture.script, name2);

    // The second task starts while the recovery holds the map: its
    // attach waits for the recovery to finish, so no frame of the second
    // task reaches the wire while the re-attach answer is gated. The
    // bound is generous: the task needs no I/O before its first frame,
    // so a frame that does not appear within 500 ms does not appear.
    var run_b: SendRun = .{ .producer = producer };
    var future_b = try io.concurrent(SendRun.run, .{&run_b});
    try io.sleep(.fromMilliseconds(500), .awake);
    try testing.expectEqual(
        @as(u32, 6),
        fixture.counter.frames.load(.acquire),
    );

    // The recovery completes: the resend lands on the fresh link, and the
    // second task proceeds on the sender the recovery attached.
    gates[3].event.set(io);

    future_a.await(io);
    future_b.await(io);

    // Both tasks succeeded on the shared cache: the recovery re-attached,
    // and the second send rode the fresh link.
    try testing.expectEqual(@as(?anyerror, null), run_a.result);
    try testing.expectEqual(@as(?anyerror, null), run_b.result);

    // The cache holds the one sender of the path: the recovery replaced
    // the dead entry, and the second task found it. No sender leaked and
    // none attached twice.
    try testing.expectEqual(@as(usize, 1), producer.senders.count());

    // The wire saw two attaches (the initial and the recovery) and three
    // transfers (the first send, the resend, the second task). The CBS
    // authorized twice: the second task found the sender in the map and
    // authorized nothing.
    var sent = try SentFrames.parse(gpa, fixture.mock.sent());
    defer sent.deinit();
    try testing.expectEqual(@as(usize, 2), sent.count(.attach));
    try testing.expectEqual(@as(usize, 3), sent.count(.transfer));
    try testing.expectEqual(@as(usize, 2), fixture.cbs_transport.puts);

    // The connection stayed alive: the forced detach was link level, no
    // re-dial ran, and wire two never opened.
    try testing.expectEqual(@as(usize, 0), fixture.mock2.sent().len);
}

test "two sends on one path recover together after a forced detach" {
    const gpa = testing.allocator;
    const io = testing.io;
    var watchdog = startWatchdog(io);
    defer stopWatchdog(io, &watchdog);

    // The script of the wire: the handshake, the attach answer, the credit
    // flow, the forced detach that kills the link, the recovery attach
    // answer, the credit flow of the fresh link, the accepted dispositions
    // of the two resends, and the detach answer of the deinit detach. The
    // session stamps the delivery ids: the two first sends carry ids 0 and
    // 1, the two resends carry ids 2 and 3, in either order.
    var script = Script.init(gpa);
    defer script.list.deinit(gpa);
    try script.addHandshake();
    const attach1_at = script.here();
    try script.addSenderAttachAnswer();
    try script.addRemoteFlow(10);
    const forced_detach_at = script.here();
    try script.addForcedDetach();
    const attach2_at = script.here();
    try script.addSenderAttachAnswer();
    try script.addRemoteFlow(10);
    const disposition2_at = script.here();
    try script.addAcceptedDisposition(2);
    const disposition3_at = script.here();
    try script.addAcceptedDisposition(3);
    try script.addDetachAnswer();

    // The gates, in script order: the begin answer opens after the open
    // and begin frames; the two attach answers are manual (the test
    // patches the generated names); the detach opens after the two
    // transfers (the fifth frame); the two dispositions open after the
    // two resends (the eighth and ninth frames); the final detach answer
    // opens after the deinit detach (the tenth frame).
    var gates = [_]Gate{
        .{ .at = script.begin_at, .after_frames = 2 },
        .{ .at = attach1_at, .after_frames = Gate.manual },
        .{ .at = forced_detach_at, .after_frames = 5 },
        .{ .at = attach2_at, .after_frames = Gate.manual },
        .{ .at = disposition2_at, .after_frames = 8 },
        .{ .at = disposition3_at, .after_frames = 9 },
        .{ .at = script.detach_at, .after_frames = 10 },
    };
    // Wire two: unused by this test, but the fixture needs it.
    var script2 = Script.init(gpa);
    defer script2.list.deinit(gpa);
    try script2.addHandshake();
    var gates2 = [_]Gate{.{ .at = script2.begin_at, .after_frames = 2 }};

    var fixture: Fixture = undefined;
    try fixture.start(gpa, io, try script.bytes(), &gates, try script2.bytes(), &gates2);
    defer fixture.deinit(gpa);

    const producer = try producer_mod.ProducerClient.init(gpa, io, fixture.client);
    defer producer.deinit();

    // The two tasks: both target the hub path, so both borrow the one
    // sender of the path. The forced detach kills that sender while both
    // sends wait for the disposition, and both sends recover.
    const SendRun = struct {
        producer: *producer_mod.ProducerClient,
        result: ?anyerror = null,

        fn run(self: *@This()) void {
            var batch = self.producer.createBatch(.{}, null) catch |err| {
                self.result = err;
                return;
            };
            defer batch.deinit();
            const added = batch.tryAdd(.{ .body = "the-batch" }) catch |err| {
                self.result = err;
                return;
            };
            if (!added) {
                self.result = error.TestUnexpectedResult;
                return;
            }
            self.producer.send(batch, null) catch |err| {
                self.result = err;
            };
        }
    };

    var run_a: SendRun = .{ .producer = producer };
    var future_a = try io.concurrent(SendRun.run, .{&run_a});

    // The first attach: patch the scripted answer with the name the code
    // under test generated.
    try waitForFrames(io, &fixture.counter, 3);
    const name1 = try attachNameOnWire(gpa, fixture.mock.sent(), 1);
    defer gpa.free(name1);
    try patchAttachName(fixture.script, name1);
    gates[1].event.set(io);

    // The first transfer is written, so the sender sits in the map: the
    // second task finds it and sends on it instead of attaching again.
    try waitForFrames(io, &fixture.counter, 4);
    var run_b: SendRun = .{ .producer = producer };
    var future_b = try io.concurrent(SendRun.run, .{&run_b});

    // The second transfer lands, and the forced detach gate opens after
    // it: the link dies while both sends wait for the disposition.
    try waitForFrames(io, &fixture.counter, 5);

    // The recovery re-attaches under the sender map lock: the test holds
    // the attach answer gated, so the second recovery waits for the first
    // to finish instead of racing it.
    try waitForFrames(io, &fixture.counter, 7);
    const name2 = try attachNameOnWire(gpa, fixture.mock.sent(), 2);
    defer gpa.free(name2);
    try patchAttachName(fixture.script, name2);
    gates[3].event.set(io);

    future_a.await(io);
    future_b.await(io);

    // Both sends recovered and succeeded: one task re-attached the fresh
    // sender, and the other found it in the map and rode it.
    try testing.expectEqual(@as(?anyerror, null), run_a.result);
    try testing.expectEqual(@as(?anyerror, null), run_b.result);

    // The cache holds the one sender of the path: the recovery replaced
    // the dead entry once, and the second recovery read the fresh entry.
    // No sender leaked and none attached twice.
    try testing.expectEqual(@as(usize, 1), producer.senders.count());

    // The wire saw two attaches (the initial and the recovery) and four
    // transfers (the two first sends and the two resends). The CBS
    // authorized twice: the second task found the sender in the map and
    // authorized nothing.
    var sent = try SentFrames.parse(gpa, fixture.mock.sent());
    defer sent.deinit();
    try testing.expectEqual(@as(usize, 2), sent.count(.attach));
    try testing.expectEqual(@as(usize, 4), sent.count(.transfer));
    try testing.expectEqual(@as(usize, 2), fixture.cbs_transport.puts);

    // The connection stayed alive: the forced detach was link level, no
    // re-dial ran, and wire two never opened.
    try testing.expectEqual(@as(usize, 0), fixture.mock2.sent().len);
}

// -------------------------------------------------------------------------
// The sender lifetime after a recovery (issue #83)
// -------------------------------------------------------------------------

/// An allocator that records the addresses it frees, with a sequence
/// number per free.
///
/// The issue #83 tests ask it one question: was the address of a retired
/// sender freed since a marker the test took before the sender attached?
/// The sequence number keeps the answer immune to address reuse: a free
/// that predates the marker cannot describe the sender, and a sender that
/// was freed and whose address a later allocation reused still carries
/// its free. The allocator delegates every operation to the testing
/// allocator, so the leak check of the test still runs.
const TrackingAllocator = struct {
    io: Io,
    inner: std.mem.Allocator,
    mutex: Io.Mutex = .init,
    /// The number of frees recorded so far. Every free takes the next
    /// number, so a marker compares against a total order.
    seq: usize = 0,
    freed: std.ArrayListUnmanaged(FreeRecord) = .empty,

    const FreeRecord = struct {
        addr: usize,
        seq: usize,
    };

    fn init(io: Io, inner: std.mem.Allocator) TrackingAllocator {
        return .{ .io = io, .inner = inner };
    }

    /// The allocator interface the code under test runs on.
    fn allocator(self: *TrackingAllocator) std.mem.Allocator {
        return .{ .ptr = self, .vtable = &.{
            .alloc = allocImpl,
            .resize = resizeImpl,
            .remap = remapImpl,
            .free = freeImpl,
        } };
    }

    /// A marker of the free sequence: a test takes it before the sender
    /// it watches attaches, and asks `wasFreedSince` about the frees
    /// after it.
    fn freeMark(self: *TrackingAllocator) usize {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        return self.seq;
    }

    /// True when `addr` was freed after the marker `mark`.
    fn wasFreedSince(self: *TrackingAllocator, addr: usize, mark: usize) bool {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        for (self.freed.items) |record| {
            if (record.addr == addr and record.seq > mark) return true;
        }
        return false;
    }

    fn allocImpl(
        ptr: *anyopaque,
        len: usize,
        alignment: std.mem.Alignment,
        ret_addr: usize,
    ) ?[*]u8 {
        const self: *TrackingAllocator = @ptrCast(@alignCast(ptr));
        return std.mem.Allocator.rawAlloc(self.inner, len, alignment, ret_addr);
    }

    fn resizeImpl(
        ptr: *anyopaque,
        memory: []u8,
        alignment: std.mem.Alignment,
        new_len: usize,
        ret_addr: usize,
    ) bool {
        const self: *TrackingAllocator = @ptrCast(@alignCast(ptr));
        return std.mem.Allocator.rawResize(self.inner, memory, alignment, new_len, ret_addr);
    }

    fn remapImpl(
        ptr: *anyopaque,
        memory: []u8,
        alignment: std.mem.Alignment,
        new_len: usize,
        ret_addr: usize,
    ) ?[*]u8 {
        const self: *TrackingAllocator = @ptrCast(@alignCast(ptr));
        return std.mem.Allocator.rawRemap(self.inner, memory, alignment, new_len, ret_addr);
    }

    fn freeImpl(
        ptr: *anyopaque,
        memory: []u8,
        alignment: std.mem.Alignment,
        ret_addr: usize,
    ) void {
        const self: *TrackingAllocator = @ptrCast(@alignCast(ptr));
        self.mutex.lockUncancelable(self.io);
        // The record list allocates through the inner allocator, so a
        // failed append drops the record but never the block itself.
        self.seq += 1;
        self.freed.append(self.inner, .{
            .addr = @intFromPtr(memory.ptr),
            .seq = self.seq,
        }) catch {};
        self.mutex.unlock(self.io);
        std.mem.Allocator.rawFree(self.inner, memory, alignment, ret_addr);
    }
};

test "a retired sender survives until its last borrower releases it" {
    const gpa_inner = testing.allocator;
    const io = testing.io;
    var tracker = TrackingAllocator.init(io, gpa_inner);
    defer tracker.freed.deinit(tracker.inner);
    const gpa = tracker.allocator();
    var watchdog = startWatchdog(io);
    defer stopWatchdog(io, &watchdog);

    // The script of the wire: the handshake, the first attach answer, the
    // credit flow, the two transfers of the two borrowers, the forced
    // detach that kills the shared link, the recovery detach, the recovery
    // attach answer, the credit flow of the fresh link, the two accepted
    // dispositions of the two resends, and the detach answer of the deinit
    // detach.
    var script = Script.init(gpa);
    defer script.list.deinit(gpa);
    try script.addHandshake();
    const attach1_at = script.here();
    try script.addSenderAttachAnswer();
    try script.addRemoteFlow(10);
    const forced_detach_at = script.here();
    try script.addForcedDetach();
    const attach2_at = script.here();
    try script.addSenderAttachAnswer();
    try script.addRemoteFlow(10);
    const disposition2_at = script.here();
    try script.addAcceptedDisposition(2);
    const disposition3_at = script.here();
    try script.addAcceptedDisposition(3);
    try script.addDetachAnswer();

    // The gates, in script order: the begin answer opens after the open
    // and begin frames; the two attach answers are manual (the test
    // patches the generated names); the forced detach opens after the two
    // transfers (the fifth frame); the two dispositions open after the two
    // resends (the eighth and ninth frames); the final detach answer opens
    // after the deinit detach (the tenth frame).
    var gates = [_]Gate{
        .{ .at = script.begin_at, .after_frames = 2 },
        .{ .at = attach1_at, .after_frames = Gate.manual },
        .{ .at = forced_detach_at, .after_frames = 5 },
        .{ .at = attach2_at, .after_frames = Gate.manual },
        .{ .at = disposition2_at, .after_frames = 8 },
        .{ .at = disposition3_at, .after_frames = 9 },
        .{ .at = script.detach_at, .after_frames = 10 },
    };
    // Wire two: unused by this test, but the fixture needs it.
    var script2 = Script.init(gpa);
    defer script2.list.deinit(gpa);
    try script2.addHandshake();
    var gates2 = [_]Gate{.{ .at = script2.begin_at, .after_frames = 2 }};

    var fixture: Fixture = undefined;
    try fixture.start(gpa, io, try script.bytes(), &gates, try script2.bytes(), &gates2);
    defer fixture.deinit(gpa);

    const producer = try producer_mod.ProducerClient.init(gpa, io, fixture.client);
    defer producer.deinit();

    // The two tasks: both target the hub path, so both borrow the one
    // sender of the path. The forced detach kills the shared link while
    // both sends wait for the disposition, and both sends recover.
    const SendRun = struct {
        producer: *producer_mod.ProducerClient,
        result: ?anyerror = null,

        fn run(self: *@This()) void {
            var batch = self.producer.createBatch(.{}, null) catch |err| {
                self.result = err;
                return;
            };
            defer batch.deinit();
            const added = batch.tryAdd(.{ .body = "the-batch" }) catch |err| {
                self.result = err;
                return;
            };
            if (!added) {
                self.result = error.TestUnexpectedResult;
                return;
            }
            self.producer.send(batch, null) catch |err| {
                self.result = err;
            };
        }
    };

    // The free marker goes before the first task starts: the old sender
    // attaches inside it, so every free that predates the marker belongs
    // to the fixture setup and cannot describe the sender. The observation
    // below compares against the marker, which keeps it immune to the
    // underlying allocator reusing a setup address for the sender.
    const free_mark = tracker.freeMark();

    var run_a: SendRun = .{ .producer = producer };
    var future_a = try io.concurrent(SendRun.run, .{&run_a});

    // The first attach: patch the scripted answer with the name the code
    // under test generated.
    try waitForFrames(io, &fixture.counter, 3);
    const name1 = try attachNameOnWire(gpa, fixture.mock.sent(), 1);
    defer gpa.free(name1);
    try patchAttachName(fixture.script, name1);
    gates[1].event.set(io);

    // The first transfer lands, so the sender sits in the map: the second
    // task finds it and borrows the same sender instead of attaching
    // again. The test reads the sender pointer here, before the second
    // transfer can open the detach gate: the entry cannot be retired yet,
    // because the second send has not started.
    try waitForFrames(io, &fixture.counter, 4);
    const old_sender = producer.senders.get(test_hub).?.sender;
    const old_addr = @intFromPtr(old_sender);
    var run_b: SendRun = .{ .producer = producer };
    var future_b = try io.concurrent(SendRun.run, .{&run_b});

    // The second transfer lands, and the forced detach gate opens after
    // it: the shared link dies while both sends wait for the disposition.
    try waitForFrames(io, &fixture.counter, 5);

    // One of the two tasks owns the recovery and writes the re-attach;
    // the other blocks on the sender map lock and cannot leave its retry
    // loop until the recovery finishes, so both borrows provably outlive
    // the recovery. The wait below reads the wire directly instead of the
    // frame counter: the recovery detach frame depends on which task wins
    // the race to write it, the router and the recovery, so the frame
    // model is not stable across schedulers. The second attach frame, in
    // contrast, is written only inside the recovery re-attach, and the
    // peer answer of it stays gated, so the frame proves the recovery
    // runs and holds the map lock while the gate stays closed. The
    // observation is the negative test of issue #83: before the fix the
    // recovery frees the sender before it re-attaches, so the observation
    // is false once the frame lands; after the fix the sender is retired,
    // not freed, and stays alive until the last release. The test
    // captures the observation now, then opens the gate and awaits both
    // tasks before asserting it, so the teardown never runs underneath a
    // live task.
    var name2: ?[]const u8 = null;
    var waited: usize = 0;
    while (name2 == null) : (waited += 1) {
        if (waited == 5000) return error.Timeout;
        name2 = attachNameOnWire(gpa, fixture.mock.sent(), 2) catch null;
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    const fresh_name = name2.?;
    defer gpa.free(fresh_name);
    try patchAttachName(fixture.script, fresh_name);
    const old_still_live = !tracker.wasFreedSince(old_addr, free_mark);

    // The recovery completes: the resend lands on the fresh link, and the
    // blocked borrower rides the fresh entry too.
    gates[3].event.set(io);

    future_a.await(io);
    future_b.await(io);

    // The retired sender stayed alive while both borrowers held it.
    try testing.expect(old_still_live);

    // Both sends recovered and succeeded: one task re-attached the fresh
    // sender, and the other found it in the map and rode it.
    try testing.expectEqual(@as(?anyerror, null), run_a.result);
    try testing.expectEqual(@as(?anyerror, null), run_b.result);

    // The cache holds the one sender of the path: the recovery replaced
    // the retired entry once, and the second borrower found the fresh
    // entry. No sender attached twice.
    try testing.expectEqual(@as(usize, 1), producer.senders.count());

    // The deferred free ran: the last borrower release freed the retired
    // sender, so the retention is bounded. The leak check of the test
    // covers the rest.
    try testing.expect(tracker.wasFreedSince(old_addr, free_mark));

    // The wire saw two attaches (the initial and the recovery) and four
    // transfers (the two first sends and the two resends). The CBS
    // authorized twice: the second task found the sender in the map and
    // authorized nothing.
    var sent = try SentFrames.parse(gpa, fixture.mock.sent());
    defer sent.deinit();
    try testing.expectEqual(@as(usize, 2), sent.count(.attach));
    try testing.expectEqual(@as(usize, 4), sent.count(.transfer));
    try testing.expectEqual(@as(usize, 2), fixture.cbs_transport.puts);

    // The connection stayed alive: the forced detach was link level, no
    // re-dial ran, and wire two never opened.
    try testing.expectEqual(@as(usize, 0), fixture.mock2.sent().len);
}

// -------------------------------------------------------------------------
// The audience leak of the authorize failure (issue #87)
// -------------------------------------------------------------------------

test "the authorize failure of the first attach frees the audience" {
    const gpa = testing.allocator;
    const io = testing.io;
    var watchdog = startWatchdog(io);
    defer stopWatchdog(io, &watchdog);

    // Wire one: the handshake. The first batch attaches its sender, and the
    // CBS authorization of the audience runs before the attach frame, so a
    // refused put token fails the attach before the wire carries it.
    var script = Script.init(gpa);
    defer script.list.deinit(gpa);
    try script.addHandshake();
    var gates = [_]Gate{.{ .at = script.begin_at, .after_frames = 2 }};

    // Wire two: unused by this test, but the fixture needs it.
    var script2 = Script.init(gpa);
    defer script2.list.deinit(gpa);
    try script2.addHandshake();
    var gates2 = [_]Gate{.{ .at = script2.begin_at, .after_frames = 2 }};

    var fixture: Fixture = undefined;
    try fixture.start(gpa, io, try script.bytes(), &gates, try script2.bytes(), &gates2);
    defer fixture.deinit(gpa);

    const producer = try producer_mod.ProducerClient.init(gpa, io, fixture.client);
    defer producer.deinit();

    // The CBS fake refuses the token: the authorization of the first attach
    // fails with Unauthorized.
    fixture.cbs_transport.status_code = 401;

    // The batch build attaches the sender, which authorizes the audience.
    // The authorize fails, so the build returns the error, and the audience
    // of the failed attempt must not outlive the call. The testing allocator
    // reports a leak when the audience allocation stays allocated past the
    // teardown of the test.
    try testing.expectError(error.Unauthorized, producer.createBatch(.{}, null));

    // The failed attempt left no audience record in the producer.
    try testing.expectEqual(@as(usize, 0), producer.audiences.items.len);
}
