//! The request/response pair of links.
//!
//! AMQP 1.0 has no request/response primitive. The pattern is a convention
//! built from two links and a correlation id: one sender that carries the
//! request to the node, one receiver that carries the response back, and a
//! message-id on the request that the remote peer echoes in the
//! correlation-id of the response.
//!
//! This file holds that convention as `RpcLink`. The call `open` attaches one
//! sender with the node address as its `target.address`, and one receiver
//! with the node address as its `source.address` and a unique client reply
//! address as its `target.address`. The receiver attaches with auto-accept
//! and with credit. The call `request` sets `properties.message-id` from a
//! counter, sets `properties.reply-to` to the reply address, sends the
//! message, and returns the response whose `correlation-id` equals the
//! request's message-id. A table of pending requests, keyed by message-id,
//! lets concurrent callers on one link each get their own response.
//!
//! Specification:
//! OASIS AMQP Version 1.0 Part 3: Messaging, sections 3.2.4 (the message-id,
//! reply-to, and correlation-id fields) and 3.5.2.
//! https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-messaging-v1.0-os.html
//!
//! This file names no vendor concept. The caller supplies the node address,
//! the link properties, and the capabilities. The names of the request and
//! response nodes of any service live in the layer above this one.
//!
//! # The tasks
//!
//! `open` starts one route task in a group of its own. The task is the only
//! code that takes deliveries from the receiver link. It reads the
//! correlation-id of each delivery and hands the delivery to the request that
//! waits for it.
//!
//! # The order of the calls
//!
//! **Call `RpcLink.deinit` before `Session.deinit`.** The two links follow
//! the rule of every other link: the memory of their queues must stay valid
//! until `Session.deinit` returns. `RpcLink.deinit` frees both links, so it
//! must run first. The defer statements of a caller give that order for free
//! when the caller opens the pair after it begins the session.
//!
//! # The locks
//!
//! One lock guards one thing: `pending_mutex` guards the table of pending
//! requests. The route task takes it when it fills a result, and `request`
//! takes it when it inserts an entry, polls it, and removes it. Neither path
//! holds the lock while it waits, so no cycle exists.

const std = @import("std");

const framing = @import("framing.zig");
const link_mod = @import("link.zig");
const message_mod = @import("message.zig");
const performatives = @import("performatives.zig");
const receiver_mod = @import("receiver.zig");
const sender_mod = @import("sender.zig");
const session_mod = @import("session.zig");

const Allocator = std.mem.Allocator;
const Deadline = link_mod.Deadline;
const Delivery = receiver_mod.Delivery;
const Io = std.Io;
const Message = message_mod.Message;
const Properties = message_mod.Properties;
const Session = session_mod.Session;
const Value = @import("types.zig").Value;
const Writer = std.Io.Writer;

// -------------------------------------------------------------------------
// The errors
// -------------------------------------------------------------------------

/// The errors of `RpcLink.open`.
pub const OpenError = sender_mod.AttachError || receiver_mod.AttachError ||
    Io.ConcurrentError;

/// The errors of `RpcLink.request`.
pub const RequestError = sender_mod.SendError || message_mod.EncodeError ||
    Io.Cancelable || error{
    /// The response did not arrive within the timeout of the call. The call
    /// gives this error for both ends of the wait: the disposition of the
    /// request delivery and the response itself. A timeout removes the
    /// pending entry, so a late response reaches no caller.
    RequestTimeout,
};

// -------------------------------------------------------------------------
// The options
// -------------------------------------------------------------------------

/// The arguments of `RpcLink.open`.
pub const Options = struct {
    /// The arguments that the attach frame of every link carries. `address`
    /// becomes the node address: the `target.address` of the sender and the
    /// `source.address` of the receiver. The name of the link becomes the
    /// `source.address` of the sender alone, because the name of the receiver
    /// link comes from `reply_address`.
    link: link_mod.Options,
    /// The address that receives the responses. The value becomes the name
    /// of the receiver link and its `target.address`, and `request` writes it
    /// into `properties.reply-to` of every request. A null value generates a
    /// unique random address, which is what the pattern asks of a client that
    /// holds no reply node of its own.
    reply_address: ?[]const u8 = null,
    /// The number of messages that the receiver asks for, which is the credit
    /// the receiver grants to the remote sender. Section 2.6.9.
    prefetch: u32 = receiver_mod.default_prefetch,
};

// -------------------------------------------------------------------------
// The pending request
// -------------------------------------------------------------------------

/// One request that waits for its response.
///
/// The `request` that owns the call holds this value on its own stack, and it
/// removes the entry from the table before it returns, so the route task
/// never writes to a stack frame that is gone.
const Pending = struct {
    /// The event that the route task sets when the response arrives.
    done: Io.Event = .unset,
    /// The response, or null while the request waits. The value moves here
    /// from the route task, and the waiting `request` takes it back out.
    result: ?Delivery = null,
};

// -------------------------------------------------------------------------
// The request/response pair
// -------------------------------------------------------------------------

/// One request/response pair of links: one sender and one receiver on a
/// single node address, with message-id correlation.
///
/// Build it with `open` and free it with `deinit`. The value must not move,
/// because the route task holds a pointer into it, so `open` puts it on the
/// heap.
pub const RpcLink = struct {
    gpa: Allocator,
    io: Io,
    /// The sender that carries the requests to the node.
    sender: *sender_mod.Sender,
    /// The receiver that carries the responses from the node.
    receiver: *receiver_mod.Receiver,

    /// The next message-id. The counter starts at one, because a zero could
    /// read as "no id" at the far end.
    next_message_id: std.atomic.Value(u64),

    /// The lock that guards `pending`.
    pending_mutex: Io.Mutex,
    /// The requests that wait for a response, keyed by message-id.
    pending: std.AutoHashMapUnmanaged(u64, *Pending),

    /// The group that holds the route task.
    group: Io.Group,

    // ---------------------------------------------------------------------
    // The open handshake
    // ---------------------------------------------------------------------

    /// Attaches the pair of links to `session` on the node address.
    ///
    /// The call attaches one sender with `options.link.address` as its
    /// `target.address`, and one receiver with the same address as its
    /// `source.address`. The receiver attaches with auto-accept and with the
    /// credit of `options.prefetch`, and its `target.address`, which is also
    /// its link name, becomes the reply address. The caller owns every slice
    /// of `options`, and the slices must live until this call returns.
    ///
    /// The result points to heap memory. Free it with `deinit`, before
    /// `Session.deinit`.
    pub fn open(session: *Session, options: Options) OpenError!*RpcLink {
        const gpa = session.gpa;
        const io = session.io;

        const self = try gpa.create(RpcLink);
        errdefer gpa.destroy(self);

        self.* = .{
            .gpa = gpa,
            .io = io,
            .sender = undefined,
            .receiver = undefined,
            .next_message_id = .init(1),
            .pending_mutex = .init,
            .pending = .empty,
            .group = .init,
        };

        self.sender = try sender_mod.Sender.attach(session, .{
            .link = options.link,
        });
        errdefer self.sender.deinit();

        // The reply address is the name of the receiver link, and the session
        // keys every link by its name, so the two links must not share the
        // name of `options.link`. A caller that names the sender link still
        // gets a generated reply address unless it names one.
        var reply_link = options.link;
        reply_link.name = options.reply_address;

        self.receiver = try receiver_mod.Receiver.attach(session, .{
            .link = reply_link,
            .prefetch = options.prefetch,
            // Section 2.7.5 lets a receiver with rcv-settle-mode first settle
            // a delivery as soon as it has arrived, and a response carries no
            // state that a caller changes.
            .auto_accept = true,
        });
        errdefer self.receiver.deinit();

        try self.group.concurrent(io, route, .{self});
        return self;
    }

    /// Frees the pair.
    ///
    /// The call ends the receiver link, stops the route task, waits for it,
    /// frees the responses that arrived after their request gave up, ends the
    /// sender, and frees every allocation, including `self`. It sends no
    /// detach frames, so detach each link first for an orderly close.
    ///
    /// Call it before `Session.deinit`.
    ///
    /// No other call on this pair may run at the same time. A `request` that
    /// is still in flight reads memory that this call frees. Let it return
    /// first.
    pub fn deinit(self: *RpcLink) void {
        // End the receiver link first. The failure wakes the route task,
        // which then leaves its wait in `receiver.receive` and returns.
        self.receiver.link.deinit();
        // Wait for the route task, so that no task touches the two links
        // after this call frees them.
        self.group.cancel(self.io);

        // Free a response that the route task filled in after its request
        // gave up, because no other task reads that memory.
        self.pending_mutex.lockUncancelable(self.io);
        var it = self.pending.valueIterator();
        while (it.next()) |entry| {
            const pending = entry.*;
            if (pending.result) |delivery| delivery.deinit();
            pending.result = null;
        }
        self.pending.deinit(self.gpa);

        self.receiver.deinit();
        self.sender.deinit();
        self.gpa.destroy(self);
    }

    // ---------------------------------------------------------------------
    // The state that a caller reads
    // ---------------------------------------------------------------------

    /// Returns the address that receives the responses, which is also the
    /// `reply-to` value that every request carries.
    ///
    /// The slice lives until `deinit` returns.
    pub fn replyAddress(self: *RpcLink) []const u8 {
        return self.receiver.link.name;
    }

    /// Returns the reason that the receiver link ended, or null while it
    /// runs. The receiver carries the responses, so this is the failure that
    /// a waiting `request` reports.
    ///
    /// The two slices of the result live until `deinit` returns.
    pub fn failure(self: *RpcLink) ?link_mod.Failure {
        return self.receiver.link.failure();
    }

    // ---------------------------------------------------------------------
    // The request path
    // ---------------------------------------------------------------------

    /// Sends one request and returns the response that names it.
    ///
    /// The call sets `properties.message-id` from a counter and
    /// `properties.reply-to` to the reply address, which replaces both values
    /// that `message` carries. It then encodes the message, sends it with
    /// `Sender.send`, and waits for the response whose `correlation-id`
    /// equals the message-id. The outcome of the request delivery is
    /// discarded, because the pattern reports success in the response alone;
    /// a delivery that the node refuses surfaces as `error.RequestTimeout`.
    ///
    /// The result owns its memory. Free it with `Delivery.deinit`.
    ///
    /// The call returns `error.RequestTimeout` when the disposition of the
    /// request or the response does not arrive within `timeout`. A timeout
    /// removes the pending entry, so a late response reaches no caller, and
    /// the response that arrives after it is dropped.
    pub fn request(self: *RpcLink, message: Message, timeout: Io.Timeout) RequestError!Delivery {
        const deadline: Deadline = .start(self.io, timeout);

        const id = self.next_message_id.fetchAdd(1, .monotonic);

        var stamped = message;
        var properties = message.properties orelse Properties{};
        properties.message_id = .{ .ulong = id };
        properties.reply_to = .{ .string = self.replyAddress() };
        stamped.properties = properties;

        const size = try stamped.encodedSize();
        const bytes = try self.gpa.alloc(u8, size);
        defer self.gpa.free(bytes);
        var writer: Writer = .fixed(bytes);
        try stamped.encode(&writer);

        // The entry must hold the request before the transfer reaches the
        // wire, or the response of the remote peer arrives with no entry to
        // fill.
        var pending: Pending = .{};
        try self.remember(id, &pending);

        const outcome = self.sender.send(bytes, .{
            .timeout = deadline.timeout(),
        }) catch |err| {
            self.forget(id);
            if (err == error.Timeout) return error.RequestTimeout;
            return err;
        };
        outcome.deinit();

        return self.awaitResponse(id, &pending, deadline);
    }

    /// Inserts one entry into the table of pending requests.
    fn remember(self: *RpcLink, id: u64, pending: *Pending) RequestError!void {
        self.pending_mutex.lockUncancelable(self.io);
        defer self.pending_mutex.unlock(self.io);

        try self.pending.ensureUnusedCapacity(self.gpa, 1);
        self.pending.putAssumeCapacity(id, pending);
    }

    /// Removes one entry from the table of pending requests.
    fn forget(self: *RpcLink, id: u64) void {
        self.pending_mutex.lockUncancelable(self.io);
        defer self.pending_mutex.unlock(self.io);

        _ = self.pending.remove(id);
    }

    /// Waits for the response of one request.
    fn awaitResponse(
        self: *RpcLink,
        id: u64,
        pending: *Pending,
        deadline: Deadline,
    ) RequestError!Delivery {
        while (true) {
            switch (self.pollResponse(id, pending, deadline)) {
                .ready => |delivery| return delivery,
                .failed => |err| return err,
                .waiting => {},
            }
            pending.done.waitTimeout(self.io, deadline.timeout()) catch |err| switch (err) {
                error.Canceled => {
                    self.forget(id);
                    return error.Canceled;
                },
                // The call reports a spurious wakeup as a timeout too, so the
                // loop reads the clock itself.
                error.Timeout => {},
            };
        }
    }

    /// What one look at the state of a request found.
    const Poll = union(enum) {
        /// The response arrived, and the caller owns it now.
        ready: Delivery,
        /// The request still waits for its response.
        waiting,
        /// The wait ended, and no response reached the caller.
        failed: RequestError,
    };

    /// Reads the state of one request, and takes the entry out of the table
    /// when the wait ends.
    ///
    /// The call decides while it holds `pending_mutex`, which the route task
    /// takes too. A response that arrives at the moment of a timeout
    /// therefore either reaches the caller or is dropped by the route task,
    /// so no delivery goes unread and unfreed.
    fn pollResponse(self: *RpcLink, id: u64, pending: *Pending, deadline: Deadline) Poll {
        self.pending_mutex.lockUncancelable(self.io);
        defer self.pending_mutex.unlock(self.io);

        if (pending.result) |delivery| {
            pending.result = null;
            _ = self.pending.remove(id);
            return .{ .ready = delivery };
        }

        const reason: RequestError = if (self.receiver.failure()) |f|
            f.err
        else if (deadline.passed(self.io))
            error.RequestTimeout
        else
            return .waiting;

        _ = self.pending.remove(id);
        return .{ .failed = reason };
    }

    // ---------------------------------------------------------------------
    // The route task
    // ---------------------------------------------------------------------

    /// Takes deliveries from the receiver link until the link ends.
    ///
    /// Any error from the receiver ends the task. The waiters of `request`
    /// read the reason from the link, which is sticky, so no second report
    /// exists to make.
    fn route(self: *RpcLink) void {
        while (true) {
            const delivery = self.receiver.receive(.none) catch return;
            self.deliver(delivery orelse continue);
        }
    }

    /// Hands one response to the request that its correlation-id names, and
    /// drops the delivery when no request waits for it.
    ///
    /// The message-ids of this module are ulong values, so the correlation
    /// matches on a ulong alone. A response that names another type reaches
    /// no caller.
    fn deliver(self: *RpcLink, delivery: Delivery) void {
        const properties = delivery.message.properties orelse return delivery.deinit();
        const correlation = properties.correlation_id orelse return delivery.deinit();
        const id = switch (correlation) {
            .ulong => |value| value,
            else => return delivery.deinit(),
        };

        self.pending_mutex.lockUncancelable(self.io);
        defer self.pending_mutex.unlock(self.io);

        const pending = (self.pending.getPtr(id) orelse return delivery.deinit()).*;
        // A response for a request that already gave up, or a second response
        // for one request, reaches no caller.
        if (pending.result != null) return delivery.deinit();

        // The ownership of the delivery moves to the waiting `request`.
        pending.result = delivery;
        pending.done.set(self.io);
    }
};

// -------------------------------------------------------------------------
// The tests
// -------------------------------------------------------------------------

const testing = std.testing;
const test_peer = @import("test_peer.zig");
const Connection = @import("connection.zig").Connection;
const Gate = test_peer.Gate;
const Peer = test_peer.Peer;
const SentFrame = test_peer.SentFrame;
const SentFrames = test_peer.SentFrames;
const appendFrame = test_peer.appendFrame;
const remoteBegin = test_peer.remoteBegin;
const scriptOpen = test_peer.scriptOpen;
const startWatchdog = test_peer.startWatchdog;
const stopWatchdog = test_peer.stopWatchdog;

/// The attach frame that the remote peer answers with. The peer plays the
/// opposite role of the endpoint that attached, which is section 2.6.1.
fn remoteAttach(name: []const u8, handle: u32, role: performatives.Role) framing.Body {
    return .{ .attach = .{
        .name = name,
        .handle = handle,
        .role = role,
        .snd_settle_mode = .unsettled,
        .rcv_settle_mode = .first,
        .source = .{ .address = .{ .string = "the-node" } },
        .target = .{ .address = .{ .string = name } },
        .initial_delivery_count = 0,
    } };
}

/// A flow frame that grants `credit` to the link of `handle`.
fn remoteFlow(handle: u32, credit_value: u32, delivery_count: u32) framing.Body {
    return .{ .flow = .{
        .next_incoming_id = 0,
        .incoming_window = 100,
        .next_outgoing_id = 0,
        .outgoing_window = 200,
        .handle = handle,
        .delivery_count = delivery_count,
        .link_credit = credit_value,
    } };
}

/// A disposition frame that reports one outcome for one delivery id.
fn remoteDisposition(first: u32, state: ?performatives.DeliveryState) framing.Body {
    return .{ .disposition = .{
        .role = .receiver,
        .first = first,
        .settled = true,
        .state = state,
    } };
}

/// A transfer frame that carries one response on the receiver link of
/// `handle`.
fn remoteResponse(handle: u32, delivery_id: u32) framing.Body {
    return .{ .transfer = .{
        .handle = handle,
        .delivery_id = delivery_id,
        .delivery_tag = .of("the-response"),
        .message_format = 0,
        .settled = false,
    } };
}

/// Encodes one response message with `correlation` and `body`, and returns
/// the octets. The caller frees the result.
fn encodeResponse(gpa: Allocator, correlation: u64, body: []const u8) ![]u8 {
    const items = [_][]const u8{body};
    const message: Message = .{
        .properties = .{ .correlation_id = .{ .ulong = correlation } },
        .body = .{ .data = &items },
    };
    const bytes = try gpa.alloc(u8, try message.encodedSize());
    errdefer gpa.free(bytes);
    var writer: Writer = .fixed(bytes);
    try message.encode(&writer);
    return bytes;
}

/// Waits until the code under test wrote `count` frames.
///
/// The call reports `error.Timeout` rather than blocking, so a test that waits
/// for a frame that never comes fails with a name and not with a watchdog kill.
fn waitForFrames(io: Io, peer: *Peer, count: u32) !void {
    var waited: usize = 0;
    while (peer.frames() < count) : (waited += 1) {
        if (waited == 2000) return error.Timeout;
        try io.sleep(.fromMilliseconds(1), .awake);
    }
}

/// The parts of the test double stack that every test builds.
const Fixture = struct {
    gpa: Allocator,
    io: Io,
    storage: session_mod.Storage,
    peer: Peer,
    connection: *Connection,
    session: *Session,

    /// Builds the stack around `script`. The value must not move after this
    /// call, so a test holds it in a `var` and takes its address at once.
    fn start(self: *Fixture, gpa: Allocator, io: Io, script: []const u8, gates: []Gate) !void {
        self.gpa = gpa;
        self.io = io;
        self.storage = try .init(gpa, 8);
        errdefer self.storage.deinit(gpa);

        self.peer = .init(gpa, io, script, gates);
        errdefer self.peer.deinit();
        const stream = self.peer.ready();

        self.connection = try Connection.open(gpa, io, stream, .{});
        errdefer self.connection.deinit();

        self.session = try Session.begin(self.connection, &self.storage, .{ .incoming_window = 8 });
    }

    fn deinit(self: *Fixture) void {
        self.session.deinit();
        self.connection.deinit();
        self.peer.deinit();
        self.storage.deinit(self.gpa);
    }
};

/// A `request` that runs in its own task, so that a test can interleave two
/// of them.
const RequestTask = struct {
    rpc: *RpcLink,
    message: Message,
    timeout: Io.Timeout,
    /// The response, or null when the call failed.
    result: ?Delivery = null,
    /// The error of the call, or null when the call returned a delivery.
    err: ?anyerror = null,
    /// True after the call returned.
    finished: std.atomic.Value(bool) = .init(false),

    fn run(self: *RequestTask) void {
        if (self.rpc.request(self.message, self.timeout)) |delivery| {
            self.result = delivery;
        } else |err| {
            self.err = err;
        }
        self.finished.store(true, .release);
    }

    fn deinit(self: *RequestTask) void {
        if (self.result) |delivery| delivery.deinit();
    }
};

/// Waits until every task finished.
fn waitTasks(io: Io, tasks: []const *const RequestTask) !void {
    var waited: usize = 0;
    while (true) {
        var all = true;
        for (tasks) |task| all = all and task.finished.load(.acquire);
        if (all) return;
        if (waited == 4000) return error.Timeout;
        waited += 1;
        try io.sleep(.fromMilliseconds(1), .awake);
    }
}

/// A timeout that a correct path never reaches, so a failure surfaces as an
/// assertion and not as a hang.
const generous_timeout: Io.Timeout = .{
    .duration = .{ .raw = .fromSeconds(10), .clock = .awake },
};

/// Builds the script of the open handshake: the begin frame of the peer, the
/// answer of the sender link, the answer of the receiver link, and the credit
/// grant on the sender link. Returns the offsets of the five gated points.
const OpenScript = struct {
    begin_at: usize,
    sender_attach_at: usize,
    receiver_attach_at: usize,
    flow_at: usize,
};

fn scriptOpenHandshake(
    sink: *Writer.Allocating,
    sender_name: []const u8,
    reply_address: []const u8,
) !OpenScript {
    try scriptOpen(sink, null);
    const begin_at = sink.written().len;
    try appendFrame(sink, 0, remoteBegin(0), "");
    const sender_attach_at = sink.written().len;
    try appendFrame(sink, 0, remoteAttach(sender_name, 7, .receiver), "");
    const receiver_attach_at = sink.written().len;
    try appendFrame(sink, 0, remoteAttach(reply_address, 9, .sender), "");
    const flow_at = sink.written().len;
    try appendFrame(sink, 0, remoteFlow(7, 10, 0), "");
    return .{
        .begin_at = begin_at,
        .sender_attach_at = sender_attach_at,
        .receiver_attach_at = receiver_attach_at,
        .flow_at = flow_at,
    };
}

/// Builds the five gates of a test that drives the open handshake and then
/// one more answer. The first four gates open as the code under test writes
/// its open, begin, and two attach frames. The fifth gate opens when the code
/// under test has written `answer_after_frames` frames, which covers the two
/// transfer frames of a single request.
fn openGates(script: OpenScript, answer_at: usize, answer_after_frames: u32) [5]Gate {
    return .{
        .{ .at = script.begin_at, .after_frames = 2 },
        .{ .at = script.sender_attach_at, .after_frames = 3 },
        .{ .at = script.receiver_attach_at, .after_frames = 4 },
        .{ .at = script.flow_at, .after_frames = 5 },
        .{ .at = answer_at, .after_frames = answer_after_frames },
    };
}

// -------------------------------------------------------------------------
// The tests of the open handshake
// -------------------------------------------------------------------------

test "open attaches one sender and one receiver on the node address" {
    const gpa = testing.allocator;
    const io = testing.io;
    var watchdog = startWatchdog(io);
    defer stopWatchdog(io, &watchdog);

    var sink: Writer.Allocating = .init(gpa);
    defer sink.deinit();
    const script = try scriptOpenHandshake(&sink, "link-one", "reply-one");
    // No answer follows the handshake, so the fifth gate never opens.
    var gates = openGates(script, sink.written().len, Gate.manual);
    var fixture: Fixture = undefined;
    try fixture.start(gpa, io, sink.written(), &gates);
    defer fixture.deinit();

    const rpc = try RpcLink.open(fixture.session, .{
        .link = .{ .name = "link-one", .address = "the-node" },
        .reply_address = "reply-one",
        .prefetch = 4,
    });
    defer rpc.deinit();

    var frames: SentFrames = try .parse(gpa, fixture.peer.sent());
    defer frames.deinit();

    // Two attach frames: the sender first, then the receiver.
    try testing.expectEqual(@as(usize, 2), frames.count(.attach));
    var attaches: std.ArrayListUnmanaged(SentFrame) = .empty;
    defer attaches.deinit(gpa);
    try frames.all(.attach, &attaches);

    const sender_attach = attaches.items[0].frame.body.?.attach;
    try testing.expectEqualStrings("link-one", sender_attach.name.?);
    try testing.expectEqual(performatives.Role.sender, sender_attach.role.?);
    try testing.expectEqualStrings("link-one", sender_attach.source.?.address.?.string);
    try testing.expectEqualStrings("the-node", sender_attach.target.?.address.?.string);

    const receiver_attach = attaches.items[1].frame.body.?.attach;
    try testing.expectEqualStrings("reply-one", receiver_attach.name.?);
    try testing.expectEqual(performatives.Role.receiver, receiver_attach.role.?);
    try testing.expectEqualStrings("the-node", receiver_attach.source.?.address.?.string);
    // The reply address is the target of the receiver link.
    try testing.expectEqualStrings("reply-one", receiver_attach.target.?.address.?.string);

    // The receiver link granted its credit in a flow frame of its own.
    const flow = frames.find(.flow).?.body.?.flow;
    try testing.expectEqual(@as(?u32, rpc.receiver.link.handle), flow.handle);
    try testing.expectEqual(@as(?u32, 4), flow.link_credit);

    try testing.expectEqualStrings("reply-one", rpc.replyAddress());
    try testing.expect(rpc.sender.link.isAttached());
    try testing.expect(rpc.receiver.link.isAttached());
}

// -------------------------------------------------------------------------
// The tests of the request path
// -------------------------------------------------------------------------

test "request stamps the message-id and the reply-to and returns the correlated response" {
    const gpa = testing.allocator;
    const io = testing.io;
    var watchdog = startWatchdog(io);
    defer stopWatchdog(io, &watchdog);

    var sink: Writer.Allocating = .init(gpa);
    defer sink.deinit();
    const script = try scriptOpenHandshake(&sink, "link-one", "reply-one");
    const response_at = sink.written().len;
    const response = try encodeResponse(gpa, 1, "response-body");
    defer gpa.free(response);
    try appendFrame(&sink, 0, remoteResponse(9, 0), response);
    try appendFrame(&sink, 0, remoteDisposition(0, .{ .accepted = .{} }), "");

    // The response and the disposition of the request go out together, after
    // the code under test wrote the transfer frame of the request.
    var gates = openGates(script, response_at, 6);

    var fixture: Fixture = undefined;
    try fixture.start(gpa, io, sink.written(), &gates);
    defer fixture.deinit();

    const rpc = try RpcLink.open(fixture.session, .{
        .link = .{ .name = "link-one", .address = "the-node" },
        .reply_address = "reply-one",
        .prefetch = 4,
    });
    defer rpc.deinit();

    const request_body = [_][]const u8{"request-body"};
    const message: Message = .{ .body = .{ .data = &request_body } };

    const delivery = try rpc.request(message, generous_timeout);
    defer delivery.deinit();

    // The response that came back is the one with the matching correlation.
    const properties = delivery.message.properties.?;
    try testing.expectEqual(Value{ .ulong = 1 }, properties.correlation_id.?);
    try testing.expectEqualStrings(
        "response-body",
        delivery.message.body.data[0],
    );

    // The request that went out carries the message-id from the counter and
    // the reply address in `reply-to`.
    var frames: SentFrames = try .parse(gpa, fixture.peer.sent());
    defer frames.deinit();
    var transfers: std.ArrayListUnmanaged(SentFrame) = .empty;
    defer transfers.deinit(gpa);
    try frames.all(.transfer, &transfers);
    try testing.expectEqual(@as(usize, 1), transfers.items.len);

    const sent = try Message.decode(gpa, transfers.items[0].payload);
    defer sent.deinit();
    const sent_properties = sent.value.properties.?;
    try testing.expectEqual(Value{ .ulong = 1 }, sent_properties.message_id.?);
    // The slice compare needs the string fields, because `expectEqual` on a
    // `Value` compares the two slices by pointer.
    try testing.expect(sent_properties.reply_to.? == .string);
    try testing.expectEqualStrings("reply-one", sent_properties.reply_to.?.string);

    // The receiver auto-accepted the response delivery.
    try testing.expectEqual(@as(usize, 1), frames.count(.disposition));
}

test "two interleaved requests each get the response that names their message-id" {
    const gpa = testing.allocator;
    const io = testing.io;
    var watchdog = startWatchdog(io);
    defer stopWatchdog(io, &watchdog);

    var sink: Writer.Allocating = .init(gpa);
    defer sink.deinit();
    const script = try scriptOpenHandshake(&sink, "link-one", "reply-one");
    const response_at = sink.written().len;

    // The peer answers the second request first, so a caller that read
    // deliveries in arrival order would take the wrong response.
    const response_b = try encodeResponse(gpa, 2, "response-b");
    defer gpa.free(response_b);
    const response_a = try encodeResponse(gpa, 1, "response-a");
    defer gpa.free(response_a);

    try appendFrame(&sink, 0, remoteDisposition(1, .{ .accepted = .{} }), "");
    try appendFrame(&sink, 0, remoteDisposition(0, .{ .accepted = .{} }), "");
    try appendFrame(&sink, 0, remoteResponse(9, 0), response_b);
    try appendFrame(&sink, 0, remoteResponse(9, 1), response_a);

    // The answers go out after the code under test wrote both transfer frames
    // of the two requests.
    var gates = openGates(script, response_at, 7);

    var fixture: Fixture = undefined;
    try fixture.start(gpa, io, sink.written(), &gates);
    defer fixture.deinit();

    const rpc = try RpcLink.open(fixture.session, .{
        .link = .{ .name = "link-one", .address = "the-node" },
        .reply_address = "reply-one",
        .prefetch = 4,
    });
    defer rpc.deinit();

    const body_a = [_][]const u8{"request-a"};
    const body_b = [_][]const u8{"request-b"};
    var task_a: RequestTask = .{
        .rpc = rpc,
        .message = .{ .body = .{ .data = &body_a } },
        .timeout = generous_timeout,
    };
    defer task_a.deinit();
    var task_b: RequestTask = .{
        .rpc = rpc,
        .message = .{ .body = .{ .data = &body_b } },
        .timeout = generous_timeout,
    };
    defer task_b.deinit();

    // Start the first request, wait for its transfer frame on the wire, then
    // start the second. The message-ids then follow the order of the calls:
    // task A holds id 1 and task B holds id 2.
    var future_a = try io.concurrent(RequestTask.run, .{&task_a});
    defer future_a.cancel(io);
    try waitForFrames(io, &fixture.peer, 6);
    var future_b = try io.concurrent(RequestTask.run, .{&task_b});
    defer future_b.cancel(io);

    // The gate above opens once both transfer frames are on the wire.
    try waitTasks(io, &.{ &task_a, &task_b });

    // Each caller took its own response, even though the answers arrived in
    // the reverse order.
    try testing.expect(task_a.err == null);
    try testing.expect(task_b.err == null);
    const delivery_a = task_a.result orelse return error.TestUnexpectedResult;
    const delivery_b = task_b.result orelse return error.TestUnexpectedResult;
    try testing.expectEqual(
        Value{ .ulong = 1 },
        delivery_a.message.properties.?.correlation_id.?,
    );
    try testing.expectEqualStrings("response-a", delivery_a.message.body.data[0]);
    try testing.expectEqual(
        Value{ .ulong = 2 },
        delivery_b.message.properties.?.correlation_id.?,
    );
    try testing.expectEqualStrings("response-b", delivery_b.message.body.data[0]);

    // The two requests carried the two message-ids from the counter.
    var frames: SentFrames = try .parse(gpa, fixture.peer.sent());
    defer frames.deinit();
    var transfers: std.ArrayListUnmanaged(SentFrame) = .empty;
    defer transfers.deinit(gpa);
    try frames.all(.transfer, &transfers);
    try testing.expectEqual(@as(usize, 2), transfers.items.len);

    const sent_a = try Message.decode(gpa, transfers.items[0].payload);
    defer sent_a.deinit();
    const sent_b = try Message.decode(gpa, transfers.items[1].payload);
    defer sent_b.deinit();
    try testing.expectEqual(
        Value{ .ulong = 1 },
        sent_a.value.properties.?.message_id.?,
    );
    try testing.expectEqual(
        Value{ .ulong = 2 },
        sent_b.value.properties.?.message_id.?,
    );
}

test "a request that times out returns RequestTimeout and removes its pending entry" {
    const gpa = testing.allocator;
    const io = testing.io;
    var watchdog = startWatchdog(io);
    defer stopWatchdog(io, &watchdog);

    var sink: Writer.Allocating = .init(gpa);
    defer sink.deinit();
    const script = try scriptOpenHandshake(&sink, "link-one", "reply-one");
    const disposition_at = sink.written().len;
    // The peer settles the request delivery but sends no response, so the
    // request waits for a response that never comes.
    try appendFrame(&sink, 0, remoteDisposition(0, .{ .accepted = .{} }), "");

    var gates = openGates(script, disposition_at, 6);

    var fixture: Fixture = undefined;
    try fixture.start(gpa, io, sink.written(), &gates);
    defer fixture.deinit();

    const rpc = try RpcLink.open(fixture.session, .{
        .link = .{ .name = "link-one", .address = "the-node" },
        .reply_address = "reply-one",
        .prefetch = 4,
    });
    defer rpc.deinit();

    const request_body = [_][]const u8{"request-body"};
    const message: Message = .{ .body = .{ .data = &request_body } };

    const started: Io.Clock.Timestamp = .now(io, .awake);
    try testing.expectError(error.RequestTimeout, rpc.request(message, .{
        .duration = .{ .raw = .fromMilliseconds(40), .clock = .awake },
    }));

    // The call must wait for the deadline, and not give up at once.
    const elapsed = started.untilNow(io).raw.nanoseconds;
    try testing.expect(elapsed >= std.time.ns_per_ms * 30);

    // The timeout removed the pending entry, so a late response reaches no
    // caller and no memory leaks.
    rpc.pending_mutex.lockUncancelable(io);
    const count = rpc.pending.count();
    rpc.pending_mutex.unlock(io);
    try testing.expectEqual(@as(usize, 0), count);
}
