//! The Event Hubs event types and the batch envelope.
//!
//! This file is the boundary where a generic AMQP message becomes an Event
//! Hubs event. Every vendor name in the SDK lives here: the annotation keys
//! that the service sets, the delivery annotation keys that carry the last
//! enqueued properties, and the message format that marks a batch envelope.
//! The `amqp` module knows none of them, and the layer purity check enforces
//! the split.
//!
//! # The published event
//!
//! `EventData` carries what a caller publishes. `toMessage` turns it into one
//! generic `amqp.Message`: the body becomes a single binary section, and the
//! message id and the content type become fields of the properties section.
//! The message id has a single encoding, a string. The Rust SDK models it as
//! an enum of several types; this SDK picks one, and the service accepts it.
//!
//! # The received event
//!
//! `ReceivedEventData` adds the system fields that the service annotates on
//! every event: the sequence number, the offset, the enqueued time, and the
//! partition key. The offset is a string and not a number. `systemProperties`
//! gives the annotations that are left after the four system keys, which is
//! where a future vendor key surfaces. `LastEnqueuedProperties` parses the
//! delivery annotations that a tracking receiver gets.
//!
//! # The batch envelope
//!
//! `Batch` accumulates events against a maximum size, and `takeEnvelope`
//! builds the message for the wire. One event goes out as the event message
//! itself, with message format 0. Several events go out as one envelope that
//! copies the sections of the first event and carries every serialized member
//! message as one data section each, with message format `0x80013700`, which
//! the caller passes to the sender as the message format of the delivery.
//!
//! The sizing arithmetic follows the reference client: the first member
//! seeds the running total with its full encoded length, and every later
//! member adds its encoded length plus five bytes when the encoding is under
//! 256 bytes, or plus eight bytes at or above 256. The size is the encoded
//! size that the message codec measures, and not a formula over the body.
//!
//! An event that does not fit leaves the batch unchanged, and `tryAdd`
//! returns false. An oversized first event does the same, because an empty
//! batch is already in the reset state that the reference client rebuilds.
//!
//! A batch is reusable. After `takeEnvelope` the batch resets, and it can
//! accumulate events again. The reference client resets the same way.
//!
//! # Ownership
//!
//! A `Batch` encodes and owns each member message, so the caller frees the
//! `EventData` slices as soon as `tryAdd` returns. `takeEnvelope` decodes the
//! members it needs, so a `BatchEnvelope` owns every slice of the message it
//! carries, and a caller frees one with a single call to `deinit`. A received
//! event borrows every slice from the message that it decodes, and frees
//! nothing.

const std = @import("std");
const amqp = @import("amqp");

const Allocator = std.mem.Allocator;
const MapEntry = amqp.MapEntry;
const Message = amqp.Message;
const Symbol = amqp.Symbol;
const Value = amqp.Value;
const Writer = std.Io.Writer;

/// The annotation key that carries the sequence number that the service
/// assigned to an event. The value is a long.
pub const key_sequence_number = "x-opt-sequence-number";
/// The annotation key that carries the offset of an event within its
/// partition. The value is a string, and not a number.
pub const key_offset = "x-opt-offset";
/// The annotation key that carries the time that an event entered the hub,
/// in milliseconds after the epoch. The value is a timestamp.
pub const key_enqueued_time = "x-opt-enqueued-time";
/// The annotation key that carries the partition key. The value is a string.
/// The service hashes it to pick the partition.
pub const key_partition_key = "x-opt-partition-key";

/// The message format that marks a batch envelope on the wire. The Event Hubs
/// gateway reads this format to split one delivery into member messages.
pub const batch_message_format: u32 = 0x8001_3700;

/// An event that a caller publishes.
///
/// The slices borrow from the caller.
pub const EventData = struct {
    /// The bytes of the event body. One binary section carries them.
    body: []const u8,
    /// The id of the event. The SDK encodes it as a string.
    message_id: ?[]const u8 = null,
    /// The MIME type of the body.
    content_type: ?[]const u8 = null,
    /// The application properties of the event.
    properties: []const MapEntry = &.{},
    /// The partition key the event carries to the service as an
    /// `x-opt-partition-key` annotation. Null when the event carries no
    /// key, and the batch-level key of `Batch.init` stands when there is
    /// one. The buffered producer sets it per event, so one batch can mix
    /// events with different keys.
    partition_key: ?[]const u8 = null,

    /// Returns the AMQP message that carries this event on the wire.
    ///
    /// The caller supplies the `body_sections` array, because a message
    /// borrows its body and the array must outlive the message. An event
    /// carries one binary section, so a batch passes a one element array of
    /// the body, and a caller that builds a message by hand passes an array
    /// that it owns.
    ///
    /// The properties section stands only when the message id or the content
    /// type is set, and the application properties section stands only when
    /// the property map is not empty, so a bare event encodes to one data
    /// section alone.
    pub fn toMessage(self: EventData, body_sections: []const []const u8) Message {
        var properties: ?amqp.message.Properties = null;
        if (self.message_id != null or self.content_type != null) {
            properties = .{
                .message_id = if (self.message_id) |id| Value{ .string = id } else null,
                .content_type = if (self.content_type) |type_name| Symbol.of(type_name) else null,
            };
        }
        return .{
            .properties = properties,
            .application_properties = if (self.properties.len == 0) null else self.properties,
            .body = if (body_sections.len == 0) .empty else .{ .data = body_sections },
        };
    }
};

/// The errors that the receive path returns.
pub const ReceiveError = error{
    /// The message body is not the single binary section that an event
    /// carries. The batch envelope is the only construct that holds several
    /// body sections, and an event is not an envelope.
    InvalidBody,
};

/// An event that a receiver got back from the service.
///
/// Every slice borrows from the `amqp.Message` that `fromMessage` read, and
/// the event frees nothing. `systemProperties` allocates the filtered list
/// that it returns.
pub const ReceivedEventData = struct {
    /// The bytes of the event body. An event with no body reads empty.
    body: []const u8 = "",
    /// The sequence number that the service assigned to the event.
    sequence_number: ?i64 = null,
    /// The offset of the event within its partition. A string, and not a
    /// number, because an offset does not have to fit a number.
    offset: ?[]const u8 = null,
    /// The time that the event entered the hub, in milliseconds after the
    /// epoch.
    enqueued_time: ?i64 = null,
    /// The partition key that the event carried, when the sender set one.
    partition_key: ?[]const u8 = null,
    /// The message annotations of the event, as the service sent them.
    annotations: []const MapEntry = &.{},

    /// Reads an event from one AMQP message.
    pub fn fromMessage(message: Message) ReceiveError!ReceivedEventData {
        const body: []const u8 = switch (message.body) {
            .empty => "",
            .data => |sections| switch (sections.len) {
                1 => sections[0],
                else => return error.InvalidBody,
            },
            .sequence, .value => return error.InvalidBody,
        };

        const annotations = message.message_annotations orelse &.{};
        var event: ReceivedEventData = .{
            .body = body,
            .annotations = annotations,
        };
        for (annotations) |entry| {
            const key = annotationText(entry.key) orelse continue;
            if (std.mem.eql(u8, key, key_sequence_number)) {
                event.sequence_number = longValue(entry.value);
            } else if (std.mem.eql(u8, key, key_offset)) {
                event.offset = stringValue(entry.value);
            } else if (std.mem.eql(u8, key, key_enqueued_time)) {
                event.enqueued_time = timeValue(entry.value);
            } else if (std.mem.eql(u8, key, key_partition_key)) {
                event.partition_key = stringValue(entry.value);
            }
        }
        return event;
    }

    /// Returns the annotations minus the four system keys that `fromMessage`
    /// already parsed, so a caller sees every other vendor key. The result
    /// owns its memory. Free it with the allocator that you pass.
    pub fn systemProperties(self: ReceivedEventData, gpa: Allocator) ![]const MapEntry {
        var extra: std.ArrayListUnmanaged(MapEntry) = .empty;
        errdefer extra.deinit(gpa);
        for (self.annotations) |entry| {
            const key = annotationText(entry.key);
            const known = key != null and (std.mem.eql(u8, key.?, key_sequence_number) or
                std.mem.eql(u8, key.?, key_offset) or
                std.mem.eql(u8, key.?, key_enqueued_time) or
                std.mem.eql(u8, key.?, key_partition_key));
            if (!known) try extra.append(gpa, entry);
        }
        return extra.toOwnedSlice(gpa);
    }
};

/// The last enqueued position of a partition, which a tracking receiver gets
/// on the delivery annotations. The key names come from the .NET
/// `AmqpProperty.cs`, which the service and the other SDKs share.
pub const LastEnqueuedProperties = struct {
    /// The sequence number of the last event that the hub enqueued.
    sequence_number: ?i64 = null,
    /// The offset of the last event that the hub enqueued.
    offset: ?[]const u8 = null,
    /// The time that the last event entered the hub, in milliseconds after
    /// the epoch.
    time_utc: ?i64 = null,
    /// The time that the hub reported the last enqueued position.
    runtime_info_retrieval_time_utc: ?i64 = null,

    /// Reads the last enqueued properties from the delivery annotations of
    /// one message. A receiver that does not track the last enqueued position
    /// gets an empty result, and an annotation that it does not recognize is
    /// skipped.
    pub fn fromDeliveryAnnotations(message: Message) LastEnqueuedProperties {
        var properties: LastEnqueuedProperties = .{};
        const annotations = message.delivery_annotations orelse &.{};
        for (annotations) |entry| {
            const key = annotationText(entry.key) orelse continue;
            if (std.mem.eql(u8, key, "last_enqueued_sequence_number")) {
                properties.sequence_number = longValue(entry.value);
            } else if (std.mem.eql(u8, key, "last_enqueued_offset")) {
                properties.offset = stringValue(entry.value);
            } else if (std.mem.eql(u8, key, "last_enqueued_time_utc")) {
                properties.time_utc = timeValue(entry.value);
            } else if (std.mem.eql(u8, key, "runtime_info_retrieval_time_utc")) {
                properties.runtime_info_retrieval_time_utc = timeValue(entry.value);
            }
        }
        return properties;
    }
};

/// The errors that the batch path returns.
pub const BatchError = Allocator.Error || amqp.EncodeError;

/// The errors that `takeEnvelope` returns. The decode of a member that this
/// SDK encoded cannot report a malformed value, but the error type carries it
/// anyway, because the decode path is the same one that reads the wire.
pub const TakeEnvelopeError = Allocator.Error || amqp.DecodeError || error{EmptyBatch};

/// A set of events that one send carries, measured against a maximum size.
///
/// `tryAdd` measures the encoded size of each event with the message codec
/// and refuses an event that would push the total past `max_size`, leaving
/// the batch unchanged. `takeEnvelope` builds the wire message and resets the
/// batch, so the same batch can accumulate the next send.
pub const Batch = struct {
    gpa: Allocator,
    /// The maximum encoded size of the whole batch, in bytes. The caller
    /// resolves it from the link max-message-size before it builds the batch.
    max_size: u64,
    /// The partition key that `tryAdd` annotates on every event that
    /// carries no key of its own, and that the envelope carries. Null when
    /// the batch has no key.
    partition_key: ?[]const u8 = null,
    /// The complete serialization of each member, in order. The batch owns
    /// every slice.
    members: std.ArrayListUnmanaged([]const u8) = .empty,
    size_in_bytes: u64 = 0,

    /// Returns an empty batch that refuses events over `max_size` bytes.
    pub fn init(gpa: Allocator, max_size: u64, partition_key: ?[]const u8) Batch {
        return .{ .gpa = gpa, .max_size = max_size, .partition_key = partition_key };
    }

    /// Frees the member encodings that the batch still holds. The caller
    /// frees the partition key slice that it passed to `init`.
    pub fn deinit(self: *Batch) void {
        for (self.members.items) |encoded| self.gpa.free(encoded);
        self.members.deinit(self.gpa);
        self.size_in_bytes = 0;
    }

    /// Returns the number of events that the batch holds.
    pub fn len(self: *const Batch) usize {
        return self.members.items.len;
    }

    /// Returns true when the batch holds no events.
    pub fn isEmpty(self: *const Batch) bool {
        return self.members.items.len == 0;
    }

    /// Returns the encoded size that the batch has reached, in bytes.
    pub fn size(self: *const Batch) u64 {
        return self.size_in_bytes;
    }

    /// Tries to add one event to the batch.
    ///
    /// Returns false when the event does not fit, and the batch stays
    /// exactly as it was. An oversized first event takes the same path, and
    /// an empty batch is already in the state that a reset rebuilds.
    pub fn tryAdd(self: *Batch, event: EventData) BatchError!bool {
        // The event carries one binary section. The body array lives on this
        // frame, and the message borrows it only until the encoding copies
        // it into the member bytes below.
        const body_sections = [_][]const u8{event.body};
        var message = event.toMessage(&body_sections);

        // The partition key is an annotation that this call allocates. The
        // encoding carries it into the member bytes, and the defer below
        // frees the array on every exit of this function.
        var annotations: ?[]const MapEntry = null;
        if (event.partition_key orelse self.partition_key) |key| {
            annotations = try self.setAnnotation(
                message.message_annotations,
                key_partition_key,
                Value{ .string = key },
            );
            message.message_annotations = annotations;
        }
        defer if (annotations) |map| self.gpa.free(map);

        var sink: Writer.Allocating = .init(self.gpa);
        defer sink.deinit();
        try message.encode(&sink.writer);
        const encoded = try self.gpa.dupe(u8, sink.written());
        errdefer self.gpa.free(encoded);

        const contribution: u64 = if (self.members.items.len == 0)
            encoded.len
        else
            encoded.len + memberOverhead(encoded.len);
        if (self.size_in_bytes + contribution > self.max_size) {
            // The event does not fit. Free the encoding and leave the batch
            // exactly as it was.
            self.gpa.free(encoded);
            return false;
        }

        try self.members.append(self.gpa, encoded);
        self.size_in_bytes += contribution;
        return true;
    }

    /// Builds the message for the wire, and resets the batch so that it can
    /// accumulate the next send.
    ///
    /// One event goes out as the event message itself, with message format 0.
    /// Several events go out as one envelope: the sections of the first event
    /// stand on the envelope, the body holds one data section for each
    /// complete member message, and the message format is
    /// `batch_message_format`. The envelope owns every slice of the message
    /// it carries; free it with `deinit` after the sender is done with it. An
    /// empty batch is `error.EmptyBatch`.
    pub fn takeEnvelope(self: *Batch) TakeEnvelopeError!BatchEnvelope {
        if (self.members.items.len == 0) return error.EmptyBatch;

        if (self.members.items.len == 1) {
            const encoded = self.members.pop().?;
            self.size_in_bytes = 0;
            // The event goes out as itself. Decode the member bytes, so the
            // envelope owns every slice of the message, and free the bytes
            // that the decode copied.
            const template = try Message.decode(self.gpa, encoded);
            self.gpa.free(encoded);
            return .{
                .message = template.value,
                .format = amqp.message.message_format,
                .template = template,
                .gpa = self.gpa,
            };
        }

        // The envelope copies the sections of the first event, and it owns
        // them through the decoded template. Because `tryAdd` annotates the
        // partition key on every event, the copied message annotations carry
        // the key onto the envelope.
        const template = try Message.decode(self.gpa, self.members.items[0]);
        errdefer template.deinit();
        const first = template.value;
        const members = try self.gpa.alloc([]const u8, self.members.items.len);
        for (self.members.items, 0..) |encoded, index| members[index] = encoded;
        self.members.clearRetainingCapacity();
        self.size_in_bytes = 0;

        return .{
            .message = .{
                .header = first.header,
                .delivery_annotations = first.delivery_annotations,
                .message_annotations = first.message_annotations,
                .properties = first.properties,
                .application_properties = first.application_properties,
                .footer = first.footer,
                .body = .{ .data = members },
            },
            .format = batch_message_format,
            .members = members,
            .template = template,
            .gpa = self.gpa,
        };
    }

    /// Returns the annotation map with `key` set to `value`, replacing an
    /// existing entry and appending a new one otherwise. The result is a copy
    /// that the caller owns.
    fn setAnnotation(
        self: *Batch,
        annotations: ?[]const MapEntry,
        key: []const u8,
        value: Value,
    ) !?[]const MapEntry {
        const entries = annotations orelse &.{};
        var found: ?usize = null;
        for (entries, 0..) |entry, index| {
            if (annotationText(entry.key)) |text| {
                if (std.mem.eql(u8, text, key)) {
                    found = index;
                    break;
                }
            }
        }
        const result = try self.gpa.alloc(MapEntry, entries.len + @intFromBool(found == null));
        @memcpy(result[0..entries.len], entries);
        if (found) |index| {
            result[index].value = value;
        } else {
            result[entries.len] = .{ .key = .{ .symbol = key }, .value = value };
        }
        return result;
    }
};

/// The message that one send of a batch puts on the wire.
///
/// `format` is the message format that the caller passes to the sender:
/// `batch_message_format` for a multi-event envelope, and message format 0
/// for a single event. The envelope owns every slice of the message it
/// carries, through the decoded template and the serialized members of a
/// multi-event body. Free one with `deinit`.
pub const BatchEnvelope = struct {
    /// The message for the wire.
    message: Message,
    /// The message format that the sender marks the delivery with.
    format: u32,
    /// The decoded member message whose arena keeps the sections of the
    /// envelope alive. A single-event envelope decodes the event itself, and
    /// a multi-event envelope decodes the first member.
    template: amqp.Decoded(Message),
    /// The serialized member messages that the body holds, which the envelope
    /// owns. A single-event envelope holds none.
    members: [][]const u8 = &.{},
    gpa: Allocator,

    /// Frees the template and the serialized members that the envelope owns.
    /// Call it once, after the sender is done with `message`.
    pub fn deinit(self: BatchEnvelope) void {
        self.template.deinit();
        for (self.members) |bytes| self.gpa.free(bytes);
        if (self.members.len > 0) self.gpa.free(self.members);
    }
};

/// Returns the bytes of an annotation key that is a symbol or a string, and
/// null for any other key type. The service sends the system keys as symbols.
fn annotationText(key: Value) ?[]const u8 {
    return switch (key) {
        .symbol, .string => |text| text,
        else => null,
    };
}

/// Returns the long value of an annotation, and null for any other type.
fn longValue(value: Value) ?i64 {
    return switch (value) {
        .long => |number| number,
        else => null,
    };
}

/// Returns the string value of an annotation, and null for any other type.
fn stringValue(value: Value) ?[]const u8 {
    return switch (value) {
        .string => |text| text,
        else => null,
    };
}

/// Returns a time value in milliseconds after the epoch, from a timestamp or
/// a long, and null for any other type.
fn timeValue(value: Value) ?i64 {
    return switch (value) {
        .timestamp, .long => |millis| millis,
        else => null,
    };
}

/// Returns the envelope overhead that one member adds to the running total.
///
/// A member stands inside the envelope body as a data section, and the
/// section descriptor and the binary header of the member encoding account
/// for the overhead. The reference client counts five bytes below a 256-byte
/// encoding and eight bytes at or above it.
fn memberOverhead(encoded_len: usize) u64 {
    return if (encoded_len >= 256) 8 else 5;
}

// -------------------------------------------------------------------------
// Tests
// -------------------------------------------------------------------------

const testing = std.testing;

/// The body of the single-event golden fixture.
const single_event_body = "hello event";
/// The partition key that the golden envelope fixture carries.
const envelope_partition_key = "route-key";

test "the golden single-event fixture decodes and re-encodes byte for byte" {
    // The fixture bytes come from an independent AMQP 1.0 encoder that
    // follows the encoding rules that src/amqp documents. The .NET library
    // was not available in the build environment where this step landed, so
    // the capture substitutes a second implementation of the same spec, and
    // the byte-for-byte re-encode below pins the wire format of this SDK to
    // it. See src/eventhubs/fixtures/generate.py for the generator.
    const fixture = @embedFile("fixtures/single_event.amqp");

    const decoded = try Message.decode(testing.allocator, fixture);
    defer decoded.deinit();

    const expected: Message = .{
        .properties = .{
            .message_id = .{ .string = "event-0001" },
            .content_type = Symbol.of("text/plain"),
        },
        .application_properties = &.{
            .{ .key = .{ .string = "source" }, .value = .{ .string = "fixture" } },
        },
        .body = .{ .data = &.{single_event_body} },
    };
    try testing.expectEqualDeep(expected, decoded.value);

    var sink: Writer.Allocating = .init(testing.allocator);
    defer sink.deinit();
    try decoded.value.encode(&sink.writer);
    try testing.expectEqualSlices(u8, fixture, sink.written());
    try testing.expectEqual(fixture.len, try decoded.value.encodedSize());
}

test "the golden envelope fixture decodes and re-encodes byte for byte" {
    // See the note on the single-event fixture above for the provenance.
    const fixture = @embedFile("fixtures/three_event_envelope.amqp");

    const decoded = try Message.decode(testing.allocator, fixture);
    defer decoded.deinit();

    // The envelope copies the sections of the first event, and the body
    // holds one complete member message per data section.
    const sections = switch (decoded.value.body) {
        .data => |items| items,
        else => return error.Unexpected,
    };
    try testing.expectEqual(@as(usize, 3), sections.len);

    const first_member: Message = .{
        .message_annotations = &.{
            .{ .key = .{ .symbol = key_partition_key }, .value = .{ .string = envelope_partition_key } },
        },
        .properties = .{
            .message_id = .{ .string = "event-0001" },
            .content_type = Symbol.of("text/plain"),
        },
        .application_properties = &.{
            .{ .key = .{ .string = "app" }, .value = .{ .string = "one" } },
        },
        .body = .{ .data = &.{"one"} },
    };
    // The body arrays live on this frame for the whole test, because a
    // message borrows its body sections.
    const second_body = [_][]const u8{"two"};
    const third_body = [_][]const u8{"three"};
    const expected_members = [_]Message{
        first_member,
        .{
            .message_annotations = first_member.message_annotations,
            .body = .{ .data = &second_body },
        },
        .{
            .message_annotations = first_member.message_annotations,
            .body = .{ .data = &third_body },
        },
    };
    for (expected_members, sections) |expected, bytes| {
        const member = try Message.decode(testing.allocator, bytes);
        defer member.deinit();
        try testing.expectEqualDeep(expected, member.value);

        const event = try ReceivedEventData.fromMessage(member.value);
        try testing.expectEqualStrings(envelope_partition_key, event.partition_key.?);
    }

    // The envelope copies the sections of the first event.
    try testing.expectEqualDeep(first_member.message_annotations, decoded.value.message_annotations);
    try testing.expectEqualDeep(first_member.properties, decoded.value.properties);
    try testing.expectEqualDeep(first_member.application_properties, decoded.value.application_properties);
    try testing.expectEqual(@as(?amqp.message.Header, null), decoded.value.header);
    try testing.expectEqual(@as(?[]const MapEntry, null), decoded.value.footer);

    var sink: Writer.Allocating = .init(testing.allocator);
    defer sink.deinit();
    try decoded.value.encode(&sink.writer);
    try testing.expectEqualSlices(u8, fixture, sink.written());
    try testing.expectEqual(fixture.len, try decoded.value.encodedSize());
}

test "a received event parses every system property" {
    const message: Message = .{
        .message_annotations = &.{
            .{ .key = .{ .symbol = key_sequence_number }, .value = .{ .long = 42 } },
            .{ .key = .{ .symbol = key_offset }, .value = .{ .string = "0x800000000000000F" } },
            .{ .key = .{ .symbol = key_enqueued_time }, .value = .{ .timestamp = 1700000000000 } },
            .{ .key = .{ .symbol = key_partition_key }, .value = .{ .string = "pk" } },
            .{ .key = .{ .symbol = "custom" }, .value = .{ .string = "kept" } },
        },
        .body = .{ .data = &.{"payload"} },
    };

    const event = try ReceivedEventData.fromMessage(message);
    try testing.expectEqualStrings("payload", event.body);
    try testing.expectEqual(@as(?i64, 42), event.sequence_number);
    try testing.expectEqualStrings("0x800000000000000F", event.offset.?);
    try testing.expectEqual(@as(?i64, 1700000000000), event.enqueued_time);
    try testing.expectEqualStrings("pk", event.partition_key.?);

    const extras = try event.systemProperties(testing.allocator);
    defer testing.allocator.free(extras);
    try testing.expectEqual(@as(usize, 1), extras.len);
    try testing.expectEqualStrings("custom", annotationText(extras[0].key).?);
}

test "a received event with an unknown annotation type skips the field" {
    const message: Message = .{
        .message_annotations = &.{
            .{ .key = .{ .symbol = key_sequence_number }, .value = .{ .string = "not a number" } },
            .{ .key = .{ .symbol = key_offset }, .value = .{ .long = 7 } },
        },
    };
    const event = try ReceivedEventData.fromMessage(message);
    try testing.expectEqual(@as(?i64, null), event.sequence_number);
    try testing.expectEqual(@as(?[]const u8, null), event.offset);
}

test "a received event rejects a body that is not one binary section" {
    // Two data sections stand in one message. An event carries one section,
    // and the batch envelope is the only construct that holds several.
    const two_sections = [_]u8{
        0x00, 0x53, 0x75, 0xa0, 0x01, 'x',
        0x00, 0x53, 0x75, 0xa0, 0x01, 'y',
    };
    const decoded = try Message.decode(testing.allocator, &two_sections);
    defer decoded.deinit();
    try testing.expectError(error.InvalidBody, ReceivedEventData.fromMessage(decoded.value));

    const value = try Message.decode(testing.allocator, &.{
        0x00, 0x53, 0x77, 0x52, 0x01,
    });
    defer value.deinit();
    try testing.expectError(error.InvalidBody, ReceivedEventData.fromMessage(value.value));
}

test "the last enqueued properties parse from the delivery annotations" {
    const message: Message = .{
        .delivery_annotations = &.{
            .{ .key = .{ .symbol = "last_enqueued_sequence_number" }, .value = .{ .long = 99 } },
            .{ .key = .{ .symbol = "last_enqueued_offset" }, .value = .{ .string = "0xABC" } },
            .{ .key = .{ .symbol = "last_enqueued_time_utc" }, .value = .{ .timestamp = 1700000000001 } },
            .{ .key = .{ .symbol = "runtime_info_retrieval_time_utc" }, .value = .{ .timestamp = 1700000000002 } },
            .{ .key = .{ .symbol = "other" }, .value = .{ .string = "ignored" } },
        },
    };

    const properties = LastEnqueuedProperties.fromDeliveryAnnotations(message);
    try testing.expectEqual(@as(?i64, 99), properties.sequence_number);
    try testing.expectEqualStrings("0xABC", properties.offset.?);
    try testing.expectEqual(@as(?i64, 1700000000001), properties.time_utc);
    try testing.expectEqual(@as(?i64, 1700000000002), properties.runtime_info_retrieval_time_utc);
}

test "an event round trips through a message and back" {
    const event = EventData{
        .body = "round trip",
        .message_id = "id-1",
        .content_type = "application/json",
        .properties = &.{
            .{ .key = .{ .string = "k" }, .value = .{ .string = "v" } },
        },
    };

    const body_sections = [_][]const u8{event.body};
    const message = event.toMessage(&body_sections);
    var sink: Writer.Allocating = .init(testing.allocator);
    defer sink.deinit();
    try message.encode(&sink.writer);

    const decoded = try Message.decode(testing.allocator, sink.written());
    defer decoded.deinit();
    try testing.expectEqualDeep(message, decoded.value);
    try testing.expectEqual(@as(usize, 1), switch (decoded.value.body) {
        .data => |sections| sections.len,
        else => 0,
    });

    const received = try ReceivedEventData.fromMessage(decoded.value);
    try testing.expectEqualStrings("round trip", received.body);
    try testing.expectEqual(@as(?[]const MapEntry, &.{}), received.annotations);
}

test "a batch of one event sends the event message with format 0" {
    var batch = Batch.init(testing.allocator, 1024, null);
    defer batch.deinit();

    const event = EventData{ .body = "only", .message_id = "one" };
    try testing.expect(try batch.tryAdd(event));
    try testing.expectEqual(@as(usize, 1), batch.len());

    var envelope = try batch.takeEnvelope();
    defer envelope.deinit();
    try testing.expectEqual(amqp.message.message_format, envelope.format);
    const body_sections = [_][]const u8{"only"};
    try testing.expectEqualDeep(event.toMessage(&body_sections), envelope.message);
    try testing.expectEqual(@as(usize, 0), envelope.members.len);
}

test "a batch of three events sends the envelope with the batch format" {
    var batch = Batch.init(testing.allocator, 4096, null);
    defer batch.deinit();

    try testing.expect(try batch.tryAdd(.{ .body = "a" }));
    try testing.expect(try batch.tryAdd(.{ .body = "bb" }));
    try testing.expect(try batch.tryAdd(.{ .body = "ccc" }));

    var envelope = try batch.takeEnvelope();
    defer envelope.deinit();
    try testing.expectEqual(batch_message_format, envelope.format);
    try testing.expectEqual(@as(usize, 3), envelope.members.len);
    try testing.expectEqual(@as(usize, 3), switch (envelope.message.body) {
        .data => |sections| sections.len,
        else => 0,
    });

    // The envelope re-encodes, and every member decodes back to its event.
    var sink: Writer.Allocating = .init(testing.allocator);
    defer sink.deinit();
    try envelope.message.encode(&sink.writer);

    const decoded = try Message.decode(testing.allocator, sink.written());
    defer decoded.deinit();
    const sections = switch (decoded.value.body) {
        .data => |items| items,
        else => return error.Unexpected,
    };
    const expected_bodies = [_][]const u8{ "a", "bb", "ccc" };
    for (expected_bodies, sections) |expected, bytes| {
        const member = try Message.decode(testing.allocator, bytes);
        defer member.deinit();
        const event = try ReceivedEventData.fromMessage(member.value);
        try testing.expectEqualStrings(expected, event.body);
    }
}

test "the partition key lands on every event and on the envelope" {
    var batch = Batch.init(testing.allocator, 4096, "route");
    defer batch.deinit();

    try testing.expect(try batch.tryAdd(.{ .body = "a" }));
    try testing.expect(try batch.tryAdd(.{ .body = "b" }));

    var envelope = try batch.takeEnvelope();
    defer envelope.deinit();

    // The envelope copies the annotations of the first event, so the key
    // stands on the envelope itself.
    try testing.expectEqual(@as(usize, 1), envelope.message.message_annotations.?.len);
    const entry = envelope.message.message_annotations.?[0];
    try testing.expectEqualStrings(key_partition_key, annotationText(entry.key).?);
    try testing.expectEqualStrings("route", stringValue(entry.value).?);

    // Every member carries the key too, so the service sees it per event.
    const sections = switch (envelope.message.body) {
        .data => |items| items,
        else => return error.Unexpected,
    };
    for (sections) |bytes| {
        const member = try Message.decode(testing.allocator, bytes);
        defer member.deinit();
        const event = try ReceivedEventData.fromMessage(member.value);
        try testing.expectEqualStrings("route", event.partition_key.?);
    }
}

test "an event-level partition key beats the batch key and needs no batch key" {
    // The buffered producer mixes keyed events of different keys in one
    // batch, so the event-level key wins over the batch key, and a batch
    // without a key still annotates the events that carry one.
    var batch = Batch.init(testing.allocator, 4096, "batch-key");
    defer batch.deinit();

    try testing.expect(try batch.tryAdd(.{ .body = "a", .partition_key = "event-key" }));
    try testing.expect(try batch.tryAdd(.{ .body = "b" }));

    var envelope = try batch.takeEnvelope();
    defer envelope.deinit();

    // The envelope copies the annotations of the first event, so the
    // event-level key stands on the envelope.
    try testing.expectEqual(@as(usize, 1), envelope.message.message_annotations.?.len);
    const entry = envelope.message.message_annotations.?[0];
    try testing.expectEqualStrings(key_partition_key, annotationText(entry.key).?);
    try testing.expectEqualStrings("event-key", stringValue(entry.value).?);

    // The second event carries no key of its own, so the batch key stands.
    const sections = switch (envelope.message.body) {
        .data => |items| items,
        else => return error.Unexpected,
    };
    try testing.expectEqual(@as(usize, 2), sections.len);
    const second = try Message.decode(testing.allocator, sections[1]);
    defer second.deinit();
    const second_event = try ReceivedEventData.fromMessage(second.value);
    try testing.expectEqualStrings("batch-key", second_event.partition_key.?);

    // A batch without a batch-level key annotates only the events that
    // carry a key of their own.
    var plain = Batch.init(testing.allocator, 4096, null);
    defer plain.deinit();
    try testing.expect(try plain.tryAdd(.{ .body = "c", .partition_key = "only-key" }));
    try testing.expect(try plain.tryAdd(.{ .body = "d" }));
    var plain_envelope = try plain.takeEnvelope();
    defer plain_envelope.deinit();
    const plain_sections = switch (plain_envelope.message.body) {
        .data => |items| items,
        else => return error.Unexpected,
    };
    try testing.expectEqual(@as(usize, 2), plain_sections.len);
    const first_member = try Message.decode(testing.allocator, plain_sections[0]);
    defer first_member.deinit();
    const first_event = try ReceivedEventData.fromMessage(first_member.value);
    try testing.expectEqualStrings("only-key", first_event.partition_key.?);
    const second_member = try Message.decode(testing.allocator, plain_sections[1]);
    defer second_member.deinit();
    const second_plain = try ReceivedEventData.fromMessage(second_member.value);
    try testing.expectEqual(@as(?[]const u8, null), second_plain.partition_key);
}

test "an event that does not fit leaves the batch unchanged" {
    var batch = Batch.init(testing.allocator, 100, null);
    defer batch.deinit();

    try testing.expect(try batch.tryAdd(.{ .body = &([_]u8{'x'} ** 50) }));
    const size_after_first = batch.size();

    // This event does not fit, and the batch stays exactly as it was.
    try testing.expect(!try batch.tryAdd(.{ .body = &([_]u8{'y'} ** 200) }));
    try testing.expectEqual(@as(usize, 1), batch.len());
    try testing.expectEqual(size_after_first, batch.size());

    var envelope = try batch.takeEnvelope();
    defer envelope.deinit();
    const event = try ReceivedEventData.fromMessage(envelope.message);
    try testing.expectEqualStrings(&([_]u8{'x'} ** 50), event.body);
}

test "an oversized first event leaves the batch empty" {
    var batch = Batch.init(testing.allocator, 10, null);
    defer batch.deinit();

    try testing.expect(!try batch.tryAdd(.{ .body = &([_]u8{'x'} ** 100) }));
    try testing.expect(batch.isEmpty());
    try testing.expectEqual(@as(u64, 0), batch.size());

    // The reset state accepts the next event.
    try testing.expect(try batch.tryAdd(.{ .body = "ok" }));
    try testing.expectEqual(@as(usize, 1), batch.len());
}

test "the sizing counts the encoded size plus five below 256 and eight at or above" {
    // A body-only event encodes to its body plus five bytes, one byte per
    // section descriptor, binary header, and length. The bodies below sit on
    // both sides of the 256-byte threshold of the overhead rule.
    const small = EventData{ .body = &([_]u8{'s'} ** 250) }; // 255 bytes
    const large = EventData{ .body = &([_]u8{'l'} ** 251) }; // 256 bytes

    // The first member seeds the total with its full encoded length.
    var batch = Batch.init(testing.allocator, 255, null);
    defer batch.deinit();
    try testing.expect(try batch.tryAdd(small));
    try testing.expectEqual(@as(u64, 255), batch.size());

    // The second member adds 255 + 5, because the encoding is under 256.
    // One byte less refuses it.
    batch.max_size = 255 + 259;
    try testing.expect(!try batch.tryAdd(small));
    batch.max_size = 255 + 260;
    try testing.expect(try batch.tryAdd(small));
    try testing.expectEqual(@as(u64, 515), batch.size());
    try testing.expect(!try batch.tryAdd(small));

    // A member that encodes to 256 bytes adds 256 + 8, because the rule is
    // "at or above 256".
    var large_batch = Batch.init(testing.allocator, 256 + 264, null);
    defer large_batch.deinit();
    try testing.expect(try large_batch.tryAdd(large));
    try testing.expectEqual(@as(u64, 256), large_batch.size());
    try testing.expect(try large_batch.tryAdd(large));
    try testing.expectEqual(@as(u64, 520), large_batch.size());
}

test "a batch is reusable after the envelope leaves it" {
    var batch = Batch.init(testing.allocator, 4096, null);
    defer batch.deinit();

    try testing.expect(try batch.tryAdd(.{ .body = "first round" }));
    var envelope = try batch.takeEnvelope();
    defer envelope.deinit();

    // The reset accepts a new accumulation, and the size starts over.
    try testing.expect(batch.isEmpty());
    try testing.expectEqual(@as(u64, 0), batch.size());
    try testing.expect(try batch.tryAdd(.{ .body = "second round" }));
    var second = try batch.takeEnvelope();
    defer second.deinit();
    const event = try ReceivedEventData.fromMessage(second.message);
    try testing.expectEqualStrings("second round", event.body);
}

test "an empty batch refuses to build an envelope" {
    var batch = Batch.init(testing.allocator, 1024, null);
    defer batch.deinit();
    try testing.expectError(error.EmptyBatch, batch.takeEnvelope());
}

test "a message with no properties and no application properties encodes to one data section" {
    const event = EventData{ .body = "bare" };
    const body_sections = [_][]const u8{event.body};
    const message = event.toMessage(&body_sections);
    try testing.expectEqual(@as(?amqp.message.Properties, null), message.properties);
    try testing.expectEqual(@as(?[]const MapEntry, null), message.application_properties);
    try testing.expectEqual(@as(usize, 1), switch (message.body) {
        .data => |sections| sections.len,
        else => 0,
    });
}

test "the batch format constant matches the wire contract" {
    try testing.expectEqual(@as(u32, 0x8001_3700), batch_message_format);
}
