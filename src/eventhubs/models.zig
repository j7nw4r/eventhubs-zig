//! The data models of the management client.
//!
//! This module holds the two structs that the management operations of
//! design.md step 16 return: `EventHubProperties`, the shape of one event
//! hub, and `PartitionProperties`, the shape of one partition. The structs
//! own every slice they carry: the parser in `management.zig` copies the
//! values out of the reply, and the caller frees the model with `deinit`.
//!
//! The field set follows the design contract and the reference key names of
//! `AmqpManagement.cs:51-118`. The wire key names live in `management.zig`,
//! next to the parser that reads them.

const std = @import("std");

/// The properties of one event hub, as the management node reports them.
///
/// `created_at` and the timestamps below are milliseconds after the Unix
/// epoch, the unit of the AMQP timestamp type. `geo_replication_enabled` is
/// true when the reply reports a `georeplication_factor` above one; a reply
/// without the factor, or with a factor of one, reports false.
pub const EventHubProperties = struct {
    /// The name of the event hub.
    name: []const u8,
    /// The creation time, in milliseconds after the Unix epoch.
    created_at: i64,
    /// The ids of the partitions of the hub, in reply order.
    partition_ids: []const []const u8,
    /// True when the hub replicates to a geo-standby partner.
    geo_replication_enabled: bool,

    /// Free the strings and the id list. Give the allocator that the parser
    /// used.
    pub fn deinit(self: EventHubProperties, gpa: std.mem.Allocator) void {
        gpa.free(self.name);
        for (self.partition_ids) |id| gpa.free(id);
        gpa.free(self.partition_ids);
    }
};

/// The properties of one partition, as the management node reports them.
///
/// The sequence numbers are signed 64-bit values. `last_enqueued_offset` is
/// an opaque service string, not a number. `last_enqueued_time` is
/// milliseconds after the Unix epoch.
pub const PartitionProperties = struct {
    /// The name of the event hub that holds the partition.
    event_hub_name: []const u8,
    /// The id of the partition, for example `"0"`.
    id: []const u8,
    /// True when the partition holds no event.
    is_empty: bool,
    /// The sequence number of the first event of the partition.
    begin_sequence_number: i64,
    /// The sequence number of the last event of the partition.
    last_enqueued_sequence_number: i64,
    /// The offset of the last event of the partition.
    last_enqueued_offset: []const u8,
    /// The time the last event arrived, in milliseconds after the Unix
    /// epoch.
    last_enqueued_time: i64,

    /// Free the strings. Give the allocator that the parser used.
    pub fn deinit(self: PartitionProperties, gpa: std.mem.Allocator) void {
        gpa.free(self.event_hub_name);
        gpa.free(self.id);
        gpa.free(self.last_enqueued_offset);
    }
};
