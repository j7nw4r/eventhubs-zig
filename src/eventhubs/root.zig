//! An Azure Event Hubs client SDK for Zig.
//!
//! This module builds on the `amqp` module. It supplies the Event Hubs
//! protocol details, and the `amqp` module stays free of them.
//!
//! Import it with `@import("eventhubs")`.

const std = @import("std");

/// The AMQP 1.0 client library that this SDK builds on. This module re-exports
/// it, so that a caller can reach the message types through one dependency.
pub const amqp = @import("amqp");

/// The error model: the error set, the condition inventory, the mapping
/// tables, and the recovery action taxonomy.
pub const errors = @import("errors.zig");

/// The retry policy: the retry options, the loop decision, and the backoff
/// delay math.
pub const retry = @import("retry.zig");

/// The connection string parser: the key and value grammar, the endpoint
/// and credential checks, and the hub name resolution rule.
pub const connection_string = @import("connection_string.zig");

/// The credential interface: the `Credential` vtable and the `Token` type.
pub const credential = @import("auth/credential.zig");

/// The SAS signer: the token builder, the shared access key credential, and
/// the pre-formed signature credential.
pub const sas = @import("auth/sas.zig");

/// The Entra ID credential: the client secret credential, the environment
/// credential, and the OAuth2 token exchange pieces.
pub const client_secret_credential = @import("auth/client_secret_credential.zig");

/// The CBS authorization layer: the put-token request over the `$cbs` node,
/// the transport seam, and the token refresh manager.
pub const cbs = @import("auth/cbs.zig");

/// The Event Hubs event types and the batch envelope. This file holds every
/// vendor name in the SDK, which is what keeps the `amqp` module clean.
pub const event_data = @import("event_data.zig");

/// An event that a caller publishes.
pub const EventData = event_data.EventData;
/// An event that a receiver got back from the service.
pub const ReceivedEventData = event_data.ReceivedEventData;
/// The last enqueued position of a partition.
pub const LastEnqueuedProperties = event_data.LastEnqueuedProperties;
/// A set of events that one send carries, measured against a maximum size.
pub const Batch = event_data.Batch;
/// The message that one send of a batch puts on the wire.
pub const BatchEnvelope = event_data.BatchEnvelope;
/// The message format that marks a batch envelope on the wire.
pub const batch_message_format = event_data.batch_message_format;

/// The Jenkins lookup3 partition-key hash and the partition index rule. The
/// hash places a keyed event on the same partition as the other SDK clients.
pub const partition_hash = @import("partition_hash.zig");

/// The partition assignment of the buffered producer: round robin and
/// partition-key routing over the partition list the client read at open.
pub const partition_resolver = @import("partition_resolver.zig");

/// The data models of the management client: the hub properties and the
/// partition properties.
pub const models = @import("models.zig");

/// The management client: the READ operations on the `$management` node,
/// the transport seam, and the retry loop.
pub const management = @import("management.zig");

/// The client facade: one connection, one session, the CBS client, and the
/// management client behind the two entry points of design.md step 17.
pub const client = @import("client.zig");

/// The producer client: one sender per destination path, the size-checked
/// batch path, the retry-wrapped send, and the raw message escape hatch of
/// design.md step 18.
pub const producer = @import("producer.zig");

/// The buffered producer client: enqueue now, publish in the background, one
/// worker per partition.
pub const buffered_producer = @import("buffered_producer.zig");

/// The partition receiver: the eager attach, the start-position filter,
/// the batch receive, and the resume cursor of design.md step 19.
pub const consumer = @import("consumer.zig");

/// The recovery layer: the generic `Recoverable(T)` holder, the
/// invalidation matrix, the receive episode rules, and the structured
/// recovery lifecycle logging of design.md step 20.
pub const recoverable = @import("recoverable.zig");

/// The checkpoint data models: the `Checkpoint` and `Ownership` records and
/// the blob key builders with the lowercase ASCII fold. Milestone 5 (epic
/// #40 E3, issue #73).
pub const checkpoint_models = @import("checkpoint_models.zig");

/// The checkpoint store interface: the `CheckpointStore` vtable and the
/// in-memory reference implementation. Milestone 5 (epic #40 E3, issue
/// #73).
pub const checkpoint_store = @import("checkpoint_store.zig");

/// The blob checkpoint store: the `CheckpointStore` vtable over the E4 blob
/// storage client. Milestone 5 (epic #40 §5 E5, issue #75).
pub const checkpoint_store_blob = @import("checkpoint_store_blob.zig");

/// The Azure Blob Storage surface of milestone 5 (epic #40 §5 E4, issue
/// #74): the SharedKey canonicalized-request signer, the purpose-built XML
/// tokenizer, and the minimal blob client with the four operations the
/// checkpoint store of #75 stands on.
pub const storage = @import("storage/root.zig");

/// The client facade type.
pub const Client = client.Client;
/// The options bag of the client facade.
pub const ClientOptions = client.Options;
/// The producer client type.
pub const ProducerClient = producer.ProducerClient;
/// The buffered producer client type.
pub const BufferedProducerClient = buffered_producer.BufferedProducerClient;
/// The options bag of the buffered producer client.
pub const BufferedProducerOptions = buffered_producer.Options;
/// The routing options of one buffered enqueue call.
pub const BufferedEnqueueOptions = buffered_producer.EnqueueOptions;
/// A set of events that one producer send carries.
pub const EventDataBatch = producer.EventDataBatch;
/// The options bag of `createBatch` and `sendEvents`.
pub const BatchOptions = producer.BatchOptions;
/// The partition receiver type.
pub const PartitionReceiver = consumer.PartitionReceiver;
/// Where a partition read starts.
pub const EventPosition = consumer.EventPosition;
/// The options bag of `PartitionReceiver.init`.
pub const ReceiverOptions = consumer.Options;
/// One batch of events a receiver got back.
pub const ReceivedEventBatch = consumer.ReceivedEventBatch;
/// The parsed connection string type.
pub const ConnectionString = connection_string.ConnectionString;
/// The credential interface type.
pub const Credential = credential.Credential;
/// The hub properties model.
pub const EventHubProperties = models.EventHubProperties;
/// The partition properties model.
pub const PartitionProperties = models.PartitionProperties;
/// The checkpoint record model.
pub const Checkpoint = checkpoint_models.Checkpoint;
/// The ownership record model.
pub const Ownership = checkpoint_models.Ownership;
/// The checkpoint store interface type.
pub const CheckpointStore = checkpoint_store.CheckpointStore;
/// The in-memory checkpoint store.
pub const InMemoryCheckpointStore = checkpoint_store.InMemoryCheckpointStore;
/// The blob checkpoint store over the E4 blob storage client.
pub const BlobCheckpointStore = checkpoint_store_blob.BlobCheckpointStore;

test "the amqp module is wired in" {
    try std.testing.expectEqualStrings("1.0", amqp.protocol_version);
}

test {
    std.testing.refAllDecls(@This());
    _ = errors;
    _ = retry;
    _ = connection_string;
    _ = credential;
    _ = sas;
    _ = client_secret_credential;
    _ = cbs;
    _ = event_data;
    _ = partition_hash;
    _ = partition_resolver;
    _ = models;
    _ = management;
    _ = client;
    _ = producer;
    _ = buffered_producer;
    _ = consumer;
    _ = recoverable;
    _ = checkpoint_models;
    _ = checkpoint_store;
    _ = checkpoint_store_blob;
    _ = storage;
    // The wire-level recovery tests of design.md step 20 live in their own
    // file; the import from a test block registers them without compiling
    // the file into the library.
    _ = @import("recovery_wire_test.zig");
    // The buffered producer tests live in their own file for the same
    // reason: the mock seam and the harness stay out of the library.
    _ = @import("buffered_producer_test.zig");
}
