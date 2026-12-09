# eventhubs-zig

An Azure Event Hubs client SDK for Zig, built on a standalone AMQP 1.0 client
library. The package ships two modules:

| Module | What it is |
|---|---|
| `amqp` | A general-purpose AMQP 1.0 client (initiator role). Vendor-neutral: no broker, no cloud service, no vendor extensions hard-coded. |
| `eventhubs` | The Azure Event Hubs SDK. Built on `amqp`; adds authentication, producers, consumers, and management. |

## Status

**1.0.0 is released.** The API is stable from this release onward, under the
SemVer policy below.

Both modules are feature-complete for the 1.0.0 scope. The AMQP 1.0 client
covers the codec, framing, the TLS and SASL transport, the connection, the
session, the sender and receiver links with flow control and dispositions,
and request/response pairs. The interop tier runs that client against a real
broker on every push.

The Event Hubs module covers connection strings, SAS and Entra ID credentials,
CBS token refresh, the producer, the partition consumer, the management client,
the error and retry model, and the recovery layer. Its live suite runs against
the emulator on every push, and the v1.0.0 tag passed the same suite against a
real Azure namespace.

Read the post-GA plan in the
[Rust SDK parity epic](https://github.com/j7nw4r/eventhubs-zig/issues/40).
The design contract is in [`docs/design.md`](docs/design.md), and the release
notes are in [`CHANGELOG.md`](CHANGELOG.md).

| Milestone | Scope | Status |
|---|---|---|
| M0 | Bootstrap: modules, test steps, CI | Complete |
| M1 | AMQP 1.0 core and interoperability tier | Complete |
| M2 | Authentication: connection strings, SAS, CBS token refresh | Complete |
| M3 | Clients and live tests: producer, receiver, management, recovery, emulator | Complete |
| M4 | GA: API review, samples, documentation, 1.0.0 release | Complete |

## Requirements and support matrix

| Item | Support |
|---|---|
| Zig | 0.16.0 (pinned via `.minimum_zig_version` in `build.zig.zon`) |
| Operating systems | macOS, Linux (Windows is out of scope at 1.0.0) |
| AMQP scope | SASL ANONYMOUS and PLAIN, TLS and plain TCP, sender/receiver/RPC links, heartbeats, flow control |
| Event Hubs scope | SAS connection strings, pre-formed signatures, Entra ID tokens, producers, partition consumers, management reads, retry and recovery, the emulator |
| Out at 1.0.0 | buffered producer, event processor and checkpoint store, custom endpoints (AMQP proxies), idempotent publishing, OTel/metrics; see the [epic](https://github.com/j7nw4r/eventhubs-zig/issues/40) for the post-GA plan |

## Installation

Pin a release tag:

```
zig fetch --save "git+https://github.com/j7nw4r/eventhubs-zig#v1.0.0"
```

Drop the `#v1.0.0` ref to track the default branch instead.

Then wire one or both modules into your `build.zig`:

```zig
const eh = b.dependency("eventhubs", .{
    .target = target,
    .optimize = optimize,
});

exe.root_module.addImport("eventhubs", eh.module("eventhubs")); // the SDK
exe.root_module.addImport("amqp", eh.module("amqp"));           // or the client alone
```

Both modules share one version, because a Zig package carries exactly one.
A breaking change in either module bumps the major version.

## Examples

The snippets below are the sample programs themselves: the Event Hubs
snippets are [`samples/eventhubs/send.zig`](samples/eventhubs/send.zig) and
[`samples/eventhubs/receive.zig`](samples/eventhubs/receive.zig), trimmed
for reading. `zig build samples` compiles every sample in CI, so a snippet
that stops compiling fails the build. The Rust SDK compiles its doc
snippets with the crate; this repo keeps the snippets in sync with the
sample sources by hand and says so here.

### Send a batch and receive from a partition (Event Hubs)

Connect with a connection string, build a size-checked batch, and send it:

```zig
const conn_str = init.environ_map.get("EVENTHUB_CONNECTION_STRING") orelse return;

var client = try eventhubs.Client.fromConnectionString(gpa, io, conn_str, .{});
var producer = try eventhubs.ProducerClient.init(gpa, io, client);

// Build one size-checked batch and add three events. An event without a
// message id gets an auto-generated UUID v4.
var batch = try producer.createBatch(.{}, null);
defer batch.deinit();
for (0..3) |i| {
    const body = try std.fmt.allocPrint(gpa, "hello from eventhubs-zig #{d}", .{i});
    defer gpa.free(body);
    if (!try batch.tryAdd(.{ .body = body })) return error.MessageSizeExceeded;
}

// The send runs inside the retry loop; a rejected, modified, or released
// outcome surfaces as an error.
try producer.send(batch, null);
```

Then capture the tail of one partition and read what arrives after it:

```zig
var client = try eventhubs.Client.fromConnectionString(gpa, io, conn_str, .{});

// Capture the tail before the read starts, so the read sees only what
// arrives after the open, not the retention backlog.
var tail = try client.getPartitionProperties("0", null);
defer tail.deinit(gpa);

// The attach is eager: an unknown partition fails here.
var receiver = try eventhubs.PartitionReceiver.init(
    gpa, io, client,
    null,                        // the default consumer group, "$Default"
    "0",                         // the partition id
    .{ .sequence_number = .{ .value = tail.last_enqueued_sequence_number, .inclusive = false } },
    .{},
    null,
);

// A quiet partition returns an empty batch after the wait, which is a
// normal return, not an error.
var received = try receiver.receiveBatch(10, 10_000, null);
defer received.deinit();
for (received.events) |event| {
    std.debug.print("seq {?d} body: {s}\n", .{ event.sequence_number, event.body });
}
```

Run both against the local emulator, which needs no cloud account:

```
docker compose -f docker/emulator/docker-compose.yml up -d
export EVENTHUB_CONNECTION_STRING='Endpoint=sb://localhost;EntityPath=eh1;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=emulator;UseDevelopmentEmulator=true'
zig build run-sample-send
zig build run-sample-receive
```

Full walkthroughs, credentials, and the test tiers live in
[`docs/authentication.md`](docs/authentication.md) and
[`docs/testing.md`](docs/testing.md).

### Name mapping from the other SDKs

The Zig names follow the .NET shape of design.md. This table maps the
.NET and Rust SDK names to the Zig types:

| .NET / Rust | Zig |
|---|---|
| `ConnectionString` (Rust) | `eventhubs.connection_string.parse` result |
| `EventHubClient` / `Client` (Rust, per-role) | `eventhubs.Client` (the facade) |
| `EventHubProducerClient` / `ProducerClient` | `eventhubs.ProducerClient` |
| `EventDataBatch` | `eventhubs.EventDataBatch` |
| `EventData` | `eventhubs.EventData` |
| `EventHubConsumerClient` / `EventReceiver` | `eventhubs.PartitionReceiver` |
| `EventPosition` / `StartLocation` | `eventhubs.EventPosition` |
| `RetryOptions` | `eventhubs.retry.RetryOptions` |
| `EventHubsException` / `EventHubsError` | `eventhubs.errors.EventHubsError` |
| `AadAuthCredentials` / `DefaultAzureCredential` | `eventhubs.Credential`, `eventhubs.client_secret_credential.ClientSecretCredential`, `eventhubs.client_secret_credential.EnvironmentCredential` |
| `SharedAccessKey` / `SharedAccessSignature` credentials | `eventhubs.sas.SasKeyCredential`, `eventhubs.sas.SasTokenCredential` |

### Send a message over AMQP 1.0

The `amqp` module works against any AMQP 1.0 peer. Connect over TLS with SASL
ANONYMOUS, open a connection and session, attach a sender, and send:

```zig
const std = @import("std");
const amqp = @import("amqp");

pub fn main() !void {
    const gpa = std.heap.page_allocator;

    var io_threaded: std.Io.Threaded = .init(gpa, .{});
    defer io_threaded.deinit();

    const transport = try amqp.Transport.connect(gpa, io_threaded.io(),
        "broker.example.com", 5671, .{ .tls = .required, .sasl = .anonymous });

    const connection = try amqp.Connection.open(gpa, io_threaded.io(),
        amqp.Stream.of(transport), .{ .container_id = "my-client" });

    var session_storage: amqp.session.Storage = try .init(gpa, 64);
    const session = try amqp.Session.begin(connection, &session_storage, .{});
    const sender = try amqp.Sender.attach(session, .{
        .link = .{ .address = "my-queue" },
    });

    const result = try sender.send("hello", .{});
    std.debug.print("outcome: {s}\n", .{@tagName(result.outcome)});

    // Teardown order matters: link, session, connection, queue memory, transport.
    sender.deinit();
    session.deinit();
    connection.deinit();
    session_storage.deinit(gpa);
    transport.close();
    result.deinit();
}
```

Plain TCP takes `.tls = .disabled`; SASL PLAIN takes
`.sasl = .{ .plain = .{ .authcid = ..., .password = ... } }`. Receiving links
(`amqp.Receiver`) and request/response pairs (`amqp.RpcLink`) attach to the
same session.

### Parse a connection string and build a batch

The `eventhubs` module parses connection strings, routes keyed events with the
same Jenkins lookup3 hash the other Azure SDKs use, and builds size-checked
batches:

```zig
const std = @import("std");
const eventhubs = @import("eventhubs");

pub fn main() !void {
    const gpa = std.heap.page_allocator;

    var conn = try eventhubs.connection_string.parse(gpa,
        "Endpoint=sb://myns.servicebus.windows.net/;EntityPath=my-hub;" ++
        "SharedAccessKeyName=listener;SharedAccessKey=BASE64KEY=");
    defer conn.deinit(gpa);
    const hub = try eventhubs.connection_string.resolveHubName(conn, null);
    std.debug.print("hub: {s}\n", .{hub});

    // Which partition a partition key lands on, matching .NET, Python, and Java.
    const hash = eventhubs.partition_hash.hash("order-42");
    const partition = eventhubs.partition_hash.partition_index(hash, 4);
    std.debug.print("partition: {d}\n", .{partition});

    // A size-checked batch; takeEnvelope() produces the wire message.
    var batch = eventhubs.Batch.init(gpa, 256 * 1024, null);
    defer batch.deinit();
    _ = try batch.tryAdd(.{ .body = "hello", .message_id = "1" });
    var envelope = try batch.takeEnvelope();
    defer envelope.deinit();
}
```

Single-event messages go on the wire with format 0; multi-event batches are
marked with `eventhubs.batch_message_format` (`0x80013700`).

## Design notes

**Layer purity.** `src/amqp/` contains no Event Hubs or Azure concept: no
`com.microsoft:*` symbols, no `x-opt-*` annotations, no vendor node addresses.
The SDK layer passes every vendor extension (link properties, capabilities,
filters, annotations, addresses) into the `amqp` API as caller-supplied values.
`scripts/check-amqp-purity.sh` enforces this in CI, which keeps `amqp` honest
as a general-purpose library.

## Development

```
zig build test          # unit tests for both modules (no network)
zig build test-interop  # AMQP interoperability suite against Apache ActiveMQ Artemis
zig build samples       # compile the sample programs
zig build fmt           # formatting check
zig build purity        # layer purity check
```

CI runs all four steps on `ubuntu-latest` and `macos-latest`, plus a Linux job
that runs the interop suite against Artemis on every push.

### Interoperability suite

The interop suite is the evidence that `amqp` is a real AMQP 1.0 client rather
than an Event Hubs transport with a general name: it imports the `amqp` module
alone and runs against Artemis over plain TCP with SASL PLAIN — open/close,
heartbeats past the idle timeout, a 50-message round trip, an explicit reject,
and multi-frame messages in both directions.

```
docker compose -f docker/interop/docker-compose.yml up -d
AMQP_INTEROP_ADDR=localhost:5672 AMQP_INTEROP_USER=artemis \
AMQP_INTEROP_PASSWORD=artemis zig build test-interop
```

Tests skip with `error.SkipZigTest` when the environment variables are absent,
so a machine without Docker still gets a green build.

### Live broker tests

The unit suite never touches the network. A small number of live tests in
`src/amqp/transport.zig` open a real connection when their environment is
present, and skip otherwise:

| Variable | Meaning |
|---|---|
| `AMQP_LIVE_HOST` | Broker host name (for an Event Hubs namespace, the `Endpoint` host). Required for the live tests. |
| `AMQP_LIVE_PORT` | Port; defaults to 5671. |
| `AMQP_LIVE_AUTHCID` | SASL PLAIN identity (`SharedAccessKeyName` for a namespace). |
| `AMQP_LIVE_PASSWORD` | SASL PLAIN secret (`SharedAccessKey` for a namespace). |

Event Hubs accepts SASL ANONYMOUS, so the ANONYMOUS test needs `AMQP_LIVE_HOST`
alone. Live tests carry a 30-second timeout and never print credentials.

## License

MIT — see [`LICENSE`](LICENSE).