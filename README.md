# eventhubs-zig

An Azure Event Hubs client SDK for Zig, built on a standalone AMQP 1.0 client
library. The package ships two modules:

| Module | What it is |
|---|---|
| `amqp` | A general-purpose AMQP 1.0 client (initiator role). Vendor-neutral: no broker, no cloud service, no vendor extensions hard-coded. |
| `eventhubs` | The Azure Event Hubs SDK. Built on `amqp`; adds authentication, producers, consumers, and management. |

## Status

**Pre-release. Do not use in production before 1.0.0.**

The AMQP 1.0 client is feature-complete for its 1.0.0 scope and proven against
a real broker: codec, framing, TLS and SASL transport, connection, session,
sender and receiver links with flow control and dispositions, and
request/response pairs. The Event Hubs module has its foundations in place
(connection strings, SAS signing, error and retry model, event and batch
types); the producer, consumer, management, and recovery clients are in
progress.

Track the work in [issue #1](https://github.com/j7nw4r/eventhubs-zig/issues/1)
and the [Rust SDK parity plan](https://github.com/j7nw4r/eventhubs-zig/issues/40).
The original design is in [`docs/design.md`](docs/design.md).

| Milestone | Scope | Status |
|---|---|---|
| M0 | Bootstrap: modules, test steps, CI | Complete |
| M1 | AMQP 1.0 core and interoperability tier | Complete |
| M2 | Authentication: connection strings, SAS, CBS token refresh | In progress |
| M3 | Clients and live tests: producer, receiver, management, recovery, emulator | In progress |
| M4 | GA: API review, samples, documentation, 1.0.0 release | Not started |

## Requirements

- Zig 0.16.0 (pinned via `.minimum_zig_version` in `build.zig.zon`)
- macOS or Linux (Windows is out of scope at 1.0.0)

## Installation

```
zig fetch --save git+https://github.com/j7nw4r/eventhubs-zig
```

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
marked with `eventhubs.batch_message_format` (`0x80013700`). Producer and
consumer clients arrive in milestone M3.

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