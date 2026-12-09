# eventhubs-zig

Two Zig libraries in one package.

- **`amqp`**: a general-purpose AMQP 1.0 client. It implements the client
  (initiator) role of the AMQP 1.0 specification. It names no broker and no
  cloud service, so it works against any AMQP 1.0 peer.
- **`eventhubs`**: an Azure Event Hubs client SDK. It builds on the `amqp`
  module and adds the Event Hubs protocol details.

## Status

This package is under construction. The scaffold builds, and a consumer can
import both modules. The `amqp` module encodes and decodes the AMQP 1.0
primitive types through `amqp.Value`, `amqp.encode`, and `amqp.decode`. It also
encodes and decodes the performatives, the delivery states, and the message
sections through `amqp.performatives` and `amqp.message`. It reads and writes
AMQP and SASL frames, and it exchanges the protocol headers, through
`amqp.framing`. It connects over TCP or TLS, and it runs the SASL dialog,
through `amqp.Transport`. It runs the open handshake, the begin handshake, and
the attach handshake through `amqp.Connection`, `amqp.Session`, and
`amqp.Sender`, and `amqp.Sender.send` puts one message on the wire and reports
the outcome. `amqp.Receiver` attaches a receiving link with caller-supplied
source filters, grants credit, joins the transfer frames of one delivery into
one message, and reports the outcome of each unsettled delivery with an accept,
a release, a reject, or a modify. `amqp.RpcLink` pairs a sender and a receiver
over one node address, correlates concurrent requests by message id, and times
out cleanly.

On the Event Hubs side, the `eventhubs` module now carries the foundations: the
error model and the condition inventory through `eventhubs.errors`, the retry
policy and the recovery action taxonomy through `eventhubs.retry`, the event
types and the batch envelope through `eventhubs.event_data`, the connection
string parser and the SAS signer, and the Jenkins lookup3 partition-key hash
that places a keyed event on the same partition as the other SDK clients.
Do not use this package in production until version 1.0.0.

Track the work in [issue #1](https://github.com/j7nw4r/eventhubs-zig/issues/1).
Read [issue #40](https://github.com/j7nw4r/eventhubs-zig/issues/40) for the
full Rust SDK parity plan. Read [`docs/design.md`](docs/design.md) for the
original design.

| Milestone | Scope | Status |
|---|---|---|
| M0 | Bootstrap: the two modules, the test steps, and CI | Complete |
| M1 | AMQP 1.0 core: codec, framing, transport, connection, session, links, interoperability tier | Complete |
| M2 | Authentication: connection strings, SAS signing, CBS token refresh | In progress (parser and SAS signer done; CBS next) |
| M3 | Clients and live tests: producer, receiver, management, recovery, emulator tier | In progress (error model, retry, event types, and the batch envelope done) |
| M4 | GA: API review, samples, documentation, the 1.0.0 release | Not started |

## Requirements

- Zig 0.16.0. The package pins it with `.minimum_zig_version` in
  `build.zig.zon`.
- macOS or Linux. Windows is out of scope at 1.0.0.

## Install

```
zig fetch --save git+https://github.com/j7nw4r/eventhubs-zig
```

Then import one module, or both, in your `build.zig`:

```zig
const eh = b.dependency("eventhubs", .{
    .target = target,
    .optimize = optimize,
});

// The Event Hubs SDK.
exe.root_module.addImport("eventhubs", eh.module("eventhubs"));

// Or the AMQP 1.0 client alone.
exe.root_module.addImport("amqp", eh.module("amqp"));
```

## Examples

### Send one message with the AMQP client

The `amqp` module speaks to any AMQP 1.0 peer. This program connects over TLS
with SASL ANONYMOUS, opens a connection and a session, attaches a sending link,
and sends one message. Tear the layers down in order: link, session,
connection, queue memory, transport.

```zig
const std = @import("std");
const amqp = @import("amqp");

pub fn main() !void {
    const gpa_inst = std.heap.page_allocator;

    var io_threaded: std.Io.Threaded = .init(gpa_inst, .{});
    defer io_threaded.deinit();
    const io = io_threaded.io();

    // Connect over TLS with SASL ANONYMOUS.
    const transport = try amqp.Transport.connect(gpa_inst, io, "my-namespace.servicebus.windows.net", 5671, .{
        .tls = .required,
        .sasl = .anonymous,
    });

    const connection = try amqp.Connection.open(gpa_inst, io, amqp.Stream.of(transport), .{
        .container_id = "my-client",
    });

    var session_storage: amqp.session.Storage = try .init(gpa_inst, 64);

    const session = try amqp.Session.begin(connection, &session_storage, .{});

    const sender = try amqp.Sender.attach(session, .{
        .link = .{ .address = "my-queue" },
    });

    const result = try sender.send("hello from zig", .{});
    std.debug.print("outcome: {s}\n", .{@tagName(result.outcome)});

    sender.deinit();
    session.deinit();
    connection.deinit();
    session_storage.deinit(gpa_inst);
    transport.close();
    result.deinit();
}
```

A plain-TCP broker takes `.tls = .disabled`, and SASL PLAIN takes
`.sasl = .{ .plain = .{ .authcid = ..., .password = ... } }`. A receiving link
(`amqp.Receiver.attach`) and a request/response pair (`amqp.RpcLink.open`)
sit on the same session.

### Parse a connection string and build a batch

The `eventhubs` module now carries the SDK foundations: the connection string
parser, the partition-key hash, and the event and batch types. The producer and
consumer clients land in a later milestone.

```zig
const std = @import("std");
const eventhubs = @import("eventhubs");

pub fn main() !void {
    const gpa_inst = std.heap.page_allocator;

    // Parse a connection string and resolve the hub name.
    var conn = try eventhubs.connection_string.parse(gpa_inst,
        "Endpoint=sb://myns.servicebus.windows.net/;EntityPath=my-hub;SharedAccessKeyName=listener;SharedAccessKey=BASE64KEY=");
    defer conn.deinit(gpa_inst);
    const hub = try eventhubs.connection_string.resolveHubName(conn, null);
    std.debug.print("hub: {s}, tls: {s}\n", .{ hub, if (conn.use_tls) "on" else "off" });

    // Route a keyed event the same way the other SDK clients do.
    const hash = eventhubs.partition_hash.hash("order-42");
    const partition = eventhubs.partition_hash.partition_index(hash, 4);
    std.debug.print("partition: {d}\n", .{partition});

    // Build a batch and take the wire envelope.
    var batch = eventhubs.Batch.init(gpa_inst, 256 * 1024, null);
    defer batch.deinit();
    _ = try batch.tryAdd(.{ .body = "hello", .message_id = "1" });
    var envelope = try batch.takeEnvelope();
    defer envelope.deinit();
    std.debug.print("batch envelope ready, format 0x{x}\n", .{envelope.format});
}
```

A single-event envelope carries message format 0. A multi-event envelope marks
delivery with `eventhubs.batch_message_format` (`0x80013700`), and the sender
puts that format on the wire.

## Versions

The two modules share one version, because a Zig package carries exactly one
version. A breaking change in either module increases the major version.

## The layer purity rule

`src/amqp/` must contain no Event Hubs concept and no Azure concept. It names
no `com.microsoft:*` symbol, no `x-opt-*` annotation, and no management node
address. The `eventhubs` layer passes link properties, desired capabilities,
source filters, message annotations, and node addresses into the `amqp` API as
caller-supplied values.

`scripts/check-amqp-purity.sh` enforces the rule, and CI runs it on every push.
This keeps the `amqp` module honest as a general-purpose library.

## Development

```
zig build test          # run the unit tests of both modules
zig build test-interop  # run the AMQP interoperability tests against Artemis
zig build fmt           # make sure the source is formatted
zig build purity        # make sure the amqp module stays vendor free
```

CI runs all of these on `ubuntu-latest` and on `macos-latest`, and a Linux job
runs the interop tier against an ActiveMQ Artemis container on every push.

### The interoperability tier

`zig build test-interop` proves the `amqp` module is a real AMQP 1.0 client and
not an Event Hubs transport with a general name. It imports the `amqp` module
alone and runs against Apache ActiveMQ Artemis over plain TCP with SASL PLAIN:
open and close, heartbeats past the negotiated idle timeout, a 50 message round
trip with properties, an explicit reject, and a multi-frame message in each
direction. Start the broker with:

```
docker compose -f docker/interop/docker-compose.yml up -d
AMQP_INTEROP_ADDR=localhost:5672 AMQP_INTEROP_USER=artemis \
AMQP_INTEROP_PASSWORD=artemis zig build test-interop
```

Every test returns `error.SkipZigTest` when the variables are absent, so a
developer with no Docker still gets a green build.

### The live tests

`zig build test` runs every unit test with no network. The live tests of
`src/amqp/transport.zig` open a real connection, and each one returns
`error.SkipZigTest` when its environment variables are absent. So a developer
with no broker still gets a green build.

The layer purity rule forbids the name of the vendor inside `src/amqp/`, so the
variables carry neutral names:

| Variable | Meaning |
|---|---|
| `AMQP_LIVE_HOST` | The host name of the broker, such as the fully qualified name of an Event Hubs namespace. Required. |
| `AMQP_LIVE_PORT` | The port. The default is 5671, the AMQP over TLS port. |
| `AMQP_LIVE_AUTHCID` | The identity of the SASL PLAIN test. |
| `AMQP_LIVE_PASSWORD` | The secret of the SASL PLAIN test. |

For an Event Hubs namespace, `AMQP_LIVE_HOST` takes the `Endpoint` host of the
connection string, and the two PLAIN variables take `SharedAccessKeyName` and
`SharedAccessKey`. Event Hubs itself authorizes over a token and accepts SASL
ANONYMOUS, so the ANONYMOUS test needs `AMQP_LIVE_HOST` alone:

```
AMQP_LIVE_HOST=<namespace>.servicebus.windows.net zig build test
```

Every live test has a 30 second timeout, so a peer that never answers fails the
test instead of stopping the suite. No test ever prints a credential.

## License

MIT. See [`LICENSE`](LICENSE).
