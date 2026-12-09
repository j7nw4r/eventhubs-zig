# amqp

A general-purpose AMQP 1.0 client library for Zig 0.16.

The module implements the client (initiator) role of the AMQP 1.0
specification. It knows nothing about any broker or cloud service: every
vendor extension, link property, desired capability, source filter, message
annotation, and node address is a value the caller supplies. A third party
can use the library as an AMQP client without ever touching the `eventhubs`
module of this package.

```zig
const amqp = @import("amqp");
```

## What the library is

- A client library: it opens connections to AMQP 1.0 brokers and speaks the
  protocol as the initiating peer. It never accepts inbound connections and
  never routes or stores messages.
- Vendor free: the module names no broker, cloud, or product concept, and a
  CI purity check enforces that rule on `src/amqp/`.
- Documented at the declaration: every public declaration carries a doc
  comment, and a CI rule enforces it on the files that `src/amqp/root.zig`
  exports.
- Tested against a real broker: the interop tier runs the module against
  Apache ActiveMQ Artemis in Docker, and the two samples below prove the
  module stands alone against that broker.

## The 1.0.0 scope

Supported at 1.0.0:

- The client (initiator) role.
- TCP and TLS transports, with system root certificates and explicit
  hostname verification.
- SASL ANONYMOUS and SASL PLAIN.
- Connection open and close, with idle-timeout heartbeats.
- Sessions with window flow control, section 2.5.6.
- Sender links: credit handling, unsettled transfers, multi-frame sends,
  and the outcome of a delivery.
- Receiver links: credit top-up, multi-frame reassembly, pre-settled
  deliveries, and unsettled deliveries with accept, release, reject, and
  modify dispositions (rcv-settle-mode first).
- Request/response link pairs with message-id correlation.
- The full message section codec, format 0.
- Caller-supplied properties, capabilities, and filters on attach.

The public surface is what `src/amqp/root.zig` re-exports: `Value`,
`Message`, `Transport`, `Connection`, `Session`, `Sender`, `Receiver`,
`Delivery`, `RpcLink`, the error and failure types, and the options types
of every call that takes options. The module namespaces below the surface
(`types`, `codec`, `performatives`, `message`, `framing`, `transport`,
`connection`, `session`, `link`, `sender`, `receiver`, `rpc`) are the
building blocks the surface is assembled from, and they are public too,
because the interop tier and advanced callers use them directly.

## Non-goals at 1.0.0

Each non-goal is a deliberate omission with a reason. Stating them plainly
stops the library from presenting an Event-Hubs-shaped subset as complete.

| Non-goal | Reason |
|---|---|
| Transactions | Large surface, and no consumer in scope needs them. |
| The broker (listener) role | This is a client library. It opens connections; it never accepts them. |
| SASL EXTERNAL | It needs client TLS certificates, which `std.crypto.tls.Client` does not support. |
| Exactly-once settlement | rcv-settle-mode second. Rarely implemented, and not needed by the Artemis or Event Hubs defaults. |
| Delivery resumption via the unsettled map | Complex, and recovery re-sends instead. |
| Dynamic source and target nodes | Temporary queues. Deferred until a consumer needs them. |
| Web sockets | Out of scope; the transports are TCP and TLS over TCP. |

## Samples

The two samples in `samples/amqp/` import the `amqp` module and nothing
else. They are the proof that the module stands alone.

- `samples/amqp/send.zig` connects to a broker address with SASL PLAIN and
  sends one message.
- `samples/amqp/receive.zig` connects, attaches a receiver to a node
  address, and accepts the deliveries it reads.

Build them with `zig build samples`. Run them with:

```text
AMQP_SAMPLE_USER=<identity> AMQP_SAMPLE_PASSWORD=<secret> \
  zig-out/bin/amqp-send <host:port> <address> [body]
AMQP_SAMPLE_USER=<identity> AMQP_SAMPLE_PASSWORD=<secret> \
  zig-out/bin/amqp-receive <host:port> <address> [count]
```

## Design

`docs/amqp/design.md` documents the concurrency model and the layering
rule. `docs/design.md` in the repository root holds the full design
contract, including the four test tiers.