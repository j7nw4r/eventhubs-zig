# amqp design notes

Two rules shape this module: the concurrency model and the layering rule.
This page documents both. The full design contract, including the test
tiers and the step-by-step build order, lives in `docs/design.md` in the
repository root.

## Concurrency model

Every client takes an `std.Io` at construction and stores it. The module
never creates an `Io` of its own, and it never spawns an OS thread
directly: all concurrency goes through the `Io` the caller supplies.

One `Connection` owns the socket and runs its tasks on the caller's `Io`:

- A demultiplexer task. It owns the socket read side, reads frames, and
  routes each frame to the per-session `Io.Queue` that the frame's channel
  names. The read side of the socket has exactly one owner, which is what
  keeps frame reads correct under concurrent sends. The put to a queue is
  bounded, so a session that stopped consuming cannot wedge the task.
- A heartbeat task. It sends empty frames on the idle interval the
  connection negotiated, so the connection stays alive while the caller is
  idle. `open` starts it only when the remote peer asks for an idle
  timeout.
- An idle watchdog task. It ends the connection when the remote peer sends
  no frame within the idle timeout that this peer advertised, per section
  2.4.5. `open` starts it only when this peer asks for an idle timeout.

Writers share the socket behind an `Io.Mutex`. A `Sender.send`, a
`Receiver.receive`, and a session flow frame can all write at once; the
mutex serializes the octets, and the `Io` serializes the tasks.

The documented rule for callers: public client objects are not
thread-safe. One client per task is the rule. A `Connection` is safe to
share between tasks only through the API calls it exposes, because its
internals are already task driven; sessions, links, and deliveries belong
to one task each.

Rejected alternative, recorded so it is not re-litigated: a caller-pumped,
task-free design. It cannot keep heartbeats alive while the caller is
idle, and it breaks when a producer and a receiver share one connection.

Teardown order is part of the model. Free a link before its session, the
session before the connection, the connection before the queue memory that
`Session.Storage` holds, and the connection before the transport. The
errdefer chain in `samples/amqp/send.zig` registers this order and is the
worked example.

## The layering rule

The repository ships two public modules in one package, and the dependency
arrow points one way:

```text
eventhubs  --->  amqp
```

- `src/amqp/` is a general-purpose AMQP 1.0 client. It names no vendor
  concept: no product symbol, no vendor annotation name, no vendor
  endpoint knowledge. Every vendor value enters the module as a
  caller-supplied argument: link properties, desired capabilities, source
  filters, message annotations, and node addresses.
- `src/eventhubs/` is the Event Hubs SDK. It imports the `amqp` module and
  supplies every vendor value itself. It may re-export `amqp` message
  types, but it may not reach into `src/amqp/` internals.
- The interop tier (`test/interop/`) imports the `amqp` module alone. It
  is the evidence that the module is a real AMQP 1.0 client and not an
  Event Hubs transport with a general name, so it names no vendor concept
  either.

Two CI checks enforce the rule on every push:

- `zig build purity` runs `scripts/check-amqp-purity.sh` over `src/amqp/`
  and `test/interop/` and fails on a forbidden string. The script also
  rejects symlinks, because a link can hide a forbidden target from a
  content grep.
- `zig build check-amqp-docs` runs `scripts/check-amqp-docs.sh`, which
  derives the exported file set from the `@import` lines of
  `src/amqp/root.zig` and rejects any `pub fn` or `pub const` without a
  preceding `///` doc comment line.

The arrow never reverses. A change that needs a vendor concept inside
`src/amqp/` is a layering violation, and the correct shape is a new
caller-supplied argument that `src/eventhubs/` fills.