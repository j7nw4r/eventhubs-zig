# Changelog

This package carries one version that covers both modules, `amqp` and
`eventhubs`. A breaking change in either module bumps the major version of
the package and of both modules.

## 1.0.0 - 2026-12-09

The first stable release. The API is stable from this release onward, under
the SemVer policy above.

### amqp

A general-purpose AMQP 1.0 client library. It names no vendor concept: all
Event Hubs and Azure knowledge lives in the `eventhubs` module.

- AMQP 1.0 primitive type codec: every spec section 1.6 encoding, with
  strict bounds-checked decoding and a described-value type (PR #29).
- Typed performatives (`open`, `begin`, `attach`, `flow`, `transfer`,
  `disposition`, `detach`, `end`, `close`, `error`, `source`, `target`, the
  delivery states, and the SASL frames) and the standard message sections
  with a generic `Message` type (PR #30).
- The frame layer with size and channel validation (PR #31).
- The transport: plain TCP and TLS, SASL ANONYMOUS and PLAIN (PR #32).
- The connection with the frame demultiplexer and heartbeats (PR #33).
- The session with the transfer window and the link routing (PR #35).
- The sender link with credit and multi-frame transfers (PR #37).
- The receiver link with credit, reassembly, and dispositions (PR #39).
- The request/response link pair (PR #46).
- The interoperability tier against an Apache Artemis container, run in CI
  on every push (PR #48).
- The public API review, the module documentation, and the standalone
  samples that import only this module (PR #61).

### eventhubs

The Azure Event Hubs client SDK. It builds on the `amqp` module and carries
every vendor concept: the `$cbs` and `$management` nodes, the
`com.microsoft:*` capabilities, and the `x-opt-*` annotations.

- The connection string parser and the SAS key and token signers (PR #47).
- The error model that mirrors the .NET `FailureReason` values, the
  condition mapping table, and the retry policy (PR #42).
- `EventData` and the size-checked batch envelope (PR #45).
- The Jenkins lookup3 partition-key hash, matching the other SDK clients on
  .NET test vectors (PR #43).
- The CBS authorization layer and the token refresh manager (PR #49).
- The management client with the hub and partition property reads (PR #50).
- The client facade with the connection and CBS handshake, and the live
  test harness with the smoke test (PR #51).
- The producer client with the batch send path and strict outcome policy
  (PR #52).
- The partition receiver with the start-position filter, the batch receive,
  and the resume cursor (PR #53).
- The Entra ID credentials: the client secret and the environment
  credential with the OAuth2 token exchange (PR #54).
- The connection and link recovery layer with the invalidation matrix and
  the structured recovery lifecycle logging (PR #56).
- The live test suite against the emulator CI tier (PRs #55 and #60).
- The samples and documentation for the SDK (PR #59).
- The final API review pass, the `1.0.0` version, this changelog, and the
  release workflow (this release).

### Out of scope at 1.0.0

Buffered producer, event processor and checkpoint store, custom endpoints
(AMQP proxies), idempotent publishing, and OpenTelemetry metrics. The
post-GA plan lives in the [epic](https://github.com/j7nw4r/eventhubs-zig/issues/40).