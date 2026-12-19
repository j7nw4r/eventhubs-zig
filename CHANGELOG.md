# Changelog

This package carries one version that covers both modules, `amqp` and
`eventhubs`. A breaking change in either module bumps the major version of
the package and of both modules.

## [Unreleased]

### eventhubs

- Connection-level recovery completes the recovery layer of design.md
  step 20 (issue #57, epic #40). `Client.ensureLive` detects the dead
  connection bundle and re-dials it: the transport, the connection, the
  session, the CBS client, and the management client are recreated as one
  unit, the reconnect_connection row of the invalidation matrix of owner
  decision D28. The facade operations re-dial lazily on the next call,
  and the producer and receiver recovery paths re-dial before the
  re-attach, with the CBS audience re-authorized on the fresh client. A
  closed client refuses the re-dial (owner decision D26).
- The wire-level recovery tests of step 20 cover the done-when scenarios
  as scripted-peer tests: a connection drop mid-receive recovers and
  resumes at the next offset, a link detach during send recovers and the
  batch lands once, and a terminal detach surfaces without retry.
- The checkpoint store interface of milestone 5 (issue #73, epic #40 §5
  E3): the `CheckpointStore` vtable, the `Checkpoint` and `Ownership`
  models with the blob key layout, and the in-memory reference store.
  The key folds the namespace, the hub name, and the consumer group to
  lowercase ASCII, and keeps the partition id case, so one Event Hub
  lands on one key set however the caller spells the group. A stale ETag
  is a lost claim, never an error: the store omits the partition and the
  batch continues, and every write rotates the ETag to a fresh UUID.
- The minimal Azure Blob Storage client of milestone 5 (issue #74, epic
  #40 §5 E4): the SharedKey canonicalized-request signer with the
  culture-ordered `x-ms-*` header sort, the purpose-built XML tokenizer
  for the list pages and the error bodies, and the four operations the
  blob checkpoint store stands on: putBlob with the `If-None-Match: *`
  create condition, setBlobMetadata with the `If-Match` ETag guard, the
  paginated listBlobs, and the error extraction with the
  `x-ms-error-code` header and the XML `<Error><Code>` fallback for the
  pre-2017-07-29 services. The 412, 409, and 404 answers classify into
  the claim-flow categories, and the live tier runs the round trip
  against Azurite behind the `AZURITE_BLOB_ENDPOINT` guard.
- The blob checkpoint store of milestone 5 (issue #75, epic #40 §5 E5):
  the `CheckpointStore` vtable over the E4 blob client, the production
  shape of the checkpoint surface. The claim is the conditional metadata
  write when the record carries an ETag and the create-only write when it
  does not; the 412 `ConditionNotMet` and the 409 `BlobAlreadyExists` are
  lost claims, successful outcomes with the record omitted, and the
  distinction from the real errors that wear the same status runs over the
  `x-ms-error-code` header with the XML fallback. The checkpoint update is
  the unconditional metadata write with the 404-create fallback, and only
  ownerships are ETag-guarded: no blob lease exists anywhere, the
  concurrency is purely the conditional headers. The mock tier ports the
  Rust companion's tests, and the live tier gains the two-processor
  contention run against Azurite behind the same guard.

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