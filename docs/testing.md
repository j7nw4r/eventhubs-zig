# Testing the eventhubs SDK

This document describes the tiers that need a running broker or service.
The unit tier (`zig build test`) needs neither and runs on every push.

## The tiers that need infrastructure

| Tier | Command | Infrastructure | Credentials |
|---|---|---|---|
| AMQP interop | `zig build test-interop` | Artemis container, `docker/interop/` | none |
| Live | `zig build test-live` | a real namespace, or the emulator below | `EVENTHUB_CONNECTION_STRING` |

The two tiers can run on one host at the same time. The Artemis stack
publishes the AMQP port 5672 of the host, and so does the emulator stack,
so stop one before starting the other, or publish one on another port.

## The emulator stack

The emulator stack runs the live tier with no cloud secrets. It lives in
`docker/emulator/` and the CI job `emulator` in `.github/workflows/ci.yml`
runs it on every push. The images are pinned in the compose file; see the
comments there for the choice.

Start the stack from a fresh clone:

```sh
docker compose -f docker/emulator/docker-compose.yml up -d
```

Wait for readiness: the emulator opens the AMQP port before it finishes
creating the configured entities, so give it a settle window of about ten
seconds after port 5672 answers.

Run the live tier against it:

```sh
EVENTHUB_CONNECTION_STRING="Endpoint=sb://localhost;EntityPath=eh1;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=emulator;UseDevelopmentEmulator=true" \
EVENTHUB_NAME=eh1 \
EVENTHUB_EMULATOR=1 \
zig build test-live --summary all
```

The key value is arbitrary: the emulator does not check the SAS signature.
The connection string carries `EntityPath=eh1` because the client facade
resolves the hub name from `EntityPath`; `EVENTHUB_NAME` must name the same
hub, and the parser rejects a conflict between the two.

Stop the stack and leave no container behind:

```sh
docker compose -f docker/emulator/docker-compose.yml down
```

## The emulator contract for live tests

The emulator is not a Dedicated cluster, and the live tier runs against it
in CI. Three rules keep the tier honest on both targets:

- **Partition ids.** Every live test either discovers the partitions
  through `getEventHubProperties` or uses an id the compose config declares.
  The config declares one hub, `eh1`, with 4 partitions, and the consumer
  group `$Default`, which the emulator creates automatically. Never hardcode
  a partition id above what the config declares.
- **Capability skips.** A test that asserts on a capability the emulator
  lacks calls `harness.skipOnEmulator` before it asserts, and the CI job
  marks the run with `EVENTHUB_EMULATOR=1`. The known case is the
  geo- replication assertions.
- **Last-enqueued tracking.** The receiver runtime-metric capability
  `com.microsoft:enable-receiver-runtime-metric` (owner decision D12) is
  honored by the emulator: the live consumer test verified it against
  emulator 2.2.1. On a target that does not honor it, the fallback is the
  management read `getPartitionProperties`, which the emulator serves.