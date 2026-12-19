# Testing the eventhubs SDK

This document describes the four test tiers and what each needs. The unit
tier needs no infrastructure and runs on every push.

## The four tiers

| Tier | Command | Infrastructure | Credentials |
|---|---|---|---|
| Unit | `zig build test` | none | none |
| AMQP interop | `zig build test-interop` | Artemis container, `docker/interop/` | none |
| Emulator | `zig build test-live` with the emulator stack below | the emulator container, `docker/emulator/` | none |
| Live | `zig build test-live` with a real namespace | a real Azure namespace | `EVENTHUB_CONNECTION_STRING` |

The emulator and live tiers run the same suite: the tests read the
connection string from the environment and skip themselves when it is
absent, so a machine without Docker still gets a green build.

## The environment variables

| Variable | Tier | Meaning |
|---|---|---|
| `EVENTHUB_CONNECTION_STRING` | live | the namespace connection string; a secret, never printed |
| `EVENTHUB_NAME` | live | the optional hub name; must match the `EntityPath` of the connection string |
| `EVENTHUB_EMULATOR` | emulator | set to `1` so capability-skip rules apply |
| `AZURITE_BLOB_ENDPOINT` | live | the blob endpoint of the Azurite round trips of issues #74 and #75, for example `http://127.0.0.1:10000/devstoreaccount1`; the blob tests skip without it |
| `AZURITE_BLOB_ACCOUNT` | live | the optional blob account name; defaults to the well-known Azurite development account |
| `AZURITE_BLOB_ACCOUNT_KEY` | live | the optional base64 account key; defaults to the public Azurite development key |
| `AZURITE_BLOB_CONTAINER` | live | the optional container name; the blob tests create a unique container when it is absent |
| `AMQP_INTEROP_ADDR` | interop | the Artemis AMQP address, for example `localhost:5672` |
| `AMQP_INTEROP_USER`, `AMQP_INTEROP_PASSWORD` | interop | the Artemis SASL PLAIN identity |
| `AMQP_LIVE_HOST`, `AMQP_LIVE_PORT` | amqp live | the broker host and port of the `src/amqp` live tests |
| `AMQP_LIVE_AUTHCID`, `AMQP_LIVE_PASSWORD` | amqp live | the SASL PLAIN identity of the `src/amqp` live tests |

The two infrastructure tiers can run on one host at the same time. The
Artemis stack publishes the AMQP port 5672 of the host, and so does the
emulator stack, so stop one before starting the other, or publish one on
another port.

## The interop stack, locally

```sh
docker compose -f docker/interop/docker-compose.yml up -d
AMQP_INTEROP_ADDR=localhost:5672 AMQP_INTEROP_USER=artemis \
AMQP_INTEROP_PASSWORD=artemis zig build test-interop
docker compose -f docker/interop/docker-compose.yml down
```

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

## The live tier, against a real namespace

```sh
EVENTHUB_CONNECTION_STRING="$(op read 'op://Personal/Azure Test Event Hub Namespace Connection String/Connection String')" \
EVENTHUB_NAME='<hub>' \
zig build test-live
```

The connection string must never appear in code, commits, logs, or test
output. Passing looks like zero failures and zero skips; a skip indicates
a missing variable. CI runs the live tier on manual dispatch and nightly,
with the connection string as a repository secret.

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
  marks the run with `EVENTHUB_EMULATOR=1`. The known cases are the
  geo- replication assertions and the virtual consumer group assertion:
  the real service lets an authorized receiver attach with a consumer
  group name it never created, and emulator 2.2.1 refuses that attach
  with a link error.
- **Last-enqueued tracking.** The receiver runtime-metric capability
  `com.microsoft:enable-receiver-runtime-metric` (owner decision D12) is
  honored by the emulator: the live consumer test verified it against
  emulator 2.2.1. On a target that does not honor it, the fallback is the
  management read `getPartitionProperties`, which the emulator serves.