# Orbit Events Kafka: architecture and boundaries

## Responsibility

`orbit-events-kafka` is an optional Apache Kafka transport for Orbit Core's typed `EventTransport`
contract. It is installed independently; neither Core nor the in-process Core event bus gains an
`aiokafka` dependency.

```bash
python -m pip install orbit-core orbit-events-kafka
```

## Declared dependencies

The following dependency declarations come from the checked-in manifests. Optional groups and development dependencies are called out separately.

### `pyproject.toml`
- `aiokafka>=0.12,<1`
- `orbit-core>=0.1.0a1,<0.2`
- Optional `dev` group: `pytest>=8,<10`, `pytest-asyncio>=0.24,<2`, `ruff>=0.8,<1`, `mypy>=1.13,<2`.

Declared dependencies do not mean that optional providers or services are bundled with this package.

## Public contract and scope

## Delivery contract and limits

Events use CloudEvents 1.0 structured JSON and are mapped to `<topic_prefix>.<event_name>`. The
maximum encoded message size is configurable and bounded. Consumers disable automatic offset commits
and commit only after the handler completes, providing at-least-once processing. A failed handler is
retried a configured finite number of times with bounded backoff. Once retries are exhausted, that
consumer stops without committing the failed offset; restarting/rebalancing the group can deliver it
again. Inspect `failed_subscriptions` and application logs for stopped consumers.

This is not exactly-once processing: handlers must be idempotent when duplicate delivery matters.
Dead-letter delivery is opt-in through `KafkaConfig.dead_letter_topic`. The adapter publishes the
unchanged payload and safe source metadata, waits for the broker acknowledgement, then commits the
source offset. A failed publish leaves the source uncommitted. A commit failure after a successful
DLQ publish can produce a duplicate; the key identifies the source topic, partition, and offset but
does not provide broker-side deduplication or atomicity.

The operator provisions DLQ topics, partitions, retention, ACLs, and monitoring. DLQ payloads may
contain sensitive original data and need restricted readers. Topic creation, schema registry,
outbox, and cross-service transactions remain outside this adapter. Unit tests use deterministic
client doubles; the opt-in live broker test is documented separately and is not part of the default
suite.

## Boundary rules

Keep provider SDKs, credentials, transports, and provider-specific error translation in provider adapters. Keep reusable capability contracts in the matching capability package and lifecycle orchestration in Core. Apply the relevant layer for this repository and preserve the dependency direction shown above.
