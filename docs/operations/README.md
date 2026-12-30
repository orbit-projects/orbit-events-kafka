# Operations and security

## Broker configuration

Construct `KafkaConfig` with bootstrap servers, a topic prefix, and a consumer group ID. TLS and
SASL options are available for deployments that require them; keep credentials in a secret manager
and restrict broker ACLs to the application's topics. The config masks SASL passwords in its
representation.

Provision event topics before use unless the broker's topic-creation policy is intentionally enabled.
When dead-lettering is configured, provision its topic, partitions, retention, monitoring, and
restricted reader access. Dead-letter records preserve the original payload, which may contain
sensitive data.

## Lifecycle and delivery

The plugin registers the transport and closes it during application shutdown. Producer connection
is lazy; subscribing starts the consumer. Shutdown rejects new operations, cancels and joins
consumer tasks, then stops consumers and the producer. If a client stop fails or cleanup is
cancelled, the transport retains ownership so a later `close()` can retry.

Consumers commit only after handler success. Retries use a finite configured count and bounded
backoff. Exhaustion stops that consumer and leaves the source offset uncommitted. With dead-lettering
enabled, the adapter waits for the dead-letter producer acknowledgement before committing. A later
source-commit failure can produce a duplicate dead-letter record. These behaviors provide at-least-
once delivery, not exactly-once processing or an atomic Kafka/dead-letter transaction.

## Verification limits

The default unit suite uses deterministic client doubles to cover adapter logic and lifecycle. It
does not establish broker, TLS/SASL, consumer-group, or deployment behavior. The opt-in live check
requires an isolated Kafka broker; its prerequisites and command are in the
[development guide](../development/README.md). Neither unit coverage nor hosted CI is evidence of
production behavior.
