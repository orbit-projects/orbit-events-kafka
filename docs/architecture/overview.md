# Architecture and boundaries

## Responsibility

`orbit-events-kafka` implements Orbit Core's asynchronous event transport over Apache Kafka. It is
an optional adapter: Core and the in-process event bus do not depend on the Kafka client.

The adapter owns one producer and the consumers created by its subscriptions. `KafkaTransportPlugin`
registers the transport with the application and closes it during shutdown. Provider settings and
client errors stay inside the adapter; callers use Orbit events and sanitized transport errors.

## Delivery

Events are encoded as CloudEvents 1.0 structured JSON and written to
`<topic_prefix>.<event_name>`. Consumers disable automatic offset commits. A source offset is
committed after its handler completes, or after a configured dead-letter write is acknowledged.
Handler retries are finite. Exhausted handlers stop their consumer and leave the source offset
uncommitted for later delivery.

Delivery is at least once. Handler effects can be repeated after a process failure, rebalance, or
commit failure, so handlers should be idempotent when duplicates matter. A dead-letter write and
source commit are not one atomic transaction; the dead-letter record key identifies the source
partition and offset to help recognize duplicates.

## Limits

The adapter does not provision topics, provide a schema registry or outbox, or make transactions
across services. Operators provision and secure the event and optional dead-letter topics. The
[operations guide](../operations/README.md) covers broker configuration and deployment concerns.
