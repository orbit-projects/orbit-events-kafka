# Security

## Broker access

Use TLS for connections that cross a trusted network boundary. When SASL is required, this adapter
supports PLAIN credentials over the configured Kafka security protocol. Store credentials outside
source control and provide only the permissions needed for the application's event topics and
consumer groups.

`KafkaConfig` stores SASL values as secret strings and omits them from its representation. The
transport does not include vendor exception text or event payloads in its public transport errors.
These controls do not replace broker ACLs, network policy, certificate validation, or secret
rotation.

## Dead-letter data

A dead-letter record contains the original message bytes. Restrict read access and set retention and
monitoring to match the sensitivity of event payloads. The adapter does not redact application data.

## Reporting

Follow the repository [security policy](../../SECURITY.md) for vulnerability reports. This guide
describes package behavior; it is not an independent security audit.
