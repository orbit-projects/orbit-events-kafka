# Orbit Events Kafka: development

The package metadata supports Python 3.11 through 3.14. Check hosted CI separately for the status
of automated runs.

Use the checks for each language manifest present in this repository:

### Python package

```bash
python -m pip install -e '.[dev]' build
pytest
ruff check src tests
ruff format --check src tests
mypy
python -m pip install --upgrade 'setuptools>=84.1.0'
pip-audit --skip-editable --progress-spinner off
```

Live-service checks are opt-in and require an isolated broker. Do not point them at shared or
production services.

## Contribution expectations

Add focused regression coverage for behavior changes. Update the README and relevant guide when a
contract, configuration option, security property, lifecycle rule, or operational assumption
changes. Report the exact versions and services exercised; local checks do not imply hosted CI or
release validation.

The default unit suite uses fake Kafka clients. It does not establish broker behavior, TLS/SASL
configuration, consumer-group coordination, or deployed behavior. A separate live check publishes
and consumes an event against a broker configured by the operator:

```bash
export ORBIT_KAFKA_BOOTSTRAP_SERVERS='localhost:9092'
pytest -q -m live tests/integration/test_kafka_live.py
```

The broker must permit topic creation for `orbit.integration.integration.ping`, or that topic must
already exist. Each run uses a new consumer group and a unique delivery key. The default CI
environment does not set the broker variable, so this check skips there. It uses plaintext Kafka
configuration; the test does not verify TLS, SASL, managed brokers, or production deployment
settings. Check the hosted workflow separately for the current unit-suite status.

## Release readiness

Before publishing, align the package version and alpha status in `pyproject.toml`, `CHANGELOG.md`,
and release notes. CI installs each built wheel and source distribution into separate temporary
targets without resolving dependencies and verifies that the package imports from each target.
Inspect both archives, confirming that the Kafka transport, plugin entry points, dependency
metadata, license, and typing marker are included. Check that a clean installation resolves
supported versions of Orbit Core, Orbit Events, and `aiokafka`, and that the advertised CPython
3.11–3.14 range matches the hosted matrix.

Review delivery changes against the README and operations guide. In particular, verify that
automatic commits remain disabled, source offsets are committed only after handler success or a
confirmed dead-letter write, retry count and backoff remain finite and bounded, and exhausted
handlers leave the source offset uncommitted. Confirm consumer stop/restart behavior and group
rebalancing implications. Preserve the explicit at-least-once boundary: handler retries, process
restarts, rebalances, and a successful dead-letter write followed by a failed source commit can
produce duplicates. Do not describe this adapter as exactly once or as providing atomic Kafka/DLQ
transactions.

When dead-letter behavior changes, verify the original-byte preservation and bounded source
metadata, duplicate-identifying record key, producer acknowledgment handling, and failure paths for
both DLQ publication and source-offset commit. Keep DLQ topic provisioning, ACLs, retention,
monitoring, and sensitive-payload access requirements in the operations guide. State clearly that
the adapter does not provision topics or supply a schema registry or outbox.

Record fake-client tests and hosted CI separately from live Kafka evidence. A provider-backed
release check should identify the broker version, topic and consumer-group configuration, TLS/SASL
setup, retry and rebalance scenarios exercised, and whether a DLQ was provisioned. Never use
successful fake-client coverage to claim broker behavior, and make unverified live behavior clear
in release notes.
