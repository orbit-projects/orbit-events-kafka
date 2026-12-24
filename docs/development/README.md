# Orbit Events Kafka: development

This package declares support for `>=3.11,<3.15` in `pyproject.toml`. That declaration is distinct from evidence that hosted CI ran.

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

Optional SDKs and live-service tests are described by the package README. Do not run an opt-in live test against a shared or production service unless its own documentation explicitly supports that use.

## Contribution expectations

Add focused regression coverage for behavior changes. Update the README and relevant guide when a contract, configuration option, security property, lifecycle rule, or operational assumption changes. Report the exact versions and services exercised; local checks do not imply hosted CI or release validation.

The current local quality matrix passes on CPython 3.11, 3.12, 3.13, and 3.14: all 7 tests, Ruff
lint and format checks, strict mypy, and wheel/sdist builds pass on each interpreter. The suite uses
fake Kafka clients; no broker, TLS/SASL configuration, consumer-group coordination, or hosted CI was
exercised.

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
