# Development

This package supports CPython 3.11 through 3.14. From the package directory, install the development
extras and run the local checks:

```bash
python -m pip install -e '.[dev]'
pytest
ruff check src tests
ruff format --check src tests
mypy
```

## Live broker check

Unit tests inject deterministic clients to check transport behavior, including retries, offset
commits, error sanitization, and cleanup. They do not exercise a Kafka broker. The opt-in check below
publishes and consumes through a real broker configured by the operator:

```bash
export ORBIT_KAFKA_BOOTSTRAP_SERVERS='localhost:9092'
pytest -q -m live tests/integration/test_kafka_live.py
```

Use an isolated broker, not a shared or production cluster. The broker must permit topic creation for
`orbit.integration.integration.ping`, or that topic must already exist. Each run creates a consumer
group and uses a unique delivery key. This check uses plaintext connections; it does not validate
TLS, SASL, managed Kafka, or production deployment settings.

## Contributions

Add focused regression coverage for behavior changes. Update the README or the relevant guide when
a public contract, configuration option, security property, lifecycle rule, or operating assumption
changes. Report hosted CI and live broker evidence separately; neither local unit tests nor CI prove
behavior against a deployed broker.
