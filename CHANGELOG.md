# Changelog

Notable user-facing changes are recorded here.

## Unreleased

- Retain Kafka producer ownership when startup cleanup fails so transport shutdown can retry it.
- Retain Kafka consumer ownership when startup cleanup fails so transport shutdown can retry it.
- Remove generated test-environment and source-tree file listings from the architecture guide.
- Replace generic operations guidance with Kafka-specific lifecycle, delivery, and broker details.
- Replace manifest inventory with concise architecture, development, and operations guidance.
- Add an opt-in live Kafka publish/consume integration check.
- Remove the workspace-specific sibling checkout installation example.
- Remove stale local test, lint, type-check, and build results from the development guide.
- Install the built wheel and source distribution into isolated targets and import the installed
  package in CI.
- Fix the CLI connection-check action to construct Core's keyword-only `ControlResult` contract.
