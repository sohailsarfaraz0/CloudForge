# Changelog

All notable changes are recorded here. The project follows semantic versioning.

## 0.1.0a1 — December 2026 (pre-alpha)

### Added
- Specification v0.9, failure-injection plan, draft threat model and roadmap.
- Reference core in Python (`src/oif`):
  - CloudEvents envelope with OIF attributes and JSON Schema validation.
  - Schema registry with BACKWARD, FORWARD and FULL compatibility checks.
  - Ingress gateway: token authentication, default-deny authorization, message integrity check, validation,
    dead-lettering with reason codes.
  - Short-lived service tokens with revocation; message signing; hash-chained audit log.
  - Bounded retry with back-off and jitter; per-dependency circuit breaker, bulkhead and timeout.
  - Dispatcher with idempotent delivery, per-partition ordering, holding during outages and operator replay.
  - Workflow engine with durable state, idempotent steps, crash resume and reverse-order compensation.
  - W3C Trace Context propagation across retries and replays.
- In-memory partitioned broker for tests and local runs.
- Failure-injection test suite covering all twelve scenarios, plus outage-and-replay and dead-letter replay tests.
- Healthcare prior-authorization demo with synthetic data.
- Continuous integration on Python 3.10 to 3.13.

### Not yet included
- Kafka broker adapter, Kubernetes reference deployment, OpenTelemetry exporter wiring, benchmarks, sector adapters.
  See ROADMAP.md.
