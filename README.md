# Open Integration Framework (OIF)

**A reusable, openly available, cloud-native framework for secure, fault-tolerant data exchange and workflow automation between enterprise systems.**

> **Project status: pre-alpha (0.1.0a1).** The specification (v0.9) is open for review, and a Python reference core of
> all five components is available with a failure-injection test suite that passes in-process. It is **not ready for
> production use**. The Kafka adapter, Kubernetes reference deployment, benchmarks and sector adapters are planned for
> release v0.1 (September 2027) and later. See [ROADMAP.md](ROADMAP.md) and [CHANGELOG.md](CHANGELOG.md).

---

## Why this project exists

Most organizations run many separate applications, databases and cloud services that must exchange data to keep
operations running. The connections between them are usually built as one-off integration code for each pair of
systems. That pattern produces the same five problems again and again:

| Problem | What happens |
| --- | --- |
| Inconsistent data | Systems exchange malformed or mismatched data; teams reconcile it by hand. |
| Brittle recovery | One failed step stops a whole business process, or a retry applies a transaction twice. |
| Cascading failure | When one system fails, errors spread to everything connected to it. |
| Uneven security | Authentication, encryption and audit logging differ from one integration to the next. |
| No visibility | Nobody can see where a message is or why a process failed until harm is done downstream. |

Good open-source building blocks already exist: message brokers such as Apache Kafka, workflow engines such as
Temporal, integration libraries such as Apache Camel, application runtimes such as Dapr, and observability standards
such as OpenTelemetry. OIF does not replace them. What is missing is an **open, documented and tested way to combine
them correctly**, with published failure-injection results that an adopter can check *before* relying on it.

Large organizations can afford to build and harden this layer themselves. Smaller hospitals, community banks and
public agencies often cannot. OIF aims to give them a verified starting point.

## The five components

```mermaid
flowchart LR
    A[Source systems] --> V
    subgraph OIF[Open Integration Framework]
      V[1. Validated event-driven exchange] --> O[2. Orchestration with controlled recovery]
      O --> F[3. Fault isolation and resilience]
      S[4. Security by default] -.applies to every call.-> V
      S -.-> O
      S -.-> F
      X[5. Built-in observability] -.traces every hop.-> V
      X -.-> O
      X -.-> F
    end
    F --> B[Target systems]
    AD[Sector adapters: healthcare, financial services, public administration] --- OIF
```

| # | Component | What it does | Problem it removes |
| --- | --- | --- | --- |
| 1 | Validated event-driven exchange | Validates every message against a versioned schema at the boundary; routes invalid messages to a dead-letter queue with a reason code | Silent data corruption when one system changes its format |
| 2 | Orchestration with controlled recovery | Runs multi-step, cross-system processes with idempotency keys, bounded retries, compensation steps and operator-triggered replay | Lost or duplicated transactions; manual data repair |
| 3 | Fault isolation and resilience | Circuit breakers, bulkheads and timeouts per dependency; ordered replay after an outage | One failing system taking down unrelated flows |
| 4 | Security by default | Mutual TLS, short-lived credentials, per-service authorization and a tamper-evident audit log on every service-to-service call (NIST SP 800-207) | Security added unevenly, project by project |
| 5 | Built-in observability | OpenTelemetry traces, metrics and logs; one trace ID follows a message end to end, including retries and replays | Failures found only after downstream harm |

Full details: [docs/SPECIFICATION.md](docs/SPECIFICATION.md).

## Quick start

```bash
git clone https://github.com/sohail-sarfaraz/open-integration-framework.git
cd open-integration-framework
pip install -e ".[test]"
pytest -v                              # 12 failure-injection scenarios + component tests
python examples/prior_auth_demo.py     # end-to-end healthcare demo with synthetic data
```

Minimal use:

```python
from oif import Runtime, Dependency, new_envelope

rt = Runtime()
rt.registry.register("prior-auth-status@1", "1.0.0", {
    "type": "object", "required": ["requestId", "status"],
    "properties": {"requestId": {"type": "string"}, "status": {"type": "string"}}})
token = rt.add_producer("payer-system", "prior-auth-status@1")
rt.dispatcher.route("prior-auth-status@1", Dependency("provider-system", lambda env: print(env["data"])))

env = new_envelope(source="urn:oif:payer-system", type="priorauth.status", flow="prior-auth-status@1",
                   schema_uri="https://example.org/s/1.0.0", schema_version="1.0.0",
                   idempotency_key="PA-1-approved", partition_key="PA-1",
                   data={"requestId": "PA-1", "status": "approved"})
rt.gateway.submit(token, rt.signer.sign("payer-system", env))
rt.dispatcher.run_until_idle("prior-auth-status@1")
```

## Project layout

| Path | Contents |
| --- | --- |
| `docs/` | Specification, failure-injection plan, threat model |
| `src/oif/` | Reference core: envelope, schema registry, gateway, security, resilience, dispatcher, workflow engine, tracing |
| `src/oif/schemas/` | JSON Schemas for the message envelope and dead-letter records |
| `tests/` | Failure-injection scenarios 1–12 and component tests |
| `examples/` | Healthcare prior-authorization demo |
| `results/` | Recorded test results per release |

## How OIF is verified

Every release must pass published acceptance tests, including a **twelve-scenario failure-injection suite**
(broker restarts, duplicate delivery, out-of-order messages, schema changes mid-stream, network partitions, expired
credentials, altered messages and more). Results are recorded in this repository so that anyone can rerun them.

- Failure-injection plan: [docs/FAILURE_INJECTION.md](docs/FAILURE_INJECTION.md)
- Latest results: [results/v0.1.0a1-in-process.md](results/v0.1.0a1-in-process.md)
- Draft threat model: [docs/THREAT_MODEL.md](docs/THREAT_MODEL.md)
- Message schemas: [src/oif/schemas/](src/oif/schemas/)

## Sector adapters (planned)

| Adapter | Standards | First flows |
| --- | --- | --- |
| Healthcare | HL7 FHIR R4; payer API requirements of CMS-0057-F | Patient access and prior-authorization status exchange |
| Financial services | ISO 20022 | Payment initiation and status, with idempotency and audit trail |
| Public administration | NIEM | Case or benefit record exchange between a legacy system and a modern portal |

All test data is synthetic (for healthcare, generated with Synthea). The project never uses real personal, health
or financial data.

## Roadmap at a glance

| Milestone | Target | What will be in place |
| --- | --- | --- |
| M1 | March 2027 | Specification v0.9, reference architecture, draft threat model, public repository |
| M2 | September 2027 | Release v0.1: five working components and the twelve-scenario failure-injection suite |
| M3 | December 2027 | Release v1.0, benchmark and reliability report, independent security review |
| M4 | June 2028 | Healthcare and financial-services adapters; external evaluations |
| M5 | December 2028 | Public-administration adapter; first documented pilot with a U.S. organization |
| M6 | December 2031 | Version 2; co-maintainers from at least two other organizations |

## Get involved

Review of the specification is the most useful contribution right now. Please open an issue using the
**Specification feedback** template, or see [CONTRIBUTING.md](CONTRIBUTING.md).

Security issues: please follow [SECURITY.md](SECURITY.md) and do not open a public issue.

## License

Apache License 2.0. See [LICENSE](LICENSE).

## Maintainer

Sohail Sarfaraz, independent open-source project. This project is developed on personal time and equipment and is
not affiliated with, endorsed by, or developed for any employer.
