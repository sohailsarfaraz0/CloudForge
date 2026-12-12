# Open Integration Framework — Specification

**Version:** 0.9 (draft for public review)
**Status:** Open for comment. A pre-alpha reference implementation is in `src/oif/`. Normative language follows RFC 2119: **MUST**, **SHOULD**, **MAY**.

---

## 1. Scope

OIF defines how independent systems exchange data and run multi-step workflows with:

- validated, versioned messages;
- recovery without lost or duplicated side effects;
- isolation of failing dependencies;
- authentication, authorization and audit on every service-to-service call;
- end-to-end tracing.

OIF is a layer **between** systems an organization already runs. It does not replace those systems, and it does not
replace message brokers, workflow engines or service meshes. It specifies how to combine them and how to prove the
combination works.

### 1.1 Non-goals

- OIF is not a commercial integration platform and has no paid edition.
- OIF does not store business data beyond what is needed for delivery, replay and audit.
- OIF does not certify any deployment as compliant with HIPAA, PCI DSS, CJIS or any other regime. It provides
  controls and evidence that an adopting organization can map to those regimes itself.

### 1.2 Terms

| Term | Meaning |
| --- | --- |
| Producer | A system that emits a message into OIF |
| Consumer | A system that receives a message from OIF |
| Flow | A named, versioned path a message takes from a producer to one or more consumers |
| Workflow | A multi-step process across systems, coordinated by the orchestration component |
| Side effect | Any change a consumer makes in its own system as a result of a message |
| Dead-letter queue (DLQ) | Storage for messages that cannot be processed, each with a reason code |
| Replay | Re-delivery of stored messages after a failure, under operator control |

---

## 2. Architecture

```mermaid
flowchart TB
    P[Producer] -->|mTLS + token| G[Ingress gateway]
    G --> V[Schema validation]
    V -->|valid| B[(Event broker)]
    V -->|invalid| D[(Dead-letter queue)]
    B --> W[Workflow orchestrator]
    W --> CB[Per-dependency circuit breaker and bulkhead]
    CB -->|mTLS + token| C[Consumer]
    W --> ST[(Durable workflow state)]
    W --> A[(Tamper-evident audit log)]
    subgraph Observability
      T[OpenTelemetry collector]
    end
    G -.trace.-> T
    V -.trace.-> T
    W -.trace.-> T
    CB -.trace.-> T
```

The reference deployment uses containerized, independently deployable services on Kubernetes. Each component MUST
be replaceable by an equivalent implementation that passes the same acceptance tests.

---

## 3. Message envelope

Every message MUST use the CloudEvents 1.0 envelope with the OIF extension attributes below. The JSON Schema is in
[`src/oif/schemas/oif-envelope.schema.json`](../src/oif/schemas/oif-envelope.schema.json).

| Attribute | Required | Purpose |
| --- | --- | --- |
| `specversion`, `id`, `source`, `type`, `time` | MUST | Standard CloudEvents attributes |
| `dataschema` | MUST | URI of the versioned schema for `data` |
| `oifschemaversion` | MUST | Semantic version of the payload schema, e.g. `2.1.0` |
| `oifidempotencykey` | MUST | Stable key for the business operation; the same operation always carries the same key |
| `oifpartitionkey` | SHOULD | Key that defines ordering (e.g. account or patient ID, never raw personal data) |
| `traceparent` | MUST | W3C Trace Context, carried unchanged across retries and replays |
| `oifflow` | MUST | Name and version of the flow, e.g. `prior-auth-status@1` |

Example:

```json
{
  "specversion": "1.0",
  "id": "6a1f2c9e-7d3b-4c1a-9f0e-2b8d5e7a4c11",
  "source": "urn:oif:payer-system:claims",
  "type": "org.oif.healthcare.priorauth.status.updated",
  "time": "2027-02-14T10:15:00Z",
  "dataschema": "https://example.org/oif/schemas/priorauth-status/2.1.0",
  "datacontenttype": "application/json",
  "oifschemaversion": "2.1.0",
  "oifidempotencykey": "pa-778812-status-approved",
  "oifpartitionkey": "pa-778812",
  "oifflow": "prior-auth-status@1",
  "traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
  "data": { "requestId": "pa-778812", "status": "approved" }
}
```

---

## 4. Component 1 — Validated event-driven exchange

**Method and standards:** JSON Schema (draft 2020-12) for payloads; OpenAPI 3.1 for synchronous APIs; AsyncAPI 3.0
for event channels; CloudEvents 1.0 envelope; a schema registry with compatibility checks.

**Requirements**

1. Every message MUST be validated against the schema named in `dataschema` before it reaches the broker.
2. A message that fails validation, or names an unknown schema version, MUST NOT reach any consumer. It MUST be
   written to the DLQ with a reason code (Section 9).
3. The schema registry MUST reject a new schema version that breaks the declared compatibility mode
   (`BACKWARD`, `FORWARD` or `FULL`) of its flow.
4. A producer MAY upgrade to a compatible schema version while messages of the earlier version are still in flight;
   consumers MUST handle both.

**Acceptance criterion:** every malformed or unknown-version message in the test corpus is rejected at the boundary
and routed to the DLQ with a reason code; no invalid record reaches a target system.

---

## 5. Component 2 — Orchestration with controlled recovery

**Method:** durable workflow state; an idempotency key on every side effect; bounded retry with exponential back-off
and jitter; compensation steps; operator-triggered replay.

**Requirements**

1. Workflow state MUST be persisted before each step's side effect is requested, so that a crash at any point can
   resume from the last committed step.
2. Every side-effecting call MUST carry the message's `oifidempotencykey`. Consumers or consumer adapters MUST
   record processed keys and ignore repeats within the retention window.
3. Retries MUST be bounded (default: 6 attempts, back-off from 200 ms to 30 s with jitter). After the last attempt the
   step moves to the DLQ, not into an endless loop.
4. A workflow MAY define compensation steps. If a later step fails permanently, completed steps with a compensation
   MUST be compensated in reverse order.
5. Replay MUST be an explicit operator action, scoped by flow, time range or partition key, and MUST be audit-logged.

**Acceptance criterion:** across all failure-injection scenarios, zero lost messages and zero duplicated side
effects; an interrupted workflow resumes or compensates without manual data repair.

---

## 6. Component 3 — Fault isolation and resilience

**Method:** per-dependency circuit breakers, bulkheads (separate concurrency pools) and timeouts; dead-letter
handling; redundant deployment across availability zones.

**Requirements**

1. Each downstream dependency MUST have its own timeout, circuit breaker and concurrency limit. One dependency's
   failure MUST NOT exhaust resources used by other flows.
2. When a circuit is open, messages for that dependency MUST be held durably, not dropped.
3. After recovery, held messages MUST be replayed in order per `oifpartitionkey`.
4. The reference deployment SHOULD run each stateless component in at least two zones.

**Acceptance criterion:** failure of one downstream service does not raise the error rate of unrelated flows above
baseline; after a 30-minute downstream outage, the backlog is replayed in per-key order.

---

## 7. Component 4 — Security by default

**Model:** zero trust per NIST SP 800-207. No call is trusted because of its network location.

**Requirements**

1. All service-to-service traffic MUST use mutual TLS (TLS 1.3 preferred, 1.2 minimum).
2. Each call MUST carry a short-lived token (default lifetime 15 minutes or less) bound to the calling service's
   identity.
3. Authorization MUST be evaluated per call against a per-service policy (which flows and operations a service may
   use). Default policy is deny.
4. Messages MUST carry an integrity signature or travel only over authenticated channels end to end; a message altered
   in transit MUST be rejected.
5. Every security decision (allow, deny, expired credential, failed signature) MUST be written to a tamper-evident,
   append-only audit log (hash-chained entries).
6. Secrets MUST NOT be stored in configuration files or images.

**Acceptance criterion:** all service calls authenticated; expired-credential, unauthorized-call and altered-message
tests are rejected and audit-logged.

---

## 8. Component 5 — Built-in observability

**Method:** OpenTelemetry traces, metrics and logs with standard semantic conventions; W3C Trace Context carried in
every message.

**Requirements**

1. Every component MUST emit spans for receive, validate, route, deliver, retry, compensate and replay.
2. `traceparent` MUST be preserved across retries and replays so that one trace shows the full history of a message.
3. Each flow MUST expose metrics for throughput, latency (p50, p95, p99), DLQ volume, retries and open circuits.
4. Logs MUST NOT contain message payloads by default; payload logging, if enabled, MUST be explicit and redacted.

**Acceptance criterion:** every test message can be followed end to end by one trace ID across at least three hops,
including retries and replays.

---

## 9. Dead-letter reason codes

The DLQ record format is in [`src/oif/schemas/oif-dead-letter.schema.json`](../src/oif/schemas/oif-dead-letter.schema.json).

| Code | Meaning |
| --- | --- |
| `SCHEMA_INVALID` | Payload does not match its declared schema |
| `SCHEMA_UNKNOWN_VERSION` | Declared schema version is not registered |
| `ENVELOPE_INVALID` | Required envelope attribute missing or malformed |
| `AUTH_FAILED` | Caller not authenticated or credential expired |
| `AUTHZ_DENIED` | Caller not authorized for this flow or operation |
| `INTEGRITY_FAILED` | Message signature or integrity check failed |
| `RETRY_EXHAUSTED` | Delivery failed after the maximum number of attempts |
| `COMPENSATION_FAILED` | A compensation step could not be completed; operator action required |

---

## 10. Performance measurement

Each benchmark report will state throughput and p50, p95 and p99 latency per flow, measured against a direct call
between the same two services so the framework's overhead is visible. The design target is a p95 overhead of no
more than 25 ms per hop in the reference environment. Results are published whether or not the target is met,
together with hardware, configuration and scripts. Benchmark releases will also report energy used per million
messages and a Software Carbon Intensity score (ISO/IEC 21031:2024).

---

## 11. Sector adapters

Adapters map sector message formats onto OIF flows without changing the core components.

| Adapter | Standards | First flows | Test data |
| --- | --- | --- | --- |
| Healthcare | HL7 FHIR R4; CMS-0057-F payer API requirements | Patient access; prior-authorization status | Synthetic patients (Synthea) |
| Financial services | ISO 20022 | Payment initiation and status | Synthetic transactions |
| Public administration | NIEM | Case or benefit record exchange, legacy system to portal | Synthetic records |

Any use involving Criminal Justice Information must first be assessed against the FBI CJIS Security Policy by the
adopting agency. OIF does not claim CJIS compliance.

---

## 12. Secure development and releases

- Practices of the NIST Secure Software Development Framework (SP 800-218).
- OpenSSF Scorecard checks in continuous integration.
- Signed releases (Sigstore) and a software bill of materials (SBOM) with every release.
- Semantic versioning with a published compatibility policy.
- Vulnerability handling as described in [SECURITY.md](../SECURITY.md).

---

## 13. Open questions for reviewers

1. Should the reference orchestrator be built on an existing engine (for example Temporal) or kept as a thin,
   engine-neutral state machine with adapters for several engines?
2. Is hash-chaining sufficient for the audit log, or should the reference deployment also anchor log digests in
   external storage?
3. What default idempotency retention window is practical for payment and claims flows?
4. Which FHIR resources and operations should the first healthcare flow cover beyond prior-authorization status?

Please answer in an issue using the **Specification feedback** template.
