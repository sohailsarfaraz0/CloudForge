# Threat Model (Draft)

**Version:** 0.9 draft. Method: STRIDE, applied to the data flows in [SPECIFICATION.md](SPECIFICATION.md), Section 2.
This draft will be revised after independent security review.

## Assets

- Messages in transit and at rest (broker, DLQ, workflow state)
- Service identities and credentials
- Authorization policies
- Audit log
- Schema registry

## Trust boundaries

1. Producer to ingress gateway
2. Between OIF components inside the cluster
3. OIF to consumer
4. Operator access (replay, policy changes, schema registration)

## Threats and mitigations

| STRIDE | Threat | Mitigation in OIF | Verified by |
| --- | --- | --- | --- |
| Spoofing | A service impersonates another to send or receive messages | Mutual TLS with per-service identity; short-lived tokens bound to identity | Scenarios 10, 11 |
| Tampering | A message is altered in transit or in storage | Integrity signature or end-to-end authenticated channels; reject on failure | Scenario 12 |
| Tampering | Audit entries are edited or deleted | Append-only, hash-chained audit log | Audit integrity check in each release |
| Repudiation | A service denies sending a message or an operator denies a replay | Every security decision and operator action logged with identity and trace ID | Audit review |
| Information disclosure | Payloads leak through logs or traces | No payloads in logs by default; explicit, redacted payload logging only | Log inspection test |
| Information disclosure | Partition keys reveal personal data | Specification forbids raw personal data in partition keys | Schema lint rule |
| Denial of service | One failing or slow dependency exhausts shared resources | Per-dependency bulkheads, timeouts and circuit breakers | Scenarios 7, 8 |
| Denial of service | Retry storms after an outage | Bounded retries with back-off and jitter; ordered, operator-controlled replay | Outage-and-replay test |
| Elevation of privilege | A service uses a flow it is not authorized for | Default-deny, per-call authorization policy | Scenario 11 |
| Elevation of privilege | Malicious schema registered to bypass validation | Schema registration requires operator role and is audit-logged | Registry access test |

## Supply chain

- Dependencies pinned and scanned in continuous integration.
- OpenSSF Scorecard checks on the repository.
- Signed releases and an SBOM with every release.

## Out of scope for this draft

- Security of the producer and consumer systems themselves.
- Physical and host-level security of the adopter's infrastructure.
- Compliance certification for any regulatory regime.
