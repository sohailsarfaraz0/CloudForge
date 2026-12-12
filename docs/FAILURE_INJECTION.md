# Failure-Injection Test Suite

**Version:** plan for release v0.1. All twelve scenarios are implemented in `tests/test_failure_injection.py` and pass
in-process (see `results/`). The same scenarios will be run on the Kubernetes reference deployment for v0.1.

Each scenario runs against the reference deployment under steady load. A scenario **passes** only if all of its
pass criteria hold. The common criteria below apply to every scenario in addition to its own.

## Common pass criteria

- **No lost messages:** every accepted message is either delivered or in the dead-letter queue with a reason code.
- **No duplicated side effects:** each idempotency key produces its side effect at most once.
- **No invalid data delivered:** no message that fails validation reaches a consumer.
- **Traceable:** every message can be followed by a single trace ID across all hops, including retries and replays.
- **Isolated:** the error rate of flows not involved in the fault stays within baseline.

## Scenarios

| # | Scenario | Fault injected | Expected behavior | Scenario-specific pass criterion |
| --- | --- | --- | --- | --- |
| 1 | Broker restart under load | Restart the message broker while producers send | Producers back off and retry; no accepted message lost | Zero loss; throughput returns to baseline within 2 minutes |
| 2 | Consumer crash mid-processing | Kill a consumer after it receives but before it acknowledges | Message redelivered; idempotency prevents a second side effect | Zero duplicates |
| 3 | Duplicate delivery | Deliver the same message twice | Second delivery recognized by idempotency key and ignored | One side effect per key |
| 4 | Out-of-order arrival | Reorder messages within a partition | Messages applied in partition-key order | Final state equals in-order processing |
| 5 | Malformed or unknown schema version | Send invalid payloads and unregistered versions | Rejected at the boundary; sent to DLQ | 100% routed to DLQ with `SCHEMA_INVALID` or `SCHEMA_UNKNOWN_VERSION` |
| 6 | Producer schema upgrade mid-stream | Switch the producer to a new compatible version during load | Both versions accepted and processed | Zero rejections of valid messages; incompatible version blocked by registry |
| 7 | Downstream timeout | Make a consumer respond slower than its timeout | Bounded retries, then circuit opens; messages held | No unbounded retry; held messages replayed after recovery |
| 8 | Burst of 5xx errors | Consumer returns server errors for 60 seconds | Circuit opens; other flows unaffected | Unrelated flows within baseline error rate |
| 9 | Network partition between zones | Cut traffic between two availability zones | Healthy zone continues; no split-brain side effects | Zero duplicates after the partition heals |
| 10 | Expired or revoked credential | Use an expired or revoked service token | Call rejected and audit-logged | 100% rejected with `AUTH_FAILED`; audit entry present |
| 11 | Unauthorized service call | Call a flow the service is not authorized for | Call rejected and audit-logged | 100% rejected with `AUTHZ_DENIED`; audit entry present |
| 12 | Message altered in transit | Modify a signed message between hops | Message rejected and audit-logged | 100% rejected with `INTEGRITY_FAILED`; audit entry present |

## Outage-and-replay test

In addition to the twelve scenarios, every release runs a **30-minute downstream outage** for one consumer. Pass
criteria: messages for that consumer are held durably; unrelated flows stay within baseline; after recovery the
backlog is replayed in per-key order with zero loss and zero duplicates.

## Recording results

For each release, the results file will state: release version and commit, environment (hardware, Kubernetes
version, broker version), load profile, and for each scenario the pass/fail result with the measured values. Failed
scenarios are published, not hidden, and are tracked as issues until fixed.
