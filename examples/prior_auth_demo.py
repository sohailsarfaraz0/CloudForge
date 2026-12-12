"""End-to-end demo: a payer sends prior-authorization status updates to a provider system.

Shows validation at the boundary, a tampered message being rejected, a provider outage with held delivery and
ordered recovery, and one trace following a message across every hop. Synthetic data only.

Run:  python examples/prior_auth_demo.py
"""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from oif import (CircuitBreaker, Dependency, Rejected, RetryPolicy, Runtime, TransientError,  # noqa: E402
                 new_envelope)
from oif.adapters import idempotent_consumer  # noqa: E402
from oif.tracing import trace_id  # noqa: E402

FLOW = "prior-auth-status@1"
SCHEMA = {
    "type": "object",
    "required": ["requestId", "status"],
    "properties": {"requestId": {"type": "string"},
                   "status": {"enum": ["submitted", "pended", "approved", "denied"]}},
}


class Clock:
    t = 0.0

    def __call__(self):
        return self.t


def main() -> None:
    clock = Clock()
    rt = Runtime()
    rt.registry.register(FLOW, "1.0.0", SCHEMA)
    token = rt.add_producer("payer-system", FLOW)

    provider_records: list[tuple[str, str]] = []
    provider = {"down": False}
    apply = idempotent_consumer(lambda env: provider_records.append((env["data"]["requestId"], env["data"]["status"])))

    def provider_system(env):
        if provider["down"]:
            raise TransientError("provider system unavailable")
        apply(env)

    rt.dispatcher.route(FLOW, Dependency("provider-system", provider_system,
                                         retry=RetryPolicy(max_attempts=3, sleep=lambda s: None),
                                         breaker=CircuitBreaker("provider-system", 3, 30, clock=clock),
                                         clock=clock))

    def send(request_id, status, key=None):
        env = new_envelope(source="urn:oif:payer-system", type="org.oif.healthcare.priorauth.status",
                           flow=FLOW, schema_uri="https://example.org/oif/prior-auth-status/1.0.0",
                           schema_version="1.0.0", idempotency_key=key or f"{request_id}-{status}",
                           partition_key=request_id, data={"requestId": request_id, "status": status})
        return rt.signer.sign("payer-system", env)

    print("1. Normal flow")
    first = send("PA-1001", "submitted")
    rt.gateway.submit(token, first)
    rt.dispatcher.run_until_idle(FLOW)
    print("   provider has:", provider_records)

    print("2. Invalid status is stopped at the boundary")
    try:
        rt.gateway.submit(token, send("PA-1001", "lost"))
    except Rejected as e:
        print("   rejected:", e.reason.value)

    print("3. Message altered after signing is rejected")
    tampered = send("PA-1002", "denied")
    tampered["data"]["status"] = "approved"
    try:
        rt.gateway.submit(token, tampered)
    except Rejected as e:
        print("   rejected:", e.reason.value)

    print("4. Provider outage: updates are held, then delivered in order")
    provider["down"] = True
    for status in ["pended", "approved"]:
        rt.gateway.submit(token, send("PA-1001", status))
    rt.dispatcher.run_once(FLOW)
    print("   during outage, provider has:", provider_records)
    provider["down"] = False
    clock.t += 31
    rt.dispatcher.run_until_idle(FLOW)
    print("   after recovery, provider has:", provider_records)

    print("5. Same update sent twice is applied once")
    rt.gateway.submit(token, send("PA-1001", "approved"))
    rt.dispatcher.run_until_idle(FLOW)
    print("   approvals recorded:", provider_records.count(("PA-1001", "approved")))

    print("6. One trace follows the first message")
    for s in rt.spans.spans_for(trace_id(first["traceparent"])):
        print(f"   {s.component:<11} {s.name}")

    print("7. Dead-letter queue:", [r["reasonCode"] for r in rt.dlq.records()])
    print("   Audit log entries:", len(rt.audit), "| chain intact:", rt.audit.verify())


if __name__ == "__main__":
    main()
