"""Shared fixtures: a runtime with one healthcare flow, a producer, fake target systems and a controllable clock."""
from __future__ import annotations

import itertools

import pytest

from oif import Runtime, new_envelope
from oif.adapters import idempotent_consumer

FLOW = "prior-auth-status@1"
OTHER_FLOW = "payment-status@1"

PRIOR_AUTH_V1 = {
    "type": "object",
    "required": ["requestId", "status"],
    "properties": {
        "requestId": {"type": "string"},
        "status": {"enum": ["submitted", "pended", "approved", "denied"]},
        "seq": {"type": "integer"},
    },
}
PAYMENT_V1 = {
    "type": "object",
    "required": ["paymentId", "amount"],
    "properties": {"paymentId": {"type": "string"}, "amount": {"type": "number"}},
}


class FakeClock:
    def __init__(self) -> None:
        self.now = 1_000.0

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


class TargetSystem:
    """A downstream system. Records side effects; can be made slow, failing or unreachable."""

    def __init__(self, name: str, clock: FakeClock | None = None) -> None:
        self.name = name
        self.clock = clock
        self.applied: list[dict] = []
        self.fail_transient_times = 0
        self.down = False
        self.slow_s = 0.0
        self.handler = idempotent_consumer(self._apply)

    def _apply(self, env: dict) -> None:
        self.applied.append(env)

    def __call__(self, env: dict) -> None:
        from oif import TransientError
        if self.down:
            raise TransientError(f"{self.name} unreachable")
        if self.fail_transient_times > 0:
            self.fail_transient_times -= 1
            raise TransientError(f"{self.name} 503")
        if self.slow_s and self.clock:
            self.clock.advance(self.slow_s)
        self.handler(env)

    def keys(self) -> list[str]:
        return [e["oifidempotencykey"] for e in self.applied]


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()


@pytest.fixture
def rt() -> Runtime:
    r = Runtime()
    r.registry.set_mode(FLOW, "BACKWARD")
    r.registry.register(FLOW, "1.0.0", PRIOR_AUTH_V1)
    r.registry.register(OTHER_FLOW, "1.0.0", PAYMENT_V1)
    return r


@pytest.fixture
def producer(rt):
    token = rt.add_producer("payer-claims", FLOW, OTHER_FLOW)
    counter = itertools.count()

    def send(request_id: str = None, status: str = "approved", *, flow: str = FLOW, key: str | None = None,
             version: str = "1.0.0", data: dict | None = None, seq: int | None = None, sign: bool = True,
             tok: str | None = None) -> dict:
        n = next(counter)
        rid = request_id or f"pa-{n}"
        payload = data if data is not None else (
            {"requestId": rid, "status": status, **({"seq": seq} if seq is not None else {})}
            if flow == FLOW else {"paymentId": rid, "amount": 10.0})
        env = new_envelope(source="urn:oif:payer-claims", type="org.oif.test", flow=flow,
                           schema_uri=f"https://example.org/oif/{flow}/{version}", schema_version=version,
                           idempotency_key=key or f"{rid}-{status}-{n}", partition_key=rid, data=payload)
        if sign:
            env = rt.signer.sign("payer-claims", env)
        rt.gateway.submit(tok or token, env)
        return env

    send.token = token
    return send


def assert_common_criteria(rt, target: TargetSystem, sent: list[dict]) -> None:
    """Common pass criteria from docs/FAILURE_INJECTION.md."""
    keys = [e["oifidempotencykey"] for e in sent]
    delivered = target.keys()
    dead = {r["idempotencyKey"] for r in rt.dlq.records() if "idempotencyKey" in r}
    # no lost messages: every accepted message delivered or dead-lettered
    assert set(keys) <= set(delivered) | dead
    # no duplicated side effects
    assert len(delivered) == len(set(delivered))
    # traceable: each delivered message has spans from ingress, broker and delivery under one trace id
    from oif.tracing import trace_id
    for e in sent:
        if e["oifidempotencykey"] in delivered:
            comps = rt.spans.components_for(trace_id(e["traceparent"]))
            assert {"ingress", "validation", "broker", "delivery"} <= comps, comps
