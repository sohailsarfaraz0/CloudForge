"""Unit tests for the individual components."""
from __future__ import annotations

import pytest

from oif import (AuditLog, CircuitBreaker, Dependency, PermanentError, RetryExhausted, RetryPolicy, Step,
                 TransientError, Workflow, new_envelope, validate_envelope)
from oif.errors import OIFError
from oif.schema_registry import check_compatibility


def test_envelope_example_from_spec_is_valid():
    env = new_envelope(source="urn:oif:x", type="t", flow="prior-auth-status@1", schema_uri="https://e.org/s",
                       schema_version="2.1.0", idempotency_key="k", data={"a": 1}, partition_key="p")
    validate_envelope(env)
    env["oifflow"] = "Not A Flow"
    with pytest.raises(OIFError):
        validate_envelope(env)


def test_compatibility_rules():
    old = {"type": "object", "required": ["a"], "properties": {"a": {"type": "string"}, "b": {"type": "string"}}}
    add_optional = {**old, "properties": {**old["properties"], "c": {"type": "string"}}}
    add_required = {**add_optional, "required": ["a", "c"]}
    retype = {**old, "properties": {"a": {"type": "integer"}, "b": {"type": "string"}}}
    assert check_compatibility(old, add_optional, "FULL") == []
    assert check_compatibility(old, add_required, "BACKWARD")
    assert check_compatibility(old, retype, "BACKWARD")


def test_audit_log_detects_tampering():
    log = AuditLog()
    for i in range(5):
        log.append("ingress", "svc", "allow", n=i)
    assert log.verify()
    log._entries[2]["decision"] = "deny"                  # noqa: SLF001 - simulate an edit
    assert not log.verify()


def test_retry_is_bounded():
    calls = {"n": 0}

    def always_fails():
        calls["n"] += 1
        raise TransientError("503")

    with pytest.raises(RetryExhausted):
        RetryPolicy(max_attempts=6, sleep=lambda s: None).run(always_fails)
    assert calls["n"] == 6


def test_backoff_is_capped():
    p = RetryPolicy(base_delay_s=0.2, max_delay_s=30, jitter=False)
    assert p.delay(1) == 0.2 and p.delay(20) == 30


def test_circuit_breaker_opens_and_half_opens():
    t = {"now": 0.0}
    cb = CircuitBreaker("x", failure_threshold=2, reset_timeout_s=10, clock=lambda: t["now"])

    def boom():
        raise TransientError("x")

    for _ in range(2):
        with pytest.raises(TransientError):
            cb.call(boom)
    assert cb.state == cb.OPEN
    t["now"] = 11
    assert cb.state == cb.HALF_OPEN
    assert cb.call(lambda: "ok") == "ok" and cb.state == cb.CLOSED


def _engine():
    from oif import Runtime
    return Runtime().workflows


def _env(key="order-1"):
    return new_envelope(source="urn:x", type="t", flow="payment-status@1", schema_uri="https://e.org/s",
                        schema_version="1.0.0", idempotency_key=key, data={})


def test_workflow_compensates_in_reverse_order():
    engine = _engine()
    log = []

    def ok(name):
        return Dependency(name, lambda env: log.append(f"do:{name}"), retry=RetryPolicy(sleep=lambda s: None))

    def refuse(env):
        raise PermanentError("insufficient funds")

    wf = Workflow("payment", [
        Step("reserve", ok("ledger"), compensate=lambda env: log.append("undo:reserve")),
        Step("notify", ok("notify"), compensate=lambda env: log.append("undo:notify")),
        Step("settle", Dependency("bank", refuse, retry=RetryPolicy(sleep=lambda s: None))),
    ])
    engine.register(wf)
    st = engine.start("payment", _env())
    assert st["status"] == "compensated"
    assert log == ["do:ledger", "do:notify", "undo:notify", "undo:reserve"]


def test_workflow_resumes_after_crash_without_repeating_steps():
    engine = _engine()
    applied = []

    class Crash(Exception):
        pass

    crash = {"armed": True}

    from oif.adapters import idempotent_consumer
    record_b = idempotent_consumer(lambda env: applied.append(env["oifidempotencykey"]))

    def step_b(env):
        record_b(env)                                      # consumer-side unit of work
        if crash["armed"]:
            crash["armed"] = False
            raise Crash("process died after side effect")

    wf = Workflow("two-step", [
        Step("a", Dependency("svc-a", lambda env: applied.append(env["oifidempotencykey"]),
                             retry=RetryPolicy(sleep=lambda s: None))),
        Step("b", Dependency("svc-b", step_b, retry=RetryPolicy(sleep=lambda s: None))),
    ])
    engine.register(wf)
    with pytest.raises(Crash):
        engine.start("two-step", _env("job-9"))
    wid = engine.state.unfinished()[0]
    st = engine.resume(wid)
    assert st["status"] == "completed"
    assert applied.count("job-9:a") == 1                  # step a not repeated on resume
    assert applied.count("job-9:b") == 1                  # step b deduplicated by the consumer adapter
