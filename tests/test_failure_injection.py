"""The twelve failure-injection scenarios of docs/FAILURE_INJECTION.md, plus the outage-and-replay test.

These tests run in-process against the in-memory broker. The same scenarios will be run against the Kubernetes
reference deployment for release v0.1; results for both are recorded in results/.
"""
from __future__ import annotations

import pytest

from oif import (CircuitBreaker, Dependency, IncompatibleSchema, ReasonCode, Rejected, RetryPolicy,
                 TransientError)
from oif.tracing import trace_id

from conftest import FLOW, OTHER_FLOW, PRIOR_AUTH_V1, TargetSystem, assert_common_criteria


def connect(rt, target, flow=FLOW, clock=None, threshold=3, reset_s=30.0, timeout_s=5.0, attempts=4):
    kwargs = {"clock": clock} if clock else {}
    dep = Dependency(
        target.name, target,
        retry=RetryPolicy(max_attempts=attempts, sleep=lambda s: None),
        breaker=CircuitBreaker(target.name, failure_threshold=threshold, reset_timeout_s=reset_s,
                               **({"clock": clock} if clock else {})),
        timeout_s=timeout_s, **kwargs)
    rt.dispatcher.route(flow, dep)
    return dep


@pytest.mark.scenario(1)
def test_01_broker_restart_under_load(rt, producer):
    target = TargetSystem("utilization-mgmt")
    connect(rt, target)
    sent = [producer() for _ in range(20)]
    rt.dispatcher.run_once(FLOW, max_messages=5)          # part-way through: some delivered, rest in the log
    rt.broker.restart()
    # producers keep sending while the broker comes back: the gateway retries the publish
    restarted = {"done": False}

    def sleep_and_recover(_s):
        if not restarted["done"]:
            rt.broker.start()
            restarted["done"] = True
    rt.gateway.publish_retry = RetryPolicy(sleep=sleep_and_recover)
    rt.broker.stop()
    sent += [producer() for _ in range(10)]
    rt.dispatcher.run_until_idle(FLOW)
    assert len(target.applied) == 30
    assert_common_criteria(rt, target, sent)


@pytest.mark.scenario(2)
def test_02_consumer_crash_mid_processing(rt, producer):
    target = TargetSystem("provider-portal")

    class Crash(Exception):
        pass

    crashed = {"once": False}

    def crash_after_side_effect(env):
        target(env)                       # side effect committed in the consumer's own unit of work
        if not crashed["once"]:
            crashed["once"] = True
            raise Crash("process killed before broker commit")

    rt.dispatcher.route(FLOW, Dependency("provider-portal", crash_after_side_effect,
                                         retry=RetryPolicy(sleep=lambda s: None)))
    sent = [producer("pa-1")]
    with pytest.raises(Crash):
        rt.dispatcher.run_once(FLOW)
    rt.dispatcher.run_until_idle(FLOW)    # restarted process: message redelivered
    assert target.keys() == [sent[0]["oifidempotencykey"]]
    assert_common_criteria(rt, target, sent)


@pytest.mark.scenario(3)
def test_03_duplicate_delivery(rt, producer):
    target = TargetSystem("claims")
    connect(rt, target)
    first = producer("pa-7", key="pa-7-approved")
    second = producer("pa-7", key="pa-7-approved")        # producer retried; same business operation
    rt.dispatcher.run_until_idle(FLOW)
    assert target.keys() == ["pa-7-approved"]
    assert rt.dispatcher.stats.skipped_duplicates == 1
    assert_common_criteria(rt, target, [first, second])


@pytest.mark.scenario(4)
def test_04_per_key_order_kept_through_retries(rt, producer):
    target = TargetSystem("claims")
    connect(rt, target, attempts=6)
    sent = []
    for i, status in enumerate(["submitted", "pended", "approved"]):
        sent.append(producer("pa-42", status, seq=i))
        sent.append(producer(f"other-{i}", "submitted", seq=i))
    target.fail_transient_times = 2                       # the first deliveries hit transient errors
    rt.dispatcher.run_until_idle(FLOW)
    statuses = [e["data"]["status"] for e in target.applied if e["data"]["requestId"] == "pa-42"]
    assert statuses == ["submitted", "pended", "approved"]
    assert_common_criteria(rt, target, sent)


@pytest.mark.scenario(5)
def test_05_malformed_or_unknown_version_rejected_at_boundary(rt, producer):
    target = TargetSystem("claims")
    connect(rt, target)
    with pytest.raises(Rejected) as bad:
        producer(data={"requestId": "pa-1", "status": "lost-in-mail"})
    assert bad.value.reason is ReasonCode.SCHEMA_INVALID
    with pytest.raises(Rejected) as unknown:
        producer(version="9.0.0")
    assert unknown.value.reason is ReasonCode.SCHEMA_UNKNOWN_VERSION
    rt.dispatcher.run_until_idle(FLOW)
    assert target.applied == []                           # nothing invalid reached the target
    codes = {r["reasonCode"] for r in rt.dlq.records()}
    assert codes == {"SCHEMA_INVALID", "SCHEMA_UNKNOWN_VERSION"}


@pytest.mark.scenario(6)
def test_06_producer_schema_upgrade_mid_stream(rt, producer):
    target = TargetSystem("claims")
    connect(rt, target)
    v110 = {**PRIOR_AUTH_V1, "properties": {**PRIOR_AUTH_V1["properties"], "reviewer": {"type": "string"}}}
    sent = [producer()]
    rt.registry.register(FLOW, "1.1.0", v110)             # compatible: optional property added
    sent.append(producer(version="1.1.0", data={"requestId": "pa-9", "status": "approved", "reviewer": "rn-3"}))
    sent.append(producer(version="1.0.0"))                # older producers still in flight
    rt.dispatcher.run_until_idle(FLOW)
    assert len(target.applied) == 3
    breaking = {**PRIOR_AUTH_V1, "required": ["requestId", "status", "memberId"],
                "properties": {**PRIOR_AUTH_V1["properties"], "memberId": {"type": "string"}}}
    with pytest.raises(IncompatibleSchema):
        rt.registry.register(FLOW, "2.0.0", breaking)
    assert_common_criteria(rt, target, sent)


@pytest.mark.scenario(7)
def test_07_downstream_timeout_holds_then_recovers(rt, producer, clock):
    target = TargetSystem("slow-portal", clock)
    connect(rt, target, clock=clock, threshold=3, reset_s=30, timeout_s=2.0)
    target.slow_s = 10.0                                  # every call exceeds the 2 s timeout
    sent = [producer("pa-1"), producer("pa-1", "pended")]
    rt.dispatcher.run_once(FLOW)
    assert target.keys() == [] or len(target.applied) <= 1
    assert rt.dispatcher.stats.held >= 1                  # no unbounded retry; partition held
    assert len(rt.dlq) == 0                               # held, not dropped
    target.slow_s = 0.0
    target.applied.clear()
    target.handler.processed.clear()
    clock.advance(31)                                     # circuit half-opens
    rt.dispatcher.run_until_idle(FLOW)
    assert [e["data"]["status"] for e in target.applied] == ["approved", "pended"]
    assert_common_criteria(rt, target, sent)


@pytest.mark.scenario(8)
def test_08_burst_of_5xx_isolated_from_other_flows(rt, producer, clock):
    failing = TargetSystem("claims", clock)
    healthy = TargetSystem("payments", clock)
    connect(rt, failing, clock=clock, threshold=3)
    connect(rt, healthy, flow=OTHER_FLOW, clock=clock)
    failing.down = True
    sent_a = [producer() for _ in range(10)]
    sent_b = [producer(flow=OTHER_FLOW) for _ in range(10)]
    rt.dispatcher.run_once(FLOW)
    rt.dispatcher.run_until_idle(OTHER_FLOW)
    assert len(healthy.applied) == 10                     # unrelated flow unaffected
    assert rt.dispatcher.stats.by_flow_errors.get(OTHER_FLOW, 0) == 0
    failing.down = False
    clock.advance(31)
    rt.dispatcher.run_until_idle(FLOW)
    assert len(failing.applied) == 10
    assert_common_criteria(rt, failing, sent_a)
    assert_common_criteria(rt, healthy, sent_b)


@pytest.mark.scenario(9)
def test_09_network_partition_between_zones(rt, producer, clock):
    from oif import Dispatcher
    target = TargetSystem("claims")
    zone_b = Dispatcher(broker=rt.broker, idempotency=rt.idempotency, dlq=rt.dlq, audit=rt.audit,
                        spans=rt.spans, group=rt.dispatcher.group)
    cut = {"zone_a": True}

    def from_zone_a(env):
        if cut["zone_a"]:
            raise TransientError("zone A cannot reach the target")
        return target(env)

    rt.dispatcher.route(FLOW, Dependency("claims", from_zone_a, retry=RetryPolicy(max_attempts=2, sleep=lambda s: None),
                                         breaker=CircuitBreaker("claims-a", failure_threshold=2, clock=clock), clock=clock))
    zone_b.route(FLOW, Dependency("claims", target, retry=RetryPolicy(sleep=lambda s: None), clock=clock))
    sent = [producer() for _ in range(12)]
    rt.dispatcher.run_once(FLOW)                          # zone A: held
    zone_b.run_until_idle(FLOW)                           # zone B: delivers and commits
    cut["zone_a"] = False
    clock.advance(31)
    rt.dispatcher.run_until_idle(FLOW)                    # healed: nothing applied twice
    assert len(target.applied) == 12
    assert_common_criteria(rt, target, sent)


@pytest.mark.scenario(10)
def test_10_expired_or_revoked_credential(rt, producer):
    clock = {"t": 0}
    from oif import TokenIssuer
    rt.gateway.tokens = TokenIssuer(rt.token_key, lifetime_s=900, clock=lambda: 1_000_000 + clock["t"])
    tok = rt.gateway.tokens.issue("payer-claims")
    clock["t"] = 901
    with pytest.raises(Rejected) as expired:
        producer(tok=tok)
    assert expired.value.reason is ReasonCode.AUTH_FAILED
    clock["t"] = 0
    tok2 = rt.gateway.tokens.issue("payer-claims")
    rt.gateway.tokens.revoke(tok2)
    with pytest.raises(Rejected) as revoked:
        producer(tok=tok2)
    assert revoked.value.reason is ReasonCode.AUTH_FAILED
    denies = rt.audit.entries(decision="deny", reason="AUTH_FAILED")
    assert len(denies) == 2 and rt.audit.verify()


@pytest.mark.scenario(11)
def test_11_unauthorized_service_call(rt, producer):
    intruder = rt.add_producer("marketing-app")           # valid identity, no grant for the flow
    from oif import new_envelope
    env = rt.signer.sign("marketing-app", new_envelope(
        source="urn:oif:marketing", type="org.oif.test", flow=FLOW, schema_uri="https://example.org/x",
        schema_version="1.0.0", idempotency_key="k1", data={"requestId": "pa-1", "status": "approved"}))
    with pytest.raises(Rejected) as denied:
        rt.gateway.submit(intruder, env)
    assert denied.value.reason is ReasonCode.AUTHZ_DENIED
    assert rt.audit.entries(decision="deny", reason="AUTHZ_DENIED")


@pytest.mark.scenario(12)
def test_12_message_altered_in_transit(rt, producer):
    from oif import new_envelope
    env = rt.signer.sign("payer-claims", new_envelope(
        source="urn:oif:payer-claims", type="org.oif.test", flow=FLOW, schema_uri="https://example.org/x",
        schema_version="1.0.0", idempotency_key="k2", data={"requestId": "pa-1", "status": "denied"}))
    env["data"]["status"] = "approved"                    # tampered after signing
    with pytest.raises(Rejected) as altered:
        rt.gateway.submit(producer.token, env)
    assert altered.value.reason is ReasonCode.INTEGRITY_FAILED
    assert rt.audit.entries(decision="deny", reason="INTEGRITY_FAILED")


def test_outage_and_ordered_replay_after_30_minutes(rt, producer, clock):
    target = TargetSystem("benefits-portal", clock)
    other = TargetSystem("payments", clock)
    connect(rt, target, clock=clock, threshold=3, reset_s=30)
    connect(rt, other, flow=OTHER_FLOW, clock=clock)
    target.down = True
    sent = []
    for minute in range(30):                              # 30 minutes of traffic during the outage
        sent.append(producer(f"case-{minute % 5}", "submitted", seq=minute))
        producer(flow=OTHER_FLOW)
        rt.dispatcher.run_once(FLOW)
        rt.dispatcher.run_until_idle(OTHER_FLOW)
        clock.advance(60)
    assert target.applied == [] and len(rt.dlq) == 0      # held durably, nothing dropped
    assert len(other.applied) == 30                       # unrelated flow unaffected
    target.down = False
    rt.dispatcher.run_until_idle(FLOW)
    assert len(target.applied) == 30
    for case in range(5):
        seqs = [e["data"]["seq"] for e in target.applied if e["data"]["requestId"] == f"case-{case}"]
        assert seqs == sorted(seqs)                       # per-key order on replay
    assert_common_criteria(rt, target, sent)


def test_dead_letter_and_operator_replay_keep_one_trace(rt, producer):
    target = TargetSystem("claims")
    connect(rt, target, attempts=2, threshold=100)
    target.fail_transient_times = 2                       # exhausts retries -> dead letter
    env = producer("pa-77")
    rt.dispatcher.run_until_idle(FLOW)
    assert [r["reasonCode"] for r in rt.dlq.records()] == ["RETRY_EXHAUSTED"]
    assert rt.dispatcher.replay_dead_letters(operator="ops-oncall", flow=FLOW) == 1
    rt.dispatcher.run_until_idle(FLOW)
    assert target.keys() == [env["oifidempotencykey"]]
    spans = rt.spans.spans_for(trace_id(env["traceparent"]))
    names = [s.name for s in spans]
    assert {"receive", "validate", "publish", "retry", "dead_letter", "replay", "deliver"} <= set(names)
    assert rt.audit.entries(event="replay") and rt.audit.verify()
