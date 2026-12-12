"""Delivery to consumers with idempotency, isolation and ordered replay (SPECIFICATION.md, Sections 5 and 6).

Each partition is processed in order. If a consumer's circuit is open, the partition is *held*: its offset is not
committed and later messages for the same partition key wait, so order is preserved and nothing is dropped. Other
partitions and other flows keep running. When the dependency recovers, the held backlog is delivered in order.
"""
from __future__ import annotations

from dataclasses import dataclass, field

from .broker import Broker
from .errors import CircuitOpen, PermanentError, ReasonCode
from .resilience import Dependency, RetryExhausted
from .security import AuditLog
from .stores import DeadLetterQueue, IdempotencyStore
from .tracing import SpanRecorder


@dataclass
class DispatchStats:
    delivered: int = 0
    skipped_duplicates: int = 0
    held: int = 0
    dead_lettered: int = 0
    by_flow_errors: dict = field(default_factory=dict)


class Dispatcher:
    def __init__(self, *, broker: Broker, idempotency: IdempotencyStore, dlq: DeadLetterQueue, audit: AuditLog,
                 spans: SpanRecorder, group: str = "oif-dispatcher") -> None:
        self.broker = broker
        self.idem = idempotency
        self.dlq = dlq
        self.audit = audit
        self.spans = spans
        self.group = group
        self.routes: dict[str, list[Dependency]] = {}
        self.stats = DispatchStats()

    def route(self, flow: str, *consumers: Dependency) -> None:
        self.routes.setdefault(flow, []).extend(consumers)

    def run_once(self, flow: str, max_messages: int = 1000) -> DispatchStats:
        for p in range(self.broker.partitions(flow)):
            for d in self.broker.poll(flow, self.group, p, max_messages):
                if not self._deliver(d.envelope):
                    self.stats.held += 1
                    break                       # hold this partition to keep per-key order
                self.broker.commit(d, self.group)
        return self.stats

    def run_until_idle(self, flow: str, rounds: int = 50) -> DispatchStats:
        for _ in range(rounds):
            before = self.broker.lag(flow, self.group)
            self.run_once(flow)
            after = self.broker.lag(flow, self.group)
            if after == 0 or after == before:
                break
        return self.stats

    def _deliver(self, env: dict) -> bool:
        """Deliver to every consumer of the flow. Returns False if the partition must be held."""
        tp, key, flow = env["traceparent"], env["oifidempotencykey"], env["oifflow"]
        for dep in self.routes.get(flow, []):
            if self.idem.seen(dep.name, key):
                self.stats.skipped_duplicates += 1
                self.spans.record(tp, "duplicate_skipped", "delivery", consumer=dep.name)
                continue
            try:
                dep.call(env, on_retry=lambda n, e, d=dep: self.spans.record(tp, "retry", "delivery",
                                                                              consumer=d.name, attempt=n))
            except CircuitOpen:
                self.spans.record(tp, "held", "delivery", consumer=dep.name)
                return False
            except (RetryExhausted, PermanentError) as e:
                attempts = getattr(e, "attempts", 1)
                if dep.breaker.state != dep.breaker.CLOSED:
                    # The dependency is down, not the message: hold instead of dead-lettering.
                    self.spans.record(tp, "held", "delivery", consumer=dep.name)
                    return False
                self.dlq.put(env, ReasonCode.RETRY_EXHAUSTED, f"{dep.name}: {e}", "delivery", attempts)
                self.stats.dead_lettered += 1
                self.stats.by_flow_errors[flow] = self.stats.by_flow_errors.get(flow, 0) + 1
                self.idem.mark(dep.name, key, "dead-lettered")
                self.spans.record(tp, "dead_letter", "delivery", consumer=dep.name)
                continue
            self.idem.mark(dep.name, key, "ok")
            self.stats.delivered += 1
            self.spans.record(tp, "deliver", "delivery", consumer=dep.name)
        return True

    def replay_dead_letters(self, operator: str, flow: str | None = None, partition_key: str | None = None) -> int:
        """Operator-triggered replay. Audit-logged. Keeps the original trace context."""
        messages = self.dlq.take_replayable(flow, partition_key)
        self.audit.append("replay", operator, "allow", flow=flow, partition_key=partition_key, count=len(messages))
        for env in messages:
            for dep in self.routes.get(env["oifflow"], []):
                # a replay must be able to produce the side effect again if the earlier attempt was dead-lettered
                self.idem._done.pop((dep.name, env["oifidempotencykey"]), None)  # noqa: SLF001
            self.spans.record(env["traceparent"], "replay", "delivery", operator=operator)
            self.broker.publish(env["oifflow"], env)
        return len(messages)
