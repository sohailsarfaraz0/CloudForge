"""Multi-step workflows with durable state, idempotent steps and compensation (SPECIFICATION.md, Section 5).

A workflow is a list of steps. Each step has an action and, optionally, a compensation. State is saved before every
step's side effect, so a crash at any point can be resumed. Each step call carries a derived idempotency key, so a
step that already ran is never applied twice on resume. If a step fails permanently, completed steps are compensated
in reverse order.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Callable

from .errors import CircuitOpen, PermanentError, ReasonCode
from .resilience import Dependency, RetryExhausted
from .security import AuditLog
from .stores import DeadLetterQueue, IdempotencyStore, WorkflowStateStore
from .tracing import SpanRecorder


@dataclass
class Step:
    name: str
    dependency: Dependency
    compensate: Callable[[dict], None] | None = None


@dataclass
class Workflow:
    name: str
    steps: list[Step]


class WorkflowEngine:
    def __init__(self, *, state: WorkflowStateStore, idempotency: IdempotencyStore, dlq: DeadLetterQueue,
                 audit: AuditLog, spans: SpanRecorder) -> None:
        self.state = state
        self.idem = idempotency
        self.dlq = dlq
        self.audit = audit
        self.spans = spans
        self.workflows: dict[str, Workflow] = {}

    def register(self, wf: Workflow) -> None:
        self.workflows[wf.name] = wf

    def start(self, workflow: str, env: dict) -> dict:
        wid = f"{workflow}:{env['oifidempotencykey']}"
        existing = self.state.load(wid)
        if existing and existing["status"] in ("completed", "compensated"):
            return existing                      # same business operation already finished
        if not existing:
            self.state.save(wid, {"id": wid, "workflow": workflow, "envelope": env, "next": 0,
                                  "done": [], "status": "running"})
        return self.resume(wid)

    def resume(self, wid: str) -> dict:
        st = self.state.load(wid)
        wf = self.workflows[st["workflow"]]
        env = st["envelope"]
        tp = env["traceparent"]
        if st["status"] == "compensating":
            return self._compensate(st, wf, "resumed compensation")
        while st["next"] < len(wf.steps):
            step = wf.steps[st["next"]]
            key = f"{env['oifidempotencykey']}:{step.name}"
            self.state.save(wid, st)            # durable before the side effect
            if not self.idem.seen(step.dependency.name, key):
                try:
                    step.dependency.call({**env, "oifidempotencykey": key})
                except CircuitOpen:
                    st["status"] = "waiting"
                    self.state.save(wid, st)
                    self.spans.record(tp, "waiting", "orchestrator", step=step.name)
                    return st
                except (PermanentError, RetryExhausted) as e:
                    st["status"], st["error"] = "compensating", f"{step.name}: {e}"
                    self.state.save(wid, st)
                    return self._compensate(st, wf, str(e))
                self.idem.mark(step.dependency.name, key, "ok")
            self.spans.record(tp, "step", "orchestrator", step=step.name)
            st["done"].append(step.name)
            st["next"] += 1
            self.state.save(wid, st)
        st["status"] = "completed"
        self.state.save(wid, st)
        return st

    def _compensate(self, st: dict, wf: Workflow, why: str) -> dict:
        env, tp = st["envelope"], st["envelope"]["traceparent"]
        by_name = {s.name: s for s in wf.steps}
        while st["done"]:
            name = st["done"][-1]
            step = by_name[name]
            if step.compensate is not None:
                ckey = f"{env['oifidempotencykey']}:{name}:compensate"
                if not self.idem.seen(step.dependency.name, ckey):
                    try:
                        step.compensate(env)
                    except Exception as e:  # noqa: BLE001 - any failure here needs an operator
                        st["status"] = "failed"
                        self.state.save(st["id"], st)
                        self.dlq.put(env, ReasonCode.COMPENSATION_FAILED, f"{name}: {e}", "orchestrator",
                                     replayable=False)
                        self.audit.append("compensation", "orchestrator", "failed", workflow=st["id"], step=name)
                        return st
                    self.idem.mark(step.dependency.name, ckey, "compensated")
                self.spans.record(tp, "compensate", "orchestrator", step=name)
            st["done"].pop()
            self.state.save(st["id"], st)
        st["status"] = "compensated"
        self.state.save(st["id"], st)
        self.audit.append("compensation", "orchestrator", "completed", workflow=st["id"], reason=why)
        return st
