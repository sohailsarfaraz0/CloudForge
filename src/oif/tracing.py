"""W3C Trace Context propagation and a minimal span recorder (SPECIFICATION.md, Section 8).

The recorder keeps spans in memory so tests can prove that one trace ID follows a message across every hop,
including retries and replays. In production, export to OpenTelemetry instead (see ``use_opentelemetry``).
"""
from __future__ import annotations

import secrets
import threading
import time
from dataclasses import dataclass, field


def new_traceparent() -> str:
    return f"00-{secrets.token_hex(16)}-{secrets.token_hex(8)}-01"


def trace_id(traceparent: str) -> str:
    return traceparent.split("-")[1]


def child_traceparent(traceparent: str) -> str:
    """Same trace, new span ID."""
    version, tid, _parent, flags = traceparent.split("-")
    return f"{version}-{tid}-{secrets.token_hex(8)}-{flags}"


@dataclass
class Span:
    trace_id: str
    name: str
    component: str
    attributes: dict = field(default_factory=dict)
    start: float = field(default_factory=time.time)


class SpanRecorder:
    def __init__(self) -> None:
        self._spans: list[Span] = []
        self._lock = threading.Lock()

    def record(self, traceparent: str, name: str, component: str, **attributes) -> None:
        with self._lock:
            self._spans.append(Span(trace_id(traceparent), name, component, attributes))

    def spans_for(self, tid: str) -> list[Span]:
        with self._lock:
            return [s for s in self._spans if s.trace_id == tid]

    def components_for(self, tid: str) -> set[str]:
        return {s.component for s in self.spans_for(tid)}

    def clear(self) -> None:
        with self._lock:
            self._spans.clear()


def use_opentelemetry(service_name: str):  # pragma: no cover - optional integration
    """Return an OpenTelemetry tracer if the SDK is installed, else None."""
    try:
        from opentelemetry import trace
        from opentelemetry.sdk.resources import Resource
        from opentelemetry.sdk.trace import TracerProvider
    except ImportError:
        return None
    provider = TracerProvider(resource=Resource.create({"service.name": service_name}))
    trace.set_tracer_provider(provider)
    return trace.get_tracer("oif")
