"""Ingress gateway: authenticate, authorize, verify integrity, validate, then publish (or dead-letter).

Order of checks matters: a caller learns nothing about schemas or flows until it has proven who it is.
"""
from __future__ import annotations

from .broker import Broker, Delivery
from .envelope import validate_envelope
from .errors import OIFError, ReasonCode
from .resilience import RetryPolicy
from .schema_registry import SchemaRegistry
from .security import AuditLog, Authorizer, MessageSigner, TokenIssuer
from .stores import DeadLetterQueue
from .tracing import SpanRecorder


class Rejected(Exception):
    def __init__(self, reason: ReasonCode, detail: str):
        super().__init__(f"{reason.value}: {detail}")
        self.reason = reason
        self.detail = detail


class IngressGateway:
    def __init__(self, *, broker: Broker, registry: SchemaRegistry, tokens: TokenIssuer, authorizer: Authorizer,
                 signer: MessageSigner, audit: AuditLog, dlq: DeadLetterQueue, spans: SpanRecorder,
                 publish_retry: RetryPolicy | None = None) -> None:
        self.broker = broker
        self.registry = registry
        self.tokens = tokens
        self.authorizer = authorizer
        self.signer = signer
        self.audit = audit
        self.dlq = dlq
        self.spans = spans
        self.publish_retry = publish_retry or RetryPolicy(sleep=lambda s: None)

    def submit(self, token: str, envelope: dict) -> Delivery:
        tp = envelope.get("traceparent") or "00-" + "0" * 32 + "-" + "0" * 16 + "-00"
        flow = envelope.get("oifflow", "?")
        service = "unknown"
        try:
            service = self.tokens.verify(token)
            self.authorizer.check(service, flow, "publish")
            self.signer.verify(service, envelope)
            self.spans.record(tp, "receive", "ingress", service=service, flow=flow)
            validate_envelope({k: v for k, v in envelope.items() if k != "oifsignature"})
            self.registry.validate(flow, envelope["oifschemaversion"], envelope["data"])
            self.spans.record(tp, "validate", "validation", flow=flow)
        except OIFError as e:
            security = e.reason in (ReasonCode.AUTH_FAILED, ReasonCode.AUTHZ_DENIED, ReasonCode.INTEGRITY_FAILED)
            self.audit.append("ingress", service, "deny" if security else "reject",
                              reason=e.reason.value, flow=flow, message_id=envelope.get("id"))
            self.dlq.put(envelope, e.reason, e.detail, "security" if security else "validation",
                         replayable=False)
            self.spans.record(tp, "dead_letter", "ingress", reason=e.reason.value)
            raise Rejected(e.reason, e.detail) from None

        self.audit.append("ingress", service, "allow", flow=flow, message_id=envelope["id"])
        delivery = self.publish_retry.run(lambda: self.broker.publish(flow, envelope))
        self.spans.record(tp, "publish", "broker", partition=delivery.partition, offset=delivery.offset)
        return delivery
