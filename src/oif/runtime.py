"""Wires the five components together. Used by the demo and the failure-injection tests."""
from __future__ import annotations

import os
from dataclasses import dataclass, field

from .broker import InMemoryBroker
from .dispatcher import Dispatcher
from .gateway import IngressGateway
from .orchestrator import WorkflowEngine
from .schema_registry import SchemaRegistry
from .security import AuditLog, Authorizer, MessageSigner, TokenIssuer
from .stores import DeadLetterQueue, IdempotencyStore, WorkflowStateStore
from .tracing import SpanRecorder


@dataclass
class Runtime:
    broker: InMemoryBroker = field(default_factory=InMemoryBroker)
    registry: SchemaRegistry = field(default_factory=SchemaRegistry)
    audit: AuditLog = field(default_factory=AuditLog)
    dlq: DeadLetterQueue = field(default_factory=DeadLetterQueue)
    idempotency: IdempotencyStore = field(default_factory=IdempotencyStore)
    workflow_state: WorkflowStateStore = field(default_factory=WorkflowStateStore)
    spans: SpanRecorder = field(default_factory=SpanRecorder)
    authorizer: Authorizer = field(default_factory=Authorizer)
    token_key: bytes = field(default_factory=lambda: os.urandom(32))
    signing_keys: dict = field(default_factory=dict)

    def __post_init__(self) -> None:
        self.tokens = TokenIssuer(self.token_key)
        self.signer = MessageSigner(self.signing_keys)
        self.gateway = IngressGateway(broker=self.broker, registry=self.registry, tokens=self.tokens,
                                      authorizer=self.authorizer, signer=self.signer, audit=self.audit,
                                      dlq=self.dlq, spans=self.spans)
        self.dispatcher = Dispatcher(broker=self.broker, idempotency=self.idempotency, dlq=self.dlq,
                                     audit=self.audit, spans=self.spans)
        self.workflows = WorkflowEngine(state=self.workflow_state, idempotency=self.idempotency, dlq=self.dlq,
                                        audit=self.audit, spans=self.spans)

    def add_producer(self, service: str, *flows: str) -> str:
        """Create a producing service: signing key, publish grants, and a fresh token."""
        self.signing_keys[service] = os.urandom(32)
        for f in flows:
            self.authorizer.allow(service, f, "publish")
        return self.tokens.issue(service)
