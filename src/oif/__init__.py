"""Open Integration Framework (OIF) - reference core.

Secure, fault-tolerant data exchange and workflow automation between enterprise systems.
See docs/SPECIFICATION.md.
"""
from .broker import Delivery, InMemoryBroker
from .dispatcher import Dispatcher
from .envelope import new_envelope, validate_envelope
from .errors import (CircuitOpen, IncompatibleSchema, OIFError, PermanentError, ReasonCode, TransientError,
                     ValidationFailed)
from .gateway import IngressGateway, Rejected
from .orchestrator import Step, Workflow, WorkflowEngine
from .resilience import Bulkhead, CircuitBreaker, Dependency, RetryExhausted, RetryPolicy
from .runtime import Runtime
from .schema_registry import SchemaRegistry
from .security import AuditLog, Authorizer, MessageSigner, TokenIssuer

__version__ = "0.1.0a1"

__all__ = [
    "AuditLog", "Authorizer", "Bulkhead", "CircuitBreaker", "CircuitOpen", "Delivery", "Dependency", "Dispatcher",
    "IncompatibleSchema", "IngressGateway", "InMemoryBroker", "MessageSigner", "OIFError", "PermanentError",
    "ReasonCode", "Rejected", "RetryExhausted", "RetryPolicy", "Runtime", "SchemaRegistry", "Step", "TokenIssuer",
    "TransientError", "ValidationFailed", "Workflow", "WorkflowEngine", "new_envelope", "validate_envelope",
]
