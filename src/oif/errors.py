"""Reason codes and exceptions (SPECIFICATION.md, Section 9)."""
from __future__ import annotations

from enum import Enum


class ReasonCode(str, Enum):
    SCHEMA_INVALID = "SCHEMA_INVALID"
    SCHEMA_UNKNOWN_VERSION = "SCHEMA_UNKNOWN_VERSION"
    ENVELOPE_INVALID = "ENVELOPE_INVALID"
    AUTH_FAILED = "AUTH_FAILED"
    AUTHZ_DENIED = "AUTHZ_DENIED"
    INTEGRITY_FAILED = "INTEGRITY_FAILED"
    RETRY_EXHAUSTED = "RETRY_EXHAUSTED"
    COMPENSATION_FAILED = "COMPENSATION_FAILED"


class OIFError(Exception):
    """Base error carrying a reason code."""

    reason: ReasonCode = ReasonCode.ENVELOPE_INVALID

    def __init__(self, detail: str, reason: ReasonCode | None = None):
        super().__init__(detail)
        self.detail = detail
        if reason is not None:
            self.reason = reason


class ValidationFailed(OIFError):
    reason = ReasonCode.SCHEMA_INVALID


class SecurityRejected(OIFError):
    reason = ReasonCode.AUTH_FAILED


class CircuitOpen(Exception):
    """Raised when a dependency's circuit breaker is open."""


class TransientError(Exception):
    """A failure worth retrying (timeouts, 5xx, connection resets)."""


class PermanentError(Exception):
    """A failure that will not succeed on retry (4xx business rejection)."""


class IncompatibleSchema(Exception):
    """Raised when a new schema version breaks the flow's compatibility mode."""
