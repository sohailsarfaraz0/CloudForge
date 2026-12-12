"""Security by default (SPECIFICATION.md, Section 7).

* ``TokenIssuer`` issues short-lived service tokens bound to a service identity.
* ``Authorizer`` evaluates a default-deny, per-service policy on every call.
* ``MessageSigner`` signs and verifies messages so that tampering in transit is detected.
* ``AuditLog`` is an append-only, hash-chained log of every security decision and operator action.

Mutual TLS is provided by the deployment (service mesh or ingress), not by this library; the reference deployment
configuration enforces it. Tokens and signatures here use HMAC-SHA256 so the core has no external dependencies;
production deployments should use asymmetric keys from a key management service.
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import json
import threading
import time
from dataclasses import dataclass

from .envelope import canonical_bytes
from .errors import ReasonCode, SecurityRejected


def _b64(b: bytes) -> str:
    return base64.urlsafe_b64encode(b).rstrip(b"=").decode()


def _unb64(s: str) -> bytes:
    return base64.urlsafe_b64decode(s + "=" * (-len(s) % 4))


class TokenIssuer:
    def __init__(self, key: bytes, lifetime_s: int = 900, clock=time.time) -> None:
        if lifetime_s > 900:
            raise ValueError("token lifetime must be 15 minutes or less")
        self._key = key
        self.lifetime_s = lifetime_s
        self._clock = clock
        self._revoked: set[str] = set()

    def issue(self, service: str) -> str:
        now = int(self._clock())
        claims = {"sub": service, "iat": now, "exp": now + self.lifetime_s, "jti": _b64(hashlib.sha256(f"{service}{now}{time.perf_counter_ns()}".encode()).digest()[:9])}
        body = _b64(json.dumps(claims, separators=(",", ":")).encode())
        sig = _b64(hmac.new(self._key, body.encode(), hashlib.sha256).digest())
        return f"{body}.{sig}"

    def revoke(self, token: str) -> None:
        self._revoked.add(token.split(".")[0])

    def verify(self, token: str) -> str:
        try:
            body, sig = token.split(".")
        except ValueError:
            raise SecurityRejected("malformed token", ReasonCode.AUTH_FAILED)
        expected = _b64(hmac.new(self._key, body.encode(), hashlib.sha256).digest())
        if not hmac.compare_digest(sig, expected):
            raise SecurityRejected("bad token signature", ReasonCode.AUTH_FAILED)
        if body in self._revoked:
            raise SecurityRejected("token revoked", ReasonCode.AUTH_FAILED)
        claims = json.loads(_unb64(body))
        if self._clock() >= claims["exp"]:
            raise SecurityRejected("token expired", ReasonCode.AUTH_FAILED)
        return claims["sub"]


@dataclass(frozen=True)
class Grant:
    service: str
    flow: str
    operation: str  # "publish" or "consume"


class Authorizer:
    """Default deny. A service may only use the flows and operations it has been granted."""

    def __init__(self) -> None:
        self._grants: set[Grant] = set()

    def allow(self, service: str, flow: str, operation: str) -> None:
        if operation not in ("publish", "consume"):
            raise ValueError("operation must be publish or consume")
        self._grants.add(Grant(service, flow, operation))

    def check(self, service: str, flow: str, operation: str) -> None:
        if Grant(service, flow, operation) not in self._grants:
            raise SecurityRejected(f"{service} may not {operation} on {flow}", ReasonCode.AUTHZ_DENIED)


class MessageSigner:
    def __init__(self, keys: dict[str, bytes]) -> None:
        self._keys = keys  # per producing service

    def sign(self, service: str, env: dict) -> dict:
        signed = dict(env)
        signed["oifsignature"] = _b64(hmac.new(self._keys[service], canonical_bytes(env), hashlib.sha256).digest())
        return signed

    def verify(self, service: str, env: dict) -> None:
        sig = env.get("oifsignature")
        key = self._keys.get(service)
        if not sig or key is None:
            raise SecurityRejected("message not signed", ReasonCode.INTEGRITY_FAILED)
        expected = _b64(hmac.new(key, canonical_bytes(env), hashlib.sha256).digest())
        if not hmac.compare_digest(sig, expected):
            raise SecurityRejected("message altered in transit", ReasonCode.INTEGRITY_FAILED)


class AuditLog:
    """Append-only, hash-chained audit log. ``verify()`` detects any edited, removed or reordered entry."""

    GENESIS = "0" * 64

    def __init__(self) -> None:
        self._entries: list[dict] = []
        self._lock = threading.Lock()

    def append(self, event: str, actor: str, decision: str, **detail) -> dict:
        with self._lock:
            prev = self._entries[-1]["hash"] if self._entries else self.GENESIS
            entry = {"seq": len(self._entries), "ts": time.time(), "event": event, "actor": actor,
                     "decision": decision, "detail": detail, "prev": prev}
            entry["hash"] = hashlib.sha256(json.dumps(entry, sort_keys=True, default=str).encode()).hexdigest()
            self._entries.append(entry)
            return entry

    def entries(self, **match) -> list[dict]:
        with self._lock:
            return [e for e in self._entries if all(e.get(k) == v or e["detail"].get(k) == v for k, v in match.items())]

    def verify(self) -> bool:
        prev = self.GENESIS
        for i, e in enumerate(self._entries):
            body = {k: v for k, v in e.items() if k != "hash"}
            if e["seq"] != i or e["prev"] != prev:
                return False
            if hashlib.sha256(json.dumps(body, sort_keys=True, default=str).encode()).hexdigest() != e["hash"]:
                return False
            prev = e["hash"]
        return True

    def __len__(self) -> int:
        return len(self._entries)
