"""CloudEvents envelope with OIF extension attributes (SPECIFICATION.md, Section 3)."""
from __future__ import annotations

import copy
import json
import uuid
from datetime import datetime, timezone
from importlib import resources

from jsonschema import Draft202012Validator, FormatChecker

from .errors import OIFError, ReasonCode
from .tracing import new_traceparent

_validator: Draft202012Validator | None = None


def _envelope_validator() -> Draft202012Validator:
    global _validator
    if _validator is None:
        text = resources.files("oif").joinpath("schemas/oif-envelope.schema.json").read_text()
        _validator = Draft202012Validator(json.loads(text), format_checker=FormatChecker())
    return _validator


def new_envelope(
    *,
    source: str,
    type: str,
    flow: str,
    schema_uri: str,
    schema_version: str,
    idempotency_key: str,
    data: dict,
    partition_key: str | None = None,
    traceparent: str | None = None,
) -> dict:
    env = {
        "specversion": "1.0",
        "id": str(uuid.uuid4()),
        "source": source,
        "type": type,
        "time": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "dataschema": schema_uri,
        "datacontenttype": "application/json",
        "oifschemaversion": schema_version,
        "oifidempotencykey": idempotency_key,
        "oifflow": flow,
        "traceparent": traceparent or new_traceparent(),
        "data": data,
    }
    if partition_key is not None:
        env["oifpartitionkey"] = partition_key
    return env


def validate_envelope(env: dict) -> None:
    errors = sorted(_envelope_validator().iter_errors(env), key=lambda e: list(e.path))
    if errors:
        first = errors[0]
        where = "/".join(str(p) for p in first.path) or "(root)"
        raise OIFError(f"envelope invalid at {where}: {first.message}", ReasonCode.ENVELOPE_INVALID)


def canonical_bytes(env: dict) -> bytes:
    """Deterministic serialization used for signing. Excludes the signature attribute itself."""
    body = {k: v for k, v in env.items() if k != "oifsignature"}
    return json.dumps(body, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()


def clone(env: dict) -> dict:
    return copy.deepcopy(env)
