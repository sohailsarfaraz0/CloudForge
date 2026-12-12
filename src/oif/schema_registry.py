"""Versioned schema registry with compatibility checks (SPECIFICATION.md, Section 4).

Compatibility modes:

* ``BACKWARD`` - consumers using the new schema can read data written with the previous one.
  A new version may add optional properties and remove properties, but may not add required properties or change
  a property's type.
* ``FORWARD`` - consumers using the previous schema can read data written with the new one.
  A new version may add properties and drop optional ones, but may not remove a required property or change a type.
* ``FULL`` - both of the above.

These rules cover the top level of object schemas, which is enough for the reference flows. Nested schemas are
checked recursively for type changes.
"""
from __future__ import annotations

import threading
from dataclasses import dataclass

from jsonschema import Draft202012Validator, FormatChecker

from .errors import IncompatibleSchema, ReasonCode, ValidationFailed

MODES = ("BACKWARD", "FORWARD", "FULL", "NONE")


def _semver(v: str) -> tuple[int, int, int]:
    a, b, c = v.split(".")
    return int(a), int(b), int(c)


def _type_changes(old: dict, new: dict, path: str = "") -> list[str]:
    problems = []
    if old.get("type") != new.get("type") and "type" in old and "type" in new:
        problems.append(f"type of '{path or '(root)'}' changed from {old['type']} to {new['type']}")
    op, np_ = old.get("properties", {}), new.get("properties", {})
    for name in op.keys() & np_.keys():
        problems += _type_changes(op[name], np_[name], f"{path}.{name}" if path else name)
    return problems


def check_compatibility(old: dict, new: dict, mode: str) -> list[str]:
    if mode == "NONE":
        return []
    problems = _type_changes(old, new)
    old_req, new_req = set(old.get("required", [])), set(new.get("required", []))
    old_props, new_props = set(old.get("properties", {})), set(new.get("properties", {}))
    if mode in ("BACKWARD", "FULL"):
        added_required = new_req - old_req
        if added_required:
            problems.append(f"new required properties {sorted(added_required)} break BACKWARD compatibility")
    if mode in ("FORWARD", "FULL"):
        removed_required = old_req & (old_props - new_props)
        if removed_required:
            problems.append(f"removed required properties {sorted(removed_required)} break FORWARD compatibility")
        if new.get("additionalProperties") is False and old_props - new_props:
            problems.append("closed schema removes properties older consumers still send")
    return problems


@dataclass(frozen=True)
class RegisteredSchema:
    flow: str
    version: str
    schema: dict
    validator: Draft202012Validator


class SchemaRegistry:
    def __init__(self) -> None:
        self._schemas: dict[tuple[str, str], RegisteredSchema] = {}
        self._modes: dict[str, str] = {}
        self._lock = threading.Lock()

    def set_mode(self, flow: str, mode: str) -> None:
        if mode not in MODES:
            raise ValueError(f"unknown compatibility mode {mode}")
        self._modes[flow] = mode

    def versions(self, flow: str) -> list[str]:
        return sorted((v for f, v in self._schemas if f == flow), key=_semver)

    def register(self, flow: str, version: str, schema: dict) -> RegisteredSchema:
        _semver(version)
        Draft202012Validator.check_schema(schema)
        with self._lock:
            existing = self.versions(flow)
            if existing:
                latest = self._schemas[(flow, existing[-1])]
                problems = check_compatibility(latest.schema, schema, self._modes.get(flow, "BACKWARD"))
                if problems:
                    raise IncompatibleSchema(f"{flow} {version}: " + "; ".join(problems))
            reg = RegisteredSchema(flow, version, schema, Draft202012Validator(schema, format_checker=FormatChecker()))
            self._schemas[(flow, version)] = reg
            return reg

    def validate(self, flow: str, version: str, data) -> None:
        reg = self._schemas.get((flow, version))
        if reg is None:
            raise ValidationFailed(f"schema {flow} {version} is not registered", ReasonCode.SCHEMA_UNKNOWN_VERSION)
        errors = sorted(reg.validator.iter_errors(data), key=lambda e: list(e.path))
        if errors:
            e = errors[0]
            where = "/".join(str(p) for p in e.path) or "(root)"
            raise ValidationFailed(f"payload invalid at {where}: {e.message}", ReasonCode.SCHEMA_INVALID)
