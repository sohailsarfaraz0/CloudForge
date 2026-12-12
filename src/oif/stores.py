"""Idempotency store, dead-letter queue and durable workflow state.

In-memory implementations are used for tests and the local demo. The interfaces are small on purpose so that
database-backed implementations (for example PostgreSQL) can replace them without changing the components.
"""
from __future__ import annotations

import copy
import threading
import time
from datetime import datetime, timezone

from .errors import ReasonCode


class IdempotencyStore:
    """Records which (consumer, idempotency key) pairs have produced their side effect."""

    def __init__(self, retention_s: float = 7 * 24 * 3600, clock=time.time) -> None:
        self._done: dict[tuple[str, str], tuple[float, object]] = {}
        self._retention = retention_s
        self._clock = clock
        self._lock = threading.Lock()

    def seen(self, scope: str, key: str) -> bool:
        with self._lock:
            hit = self._done.get((scope, key))
            if hit is None:
                return False
            if self._clock() - hit[0] > self._retention:
                del self._done[(scope, key)]
                return False
            return True

    def mark(self, scope: str, key: str, result=None) -> None:
        with self._lock:
            self._done[(scope, key)] = (self._clock(), result)


class DeadLetterQueue:
    """Stores messages that could not be processed, each with a reason code (schemas/oif-dead-letter.schema.json)."""

    def __init__(self) -> None:
        self._records: list[dict] = []
        self._messages: dict[int, dict] = {}
        self._lock = threading.Lock()

    def put(self, envelope: dict, reason: ReasonCode, detail: str, component: str, attempts: int = 0,
            replayable: bool = True) -> dict:
        record = {
            "messageId": str(envelope.get("id", "")),
            "flow": str(envelope.get("oifflow", "")),
            "reasonCode": reason.value,
            "detail": detail,
            "failedAt": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
            "component": component,
            "attempts": attempts,
            "traceparent": str(envelope.get("traceparent", "")),
            "replayable": replayable,
        }
        if envelope.get("oifidempotencykey"):
            record["idempotencyKey"] = envelope["oifidempotencykey"]
        if envelope.get("oifpartitionkey"):
            record["partitionKey"] = envelope["oifpartitionkey"]
        with self._lock:
            idx = len(self._records)
            self._records.append(record)
            self._messages[idx] = copy.deepcopy(envelope)
        return record

    def records(self, reason: ReasonCode | None = None, flow: str | None = None) -> list[dict]:
        with self._lock:
            return [r for r in self._records
                    if (reason is None or r["reasonCode"] == reason.value) and (flow is None or r["flow"] == flow)]

    def take_replayable(self, flow: str | None = None, partition_key: str | None = None) -> list[dict]:
        """Remove and return replayable messages matching the filter, oldest first."""
        with self._lock:
            out, keep_records, keep_msgs = [], [], {}
            for i, r in enumerate(self._records):
                match = r["replayable"] and (flow is None or r["flow"] == flow) and \
                    (partition_key is None or r.get("partitionKey") == partition_key)
                if match:
                    out.append(self._messages[i])
                else:
                    keep_msgs[len(keep_records)] = self._messages[i]
                    keep_records.append(r)
            self._records, self._messages = keep_records, keep_msgs
            return out

    def __len__(self) -> int:
        return len(self._records)


class WorkflowStateStore:
    """Durable workflow state. Written before each step's side effect is requested."""

    def __init__(self) -> None:
        self._state: dict[str, dict] = {}
        self._lock = threading.Lock()

    def save(self, workflow_id: str, state: dict) -> None:
        with self._lock:
            self._state[workflow_id] = copy.deepcopy(state)

    def load(self, workflow_id: str) -> dict | None:
        with self._lock:
            s = self._state.get(workflow_id)
            return copy.deepcopy(s) if s else None

    def unfinished(self) -> list[str]:
        with self._lock:
            return [k for k, v in self._state.items() if v["status"] in ("running", "compensating")]
