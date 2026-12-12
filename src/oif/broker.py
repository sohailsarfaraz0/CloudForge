"""Broker interface and an in-memory, partitioned, at-least-once broker for tests and local runs.

The ``Broker`` protocol is what the rest of OIF depends on. A Kafka adapter implementing the same protocol is
planned for v0.1 (see ROADMAP.md). The in-memory broker reproduces the delivery guarantees that matter for the
failure-injection suite: ordered partitions, offsets committed only after processing, redelivery of uncommitted
messages after a consumer crash or broker restart, and a broker that can be made temporarily unavailable.
"""
from __future__ import annotations

import hashlib
import threading
from dataclasses import dataclass
from typing import Protocol

from .errors import TransientError


@dataclass(frozen=True)
class Delivery:
    topic: str
    partition: int
    offset: int
    envelope: dict


class Broker(Protocol):
    def publish(self, topic: str, envelope: dict) -> Delivery: ...
    def poll(self, topic: str, group: str, partition: int, max_messages: int = 100) -> list[Delivery]: ...
    def commit(self, delivery: Delivery, group: str) -> None: ...
    def partitions(self, topic: str) -> int: ...


class InMemoryBroker:
    def __init__(self, partitions_per_topic: int = 4) -> None:
        self._n = partitions_per_topic
        self._logs: dict[tuple[str, int], list[dict]] = {}
        self._committed: dict[tuple[str, str, int], int] = {}
        self._available = True
        self._lock = threading.Lock()

    # -- failure injection hooks -------------------------------------------------------------------------------
    def stop(self) -> None:
        self._available = False

    def start(self) -> None:
        self._available = True

    def restart(self) -> None:
        """Logs and committed offsets are durable; anything delivered but not committed will be redelivered."""
        self.stop()
        self.start()

    # -- Broker protocol ---------------------------------------------------------------------------------------
    def partitions(self, topic: str) -> int:
        return self._n

    def partition_for(self, envelope: dict) -> int:
        key = envelope.get("oifpartitionkey") or envelope["id"]
        return int(hashlib.sha256(key.encode()).hexdigest(), 16) % self._n

    def publish(self, topic: str, envelope: dict) -> Delivery:
        if not self._available:
            raise TransientError("broker unavailable")
        p = self.partition_for(envelope)
        with self._lock:
            log = self._logs.setdefault((topic, p), [])
            log.append(envelope)
            return Delivery(topic, p, len(log) - 1, envelope)

    def poll(self, topic: str, group: str, partition: int, max_messages: int = 100) -> list[Delivery]:
        if not self._available:
            raise TransientError("broker unavailable")
        with self._lock:
            log = self._logs.get((topic, partition), [])
            start = self._committed.get((topic, group, partition), 0)
            return [Delivery(topic, partition, o, log[o]) for o in range(start, min(len(log), start + max_messages))]

    def commit(self, delivery: Delivery, group: str) -> None:
        with self._lock:
            k = (delivery.topic, group, delivery.partition)
            if delivery.offset == self._committed.get(k, 0):
                self._committed[k] = delivery.offset + 1

    def lag(self, topic: str, group: str) -> int:
        with self._lock:
            return sum(len(self._logs.get((topic, p), [])) - self._committed.get((topic, group, p), 0)
                       for p in range(self._n))
