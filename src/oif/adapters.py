"""Consumer-side helpers.

The specification requires consumers (or their adapters) to record processed idempotency keys in the same unit of
work as the side effect, so that a crash between the side effect and the broker commit cannot cause a duplicate.
``idempotent_consumer`` shows that pattern for a consumer whose state lives in-process; with a database, the key and
the side effect are written in one transaction.
"""
from __future__ import annotations

import threading
from typing import Callable


def idempotent_consumer(apply: Callable[[dict], None]) -> Callable[[dict], None]:
    processed: set[str] = set()
    lock = threading.Lock()

    def handler(env: dict) -> None:
        key = env["oifidempotencykey"]
        with lock:                       # one unit of work: check key, apply, record key
            if key in processed:
                return
            apply(env)
            processed.add(key)

    handler.processed = processed        # type: ignore[attr-defined]
    return handler
