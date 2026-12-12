"""Fault isolation and controlled retry (SPECIFICATION.md, Sections 5 and 6)."""
from __future__ import annotations

import random
import threading
import time
from dataclasses import dataclass

from .errors import CircuitOpen, PermanentError, TransientError


class RetryExhausted(Exception):
    def __init__(self, attempts: int, last: Exception):
        super().__init__(f"gave up after {attempts} attempts: {last}")
        self.attempts = attempts
        self.last = last


@dataclass
class RetryPolicy:
    """Bounded retry with exponential back-off and full jitter. Defaults: 6 attempts, 200 ms to 30 s."""

    max_attempts: int = 6
    base_delay_s: float = 0.2
    max_delay_s: float = 30.0
    jitter: bool = True
    sleep: callable = time.sleep

    def delay(self, attempt: int) -> float:
        d = min(self.max_delay_s, self.base_delay_s * (2 ** (attempt - 1)))
        return random.uniform(0, d) if self.jitter else d

    def run(self, fn, on_retry=None):
        last: Exception | None = None
        for attempt in range(1, self.max_attempts + 1):
            try:
                return fn()
            except (PermanentError, CircuitOpen):
                raise
            except TransientError as e:
                last = e
                if attempt == self.max_attempts:
                    break
                if on_retry:
                    on_retry(attempt, e)
                self.sleep(self.delay(attempt))
        raise RetryExhausted(self.max_attempts, last)


class CircuitBreaker:
    """Closed -> open after ``failure_threshold`` consecutive failures; half-open after ``reset_timeout_s``."""

    CLOSED, OPEN, HALF_OPEN = "closed", "open", "half_open"

    def __init__(self, name: str, failure_threshold: int = 5, reset_timeout_s: float = 30.0, clock=time.monotonic):
        self.name = name
        self.failure_threshold = failure_threshold
        self.reset_timeout_s = reset_timeout_s
        self._clock = clock
        self._state = self.CLOSED
        self._failures = 0
        self._opened_at = 0.0
        self._lock = threading.Lock()

    @property
    def state(self) -> str:
        with self._lock:
            if self._state == self.OPEN and self._clock() - self._opened_at >= self.reset_timeout_s:
                self._state = self.HALF_OPEN
            return self._state

    def call(self, fn):
        if self.state == self.OPEN:
            raise CircuitOpen(f"circuit for {self.name} is open")
        try:
            result = fn()
        except TransientError:
            self._record_failure()
            raise
        self._record_success()
        return result

    def _record_failure(self) -> None:
        with self._lock:
            self._failures += 1
            if self._state == self.HALF_OPEN or self._failures >= self.failure_threshold:
                self._state = self.OPEN
                self._opened_at = self._clock()

    def _record_success(self) -> None:
        with self._lock:
            self._failures = 0
            self._state = self.CLOSED

    def force_open(self) -> None:
        with self._lock:
            self._state, self._opened_at = self.OPEN, self._clock()


class Bulkhead:
    """Separate concurrency pool per dependency, so one slow dependency cannot use up shared capacity."""

    def __init__(self, name: str, max_concurrent: int = 10):
        self.name = name
        self._sem = threading.BoundedSemaphore(max_concurrent)

    def __enter__(self):
        if not self._sem.acquire(blocking=False):
            raise CircuitOpen(f"bulkhead for {self.name} is full")
        return self

    def __exit__(self, *exc):
        self._sem.release()
        return False


class Dependency:
    """A downstream system with its own timeout budget, circuit breaker, bulkhead and retry policy."""

    def __init__(self, name: str, handler, *, retry: RetryPolicy | None = None,
                 breaker: CircuitBreaker | None = None, bulkhead: Bulkhead | None = None,
                 timeout_s: float = 5.0, clock=time.monotonic):
        self.name = name
        self.handler = handler
        self.retry = retry or RetryPolicy(sleep=lambda s: None)
        self.breaker = breaker or CircuitBreaker(name, clock=clock)
        self.bulkhead = bulkhead or Bulkhead(name)
        self.timeout_s = timeout_s
        self._clock = clock

    def _attempt(self, env: dict):
        def guarded():
            with self.bulkhead:
                started = self._clock()
                result = self.handler(env)
                if self._clock() - started > self.timeout_s:
                    raise TransientError(f"{self.name} exceeded {self.timeout_s}s timeout")
                return result
        return self.breaker.call(guarded)

    def call(self, env: dict, on_retry=None):
        return self.retry.run(lambda: self._attempt(env), on_retry=on_retry)
