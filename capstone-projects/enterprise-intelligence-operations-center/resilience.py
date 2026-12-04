"""Small dependency-free resilience primitives for the Phase 19 lab.

Use separate instances per downstream dependency. This module is illustrative:
production services should export state/metrics and review thread-safety semantics.
"""
from __future__ import annotations

import random
import threading
import time
from contextlib import contextmanager
from dataclasses import dataclass
from enum import Enum
from typing import Callable, Iterator, TypeVar

T = TypeVar("T")


class CircuitOpenError(RuntimeError):
    pass


class BulkheadFullError(RuntimeError):
    pass


class CircuitState(str, Enum):
    CLOSED = "CLOSED"
    OPEN = "OPEN"
    HALF_OPEN = "HALF_OPEN"


@dataclass(frozen=True)
class RetryPolicy:
    max_attempts: int = 3
    base_delay_seconds: float = 0.1
    max_delay_seconds: float = 2.0
    jitter_ratio: float = 0.2

    def __post_init__(self):
        if self.max_attempts < 1 or self.base_delay_seconds < 0 or self.max_delay_seconds < 0:
            raise ValueError("invalid retry limits")
        if not 0 <= self.jitter_ratio <= 1:
            raise ValueError("jitter_ratio must be between 0 and 1")


def retry_call(
    operation: Callable[[], T],
    policy: RetryPolicy = RetryPolicy(),
    retryable: Callable[[Exception], bool] = lambda exc: True,
    sleep: Callable[[float], None] = time.sleep,
    random_value: Callable[[], float] = random.random,
) -> T:
    """Retry only classified transient exceptions; max_attempts includes first call."""
    for attempt in range(1, policy.max_attempts + 1):
        try:
            return operation()
        except Exception as exc:
            if attempt == policy.max_attempts or not retryable(exc):
                raise
            ceiling = min(policy.max_delay_seconds, policy.base_delay_seconds * (2 ** (attempt - 1)))
            factor = 1 - policy.jitter_ratio + 2 * policy.jitter_ratio * random_value()
            sleep(max(0.0, ceiling * factor))
    raise AssertionError("unreachable")


class CircuitBreaker:
    """Thread-safe count-based breaker with one half-open probe at a time."""

    def __init__(self, failure_threshold: int = 5, reset_timeout: float = 30.0,
                 clock: Callable[[], float] = time.monotonic):
        if failure_threshold < 1 or reset_timeout <= 0:
            raise ValueError("failure_threshold and reset_timeout must be positive")
        self.failure_threshold = failure_threshold
        self.reset_timeout = reset_timeout
        self._clock = clock
        self._lock = threading.Lock()
        self._state = CircuitState.CLOSED
        self._failures = 0
        self._opened_at = 0.0
        self._probe_in_flight = False
        self._generation = 0

    @property
    def state(self) -> CircuitState:
        with self._lock:
            self._refresh()
            return self._state

    def _refresh(self) -> None:
        if self._state == CircuitState.OPEN and self._clock() - self._opened_at >= self.reset_timeout:
            self._state = CircuitState.HALF_OPEN
            self._probe_in_flight = False

    def call(self, operation: Callable[[], T]) -> T:
        with self._lock:
            self._refresh()
            if self._state == CircuitState.OPEN:
                raise CircuitOpenError("circuit is open")
            if self._state == CircuitState.HALF_OPEN:
                if self._probe_in_flight:
                    raise CircuitOpenError("half-open probe already in flight")
                self._probe_in_flight = True
            generation = self._generation
        try:
            result = operation()
        except Exception:
            with self._lock:
                self._failures += 1
                if self._state == CircuitState.HALF_OPEN or self._failures >= self.failure_threshold:
                    self._state = CircuitState.OPEN
                    self._opened_at = self._clock()
                    self._generation += 1
                    self._probe_in_flight = False
            raise
        with self._lock:
            # An older in-flight success must not close a breaker opened by a
            # newer concurrent failure.
            if generation == self._generation and self._state != CircuitState.OPEN:
                self._failures = 0
                self._state = CircuitState.CLOSED
                self._probe_in_flight = False
        return result


class Bulkhead:
    """Bound concurrent calls; reject immediately rather than growing a queue."""

    def __init__(self, max_concurrent: int):
        if max_concurrent < 1:
            raise ValueError("max_concurrent must be positive")
        self._semaphore = threading.BoundedSemaphore(max_concurrent)

    @contextmanager
    def acquire(self) -> Iterator[None]:
        if not self._semaphore.acquire(blocking=False):
            raise BulkheadFullError("dependency concurrency limit reached")
        try:
            yield
        finally:
            self._semaphore.release()


class TokenBucket:
    """Thread-safe local rate limiter. Distributed deployments need shared coordination."""

    def __init__(self, rate_per_second: float, capacity: float,
                 clock: Callable[[], float] = time.monotonic):
        if rate_per_second <= 0 or capacity < 1:
            raise ValueError("rate must be positive and capacity at least one")
        self.rate = rate_per_second
        self.capacity = capacity
        self.tokens = capacity
        self._clock = clock
        self._updated = clock()
        self._lock = threading.Lock()

    def allow(self, tokens: float = 1.0) -> bool:
        if tokens <= 0 or tokens > self.capacity:
            raise ValueError("requested tokens must be within bucket capacity")
        with self._lock:
            now = self._clock()
            self.tokens = min(self.capacity, self.tokens + max(0.0, now - self._updated) * self.rate)
            self._updated = now
            if self.tokens < tokens:
                return False
            self.tokens -= tokens
            return True
