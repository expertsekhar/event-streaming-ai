"""Reliability helpers for the Kafka engineering lab.

These helpers demonstrate application-level retry routing and deduplication.
They do not provide a distributed transaction between Kafka and an external
database; production systems need an outbox/inbox or equivalent atomic design.
"""
from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class RetryRoute:
    topic: str
    next_attempt: int
    dead_letter: bool


def route_failed_message(attempt: int, max_attempts: int = 3) -> RetryRoute:
    """Route a failed message to a retry topic or the dead-letter topic.

    attempt is the number of attempts already made, starting at 1.
    """
    if attempt < 1:
        raise ValueError("attempt must be at least 1")
    if max_attempts < 1:
        raise ValueError("max_attempts must be at least 1")
    if attempt >= max_attempts:
        return RetryRoute("orders.dlq", attempt, True)
    return RetryRoute("orders.retry", attempt + 1, False)


def event_identity(event: dict) -> str:
    """Return the stable event identifier used by the example inbox."""
    event_id = event.get("id")
    if not isinstance(event_id, str) or not event_id.strip():
        raise ValueError("event must contain a non-empty string id")
    return event_id
