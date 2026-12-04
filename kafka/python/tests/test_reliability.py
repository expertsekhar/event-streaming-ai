import sqlite3

import pytest

from event_app.idempotent_consumer import initialise, process_once
from event_app.reliability import event_identity, route_failed_message


def test_retry_route_increments_attempt():
    route = route_failed_message(1, max_attempts=3)
    assert route.topic == "orders.retry"
    assert route.next_attempt == 2
    assert route.dead_letter is False


def test_final_failure_goes_to_dlq():
    route = route_failed_message(3, max_attempts=3)
    assert route.topic == "orders.dlq"
    assert route.next_attempt == 3
    assert route.dead_letter is True


@pytest.mark.parametrize("attempt", [0, -1])
def test_invalid_attempt_rejected(attempt):
    with pytest.raises(ValueError):
        route_failed_message(attempt)


def test_event_identity_requires_id():
    with pytest.raises(ValueError):
        event_identity({})


def test_inbox_applies_event_only_once():
    database = sqlite3.connect(":memory:")
    initialise(database)
    event = {
        "id": "evt-001",
        "type": "com.example.order.created.v1",
        "data": {"orderId": "ORD-001", "amount": "1499.00", "currency": "INR"},
    }
    assert process_once(database, event) is True
    assert process_once(database, event) is False
    count = database.execute("SELECT COUNT(*) FROM processed_events").fetchone()[0]
    assert count == 1
    database.close()
