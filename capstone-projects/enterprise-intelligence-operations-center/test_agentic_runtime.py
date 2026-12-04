import json
from types import SimpleNamespace

import pytest

from agentic_runtime import dlq_record


def test_dlq_record_preserves_source_coordinates_and_payload():
    msg = SimpleNamespace(
        topic=lambda: "ai.order.intelligence",
        partition=lambda: 2,
        offset=lambda: 41,
        value=lambda: b'{"bad":true}',
    )
    record = dlq_record(msg, ValueError("invalid event"))
    assert record["type"] == "com.example.enterprise.ops.agentic-runtime.failure.v1"
    assert record["data"]["sourceTopic"] == "ai.order.intelligence"
    assert record["data"]["sourcePartition"] == 2
    assert record["data"]["sourceOffset"] == 41
    assert json.loads(record["data"]["rawPayload"]) == {"bad": True}
