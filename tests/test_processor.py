import json
from datetime import UTC, datetime

from flux_gate.models.events import IngestStatus
from flux_gate.pipeline.processor import Processor


def _valid_payload(event_id: str = "evt-1") -> bytes:
    payload = {
        "event_id": event_id,
        "timestamp": datetime(2026, 1, 1, tzinfo=UTC).isoformat(),
        "source": "test",
        "kind": "metric",
        "payload": {"value": 1},
    }
    return json.dumps(payload).encode()


async def test_valid_ingest_accepted(processor: Processor) -> None:
    result = await processor.ingest(_valid_payload())
    assert result.status == IngestStatus.ACCEPTED


async def test_duplicate_ingest(processor: Processor) -> None:
    payload = _valid_payload("evt-dup")
    assert (await processor.ingest(payload)).status == IngestStatus.ACCEPTED
    assert (await processor.ingest(payload)).status == IngestStatus.DUPLICATE


async def test_invalid_json_routes_to_dlq(processor: Processor) -> None:
    result = await processor.ingest(b"{not json")
    assert result.status == IngestStatus.DLQ


async def test_schema_violation_routes_to_dlq(processor: Processor) -> None:
    result = await processor.ingest(json.dumps({"event_id": "x"}).encode())
    assert result.status == IngestStatus.DLQ
