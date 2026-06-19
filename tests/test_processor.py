import json
from datetime import UTC, datetime

import pytest

from flux_gate.dlq.store import DLQStore
from flux_gate.models.events import IngestStatus
from flux_gate.pipeline.processor import Processor
from flux_gate.sinks.duckdb import DuckDBSink


def _valid_payload(event_id: str = "evt-1") -> bytes:
    payload = {
        "event_id": event_id,
        "timestamp": datetime(2026, 1, 1, tzinfo=UTC).isoformat(),
        "source": "test",
        "kind": "metric",
        "payload": {"value": 1},
    }
    return json.dumps(payload).encode()


def _valid_event_dict(event_id: str) -> dict[str, object]:
    return {
        "event_id": event_id,
        "timestamp": datetime(2026, 1, 1, tzinfo=UTC).isoformat(),
        "source": "test",
        "kind": "metric",
        "payload": {"value": 1},
    }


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


async def test_batch_ingest_all_accepted(processor: Processor) -> None:
    batch = json.dumps(
        [_valid_event_dict("batch-1"), _valid_event_dict("batch-2")]
    ).encode()
    result = await processor.ingest_batch(batch)
    assert result.total == 2
    assert result.accepted == 2
    assert result.duplicate == 0
    assert result.dlq == 0
    assert len(result.results) == 2


async def test_batch_ingest_mixed_outcomes(processor: Processor) -> None:
    first = _valid_event_dict("batch-mix-1")
    await processor.ingest(json.dumps(first).encode())
    batch = json.dumps(
        [
            first,
            _valid_event_dict("batch-mix-2"),
            {"event_id": "bad"},
        ]
    ).encode()
    result = await processor.ingest_batch(batch)
    assert result.total == 3
    assert result.accepted == 1
    assert result.duplicate == 1
    assert result.dlq == 1


async def test_batch_invalid_top_level_json(processor: Processor) -> None:
    result = await processor.ingest_batch(b"{not json")
    assert result.total == 0
    assert result.dlq == 1
    assert result.results == []


async def test_batch_not_array(processor: Processor) -> None:
    result = await processor.ingest_batch(json.dumps({"event_id": "x"}).encode())
    assert result.total == 0
    assert result.dlq == 1


async def test_batch_exceeds_limit(sink: DuckDBSink) -> None:
    processor = Processor(sink, DLQStore(sink), max_batch_size=2)
    batch = json.dumps(
        [_valid_event_dict("a"), _valid_event_dict("b"), _valid_event_dict("c")]
    ).encode()
    with pytest.raises(ValueError, match="exceeds limit"):
        await processor.ingest_batch(batch)
