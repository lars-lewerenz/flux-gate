import json
from datetime import UTC, datetime

import pytest

from flux_gate.dlq.store import DLQStore
from flux_gate.models.events import IngestStatus
from flux_gate.pipeline.processor import BatchTooLargeError, Processor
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
    batch = json.dumps([_valid_event_dict("batch-1"), _valid_event_dict("batch-2")]).encode()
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
    with pytest.raises(BatchTooLargeError, match="exceeds limit"):
        await processor.ingest_batch(batch)


async def test_invalid_utf8_routes_to_dlq(processor: Processor, sink: DuckDBSink) -> None:
    result = await processor.ingest(b'\xff{"event_id": "x"}')
    assert result.status == IngestStatus.DLQ
    assert _dlq_count(sink) == 1


async def test_lone_surrogate_routes_to_dlq(processor: Processor, sink: DuckDBSink) -> None:
    payload = _valid_payload("evt-surrogate").replace(b'"value": 1', b'"value": "\\ud800"')
    result = await processor.ingest(payload)
    assert result.status == IngestStatus.DLQ
    assert _dlq_count(sink) == 1


async def test_batch_invalid_utf8_routes_to_dlq(processor: Processor) -> None:
    result = await processor.ingest_batch(b"[\xff]")
    assert result.total == 0
    assert result.dlq == 1


async def test_batch_lone_surrogate_item_does_not_stop_batch(processor: Processor) -> None:
    bad = _valid_event_dict("batch-surrogate-2")
    bad["payload"] = {"value": "\udc00"}
    batch = json.dumps(
        [_valid_event_dict("batch-surrogate-1"), bad, _valid_event_dict("batch-surrogate-3")]
    ).encode()
    result = await processor.ingest_batch(batch)
    assert [item.status for item in result.results] == [
        IngestStatus.ACCEPTED,
        IngestStatus.DLQ,
        IngestStatus.ACCEPTED,
    ]


def _dlq_count(sink: DuckDBSink) -> int:
    assert sink._conn is not None
    row = sink._conn.execute("SELECT COUNT(*) FROM dlq_events").fetchone()
    assert row is not None
    return int(row[0])
