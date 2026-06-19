from datetime import UTC, datetime

from flux_gate.models.events import TelemetryEvent
from flux_gate.sinks.duckdb import DuckDBSink


def _sample_event(event_id: str = "evt-1") -> TelemetryEvent:
    return TelemetryEvent(
        event_id=event_id,
        timestamp=datetime(2026, 1, 1, tzinfo=UTC),
        source="test",
        kind="metric",
        payload={"value": 42},
    )


async def test_write_inserts_new_event(sink: DuckDBSink) -> None:
    assert await sink.write(_sample_event()) is True


async def test_write_returns_false_for_duplicate(sink: DuckDBSink) -> None:
    event = _sample_event()
    assert await sink.write(event) is True
    assert await sink.write(event) is False


async def test_write_dlq_persists_entry(sink: DuckDBSink) -> None:
    await sink.write_dlq("{bad json", "JSONDecodeError")
    count = sink._conn.execute("SELECT COUNT(*) FROM dlq_events").fetchone()
    assert count is not None
    assert count[0] == 1
