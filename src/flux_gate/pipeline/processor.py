import json

from pydantic import ValidationError

from flux_gate.dlq.store import DLQStore
from flux_gate.models.events import IngestResult, IngestStatus, TelemetryEvent
from flux_gate.sinks.duckdb import DuckDBSink


class Processor:
    def __init__(self, sink: DuckDBSink, dlq: DLQStore) -> None:
        self._sink = sink
        self._dlq = dlq

    async def ingest(self, raw: bytes) -> IngestResult:
        text = raw.decode("utf-8", errors="replace")

        try:
            data = json.loads(raw)
        except json.JSONDecodeError as exc:
            await self._dlq.write(text, str(exc))
            return IngestResult(status=IngestStatus.DLQ)

        try:
            event = TelemetryEvent.model_validate(data)
        except ValidationError as exc:
            await self._dlq.write(text, str(exc))
            return IngestResult(status=IngestStatus.DLQ)

        is_new = await self._sink.write(event)
        if is_new:
            return IngestResult(status=IngestStatus.ACCEPTED)
        return IngestResult(status=IngestStatus.DUPLICATE)
