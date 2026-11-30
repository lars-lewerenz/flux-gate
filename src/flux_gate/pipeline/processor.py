import json
from typing import Any

from pydantic import ValidationError

from flux_gate.dlq.store import DLQStore
from flux_gate.models.events import (
    BatchIngestItemResult,
    BatchIngestResult,
    IngestResult,
    IngestStatus,
    TelemetryEvent,
)
from flux_gate.sinks.duckdb import DuckDBSink


class BatchTooLargeError(Exception):
    """Raised when a batch contains more events than the configured limit."""


class Processor:
    def __init__(
        self,
        sink: DuckDBSink,
        dlq: DLQStore,
        *,
        max_batch_size: int = 1000,
    ) -> None:
        self._sink = sink
        self._dlq = dlq
        self._max_batch_size = max_batch_size

    async def ingest(self, raw: bytes) -> IngestResult:
        text = raw.decode("utf-8", errors="replace")

        try:
            data = json.loads(raw)
            # DuckDB stores text as UTF-8, which cannot hold lone surrogates such as "\ud800".
            json.dumps(data, ensure_ascii=False).encode("utf-8")
        except (json.JSONDecodeError, UnicodeError) as exc:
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

    async def ingest_batch(self, raw: bytes) -> BatchIngestResult:
        text = raw.decode("utf-8", errors="replace")

        try:
            data = json.loads(raw)
        except (json.JSONDecodeError, UnicodeDecodeError) as exc:
            await self._dlq.write(text, str(exc))
            return BatchIngestResult(total=0, accepted=0, duplicate=0, dlq=1, results=[])

        if not isinstance(data, list):
            await self._dlq.write(text, "Batch payload must be a JSON array")
            return BatchIngestResult(total=0, accepted=0, duplicate=0, dlq=1, results=[])

        if len(data) > self._max_batch_size:
            msg = f"Batch size {len(data)} exceeds limit of {self._max_batch_size}"
            raise BatchTooLargeError(msg)

        results: list[BatchIngestItemResult] = []
        accepted = 0
        duplicate = 0
        dlq = 0

        for index, item in enumerate(data):
            item_result = await self.ingest(json.dumps(item).encode())
            event_id = _event_id_from_item(item)
            results.append(
                BatchIngestItemResult(
                    index=index,
                    status=item_result.status,
                    event_id=event_id,
                )
            )
            if item_result.status == IngestStatus.ACCEPTED:
                accepted += 1
            elif item_result.status == IngestStatus.DUPLICATE:
                duplicate += 1
            else:
                dlq += 1

        return BatchIngestResult(
            total=len(data),
            accepted=accepted,
            duplicate=duplicate,
            dlq=dlq,
            results=results,
        )


def _event_id_from_item(item: Any) -> str | None:
    if isinstance(item, dict):
        event_id = item.get("event_id")
        if isinstance(event_id, str):
            return event_id
    return None
