import asyncio
import json
from pathlib import Path

import duckdb

from flux_gate.models.events import TelemetryEvent

_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS events (
    event_id VARCHAR PRIMARY KEY,
    timestamp TIMESTAMPTZ NOT NULL,
    source VARCHAR NOT NULL,
    kind VARCHAR NOT NULL,
    payload JSON NOT NULL,
    ingested_at TIMESTAMPTZ DEFAULT now()
);

CREATE TABLE IF NOT EXISTS dlq_events (
    raw_body VARCHAR NOT NULL,
    error VARCHAR NOT NULL,
    received_at TIMESTAMPTZ DEFAULT now()
);
"""


class DuckDBSink:
    def __init__(self, path: str) -> None:
        self._path = path
        self._conn: duckdb.DuckDBPyConnection | None = None
        self._lock = asyncio.Lock()

    async def open(self) -> None:
        await asyncio.to_thread(self._open_sync)

    def _open_sync(self) -> None:
        Path(self._path).parent.mkdir(parents=True, exist_ok=True)
        self._conn = duckdb.connect(self._path)
        self._conn.execute(_SCHEMA_SQL)

    async def write(self, event: TelemetryEvent) -> bool:
        async with self._lock:
            return await asyncio.to_thread(self._write_sync, event)

    def _write_sync(self, event: TelemetryEvent) -> bool:
        if self._conn is None:
            msg = "DuckDBSink is not open"
            raise RuntimeError(msg)
        result = self._conn.execute(
            """
            INSERT INTO events (event_id, timestamp, source, kind, payload)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT (event_id) DO NOTHING
            RETURNING event_id
            """,
            [
                event.event_id,
                event.timestamp,
                event.source,
                event.kind,
                json.dumps(event.payload),
            ],
        )
        return result.fetchone() is not None

    async def write_dlq(self, raw_body: str, error: str) -> None:
        async with self._lock:
            await asyncio.to_thread(self._write_dlq_sync, raw_body, error)

    def _write_dlq_sync(self, raw_body: str, error: str) -> None:
        if self._conn is None:
            msg = "DuckDBSink is not open"
            raise RuntimeError(msg)
        self._conn.execute(
            "INSERT INTO dlq_events (raw_body, error) VALUES (?, ?)",
            [raw_body, error],
        )

    async def close(self) -> None:
        async with self._lock:
            await asyncio.to_thread(self._close_sync)

    def _close_sync(self) -> None:
        if self._conn is not None:
            self._conn.close()
            self._conn = None
