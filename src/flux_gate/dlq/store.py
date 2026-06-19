from flux_gate.sinks.duckdb import DuckDBSink


class DLQStore:
    def __init__(self, sink: DuckDBSink) -> None:
        self._sink = sink

    async def write(self, raw_body: str, error: str) -> None:
        await self._sink.write_dlq(raw_body, error)
