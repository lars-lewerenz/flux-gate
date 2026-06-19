from collections.abc import AsyncIterator
from pathlib import Path

import pytest

from flux_gate.dlq.store import DLQStore
from flux_gate.pipeline.processor import Processor
from flux_gate.sinks.duckdb import DuckDBSink


@pytest.fixture
async def sink(tmp_path: Path) -> AsyncIterator[DuckDBSink]:
    db_path = str(tmp_path / "test.duckdb")
    duck_sink = DuckDBSink(db_path)
    await duck_sink.open()
    yield duck_sink
    await duck_sink.close()


@pytest.fixture
async def processor(sink: DuckDBSink) -> Processor:
    return Processor(sink, DLQStore(sink))
