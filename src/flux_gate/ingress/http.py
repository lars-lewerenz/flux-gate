from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request, Response

from flux_gate.config import Settings
from flux_gate.dlq.store import DLQStore
from flux_gate.models.events import IngestResult, IngestStatus
from flux_gate.pipeline.processor import Processor
from flux_gate.sinks.duckdb import DuckDBSink

_STATUS_TO_CODE: dict[IngestStatus, int] = {
    IngestStatus.ACCEPTED: 201,
    IngestStatus.DUPLICATE: 200,
    IngestStatus.DLQ: 202,
}


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or Settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        sink = DuckDBSink(settings.duckdb_path)
        await sink.open()
        dlq = DLQStore(sink)
        app.state.processor = Processor(sink, dlq)
        app.state.sink = sink
        yield
        await sink.close()

    fastapi_app = FastAPI(title="FluxGate", lifespan=lifespan)

    @fastapi_app.get("/health")
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    @fastapi_app.post("/ingest", response_model=IngestResult)
    async def ingest(request: Request) -> Response:
        processor: Processor = request.app.state.processor
        raw = await request.body()
        result = await processor.ingest(raw)
        return Response(
            content=result.model_dump_json(),
            status_code=_STATUS_TO_CODE[result.status],
            media_type="application/json",
        )

    return fastapi_app


app = create_app()
