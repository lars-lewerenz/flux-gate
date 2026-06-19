from collections.abc import AsyncIterator
from datetime import UTC, datetime
from pathlib import Path

import pytest
from httpx import ASGITransport, AsyncClient

from flux_gate.config import Settings
from flux_gate.ingress.http import create_app


@pytest.fixture
async def client(tmp_path: Path) -> AsyncIterator[AsyncClient]:
    settings = Settings(duckdb_path=str(tmp_path / "http.duckdb"))
    test_app = create_app(settings)
    async with test_app.router.lifespan_context(test_app):
        transport = ASGITransport(app=test_app)
        async with AsyncClient(transport=transport, base_url="http://test") as ac:
            yield ac


async def test_health(client: AsyncClient) -> None:
    response = await client.get("/health")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


async def test_ingest_valid_event(client: AsyncClient) -> None:
    payload = {
        "event_id": "http-1",
        "timestamp": datetime(2026, 1, 1, tzinfo=UTC).isoformat(),
        "source": "test",
        "kind": "metric",
        "payload": {},
    }
    response = await client.post("/ingest", json=payload)
    assert response.status_code == 201
    assert response.json() == {"status": "accepted"}


async def test_ingest_duplicate(client: AsyncClient) -> None:
    payload = {
        "event_id": "http-dup",
        "timestamp": datetime(2026, 1, 1, tzinfo=UTC).isoformat(),
        "source": "test",
        "kind": "metric",
        "payload": {},
    }
    assert (await client.post("/ingest", json=payload)).status_code == 201
    response = await client.post("/ingest", json=payload)
    assert response.status_code == 200
    assert response.json() == {"status": "duplicate"}


async def test_ingest_invalid_json(client: AsyncClient) -> None:
    response = await client.post(
        "/ingest",
        content=b"{bad",
        headers={"Content-Type": "application/json"},
    )
    assert response.status_code == 202
    assert response.json() == {"status": "dlq"}
