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


async def test_batch_ingest_all_accepted(client: AsyncClient) -> None:
    payload = [
        {
            "event_id": "batch-http-1",
            "timestamp": datetime(2026, 1, 1, tzinfo=UTC).isoformat(),
            "source": "test",
            "kind": "metric",
            "payload": {},
        },
        {
            "event_id": "batch-http-2",
            "timestamp": datetime(2026, 1, 1, tzinfo=UTC).isoformat(),
            "source": "test",
            "kind": "metric",
            "payload": {},
        },
    ]
    response = await client.post("/ingest/batch", json=payload)
    assert response.status_code == 201
    body = response.json()
    assert body["total"] == 2
    assert body["accepted"] == 2
    assert body["duplicate"] == 0
    assert body["dlq"] == 0


async def test_batch_ingest_with_dlq(client: AsyncClient) -> None:
    payload = [
        {
            "event_id": "batch-http-dlq",
            "timestamp": datetime(2026, 1, 1, tzinfo=UTC).isoformat(),
            "source": "test",
            "kind": "metric",
            "payload": {},
        },
        {"event_id": "invalid"},
    ]
    response = await client.post("/ingest/batch", json=payload)
    assert response.status_code == 202
    body = response.json()
    assert body["accepted"] == 1
    assert body["dlq"] == 1


@pytest.fixture
async def small_batch_client(tmp_path: Path) -> AsyncIterator[AsyncClient]:
    settings = Settings(duckdb_path=str(tmp_path / "small-batch.duckdb"), max_batch_size=1)
    test_app = create_app(settings)
    async with test_app.router.lifespan_context(test_app):
        transport = ASGITransport(app=test_app)
        async with AsyncClient(transport=transport, base_url="http://test") as ac:
            yield ac


async def test_batch_ingest_too_large(small_batch_client: AsyncClient) -> None:
    payload = [
        {
            "event_id": "batch-too-large-1",
            "timestamp": datetime(2026, 1, 1, tzinfo=UTC).isoformat(),
            "source": "test",
            "kind": "metric",
            "payload": {},
        },
        {
            "event_id": "batch-too-large-2",
            "timestamp": datetime(2026, 1, 1, tzinfo=UTC).isoformat(),
            "source": "test",
            "kind": "metric",
            "payload": {},
        },
    ]
    response = await small_batch_client.post("/ingest/batch", json=payload)
    assert response.status_code == 413


async def test_ingest_invalid_utf8(client: AsyncClient) -> None:
    response = await client.post(
        "/ingest",
        content=b'\xff{"event_id": "x"}',
        headers={"Content-Type": "application/json"},
    )
    assert response.status_code == 202
    assert response.json() == {"status": "dlq"}


async def test_ingest_lone_surrogate(client: AsyncClient) -> None:
    response = await client.post(
        "/ingest",
        content=(
            b'{"event_id": "http-surrogate", "timestamp": "2026-01-01T00:00:00Z",'
            b' "source": "test", "kind": "metric", "payload": {"value": "\\ud800"}}'
        ),
        headers={"Content-Type": "application/json"},
    )
    assert response.status_code == 202
    assert response.json() == {"status": "dlq"}


async def test_batch_ingest_invalid_utf8(client: AsyncClient) -> None:
    response = await client.post(
        "/ingest/batch",
        content=b"[\xff]",
        headers={"Content-Type": "application/json"},
    )
    assert response.status_code == 202
    assert response.json()["dlq"] == 1
