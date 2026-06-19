# FluxGate

[![CI](https://github.com/lars-lewerenz/flux-gate/actions/workflows/ci.yml/badge.svg)](https://github.com/lars-lewerenz/flux-gate/actions/workflows/ci.yml)

## Overview

FluxGate is a high-performance, asynchronous data pipeline designed to ingest, validate, and route continuous streams of telemetry from distributed systems.

Built to sit between chaotic network firehoses and pristine analytical databases, FluxGate acts as a reliable ledger. It guarantees data integrity through strict schema validation and deterministic deduplication. It does not crash on malformed network payloads; it isolates them.

### Core Engineering Principles

* **Non-Blocking I/O:** Fully asynchronous event loop powered by `asyncio` to handle thousands of concurrent state updates without thread starvation.
* **Strict Boundary Validation:** `Pydantic v2` enforces rigid structural schemas at the network edge, intelligently routing invalid JSON payloads to a dedicated Dead-Letter Queue (DLQ).
* **Idempotent Storage:** An abstract sink architecture (supporting DuckDB, Postgres, or distributed message brokers) ensures that duplicate network deliveries never result in duplicate database records.
* **Deterministic Tooling:** Dependency management and formatting are strictly governed by `uv` and `ruff`, guaranteeing instantaneous, reproducible builds.

## Quickstart (local)

```bash
uv sync
uv run flux-gate
```

In another terminal:

```bash
curl -X POST http://localhost:8080/ingest \
  -H "Content-Type: application/json" \
  -d '{"event_id":"abc-1","timestamp":"2026-01-01T00:00:00Z","source":"demo","kind":"metric","payload":{"value":42}}'
```

## Quickstart (OrbStack / Docker Compose)

```bash
docker compose up --build -d
./scripts/smoke-test.sh
docker compose down
```

Add `-v` to `docker compose down` to wipe the DuckDB volume.

## API

| Endpoint | Method | Description |
|---|---|---|
| `/health` | GET | Liveness probe |
| `/ingest` | POST | Ingest a telemetry event (raw JSON body) |
| `/ingest/batch` | POST | Ingest multiple events (JSON array body) |

**Single ingest responses:**

| Status | HTTP | Meaning |
|---|---|---|
| `accepted` | 201 | New event stored |
| `duplicate` | 200 | `event_id` already exists (idempotent) |
| `dlq` | 202 | Invalid JSON or schema — routed to DLQ |

**Batch ingest responses:**

Request body must be a JSON array of event objects. The response includes summary counts and per-item results:

```json
{
  "total": 2,
  "accepted": 1,
  "duplicate": 0,
  "dlq": 1,
  "results": [
    {"index": 0, "status": "accepted", "event_id": "evt-1"},
    {"index": 1, "status": "dlq", "event_id": null}
  ]
}
```

| Condition | HTTP |
|---|---|
| All items accepted | 201 |
| No DLQ items (duplicates and/or accepted) | 200 |
| At least one DLQ item | 202 |
| Batch exceeds `MAX_BATCH_SIZE` | 413 |

## Development

```bash
uv run pytest
uv run ruff check .
uv run ruff format .
uv run mypy src
```

CI runs lint, type checks, tests, and a Docker image build with smoke test on every push and pull request to `main` via [GitHub Actions](.github/workflows/ci.yml).

## Configuration

Environment variables (via `pydantic-settings`):

| Variable | Default | Description |
|---|---|---|
| `HOST` | `0.0.0.0` | Bind address |
| `PORT` | `8080` | Listen port |
| `DUCKDB_PATH` | `./data/fluxgate.duckdb` | DuckDB file path |
| `MAX_BATCH_SIZE` | `1000` | Maximum events per batch request |
