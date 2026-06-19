## Overview
FluxGate is a high-performance, asynchronous data pipeline designed to ingest, validate, and route continuous streams of telemetry from distributed systems. 

Built to sit between chaotic network firehoses and pristine analytical databases, FluxGate acts as a reliable ledger. It guarantees data integrity through strict schema validation and deterministic deduplication. It does not crash on malformed network payloads; it isolates them.

### Core Engineering Principles
* **Non-Blocking I/O:** Fully asynchronous event loop powered by `asyncio` to handle thousands of concurrent state updates without thread starvation.
* **Strict Boundary Validation:** `Pydantic v2` enforces rigid structural schemas at the network edge, intelligently routing invalid JSON payloads to a dedicated Dead-Letter Queue (DLQ).
* **Idempotent Storage:** An abstract sink architecture (supporting DuckDB, Postgres, or distributed message brokers) ensures that duplicate network deliveries never result in duplicate database records.
* **Deterministic Tooling:** Dependency management and formatting are strictly governed by `uv` and `ruff`, guaranteeing instantaneous, reproducible builds.