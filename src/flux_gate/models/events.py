from datetime import datetime
from enum import StrEnum
from typing import Any

from pydantic import BaseModel, Field


class TelemetryEvent(BaseModel):
    event_id: str
    timestamp: datetime
    source: str
    kind: str
    payload: dict[str, Any] = Field(default_factory=dict)


class IngestStatus(StrEnum):
    ACCEPTED = "accepted"
    DUPLICATE = "duplicate"
    DLQ = "dlq"


class IngestResult(BaseModel):
    status: IngestStatus


class BatchIngestItemResult(BaseModel):
    index: int
    status: IngestStatus
    event_id: str | None = None


class BatchIngestResult(BaseModel):
    total: int
    accepted: int
    duplicate: int
    dlq: int
    results: list[BatchIngestItemResult]
