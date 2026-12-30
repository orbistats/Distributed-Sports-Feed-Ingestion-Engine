from __future__ import annotations
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any
import hashlib
import json


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


@dataclass(frozen=True, slots=True)
class RawEnvelope:
    """Provider-neutral envelope. `payload` is opaque until an adapter validates it."""
    source: str
    source_event_id: str
    payload: dict[str, Any]
    received_at: datetime = field(default_factory=utc_now)
    schema_version: str = "unversioned"
    correlation_id: str | None = None

    @property
    def idempotency_key(self) -> str:
        material = f"{self.source}:{self.source_event_id}"
        return hashlib.sha256(material.encode()).hexdigest()


@dataclass(frozen=True, slots=True)
class CanonicalEvent:
    """Small example canonical event; extend only from verified source contracts."""
    event_id: str
    sport: str
    event_type: str
    occurred_at: datetime
    attributes: dict[str, Any]
    source: str
    source_event_id: str
    schema_version: str

    def to_json(self) -> str:
        return json.dumps({
            "event_id": self.event_id, "sport": self.sport,
            "event_type": self.event_type, "occurred_at": self.occurred_at.isoformat(),
            "attributes": self.attributes, "source": self.source,
            "source_event_id": self.source_event_id, "schema_version": self.schema_version,
        }, separators=(",", ":"), sort_keys=True)


@dataclass(frozen=True, slots=True)
class IngestionResult:
    status: str
    event_id: str
    attempts: int
    detail: str = ""
