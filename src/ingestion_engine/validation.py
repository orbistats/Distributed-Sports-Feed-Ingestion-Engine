from __future__ import annotations
from datetime import datetime
from typing import Any
from .models import RawEnvelope


class PayloadValidationError(ValueError):
    pass


REQUIRED = ("sport", "event_type", "occurred_at")


def validate(envelope: RawEnvelope) -> None:
    if not envelope.source.strip():
        raise PayloadValidationError("source must not be empty")
    if not envelope.source_event_id.strip():
        raise PayloadValidationError("source_event_id must not be empty")
    if not isinstance(envelope.payload, dict):
        raise PayloadValidationError("payload must be an object")
    missing = [key for key in REQUIRED if key not in envelope.payload]
    if missing:
        raise PayloadValidationError(f"missing required demo fields: {', '.join(missing)}")
    for key in ("sport", "event_type"):
        if not isinstance(envelope.payload[key], str) or not envelope.payload[key].strip():
            raise PayloadValidationError(f"{key} must be a non-empty string")
    try:
        datetime.fromisoformat(str(envelope.payload["occurred_at"]).replace("Z", "+00:00"))
    except ValueError as exc:
        raise PayloadValidationError("occurred_at must be an ISO-8601 timestamp") from exc
