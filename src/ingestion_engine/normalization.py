from __future__ import annotations
from datetime import datetime, timezone
from .models import CanonicalEvent, RawEnvelope


def normalize(envelope: RawEnvelope) -> CanonicalEvent:
    """Map the demo contract to a provider-neutral event without inventing feed fields."""
    payload = envelope.payload
    occurred = datetime.fromisoformat(str(payload["occurred_at"]).replace("Z", "+00:00"))
    if occurred.tzinfo is None:
        occurred = occurred.replace(tzinfo=timezone.utc)
    return CanonicalEvent(
        event_id=envelope.idempotency_key,
        sport=str(payload["sport"]).lower(),
        event_type=str(payload["event_type"]).lower(),
        occurred_at=occurred,
        attributes={k: v for k, v in payload.items() if k not in {"sport", "event_type", "occurred_at", "source_event_id"}},
        source=envelope.source,
        source_event_id=envelope.source_event_id,
        schema_version=envelope.schema_version,
    )
