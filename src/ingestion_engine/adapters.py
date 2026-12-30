from __future__ import annotations
from collections.abc import AsyncIterator
from typing import Protocol
from .models import RawEnvelope


class FeedAdapter(Protocol):
    """Adapter boundary for an authorized, documented source."""
    source_name: str
    def stream(self) -> AsyncIterator[RawEnvelope]: ...


class SyntheticFeedAdapter:
    """Deterministic local source. All records emitted here are synthetic demo data."""
    source_name = "synthetic-demo"

    def __init__(self, records: list[dict], fail_first: bool = False):
        self.records = records
        self.fail_first = fail_first
        self._failed = False

    async def stream(self) -> AsyncIterator[RawEnvelope]:
        if self.fail_first and not self._failed:
            self._failed = True
            raise ConnectionError("Synthetic one-time source interruption")
        for record in self.records:
            yield RawEnvelope(
                source=self.source_name,
                source_event_id=str(record["source_event_id"]),
                payload=dict(record),
                schema_version="synthetic-v1",
            )
