from __future__ import annotations
import asyncio
import random
from collections.abc import Awaitable, Callable
from .models import IngestionResult, RawEnvelope
from .normalization import normalize
from .store import SQLiteEventStore
from .validation import validate

Sleep = Callable[[float], Awaitable[None]]


class IngestionPipeline:
    """Bounded async ingestion pipeline with retry, quarantine and idempotent persistence."""
    def __init__(self, store: SQLiteEventStore, workers: int = 4, max_attempts: int = 4,
                 base_retry_seconds: float = 0.05, queue_size: int = 256,
                 sleep: Sleep = asyncio.sleep, jitter: Callable[[], float] = random.random):
        if workers < 1 or max_attempts < 1 or queue_size < 1:
            raise ValueError("workers, max_attempts and queue_size must be >= 1")
        self.store, self.workers, self.max_attempts = store, workers, max_attempts
        self.base_retry_seconds, self.queue_size = base_retry_seconds, queue_size
        self.sleep, self.jitter = sleep, jitter
        self.metrics = {"received": 0, "accepted": 0, "duplicates": 0, "quarantined": 0, "retries": 0}

    async def process_one(self, envelope: RawEnvelope) -> IngestionResult:
        self.metrics["received"] += 1
        last_error = ""
        for attempt in range(1, self.max_attempts + 1):
            try:
                validate(envelope)
                event = normalize(envelope)
                inserted = await asyncio.to_thread(self.store.commit_event_and_checkpoint, event)
                if inserted:
                    self.metrics["accepted"] += 1
                    return IngestionResult("accepted", envelope.source_event_id, attempt)
                self.metrics["duplicates"] += 1
                return IngestionResult("duplicate", envelope.source_event_id, attempt)
            except Exception as exc:
                last_error = f"{type(exc).__name__}: {exc}"
                if attempt < self.max_attempts:
                    self.metrics["retries"] += 1
                    delay = self.base_retry_seconds * (2 ** (attempt - 1)) * (0.5 + self.jitter())
                    await self.sleep(delay)
        await asyncio.to_thread(self.store.quarantine, envelope.source, envelope.source_event_id,
                                envelope.payload, last_error)
        self.metrics["quarantined"] += 1
        return IngestionResult("quarantined", envelope.source_event_id, self.max_attempts, last_error)

    async def run(self, envelopes) -> list[IngestionResult]:
        """Process an iterable concurrently while bounding in-memory work."""
        queue: asyncio.Queue = asyncio.Queue(maxsize=self.queue_size)
        results: list[IngestionResult] = []
        async def worker():
            while True:
                item = await queue.get()
                try:
                    if item is None:
                        return
                    result = await self.process_one(item)
                    results.append(result)
                finally:
                    queue.task_done()
        tasks = [asyncio.create_task(worker()) for _ in range(self.workers)]
        for envelope in envelopes:
            await queue.put(envelope)
        for _ in tasks:
            await queue.put(None)
        await queue.join()
        await asyncio.gather(*tasks)
        return results
