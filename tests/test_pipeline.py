import asyncio
from datetime import datetime, timezone
import pytest
from ingestion_engine.models import RawEnvelope
from ingestion_engine.pipeline import IngestionPipeline
from ingestion_engine.store import SQLiteEventStore


def envelope(event_id="e-1", payload=None):
    return RawEnvelope("test-source", event_id, payload or {
        "sport": "football", "event_type": "score_update",
        "occurred_at": datetime.now(timezone.utc).isoformat(), "value": 1,
    })


@pytest.mark.asyncio
async def test_accepts_event_and_advances_checkpoint():
    store = SQLiteEventStore()
    pipeline = IngestionPipeline(store)
    result = await pipeline.process_one(envelope())
    assert result.status == "accepted"
    assert store.count_events() == 1
    assert store.checkpoint("test-source") == "e-1"
    store.close()


@pytest.mark.asyncio
async def test_duplicate_is_idempotent():
    store = SQLiteEventStore()
    pipeline = IngestionPipeline(store)
    await pipeline.process_one(envelope())
    result = await pipeline.process_one(envelope())
    assert result.status == "duplicate"
    assert store.count_events() == 1
    assert pipeline.metrics["duplicates"] == 1
    store.close()


@pytest.mark.asyncio
async def test_invalid_payload_is_quarantined():
    store = SQLiteEventStore()
    pipeline = IngestionPipeline(store, max_attempts=2, base_retry_seconds=0, sleep=no_sleep)
    result = await pipeline.process_one(envelope(payload={"sport": "football"}))
    assert result.status == "quarantined"
    assert store.count_quarantine() == 1
    assert pipeline.metrics["retries"] == 1
    store.close()


async def no_sleep(_):
    return None


@pytest.mark.asyncio
async def test_concurrent_run_processes_all_records():
    store = SQLiteEventStore()
    pipeline = IngestionPipeline(store, workers=3, queue_size=2)
    results = await pipeline.run([envelope(f"e-{i}") for i in range(15)])
    assert len(results) == 15
    assert store.count_events() == 15
    store.close()


def test_invalid_worker_configuration_rejected():
    with pytest.raises(ValueError):
        IngestionPipeline(SQLiteEventStore(), workers=0)
