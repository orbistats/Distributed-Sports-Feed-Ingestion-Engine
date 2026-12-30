from __future__ import annotations
import argparse
import asyncio
from datetime import datetime, timezone, timedelta
from pathlib import Path
from .adapters import SyntheticFeedAdapter
from .pipeline import IngestionPipeline
from .store import SQLiteEventStore


def synthetic_records(count: int = 12) -> list[dict]:
    base = datetime.now(timezone.utc)
    sports = ["football", "cricket", "basketball", "tennis"]
    return [{"source_event_id": f"demo-{i:04d}", "sport": sports[i % len(sports)],
             "event_type": "score_update", "occurred_at": (base + timedelta(seconds=i)).isoformat(),
             "demo_note": "SYNTHETIC - not a real fixture or live feed"} for i in range(count)]


async def run_demo(db_path: str, count: int) -> dict:
    store = SQLiteEventStore(db_path)
    try:
        adapter = SyntheticFeedAdapter(synthetic_records(count))
        pipeline = IngestionPipeline(store, workers=4, max_attempts=3)
        records = [item async for item in adapter.stream()]
        results = await pipeline.run(records)
        return {"results": len(results), "metrics": pipeline.metrics,
                "stored_events": store.count_events(), "quarantined": store.count_quarantine()}
    finally:
        store.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the synthetic sports ingestion demo")
    parser.add_argument("--db", default="./data/ingestion.db")
    parser.add_argument("--count", type=int, default=12)
    args = parser.parse_args()
    print(asyncio.run(run_demo(args.db, args.count)))

if __name__ == "__main__":
    main()
