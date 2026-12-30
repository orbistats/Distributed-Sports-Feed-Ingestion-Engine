from __future__ import annotations
import sqlite3
from pathlib import Path
from threading import RLock
from .models import CanonicalEvent


class SQLiteEventStore:
    """Transactional local store. Production deployments should choose storage deliberately."""
    def __init__(self, path: str = ":memory:"):
        self.path = path
        if path != ":memory:":
            Path(path).parent.mkdir(parents=True, exist_ok=True)
        self._lock = RLock()
        self._db = sqlite3.connect(path, check_same_thread=False)
        self._db.execute("PRAGMA journal_mode=WAL")
        self._db.executescript("""
        CREATE TABLE IF NOT EXISTS events (
          event_id TEXT PRIMARY KEY, source TEXT NOT NULL, source_event_id TEXT NOT NULL,
          event_json TEXT NOT NULL, inserted_at TEXT DEFAULT CURRENT_TIMESTAMP
        );
        CREATE TABLE IF NOT EXISTS checkpoints (
          source TEXT PRIMARY KEY, last_event_id TEXT NOT NULL, updated_at TEXT DEFAULT CURRENT_TIMESTAMP
        );
        CREATE TABLE IF NOT EXISTS quarantine (
          id INTEGER PRIMARY KEY AUTOINCREMENT, source TEXT NOT NULL,
          source_event_id TEXT NOT NULL, payload_json TEXT NOT NULL,
          error TEXT NOT NULL, created_at TEXT DEFAULT CURRENT_TIMESTAMP
        );
        """)
        self._db.commit()

    def commit_event_and_checkpoint(self, event: CanonicalEvent) -> bool:
        """Atomic idempotent event insert + checkpoint advance; returns whether inserted."""
        with self._lock, self._db:
            cur = self._db.execute(
                "INSERT OR IGNORE INTO events(event_id,source,source_event_id,event_json) VALUES(?,?,?,?)",
                (event.event_id, event.source, event.source_event_id, event.to_json()),
            )
            self._db.execute(
                "INSERT INTO checkpoints(source,last_event_id,updated_at) VALUES(?,?,CURRENT_TIMESTAMP) "
                "ON CONFLICT(source) DO UPDATE SET last_event_id=excluded.last_event_id, updated_at=CURRENT_TIMESTAMP",
                (event.source, event.source_event_id),
            )
            return cur.rowcount == 1

    def quarantine(self, source: str, source_event_id: str, payload: dict, error: str) -> None:
        import json
        with self._lock, self._db:
            self._db.execute("INSERT INTO quarantine(source,source_event_id,payload_json,error) VALUES(?,?,?,?)",
                             (source, source_event_id, json.dumps(payload, default=str), error))

    def count_events(self) -> int:
        with self._lock:
            return int(self._db.execute("SELECT COUNT(*) FROM events").fetchone()[0])

    def count_quarantine(self) -> int:
        with self._lock:
            return int(self._db.execute("SELECT COUNT(*) FROM quarantine").fetchone()[0])

    def checkpoint(self, source: str) -> str | None:
        with self._lock:
            row = self._db.execute("SELECT last_event_id FROM checkpoints WHERE source=?", (source,)).fetchone()
            return row[0] if row else None

    def close(self) -> None:
        with self._lock:
            self._db.close()
