import json
import sqlite3
from uuid import uuid4

from .contracts import Event


class Store:
    def __init__(self, path):
        self.db = sqlite3.connect(path)
        self.db.executescript("""
            PRAGMA journal_mode=WAL;
            PRAGMA busy_timeout=3000;
            CREATE TABLE IF NOT EXISTS current (
                key TEXT PRIMARY KEY, payload TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS history (
                event_id TEXT PRIMARY KEY, key TEXT NOT NULL, payload TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS outbox (
                id INTEGER PRIMARY KEY, topic TEXT NOT NULL, payload TEXT NOT NULL
            );
        """)

    def apply(self, key, attributes, state, severity, now, evidence):
        row = self.db.execute("SELECT payload FROM current WHERE key=?", (key,)).fetchone()
        previous = Event.model_validate_json(row[0]) if row else None
        if previous is None and state in {"RESOLVED", "INSUFFICIENT_DATA"}:
            return None
        closed = previous is None or previous.status == "RESOLVED"
        if closed and state in {"RESOLVED", "INSUFFICIENT_DATA"}:
            return None
        rank = {"WARNING": 0, "HIGH": 1, "CRITICAL": 2}
        if state == "DETECTED" and not closed:
            state = "ESCALATED" if rank[severity] > rank[previous.severity] else "ONGOING"
        if previous and previous.status == state and previous.severity == severity:
            return None
        if state in {"RESOLVED", "INSUFFICIENT_DATA"} and previous:
            severity = previous.severity
        identity = "alert_id" if attributes["source"] == "collaborative" else "incident_id"
        event = Event(**attributes, **{identity: uuid4() if closed else getattr(previous, identity)},
                      event_id=uuid4(), detected_at=now if closed else previous.detected_at,
                      updated_at=now, severity=severity, status=state, simulated=True,
                      supporting_evidence=evidence)
        payload = event.model_dump_json()
        topic = (f"factory/alerts/collaborative/{event.zone_id}/{event.risk_type}"
                 if event.alert_id else f"factory/events/{event.source}/{event.entity_id}/{event.hazard_type}")
        with self.db:
            self.db.execute("INSERT OR REPLACE INTO current VALUES (?,?)", (key, payload))
            self.db.execute("INSERT INTO history VALUES (?,?,?)", (str(event.event_id), key, payload))
            self.db.execute("INSERT INTO outbox(topic,payload) VALUES (?,?)", (topic, payload))
        return event

    def current(self, open_only=False):
        rows = self.db.execute("SELECT payload FROM current").fetchall()
        events = [Event.model_validate_json(row[0]) for row in rows]
        return [event for event in events if event.status != "RESOLVED"] if open_only else events

    def pending(self, limit=24):
        return self.db.execute("SELECT id,topic,payload FROM outbox ORDER BY id LIMIT ?", (limit,)).fetchall()

    def ack(self, row_id):
        with self.db:
            self.db.execute("DELETE FROM outbox WHERE id=?", (row_id,))

    def close(self):
        self.db.close()


class Projection:
    def __init__(self, path):
        self.db = sqlite3.connect(path)
        self.db.executescript("""
            PRAGMA journal_mode=WAL;
            CREATE TABLE IF NOT EXISTS events (
                event_id TEXT PRIMARY KEY, updated TEXT NOT NULL, payload TEXT NOT NULL
            );
        """)

    def add(self, event):
        with self.db:
            cursor = self.db.execute("INSERT OR IGNORE INTO events VALUES (?,?,?)",
                                     (str(event.event_id), event.updated_at.isoformat(), event.model_dump_json()))
        return cursor.rowcount == 1

    def history(self, limit=300):
        return [json.loads(row[0]) for row in self.db.execute(
            "SELECT payload FROM events ORDER BY updated DESC LIMIT ?", (limit,))]

    def current(self):
        return [json.loads(row[0]) for row in self.db.execute("""
            WITH keyed AS (
                SELECT COALESCE(json_extract(payload,'$.alert_id'), json_extract(payload,'$.incident_id')) AS identity,
                       updated, payload FROM events
            ), ranked AS (
                SELECT payload, updated, row_number() OVER (PARTITION BY identity ORDER BY updated DESC) AS recent
                FROM keyed WHERE identity IS NOT NULL
            )
            SELECT payload FROM ranked WHERE recent = 1 AND json_extract(payload,'$.status') != 'RESOLVED'
            ORDER BY updated DESC LIMIT 300
        """)]

