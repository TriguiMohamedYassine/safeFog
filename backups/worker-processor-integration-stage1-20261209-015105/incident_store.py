import os
import json
import time
import sqlite3

from pathlib import Path
from contextlib import contextmanager
from dataclasses import asdict
from datetime import datetime, timezone
from uuid import UUID

from incident_manager import Incident
from schemas import IncidentStatus, Severity


def utc_now():
    return datetime.now(timezone.utc)


class IncidentStore:

    def __init__(self, db_path=None):

        self.db_path = str(
            db_path or os.getenv(
                "INCIDENT_DB_PATH",
                "/app/data/incidents.db"
            )
        )

        self.busy_timeout = int(
            os.getenv(
                "SQLITE_BUSY_TIMEOUT_MS",
                "5000"
            )
        )

        if self.busy_timeout < 0:
            raise ValueError("Invalid SQLite timeout")

        Path(self.db_path).parent.mkdir(
            parents=True,
            exist_ok=True
        )

        self.initialize_database()

    @contextmanager
    def connection(self):

        conn = sqlite3.connect(
            self.db_path,
            timeout=self.busy_timeout / 1000
        )

        try:

            conn.row_factory = sqlite3.Row

            conn.execute(
                "PRAGMA foreign_keys = ON"
            )

            conn.execute(
                f"PRAGMA busy_timeout = {self.busy_timeout}"
            )

            conn.execute(
                "PRAGMA synchronous = FULL"
            )

            yield conn

            conn.commit()

        except Exception:

            conn.rollback()
            raise

        finally:

            conn.close()

    def initialize_database(self):

        with self.connection() as conn:

            conn.execute(
                "PRAGMA journal_mode = WAL"
            )

            conn.executescript("""
                CREATE TABLE IF NOT EXISTS incidents (

                    incident_id TEXT PRIMARY KEY,

                    entity_id TEXT NOT NULL,
                    entity_type TEXT NOT NULL,
                    zone TEXT NOT NULL,

                    anomaly_type TEXT NOT NULL,
                    event_type TEXT NOT NULL,

                    status TEXT NOT NULL CHECK (
                        status IN (
                            'DETECTED',
                            'ONGOING',
                            'ESCALATED',
                            'RESOLVED'
                        )
                    ),

                    active INTEGER NOT NULL
                        CHECK (active IN (0, 1)),

                    started_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    resolved_at TEXT,

                    snapshot_json TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS event_outbox (

                    event_id TEXT PRIMARY KEY,

                    incident_id TEXT NOT NULL,

                    topic TEXT NOT NULL,
                    payload_json TEXT NOT NULL,

                    event_status TEXT NOT NULL,

                    delivery_status TEXT NOT NULL
                        DEFAULT 'PENDING'
                        CHECK (
                            delivery_status IN (
                                'PENDING',
                                'PUBLISHED'
                            )
                        ),

                    created_at TEXT NOT NULL,
                    published_at TEXT,

                    attempts INTEGER NOT NULL
                        DEFAULT 0,

                    last_error TEXT,

                    FOREIGN KEY (incident_id)
                        REFERENCES incidents(incident_id)
                );

                CREATE TABLE IF NOT EXISTS processed_measurements (
                    message_id TEXT PRIMARY KEY,
                    processed_at TEXT NOT NULL
                );

                CREATE INDEX IF NOT EXISTS
                    idx_incidents_active
                    ON incidents(active);

                CREATE UNIQUE INDEX IF NOT EXISTS
                    idx_unique_active_incident
                    ON incidents(
                        entity_type,
                        entity_id,
                        zone,
                        anomaly_type
                    )
                    WHERE active = 1;

                CREATE INDEX IF NOT EXISTS
                    idx_outbox_pending
                    ON event_outbox(
                        delivery_status,
                        created_at
                    );
            """)

    def serialize_incident(self, incident):

        now_mono = time.monotonic()

        snapshot = asdict(incident)

        snapshot["incident_id"] = str(
            incident.incident_id
        )

        snapshot["severity"] = (
            incident.severity.value
        )

        snapshot["started_at"] = (
            incident.started_at.isoformat()
        )

        snapshot["last_sample_at"] = (
            incident.last_sample_at.isoformat()
            if incident.last_sample_at
            else None
        )

        snapshot["trigger_message_ids"] = [
            str(message_id)
            for message_id
            in incident.trigger_message_ids
        ]

        snapshot["saved_at"] = (
            utc_now().isoformat()
        )

        snapshot["elapsed_seconds"] = max(
            0.0,
            now_mono - incident.started_monotonic
        )

        snapshot["seconds_since_update"] = max(
            0.0,
            now_mono - incident.last_update_monotonic
        )

        # Monotonic timestamps cannot be reused
        # reliably after a system reboot.

        snapshot.pop("started_monotonic", None)
        snapshot.pop("last_update_monotonic", None)
        snapshot.pop("last_sample_monotonic", None)

        return json.dumps(
            snapshot,
            allow_nan=False
        )

    def deserialize_incident(self, payload):

        data = json.loads(payload)

        now_mono = time.monotonic()
        now_utc = utc_now()

        saved_at = datetime.fromisoformat(
            data.pop("saved_at")
        )

        downtime = max(
            0.0,
            (now_utc - saved_at).total_seconds()
        )

        elapsed = data.pop(
            "elapsed_seconds"
        ) + downtime

        since_update = data.pop(
            "seconds_since_update"
        ) + downtime

        data["incident_id"] = UUID(
            data["incident_id"]
        )

        data["severity"] = Severity(
            data["severity"]
        )

        data["started_at"] = datetime.fromisoformat(
            data["started_at"]
        )

        data["last_sample_at"] = (
            datetime.fromisoformat(
                data["last_sample_at"]
            )
            if data["last_sample_at"]
            else None
        )

        data["trigger_message_ids"] = [
            UUID(message_id)
            for message_id
            in data["trigger_message_ids"]
        ]

        data["started_monotonic"] = (
            now_mono - elapsed
        )

        data["last_update_monotonic"] = (
            now_mono - since_update
        )

        # Never reuse pre-restart recovery evidence.

        data["normal_count"] = 0

        data["last_sample_monotonic"] = (
            float("-inf")
        )

        if data["anomaly_type"] == "fall":

            data["evidence"].update({

                "recovery_candidate": False,

                "post_fall_state": "MONITORING",

                "immobility_seconds": 0.0,

                "upright_seconds": 0.0,

                "monitoring_restarted": True
            })

        return Incident(**data)

    def _save_incident(
        self,
        conn,
        incident,
        status
    ):

        conn.execute("""
            INSERT INTO incidents (

                incident_id,
                entity_id,
                entity_type,
                zone,
                anomaly_type,
                event_type,
                status,
                active,
                started_at,
                updated_at,
                resolved_at,
                snapshot_json

            ) VALUES (
                ?, ?, ?, ?, ?, ?,
                ?, 1, ?, ?, NULL, ?
            )

            ON CONFLICT(incident_id)
            DO UPDATE SET

                status = excluded.status,
                active = 1,
                updated_at = excluded.updated_at,
                resolved_at = NULL,
                snapshot_json = excluded.snapshot_json

        """, (

            str(incident.incident_id),

            incident.entity_id,
            incident.entity_type,
            incident.zone,

            incident.anomaly_type,
            incident.event_type,

            status,

            incident.started_at.isoformat(),

            utc_now().isoformat(),

            self.serialize_incident(incident)
        ))

    def _enqueue_event(
        self,
        conn,
        event,
        topic
    ):

        payload = event.model_dump_json()

        conn.execute("""
            INSERT INTO event_outbox (

                event_id,
                incident_id,
                topic,
                payload_json,
                event_status,
                delivery_status,
                created_at

            ) VALUES (
                ?, ?, ?, ?, ?, 'PENDING', ?
            )

            ON CONFLICT(event_id)
            DO NOTHING

        """, (

            str(event.event_id),

            str(event.incident_id),

            topic,

            payload,

            event.status.value,

            event.timestamp.isoformat()
        ))

        # Reject accidental reuse of an event ID
        # with different content.

        existing = conn.execute("""
            SELECT topic, payload_json
            FROM event_outbox
            WHERE event_id = ?
        """, (
            str(event.event_id),
        )).fetchone()

        if (
            existing["topic"] != topic
            or existing["payload_json"] != payload
        ):
            raise ValueError(
                "Conflicting event identifier"
            )

    def commit_cycle(
        self,
        manager,
        publications=(),
        message_id=None, measurement=None):

        publications = list(publications)

        latest_status = {

            str(event.incident_id): event.status.value

            for event, topic in publications
        }

        with self.connection() as conn:

            conn.execute("BEGIN IMMEDIATE")
            if measurement is not None:

                conn.execute("""
                    CREATE TABLE IF NOT EXISTS
                    measurement_watermarks (
                        worker_id TEXT PRIMARY KEY,
                        last_timestamp TEXT NOT NULL
                    )
                """)

                conn.execute("""
                    INSERT INTO measurement_watermarks (
                        worker_id,
                        last_timestamp
                    )
                    VALUES (?, ?)
                    ON CONFLICT(worker_id) DO UPDATE SET
                        last_timestamp = excluded.last_timestamp
                    WHERE excluded.last_timestamp >
                          measurement_watermarks.last_timestamp
                """, (
                    measurement.worker_id,
                    measurement.timestamp.astimezone(
                        timezone.utc
                    ).isoformat()
                ))

            if message_id is not None:
                conn.execute("""
                    INSERT INTO processed_measurements (
                        message_id,
                        processed_at
                    ) VALUES (?, ?)
                """, (
                    str(message_id),
                    utc_now().isoformat()
                ))

            # Close resolved incidents first.
            # This also allows a new incident with
            # the same worker/anomaly key.

            for event, topic in publications:

                if event.status != IncidentStatus.RESOLVED:
                    continue

                result = conn.execute("""
                    UPDATE incidents
                    SET
                        active = 0,
                        status = 'RESOLVED',
                        updated_at = ?,
                        resolved_at = ?
                    WHERE incident_id = ?
                """, (

                    utc_now().isoformat(),

                    event.timestamp.isoformat(),

                    str(event.incident_id)
                ))

                if result.rowcount != 1:

                    raise ValueError(
                        "Cannot resolve an unknown incident"
                    )

            # Persist all current active incidents.

            for incident in manager.active_incidents.values():

                incident_id = str(
                    incident.incident_id
                )

                previous = conn.execute("""
                    SELECT status, active
                    FROM incidents
                    WHERE incident_id = ?
                """, (
                    incident_id,
                )).fetchone()

                if previous and not previous["active"]:

                    raise ValueError(
                        "Cannot reopen a resolved incident ID"
                    )

                status = latest_status.get(
                    incident_id
                )

                if status is None:

                    status = (
                        previous["status"]
                        if previous
                        else "DETECTED"
                    )

                if status == "RESOLVED":

                    raise ValueError(
                        "Resolved incident remains active"
                    )

                self._save_incident(
                    conn,
                    incident,
                    status
                )

            # Store generated safety events in the
            # same transaction as incident changes.

            for event, topic in publications:

                self._enqueue_event(
                    conn,
                    event,
                    topic
                )

    def restore_active_incidents(self, manager):

        with self.connection() as conn:

            rows = conn.execute("""
                SELECT snapshot_json
                FROM incidents
                WHERE active = 1
                ORDER BY started_at
            """).fetchall()

        restored = {}

        for row in rows:

            incident = self.deserialize_incident(
                row["snapshot_json"]
            )

            if incident.anomaly_type not in manager.policies:

                raise ValueError(
                    "Missing policy for restored incident"
                )

            key = (

                incident.entity_type,
                incident.entity_id,
                incident.zone,
                incident.anomaly_type
            )

            restored[key] = incident

        manager.active_incidents = restored

        return len(restored)

    def is_processed(self, message_id):

        with self.connection() as conn:

            row = conn.execute("""
                SELECT 1
                FROM processed_measurements
                WHERE message_id = ?
            """, (
                str(message_id),
            )).fetchone()

        return row is not None

    def pending_events(self, limit=None):

        if limit is None:

            limit = int(
                os.getenv(
                    "OUTBOX_BATCH_SIZE",
                    "50"
                )
            )

        if limit < 1:

            raise ValueError(
                "Invalid outbox batch size"
            )

        with self.connection() as conn:

            rows = conn.execute("""
                SELECT *
                FROM event_outbox
                WHERE delivery_status = 'PENDING'
                ORDER BY rowid
                LIMIT ?
            """, (
                limit,
            )).fetchall()

        return [dict(row) for row in rows]

    def record_attempt(self, event_id):

        with self.connection() as conn:

            result = conn.execute("""
                UPDATE event_outbox
                SET attempts = attempts + 1
                WHERE event_id = ?
                  AND delivery_status = 'PENDING'
            """, (
                str(event_id),
            ))

            return result.rowcount == 1

    def record_failure(
        self,
        event_id,
        error
    ):

        with self.connection() as conn:

            result = conn.execute("""
                UPDATE event_outbox
                SET last_error = ?
                WHERE event_id = ?
                  AND delivery_status = 'PENDING'
            """, (

                str(error)[:1000],

                str(event_id)
            ))

            return result.rowcount == 1

    def mark_published(self, event_id):

        with self.connection() as conn:

            result = conn.execute("""
                UPDATE event_outbox
                SET
                    delivery_status = 'PUBLISHED',
                    published_at = ?,
                    last_error = NULL
                WHERE event_id = ?
                  AND delivery_status = 'PENDING'
            """, (

                utc_now().isoformat(),

                str(event_id)
            ))

            return result.rowcount == 1

    def get_incident(self, incident_id):

        with self.connection() as conn:

            row = conn.execute("""
                SELECT *
                FROM incidents
                WHERE incident_id = ?
            """, (
                str(incident_id),
            )).fetchone()

        return dict(row) if row else None

    def statistics(self):

        with self.connection() as conn:

            active = conn.execute("""
                SELECT COUNT(*)
                FROM incidents
                WHERE active = 1
            """).fetchone()[0]

            resolved = conn.execute("""
                SELECT COUNT(*)
                FROM incidents
                WHERE active = 0
            """).fetchone()[0]

            pending = conn.execute("""
                SELECT COUNT(*)
                FROM event_outbox
                WHERE delivery_status = 'PENDING'
            """).fetchone()[0]

            published = conn.execute("""
                SELECT COUNT(*)
                FROM event_outbox
                WHERE delivery_status = 'PUBLISHED'
            """).fetchone()[0]

        return {

            "active_incidents": active,

            "resolved_incidents": resolved,

            "pending_events": pending,

            "published_events": published
        }
