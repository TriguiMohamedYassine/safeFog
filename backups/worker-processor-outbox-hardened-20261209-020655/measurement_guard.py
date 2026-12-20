import os
import math

from datetime import datetime, timezone


class MeasurementGuard:

    def __init__(self, store):

        self.store = store

        self.max_age = float(
            os.getenv(
                "MAX_MEASUREMENT_AGE_SECONDS",
                "5"
            )
        )

        self.max_future_skew = float(
            os.getenv(
                "MAX_FUTURE_SKEW_SECONDS",
                "2"
            )
        )

        if (
            not math.isfinite(self.max_age)
            or not math.isfinite(self.max_future_skew)
            or self.max_age <= 0
            or self.max_future_skew < 0
        ):
            raise ValueError(
                "Invalid measurement timing configuration"
            )

        self.initialize_database()

    def initialize_database(self):

        with self.store.connection() as conn:

            conn.execute("""
                CREATE TABLE IF NOT EXISTS
                measurement_watermarks (
                    worker_id TEXT PRIMARY KEY,
                    last_timestamp TEXT NOT NULL
                )
            """)

            conn.execute("""
                CREATE TABLE IF NOT EXISTS
                quarantined_measurements (
                    message_id TEXT PRIMARY KEY,
                    worker_id TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    reason TEXT NOT NULL,
                    received_at TEXT NOT NULL
                )
            """)

    def evaluate(self, measurement):

        timestamp = measurement.timestamp

        if (
            timestamp.tzinfo is None
            or timestamp.utcoffset() is None
        ):
            return "MISSING_TIMEZONE"

        timestamp = timestamp.astimezone(
            timezone.utc
        )

        age = (
            datetime.now(timezone.utc)
            - timestamp
        ).total_seconds()

        if age > self.max_age:
            return "STALE_MEASUREMENT"

        if age < -self.max_future_skew:
            return "FUTURE_MEASUREMENT"

        with self.store.connection() as conn:

            row = conn.execute("""
                SELECT last_timestamp
                FROM measurement_watermarks
                WHERE worker_id = ?
            """, (
                measurement.worker_id,
            )).fetchone()

        if row is not None:

            previous = datetime.fromisoformat(
                row["last_timestamp"]
            )

            if timestamp <= previous:
                return "OUT_OF_ORDER"

        return None

    def quarantine(self, measurement, reason):

        with self.store.connection() as conn:

            conn.execute("""
                INSERT INTO quarantined_measurements (
                    message_id,
                    worker_id,
                    payload_json,
                    reason,
                    received_at
                )
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(message_id) DO NOTHING
            """, (
                str(measurement.message_id),
                measurement.worker_id,
                measurement.model_dump_json(),
                reason,
                datetime.now(
                    timezone.utc
                ).isoformat()
            ))

    def is_quarantined(self, message_id):

        with self.store.connection() as conn:

            row = conn.execute("""
                SELECT 1
                FROM quarantined_measurements
                WHERE message_id = ?
            """, (
                str(message_id),
            )).fetchone()

        return row is not None
