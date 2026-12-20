import os
import json

from datetime import datetime, timezone


def utc_now():

    return datetime.now(
        timezone.utc
    ).isoformat()


class OperatorAudit:

    def __init__(self, store):

        self.store = store

        self.default_limit = int(
            os.getenv(
                "OPERATOR_AUDIT_LIMIT",
                "100"
            )
        )

        if not 1 <= self.default_limit <= 1000:

            raise ValueError(
                "Invalid operator audit limit"
            )

        self.initialize_database()

    def initialize_database(self):

        with self.store.connection() as conn:

            conn.execute("""
                CREATE TABLE IF NOT EXISTS
                operator_audit (
                    audit_id INTEGER PRIMARY KEY
                        AUTOINCREMENT,

                    request_id TEXT NOT NULL UNIQUE,
                    operator_id TEXT NOT NULL,
                    command TEXT NOT NULL,
                    incident_id TEXT,
                    requested_at TEXT NOT NULL,
                    completed_at TEXT,

                    outcome TEXT NOT NULL CHECK (
                        outcome IN (
                            'PENDING',
                            'SUCCESS',
                            'REJECTED',
                            'ERROR'
                        )
                    ),

                    details_json TEXT NOT NULL
                )
            """)

            conn.execute("""
                CREATE INDEX IF NOT EXISTS
                idx_operator_audit_incident
                ON operator_audit(incident_id)
            """)

    def begin(
        self,
        request_id,
        operator_id,
        command,
        incident_id=None,
        details=None
    ):

        with self.store.connection() as conn:

            cursor = conn.execute("""
                INSERT INTO operator_audit (
                    request_id,
                    operator_id,
                    command,
                    incident_id,
                    requested_at,
                    outcome,
                    details_json
                )
                VALUES (?, ?, ?, ?, ?, 'PENDING', ?)

                ON CONFLICT(request_id)
                DO NOTHING
            """, (
                str(request_id),
                operator_id,
                command,
                (
                    str(incident_id)
                    if incident_id is not None
                    else None
                ),
                utc_now(),
                json.dumps(
                    details or {},
                    allow_nan=False
                )
            ))

            return cursor.rowcount == 1

    def finish(
        self,
        request_id,
        outcome,
        details
    ):

        if outcome not in (
            "SUCCESS",
            "REJECTED",
            "ERROR"
        ):

            raise ValueError(
                "Invalid audit outcome"
            )

        with self.store.connection() as conn:

            cursor = conn.execute("""
                UPDATE operator_audit

                SET outcome = ?,
                    completed_at = ?,
                    details_json = ?

                WHERE request_id = ?
                  AND outcome = 'PENDING'
            """, (
                outcome,
                utc_now(),
                json.dumps(
                    details,
                    allow_nan=False
                ),
                str(request_id)
            ))

            if cursor.rowcount != 1:

                raise RuntimeError(
                    "Unable to finalize audit record"
                )

    def get(self, request_id):

        with self.store.connection() as conn:

            row = conn.execute("""
                SELECT *
                FROM operator_audit
                WHERE request_id = ?
            """, (
                str(request_id),
            )).fetchone()

        return dict(row) if row else None

    def history(self, limit=None):

        if limit is None:

            limit = self.default_limit

        if (
            type(limit) is not int
            or not 1 <= limit <= 1000
        ):

            raise ValueError(
                "Audit limit must be between 1 and 1000"
            )

        with self.store.connection() as conn:

            rows = conn.execute("""
                SELECT *
                FROM operator_audit

                ORDER BY audit_id DESC
                LIMIT ?
            """, (
                limit,
            )).fetchall()

        return [
            dict(row)
            for row in rows
        ]
