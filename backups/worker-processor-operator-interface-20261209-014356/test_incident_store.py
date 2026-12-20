import json
import time
import unittest

from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
from uuid import uuid4

from incident_manager import (
    IncidentManager,
    IncidentPolicy
)

from incident_store import IncidentStore
from schemas import IncidentStatus


class TestIncidentStore(unittest.TestCase):

    def setUp(self):

        self.temp_dir = TemporaryDirectory()
        self.addCleanup(self.temp_dir.cleanup)

        self.db_path = str(
            Path(self.temp_dir.name)
            / "test_incidents.db"
        )

        self.store = IncidentStore(self.db_path)
        self.manager = self.new_manager()

        self.fall = {
            "fall": {
                "event_type": "fall_detected",
                "severity": "critical",
                "description": "Potential worker fall",
                "evidence": {
                    "acceleration_magnitude": 28.5
                }
            }
        }

        self.thermal = {
            "thermal": {
                "event_type": "thermal_hazard",
                "severity": "critical",
                "description": "High temperature",
                "evidence": {
                    "max_temperature": 75.0
                }
            }
        }

    def new_manager(self):

        return IncidentManager(
            source="fog1",
            policies={
                "fall": IncidentPolicy(
                    15, 60, 3,
                    manual_resolution=True
                ),
                "thermal": IncidentPolicy(
                    15, 60, 3
                )
            }
        )

    def measure(self, anomalies):

        return self.manager.process_measurement(
            entity_id="W001",
            entity_type="worker",
            zone="A1",
            anomalies=anomalies,
            message_id=uuid4(),
            simulated=True
        )

    def create_fall(self):

        event = self.measure(self.fall)[0]

        self.store.commit_cycle(
            self.manager,
            [
                (
                    event,
                    "factory/events/fog1/fall"
                )
            ]
        )

        return event

    def test_database_initialization(self):

        self.assertTrue(
            Path(self.db_path).exists()
        )

        self.assertEqual(
            self.store.statistics(),
            {
                "active_incidents": 0,
                "resolved_incidents": 0,
                "pending_events": 0,
                "published_events": 0
            }
        )

    def test_incident_persistence(self):

        event = self.create_fall()

        incident = self.store.get_incident(
            event.incident_id
        )

        self.assertIsNotNone(incident)

        self.assertEqual(
            incident["active"], 1
        )

        self.assertEqual(
            incident["status"], "DETECTED"
        )

    def test_event_outbox_persistence(self):

        event = self.create_fall()

        pending = self.store.pending_events()

        self.assertEqual(len(pending), 1)

        self.assertEqual(
            pending[0]["event_id"],
            str(event.event_id)
        )

        payload = json.loads(
            pending[0]["payload_json"]
        )

        self.assertEqual(
            payload["status"],
            "DETECTED"
        )

    def test_restore_active_incident(self):

        event = self.create_fall()

        restarted_store = IncidentStore(
            self.db_path
        )

        restarted_manager = self.new_manager()

        restored = (
            restarted_store.restore_active_incidents(
                restarted_manager
            )
        )

        self.assertEqual(restored, 1)

        incident = next(
            iter(
                restarted_manager.active_incidents.values()
            )
        )

        self.assertEqual(
            incident.incident_id,
            event.incident_id
        )

        self.assertEqual(
            incident.started_at,
            event.incident_started_at
        )

    def test_restore_invalidates_recovery(self):

        self.create_fall()

        incident = next(
            iter(
                self.manager.active_incidents.values()
            )
        )

        incident.normal_count = 10

        incident.evidence[
            "recovery_candidate"
        ] = True

        self.store.commit_cycle(self.manager)

        restarted_manager = self.new_manager()

        self.store.restore_active_incidents(
            restarted_manager
        )

        restored = next(
            iter(
                restarted_manager.active_incidents.values()
            )
        )

        self.assertEqual(
            restored.normal_count, 0
        )

        self.assertFalse(
            restored.evidence[
                "recovery_candidate"
            ]
        )

        self.assertEqual(
            restored.last_sample_monotonic,
            float("-inf")
        )

    def test_escalation_preserved_after_restart(self):

        self.create_fall()

        incident = next(
            iter(
                self.manager.active_incidents.values()
            )
        )

        incident.started_monotonic = (
            time.monotonic() - 61
        )

        event = self.manager.tick()[0]

        self.assertEqual(
            event.status,
            IncidentStatus.ESCALATED
        )

        self.store.commit_cycle(
            self.manager,
            [
                (
                    event,
                    "factory/events/fog1/fall"
                )
            ]
        )

        restarted_manager = self.new_manager()

        self.store.restore_active_incidents(
            restarted_manager
        )

        restored = next(
            iter(
                restarted_manager.active_incidents.values()
            )
        )

        self.assertTrue(restored.escalated)

        self.assertEqual(
            restarted_manager.tick(),
            []
        )

    def test_duplicate_event_not_inserted(self):

        event = self.create_fall()

        self.store.commit_cycle(
            self.manager,
            [
                (
                    event,
                    "factory/events/fog1/fall"
                )
            ]
        )

        self.assertEqual(
            len(self.store.pending_events()),
            1
        )

    def test_failed_publication_remains_pending(self):

        event = self.create_fall()

        self.store.record_attempt(
            event.event_id
        )

        self.store.record_failure(
            event.event_id,
            "Broker unavailable"
        )

        pending = self.store.pending_events()

        self.assertEqual(len(pending), 1)

        self.assertEqual(
            pending[0]["attempts"], 1
        )

        self.assertEqual(
            pending[0]["last_error"],
            "Broker unavailable"
        )

    def test_mark_event_published(self):

        event = self.create_fall()

        self.store.record_attempt(
            event.event_id
        )

        self.assertTrue(
            self.store.mark_published(
                event.event_id
            )
        )

        self.assertEqual(
            self.store.pending_events(),
            []
        )

        self.assertEqual(
            self.store.statistics()[
                "published_events"
            ],
            1
        )

    def test_pending_events_survive_restart(self):

        event = self.create_fall()

        self.store.record_attempt(
            event.event_id
        )

        restarted_store = IncidentStore(
            self.db_path
        )

        pending = restarted_store.pending_events()

        self.assertEqual(len(pending), 1)

        self.assertEqual(
            pending[0]["event_id"],
            str(event.event_id)
        )

        self.assertEqual(
            pending[0]["attempts"], 1
        )

    def test_resolved_incident_not_restored(self):

        initial = self.measure(self.thermal)[0]

        self.store.commit_cycle(
            self.manager,
            [
                (
                    initial,
                    "factory/events/fog1/thermal"
                )
            ]
        )

        self.measure({})
        self.measure({})

        resolved = self.measure({})[0]

        self.assertEqual(
            resolved.status,
            IncidentStatus.RESOLVED
        )

        self.store.commit_cycle(
            self.manager,
            [
                (
                    resolved,
                    "factory/events/fog1/thermal"
                )
            ]
        )

        restarted_manager = self.new_manager()

        restored_count = (
            self.store.restore_active_incidents(
                restarted_manager
            )
        )

        self.assertEqual(restored_count, 0)

        row = self.store.get_incident(
            initial.incident_id
        )

        self.assertEqual(row["active"], 0)

        self.assertEqual(
            row["status"], "RESOLVED"
        )

        self.assertIsNotNone(
            row["resolved_at"]
        )

        self.assertEqual(
            self.store.statistics()[
                "pending_events"
            ],
            2
        )

    def test_atomic_transaction_rollback(self):

        event = self.measure(self.fall)[0]

        with patch.object(
            self.store,
            "_enqueue_event",
            side_effect=RuntimeError(
                "Simulated database failure"
            )
        ):

            with self.assertRaises(RuntimeError):

                self.store.commit_cycle(
                    self.manager,
                    [
                        (
                            event,
                            "factory/events/fog1/fall"
                        )
                    ]
                )

        self.assertIsNone(
            self.store.get_incident(
                event.incident_id
            )
        )

        self.assertEqual(
            self.store.pending_events(),
            []
        )


if __name__ == "__main__":
    unittest.main()
