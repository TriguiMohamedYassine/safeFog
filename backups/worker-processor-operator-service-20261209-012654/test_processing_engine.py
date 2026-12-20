import json
import time
import unittest

from pathlib import Path
from uuid import uuid4
from tempfile import TemporaryDirectory
from datetime import datetime, timezone
from unittest.mock import patch

from pydantic import ValidationError

from incident_store import IncidentStore
from processing_engine import ProcessingEngine
from schemas import IncidentStatus


class TestProcessingEngine(unittest.TestCase):

    def setUp(self):

        self.temp_dir = TemporaryDirectory()

        self.addCleanup(
            self.temp_dir.cleanup
        )

        self.db_path = str(
            Path(self.temp_dir.name)
            / "test.db"
        )

        self.store = IncidentStore(
            self.db_path
        )

        self.engine = ProcessingEngine(
            self.store
        )

    def measurement(
        self,
        fall=False,
        thermal=False,
        proximity=False,
        worker_id="W001"
    ):

        return {
            "schema_version": "1.0",
            "message_id": str(uuid4()),
            "timestamp": datetime.now(
                timezone.utc
            ).isoformat(),
            "source": (
                f"worker-badge-{worker_id}"
            ),
            "worker_id": worker_id,
            "zone": "A1",
            "simulated": True,
            "sensors": {
                "accelerometer": {
                    "x": 18.0 if fall else 0.0,
                    "y": 12.0 if fall else 0.0,
                    "z": 20.0 if fall else 9.81
                },
                "gyroscope": {
                    "x": 4.0 if fall else 0.0,
                    "y": 4.0 if fall else 0.0,
                    "z": 4.0 if fall else 0.0
                },
                "thermal": {
                    "max_temperature": (
                        75.0 if thermal else 36.5
                    ),
                    "avg_temperature": 32.4
                },
                "proximity": {
                    "distance_mm": (
                        100 if proximity else 850
                    )
                },
                "rfid": {
                    "tag_id": (
                        f"RFID-{worker_id}"
                    )
                }
            }
        }

    def process(self, **kwargs):

        return self.engine.process_payload(
            json.dumps(
                self.measurement(**kwargs)
            )
        )

    def restart(self):

        self.store = IncidentStore(
            self.db_path
        )

        self.engine = ProcessingEngine(
            self.store
        )

    def active_incident(self):

        return next(
            iter(
                self.engine.manager
                .active_incidents.values()
            )
        )

    def test_initialization(self):

        self.assertFalse(
            self.engine.failed
        )

        self.assertEqual(
            self.engine.source,
            "fog1"
        )

        self.assertEqual(
            len(
                self.engine.manager
                .active_incidents
            ),
            0
        )

    def test_normal_measurement(self):

        measurement = self.measurement()

        events = self.engine.process_payload(
            json.dumps(measurement)
        )

        self.assertEqual(events, [])

        self.assertTrue(
            self.store.is_processed(
                measurement["message_id"]
            )
        )

        self.assertEqual(
            self.store.pending_events(),
            []
        )

    def test_fall_detection(self):

        events = self.process(fall=True)

        self.assertEqual(len(events), 1)

        event = events[0]

        self.assertEqual(
            event.event_type,
            "fall_detected"
        )

        self.assertEqual(
            event.status,
            IncidentStatus.DETECTED
        )

        self.assertIn(
            "post_fall_state",
            event.evidence
        )

        self.assertEqual(
            len(self.store.pending_events()),
            1
        )

    def test_thermal_detection(self):

        events = self.process(
            thermal=True
        )

        self.assertEqual(len(events), 1)

        self.assertEqual(
            events[0].event_type,
            "thermal_hazard"
        )

        self.assertEqual(
            self.store.pending_events()[0]["topic"],
            "factory/events/fog1/thermal"
        )

    def test_proximity_detection(self):

        events = self.process(
            proximity=True
        )

        self.assertEqual(len(events), 1)

        self.assertEqual(
            events[0].event_type,
            "proximity_hazard"
        )

    def test_multiple_hazards(self):

        events = self.process(
            fall=True,
            thermal=True,
            proximity=True
        )

        self.assertEqual(len(events), 3)

        self.assertEqual(
            self.store.statistics()[
                "active_incidents"
            ],
            3
        )

        self.assertEqual(
            len(self.store.pending_events()),
            3
        )

    def test_duplicate_measurement(self):

        payload = json.dumps(
            self.measurement(fall=True)
        )

        first = (
            self.engine.process_payload(
                payload
            )
        )

        second = (
            self.engine.process_payload(
                payload
            )
        )

        self.assertEqual(len(first), 1)

        self.assertEqual(second, [])

        self.assertEqual(
            len(self.store.pending_events()),
            1
        )

    def test_deduplication_after_restart(self):

        payload = json.dumps(
            self.measurement(fall=True)
        )

        event = (
            self.engine.process_payload(
                payload
            )[0]
        )

        self.restart()

        events = (
            self.engine.process_payload(
                payload
            )
        )

        self.assertEqual(events, [])

        self.assertEqual(
            self.store.pending_events()[0][
                "event_id"
            ],
            str(event.event_id)
        )

    def test_restore_active_incident(self):

        event = self.process(
            fall=True
        )[0]

        self.restart()

        restored = self.active_incident()

        self.assertEqual(
            restored.incident_id,
            event.incident_id
        )

        self.assertEqual(
            restored.started_at,
            event.incident_started_at
        )

    def test_restore_post_fall_monitoring(self):

        self.process(fall=True)

        self.restart()

        self.assertTrue(
            self.engine.post_fall.is_monitoring(
                "W001",
                "A1"
            )
        )

        self.assertFalse(
            self.active_incident().evidence[
                "recovery_candidate"
            ]
        )

    def test_invalid_payload(self):

        with self.assertRaises(
            ValidationError
        ):

            self.engine.process_payload(
                "{invalid-json"
            )

        self.assertFalse(
            self.engine.failed
        )

        self.assertEqual(
            self.store.pending_events(),
            []
        )

        # A malformed measurement must not
        # prevent subsequent valid processing.
        events = self.process(fall=True)

        self.assertEqual(len(events), 1)

    def test_periodic_update(self):

        initial = self.process(
            fall=True
        )[0]

        incident = self.active_incident()

        policy = (
            self.engine.manager.policies[
                "fall"
            ]
        )

        incident.last_update_monotonic = (
            time.monotonic()
            - policy.update_interval
            - 1
        )

        events = self.engine.tick()

        self.assertEqual(len(events), 1)

        self.assertEqual(
            events[0].status,
            IncidentStatus.ONGOING
        )

        self.assertEqual(
            events[0].incident_id,
            initial.incident_id
        )

        self.assertNotEqual(
            events[0].event_id,
            initial.event_id
        )

        self.assertEqual(
            len(self.store.pending_events()),
            2
        )

    def test_escalation(self):

        self.process(fall=True)

        incident = self.active_incident()

        policy = (
            self.engine.manager.policies[
                "fall"
            ]
        )

        incident.started_monotonic = (
            time.monotonic()
            - policy.escalation_seconds
            - 1
        )

        events = self.engine.tick()

        self.assertEqual(len(events), 1)

        self.assertEqual(
            events[0].status,
            IncidentStatus.ESCALATED
        )

        self.assertTrue(
            events[0].escalated
        )

        self.assertEqual(
            len(self.store.pending_events()),
            2
        )

    def test_acknowledgement_persistence(self):

        event = self.process(
            fall=True
        )[0]

        result = self.engine.acknowledge(
            event.incident_id
        )

        self.assertTrue(result)

        self.restart()

        self.assertTrue(
            self.active_incident()
            .acknowledged
        )

    def test_unsafe_recovery_rejected(self):

        event = self.process(
            fall=True
        )[0]

        result = (
            self.engine.confirm_recovery(
                event.incident_id
            )
        )

        self.assertIsNone(result)

        self.assertEqual(
            self.store.statistics()[
                "active_incidents"
            ],
            1
        )

    def test_atomic_rollback_and_fail_stop(self):

        measurement = self.measurement(
            fall=True
        )

        payload = json.dumps(
            measurement
        )

        with patch.object(
            self.store,
            "_enqueue_event",
            side_effect=RuntimeError(
                "Simulated database failure"
            )
        ):

            with self.assertRaises(
                RuntimeError
            ):

                self.engine.process_payload(
                    payload
                )

        self.assertTrue(
            self.engine.failed
        )

        self.assertFalse(
            self.store.is_processed(
                measurement["message_id"]
            )
        )

        self.assertEqual(
            self.store.statistics()[
                "active_incidents"
            ],
            0
        )

        self.assertEqual(
            self.store.pending_events(),
            []
        )

        with self.assertRaises(
            RuntimeError
        ):

            self.engine.process_payload(
                payload
            )

        # Restart and retry the same measurement.
        self.restart()

        events = (
            self.engine.process_payload(
                payload
            )
        )

        self.assertEqual(len(events), 1)

        self.assertTrue(
            self.store.is_processed(
                measurement["message_id"]
            )
        )

        self.assertEqual(
            len(self.store.pending_events()),
            1
        )


if __name__ == "__main__":
    unittest.main()
