import json
import unittest

from pathlib import Path
from uuid import uuid4
from tempfile import TemporaryDirectory
from datetime import datetime, timezone
from unittest.mock import Mock, patch

from pydantic import ValidationError

from incident_store import IncidentStore
from processing_engine import ProcessingEngine

from operator_service import (
    OperatorService,
    OperatorRequest
)


class TestOperatorService(unittest.TestCase):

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

        self.outbox = Mock()

        self.service = OperatorService(
            self.engine,
            self.store,
            self.outbox
        )

    def measurement(self, fall=False):

        return {
            "schema_version": "1.0",
            "message_id": str(uuid4()),

            "timestamp": datetime.now(
                timezone.utc
            ).isoformat(),

            "source": "worker-badge-W001",
            "worker_id": "W001",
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
                    "max_temperature": 36.5,
                    "avg_temperature": 32.4
                },

                "proximity": {
                    "distance_mm": 850
                },

                "rfid": {
                    "tag_id": "RFID-W001"
                }
            }
        }

    def process(self, fall=False):

        return self.engine.process_payload(
            json.dumps(
                self.measurement(fall)
            )
        )

    def create_fall(self):

        return self.process(
            fall=True
        )[0]

    def request(
        self,
        command,
        incident_id=None,
        **kwargs
    ):

        return OperatorRequest(
            request_id=uuid4(),
            operator_id="test-operator",
            command=command,
            incident_id=incident_id,
            **kwargs
        )

    def execute(
        self,
        command,
        incident_id=None,
        **kwargs
    ):

        return self.service.execute(
            self.request(
                command,
                incident_id,
                **kwargs
            )
        )

    def restart(self):

        self.store = IncidentStore(
            self.db_path
        )

        self.engine = ProcessingEngine(
            self.store
        )

        self.service = OperatorService(
            self.engine,
            self.store,
            self.outbox
        )

    def test_initialization(self):

        self.assertEqual(
            self.service.audit.history(),
            []
        )

    def test_empty_incident_list(self):

        response = self.execute("list")

        self.assertTrue(response["ok"])

        self.assertEqual(
            response["result"]["incidents"],
            []
        )

    def test_active_incident_list(self):

        event = self.create_fall()

        response = self.execute("list")

        incidents = (
            response["result"]["incidents"]
        )

        self.assertEqual(
            len(incidents),
            1
        )

        self.assertEqual(
            incidents[0]["incident_id"],
            str(event.incident_id)
        )

    def test_inspect_incident(self):

        event = self.create_fall()

        response = self.execute(
            "inspect",
            event.incident_id
        )

        self.assertTrue(response["ok"])

        self.assertTrue(
            response["result"]["active"]
        )

    def test_unknown_incident(self):

        response = self.execute(
            "inspect",
            uuid4()
        )

        self.assertFalse(response["ok"])

        self.assertEqual(
            response["error"],
            "Incident not found"
        )

    def test_acknowledge_incident(self):

        event = self.create_fall()

        response = self.execute(
            "acknowledge",
            event.incident_id
        )

        self.assertTrue(response["ok"])

        incident = self.service.find_active(
            event.incident_id
        )

        self.assertTrue(
            incident.acknowledged
        )

        self.assertEqual(
            self.store.statistics()[
                "active_incidents"
            ],
            1
        )

    def test_acknowledgement_persistence(self):

        event = self.create_fall()

        self.execute(
            "acknowledge",
            event.incident_id
        )

        self.restart()

        incident = self.service.find_active(
            event.incident_id
        )

        self.assertTrue(
            incident.acknowledged
        )

    def test_repeated_acknowledgement(self):

        event = self.create_fall()

        self.execute(
            "acknowledge",
            event.incident_id
        )

        response = self.execute(
            "acknowledge",
            event.incident_id
        )

        self.assertTrue(
            response["result"][
                "already_acknowledged"
            ]
        )

    def test_resolution_requires_acknowledgement(self):

        event = self.create_fall()

        response = self.execute(
            "resolve",
            event.incident_id,
            verified_recovery=True,
            note="Worker checked"
        )

        self.assertFalse(response["ok"])

        self.assertIn(
            "acknowledged",
            response["error"]
        )

    def test_resolution_requires_verification(self):

        event = self.create_fall()

        self.execute(
            "acknowledge",
            event.incident_id
        )

        response = self.execute(
            "resolve",
            event.incident_id
        )

        self.assertFalse(response["ok"])

        self.assertIn(
            "verification",
            response["error"]
        )

    def test_resolution_requires_note(self):

        event = self.create_fall()

        self.execute(
            "acknowledge",
            event.incident_id
        )

        response = self.execute(
            "resolve",
            event.incident_id,
            verified_recovery=True
        )

        self.assertFalse(response["ok"])

        self.assertIn(
            "note",
            response["error"]
        )

    def test_unsafe_recovery_rejected(self):

        event = self.create_fall()

        self.execute(
            "acknowledge",
            event.incident_id
        )

        response = self.execute(
            "resolve",
            event.incident_id,
            verified_recovery=True,
            note="Simulated operator verification"
        )

        self.assertFalse(response["ok"])

        self.assertEqual(
            self.store.statistics()[
                "active_incidents"
            ],
            1
        )

        self.outbox.notify.assert_not_called()

    def test_successful_manual_recovery(self):

        event = self.create_fall()

        self.execute(
            "acknowledge",
            event.incident_id
        )

        # Use controlled monotonic time to
        # simulate consecutive fresh samples
        # and stable upright recovery.

        import time

        base = time.monotonic()

        for second in range(1, 9):

            with patch(
                "time.monotonic",
                return_value=base + second
            ):

                self.process(fall=False)

        with patch(
            "time.monotonic",
            return_value=base + 8
        ):

            response = self.execute(
                "resolve",
                event.incident_id,
                verified_recovery=True,
                note="Simulated recovery verified"
            )

        self.assertTrue(
            response["ok"],
            response
        )

        self.assertEqual(
            response["result"]["status"],
            "RESOLVED"
        )

        self.assertEqual(
            self.store.statistics()[
                "active_incidents"
            ],
            0
        )

        self.assertEqual(
            self.store.statistics()[
                "resolved_incidents"
            ],
            1
        )

        self.assertFalse(
            self.engine.post_fall.is_monitoring(
                "W001",
                "A1"
            )
        )

        self.outbox.notify.assert_called_once()

        pending = self.store.pending_events()

        payload = json.loads(
            pending[-1]["payload_json"]
        )

        self.assertEqual(
            payload["status"],
            "RESOLVED"
        )

        self.assertEqual(
            payload["incident_id"],
            str(event.incident_id)
        )

    def test_statistics(self):

        self.create_fall()

        response = self.execute("stats")

        self.assertTrue(response["ok"])

        self.assertEqual(
            response["result"][
                "active_incidents"
            ],
            1
        )

    def test_audit_persistence(self):

        event = self.create_fall()

        request = self.request(
            "acknowledge",
            event.incident_id
        )

        self.service.execute(request)

        self.restart()

        record = self.service.audit.get(
            request.request_id
        )

        self.assertIsNotNone(record)

        self.assertEqual(
            record["outcome"],
            "SUCCESS"
        )

        self.assertEqual(
            record["operator_id"],
            "test-operator"
        )

    def test_duplicate_command(self):

        event = self.create_fall()

        request = self.request(
            "acknowledge",
            event.incident_id
        )

        with patch.object(
            self.engine,
            "acknowledge",
            wraps=self.engine.acknowledge
        ) as acknowledge:

            first = self.service.execute(
                request
            )

            second = self.service.execute(
                request
            )

        self.assertTrue(first["ok"])

        self.assertTrue(
            second["replayed"]
        )

        acknowledge.assert_called_once()

    def test_conflicting_request_identifier(self):

        request = self.request("stats")

        self.service.execute(request)

        conflicting = OperatorRequest(
            request_id=request.request_id,
            operator_id="test-operator",
            command="list"
        )

        response = self.service.execute(
            conflicting
        )

        self.assertFalse(response["ok"])

        self.assertIn(
            "Conflicting",
            response["error"]
        )

    def test_invalid_command(self):

        with self.assertRaises(
            ValidationError
        ):

            OperatorRequest(
                request_id=uuid4(),
                operator_id="test-operator",
                command="force-resolve"
            )


if __name__ == "__main__":

    unittest.main()
