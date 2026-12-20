import os
import json
import time
import unittest

from pathlib import Path
from uuid import uuid4
from datetime import datetime, timezone, timedelta
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch

import paho.mqtt.client as mqtt

from incident_store import IncidentStore
from processing_engine import ProcessingEngine
from mqtt_runtime import MQTTRuntime, IncomingMessage
from operator_service import OperatorRequest


class TestWorkerIntegration(unittest.TestCase):

    def setUp(self):

        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)

        self.db_path = str(
            Path(self.temp.name) / "integration.db"
        )

        self.socket_path = str(
            Path(self.temp.name)
            / "run"
            / "operator.sock"
        )

        env = patch.dict(
            os.environ,
            {
                "FOG_NODE": "fog1",
                "MQTT_USERNAME": "test-user",
                "MQTT_PASSWORD": "test-password",

                "FALL_ACCEL_THRESHOLD": "20",
                "FALL_GYRO_THRESHOLD": "4",
                "THERMAL_THRESHOLD": "60",
                "PROXIMITY_THRESHOLD": "200",

                "RECOVERY_SAMPLES": "3",

                "FALL_UPDATE_INTERVAL": "15",
                "THERMAL_UPDATE_INTERVAL": "15",
                "PROXIMITY_UPDATE_INTERVAL": "30",

                "FALL_ESCALATION_SECONDS": "60",
                "THERMAL_ESCALATION_SECONDS": "60",
                "PROXIMITY_ESCALATION_SECONDS": "60",

                "SENSOR_DATA_STALE_SECONDS": "5",
                "MAX_MEASUREMENT_AGE_SECONDS": "5",
                "MAX_FUTURE_SKEW_SECONDS": "2",

                "GRAVITY": "9.81",
                "IMMOBILITY_ACCEL_TOLERANCE": "0.5",
                "IMMOBILITY_GYRO_THRESHOLD": "0.2",
                "IMMOBILITY_DURATION_SECONDS": "5",
                "UPRIGHT_ANGLE_THRESHOLD": "30",
                "HORIZONTAL_ANGLE_THRESHOLD": "60",
                "RECOVERY_CANDIDATE_SECONDS": "5",
                "POST_FALL_MAX_SAMPLE_GAP": "3",

                "OPERATOR_SOCKET_PATH": self.socket_path
            }
        )

        env.start()
        self.addCleanup(env.stop)

        self.base_monotonic = time.monotonic()

        self.base_utc = datetime.now(
            timezone.utc
        )

        self.elapsed = 0.0
        self.mid = 0

        self.monotonic_patch = patch(
            "time.monotonic",
            side_effect=lambda: (
                self.base_monotonic + self.elapsed
            )
        )

        self.monotonic_patch.start()

        self.addCleanup(
            self.monotonic_patch.stop
        )

        self.create_runtime()

    def create_runtime(self):

        self.store = IncidentStore(
            self.db_path
        )

        self.engine = ProcessingEngine(
            self.store,
            source="fog1"
        )

        self.runtime = MQTTRuntime(
            self.engine,
            self.store
        )

        # Replace network transport only.
        self.runtime.subscriber = Mock()

        self.runtime.subscriber.ack.return_value = (
            mqtt.MQTT_ERR_SUCCESS
        )

        self.runtime.subscriber.is_connected.return_value = (
            True
        )

        self.runtime.subscriber_connected = True

        self.runtime.outbox.notify = Mock()

        self.operator = self.runtime.operator_service

    def advance(self, seconds=1):

        self.elapsed += seconds

    def measurement(
        self,
        scenario="normal",
        worker_id="W001"
    ):

        acceleration = {
            "x": 0.0,
            "y": 0.0,
            "z": 9.81
        }

        gyroscope = {
            "x": 0.0,
            "y": 0.0,
            "z": 0.0
        }

        max_temperature = 36.5
        avg_temperature = 32.4
        distance = 850

        if scenario in ("fall", "multiple"):

            acceleration = {
                "x": 18.0,
                "y": 12.0,
                "z": 20.0
            }

            gyroscope = {
                "x": 4.0,
                "y": 4.0,
                "z": 4.0
            }

        elif scenario == "immobile":

            acceleration = {
                "x": 9.81,
                "y": 0.0,
                "z": 0.0
            }

        if scenario in ("thermal", "multiple"):

            max_temperature = 75.0
            avg_temperature = 55.0

        if scenario in ("proximity", "multiple"):

            distance = 100

        timestamp = (
            self.base_utc
            + timedelta(seconds=self.elapsed)
        )

        return {
            "schema_version": "1.0",
            "message_id": str(uuid4()),
            "timestamp": timestamp.isoformat(),
            "source": f"worker-badge-{worker_id}",
            "worker_id": worker_id,
            "zone": "A1",
            "simulated": True,

            "sensors": {
                "accelerometer": acceleration,
                "gyroscope": gyroscope,

                "thermal": {
                    "max_temperature": max_temperature,
                    "avg_temperature": avg_temperature
                },

                "proximity": {
                    "distance_mm": distance
                },

                "rfid": {
                    "tag_id": f"RFID-{worker_id}"
                }
            }
        }

    def deliver(self, measurement):

        self.mid += 1

        message = IncomingMessage(
            mid=self.mid,
            qos=1,

            topic=(
                "factory/raw/fog1/worker/"
                + measurement["worker_id"]
            ),

            payload=json.dumps(
                measurement
            ).encode("utf-8")
        )

        # Match the freshness guard's wall clock
        # to the controlled measurement timeline.
        simulated_now = (
            self.base_utc
            + timedelta(seconds=self.elapsed)
        )

        with patch(
            "measurement_guard.datetime"
        ) as clock:

            clock.now.return_value = simulated_now

            clock.fromisoformat.side_effect = (
                datetime.fromisoformat
            )

            events = self.runtime.handle_message(
                message
            )

        return events

    def send(self, scenario="normal"):

        self.advance(1)

        return self.deliver(
            self.measurement(scenario)
        )

    def create_fall(self):

        events = self.send("fall")

        self.assertEqual(len(events), 1)

        self.assertEqual(
            events[0].event_type,
            "fall_detected"
        )

        return events[0]

    def command(
        self,
        name,
        incident_id=None,
        request_id=None,
        **kwargs
    ):

        request = OperatorRequest(
            request_id=request_id or uuid4(),
            operator_id="integration-test",
            command=name,
            incident_id=incident_id,
            **kwargs
        )

        return self.operator.execute(request)

    def pending_payloads(self):

        return [
            json.loads(row["payload_json"])

            for row in self.store.pending_events()
        ]

    def active(self, incident_id):

        return self.operator.find_active(
            incident_id
        )

    def prepare_recovery(self):

        event = self.create_fall()

        response = self.command(
            "acknowledge",
            event.incident_id
        )

        self.assertTrue(response["ok"])

        # Eight consecutive upright samples,
        # spaced one simulated second apart.
        for _ in range(8):

            self.send("normal")

        incident = self.active(
            event.incident_id
        )

        self.assertIsNotNone(incident)

        self.assertTrue(
            incident.evidence.get(
                "recovery_candidate"
            )
        )

        return event

    def resolve(self, incident_id):

        return self.command(
            "resolve",
            incident_id,
            verified_recovery=True,
            note="Simulated recovery verified"
        )

    # IT-01
    def test_normal_measurement_workflow(self):

        measurement = self.measurement()

        events = self.deliver(measurement)

        self.assertEqual(events, [])

        self.assertEqual(
            self.store.statistics()["active_incidents"],
            0
        )

        self.assertTrue(
            self.store.is_processed(
                measurement["message_id"]
            )
        )

        self.runtime.subscriber.ack.assert_called_once_with(
            1, 1
        )

    # IT-02
    def test_fall_detection_persistence(self):

        event = self.create_fall()

        self.assertEqual(
            event.status.value,
            "DETECTED"
        )

        record = self.store.get_incident(
            event.incident_id
        )

        self.assertIsNotNone(record)

        self.assertEqual(record["active"], 1)

        pending = self.pending_payloads()

        self.assertEqual(len(pending), 1)

        self.assertEqual(
            pending[0]["event_id"],
            str(event.event_id)
        )

        self.assertEqual(
            pending[0]["incident_id"],
            str(event.incident_id)
        )

        self.runtime.outbox.notify.assert_called_once()

    # IT-03
    def test_duplicate_measurement_workflow(self):

        measurement = self.measurement("fall")

        first = self.deliver(measurement)
        second = self.deliver(measurement)

        self.assertEqual(len(first), 1)
        self.assertEqual(second, [])

        self.assertEqual(
            len(self.pending_payloads()),
            1
        )

        self.assertEqual(
            self.runtime.subscriber.ack.call_count,
            2
        )

    # IT-04
    def test_simultaneous_hazards(self):

        events = self.send("multiple")

        self.assertEqual(len(events), 3)

        self.assertEqual(
            {event.event_type for event in events},
            {
                "fall_detected",
                "thermal_hazard",
                "proximity_hazard"
            }
        )

        self.assertEqual(
            len({
                event.incident_id
                for event in events
            }),
            3
        )

        self.assertEqual(
            self.store.statistics()["active_incidents"],
            3
        )

        self.assertEqual(
            len(self.pending_payloads()),
            3
        )

    # IT-05
    def test_fall_operator_acknowledgement(self):

        event = self.create_fall()

        request_id = uuid4()

        response = self.command(
            "acknowledge",
            event.incident_id,
            request_id=request_id
        )

        self.assertTrue(response["ok"])

        self.assertTrue(
            self.active(
                event.incident_id
            ).acknowledged
        )

        record = self.operator.audit.get(
            request_id
        )

        self.assertEqual(
            record["outcome"],
            "SUCCESS"
        )

        self.assertEqual(
            self.store.statistics()["active_incidents"],
            1
        )

    # IT-06
    def test_acknowledged_incident_periodic_updates(self):

        event = self.create_fall()

        self.command(
            "acknowledge",
            event.incident_id
        )

        for _ in range(16):

            self.send("immobile")

        updates = self.runtime.run_scheduler()

        self.assertEqual(len(updates), 1)

        self.assertEqual(
            updates[0].status.value,
            "ONGOING"
        )

        self.assertEqual(
            updates[0].incident_id,
            event.incident_id
        )

        self.assertTrue(
            updates[0].acknowledged
        )

        self.assertNotEqual(
            updates[0].event_id,
            event.event_id
        )

    # IT-07
    def test_immobility_and_escalation(self):

        event = self.create_fall()

        self.command(
            "acknowledge",
            event.incident_id
        )

        for _ in range(61):

            self.send("immobile")

            self.runtime.run_scheduler()

        incident = self.active(
            event.incident_id
        )

        self.assertIsNotNone(incident)

        self.assertTrue(incident.escalated)

        self.assertEqual(
            incident.evidence["post_fall_state"],
            "IMMOBILE"
        )

        payloads = self.pending_payloads()

        statuses = [
            payload["status"]
            for payload in payloads
        ]

        self.assertIn("ONGOING", statuses)
        self.assertIn("ESCALATED", statuses)

        self.assertEqual(
            statuses.count("ESCALATED"),
            1
        )

        self.assertTrue(
            all(
                payload["incident_id"]
                == str(event.incident_id)

                for payload in payloads
            )
        )

        self.assertEqual(
            len({
                payload["event_id"]
                for payload in payloads
            }),
            len(payloads)
        )

    # IT-08
    def test_complete_manual_recovery(self):

        event = self.prepare_recovery()

        response = self.resolve(
            event.incident_id
        )

        self.assertTrue(
            response["ok"],
            response
        )

        self.assertEqual(
            response["result"]["status"],
            "RESOLVED"
        )

        self.assertIsNone(
            self.active(event.incident_id)
        )

        record = self.store.get_incident(
            event.incident_id
        )

        self.assertEqual(
            record["status"],
            "RESOLVED"
        )

        self.assertEqual(record["active"], 0)

        payloads = self.pending_payloads()

        self.assertEqual(
            payloads[-1]["status"],
            "RESOLVED"
        )

        self.assertEqual(
            payloads[-1]["incident_id"],
            str(event.incident_id)
        )

        self.assertFalse(
            self.engine.post_fall.is_monitoring(
                "W001", "A1"
            )
        )

    # IT-09
    def test_unsafe_recovery_workflow(self):

        event = self.create_fall()

        self.command(
            "acknowledge",
            event.incident_id
        )

        response = self.resolve(
            event.incident_id
        )

        self.assertFalse(response["ok"])

        self.assertIsNotNone(
            self.active(event.incident_id)
        )

        self.assertNotIn(
            "RESOLVED",
            [
                payload["status"]
                for payload in self.pending_payloads()
            ]
        )

    # IT-10
    def test_stale_data_prevents_recovery(self):

        event = self.prepare_recovery()

        # No new measurements for six seconds.
        self.advance(6)

        response = self.resolve(
            event.incident_id
        )

        self.assertFalse(response["ok"])

        self.assertIsNotNone(
            self.active(event.incident_id)
        )

        inspection = self.command(
            "inspect",
            event.incident_id
        )

        self.assertTrue(
            inspection["result"]["incident"][
                "sensor_data_stale"
            ]
        )

    # IT-11
    def test_thermal_automatic_recovery(self):

        events = self.send("thermal")

        self.assertEqual(len(events), 1)

        event = events[0]

        self.assertEqual(
            event.event_type,
            "thermal_hazard"
        )

        self.assertEqual(
            self.send("normal"),
            []
        )

        self.assertEqual(
            self.send("normal"),
            []
        )

        recovered = self.send("normal")

        self.assertEqual(len(recovered), 1)

        self.assertEqual(
            recovered[0].status.value,
            "RESOLVED"
        )

        self.assertEqual(
            recovered[0].incident_id,
            event.incident_id
        )

        self.assertIsNone(
            self.active(event.incident_id)
        )

    # IT-12
    def test_incident_restoration(self):

        event = self.create_fall()

        self.command(
            "acknowledge",
            event.incident_id
        )

        self.create_runtime()

        incident = self.active(
            event.incident_id
        )

        self.assertIsNotNone(incident)

        self.assertTrue(incident.acknowledged)

        self.assertEqual(
            incident.incident_id,
            event.incident_id
        )

        self.assertEqual(
            incident.normal_count,
            0
        )

        self.assertFalse(
            incident.evidence.get(
                "recovery_candidate",
                False
            )
        )

        self.assertTrue(
            self.engine.post_fall.is_monitoring(
                "W001", "A1"
            )
        )

    # IT-13
    def test_pending_events_survive_restart(self):

        self.create_fall()

        before = self.pending_payloads()

        self.create_runtime()

        after = self.pending_payloads()

        self.assertEqual(before, after)

        self.assertEqual(
            self.store.statistics()["pending_events"],
            1
        )

    # IT-14
    def test_operator_deduplication_after_restart(self):

        event = self.create_fall()

        request_id = uuid4()

        first = self.command(
            "acknowledge",
            event.incident_id,
            request_id=request_id
        )

        self.assertTrue(first["ok"])

        self.create_runtime()

        with patch.object(
            self.engine,
            "acknowledge",
            wraps=self.engine.acknowledge
        ) as acknowledge:

            second = self.command(
                "acknowledge",
                event.incident_id,
                request_id=request_id
            )

            acknowledge.assert_not_called()

        self.assertTrue(second["ok"])
        self.assertTrue(second["replayed"])

    # IT-15
    def test_resolved_incident_not_restored(self):

        event = self.prepare_recovery()

        response = self.resolve(
            event.incident_id
        )

        self.assertTrue(response["ok"])

        self.create_runtime()

        self.assertIsNone(
            self.active(event.incident_id)
        )

        self.assertEqual(
            self.store.statistics()["active_incidents"],
            0
        )

        self.assertEqual(
            self.store.statistics()["resolved_incidents"],
            1
        )

        # A new fall must create a new incident.
        new_event = self.create_fall()

        self.assertNotEqual(
            new_event.incident_id,
            event.incident_id
        )


if __name__ == "__main__":

    unittest.main()
