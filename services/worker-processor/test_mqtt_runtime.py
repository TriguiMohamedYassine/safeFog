import os
import json
import time
import queue
import unittest

from pathlib import Path
from uuid import uuid4
from tempfile import TemporaryDirectory
from datetime import datetime, timezone, timedelta
from unittest.mock import Mock, patch

import paho.mqtt.client as mqtt

from incident_store import IncidentStore
from processing_engine import ProcessingEngine
from mqtt_runtime import MQTTRuntime, IncomingMessage
from schemas import IncidentStatus


class TestMQTTRuntime(unittest.TestCase):

    def setUp(self):

        self.temp_dir = TemporaryDirectory()
        self.addCleanup(self.temp_dir.cleanup)

        self.env_patch = patch.dict(
            os.environ,
            {
                "MQTT_USERNAME": "test-user",
                "MQTT_PASSWORD": "test-password",
                "MESSAGE_QUEUE_MAX_SIZE": "2",
                "INCIDENT_TICK_INTERVAL": "1",
                "MAX_MEASUREMENT_AGE_SECONDS": "5",
                "MAX_FUTURE_SKEW_SECONDS": "2"
            }
        )

        self.env_patch.start()
        self.addCleanup(self.env_patch.stop)

        self.db_path = str(
            Path(self.temp_dir.name) / "test.db"
        )

        self.store = IncidentStore(
            self.db_path
        )

        self.engine = ProcessingEngine(
            self.store
        )

        self.runtime = MQTTRuntime(
            self.engine,
            self.store
        )

        self.runtime.subscriber = Mock()

        self.runtime.subscriber.ack.return_value = (
            mqtt.MQTT_ERR_SUCCESS
        )

        self.runtime.subscriber.is_connected.return_value = (
            True
        )

        self.runtime.subscriber_connected = True

        self.runtime.outbox.notify = Mock()

    def measurement(
        self,
        timestamp=None,
        fall=True
    ):

        if timestamp is None:

            timestamp = datetime.now(
                timezone.utc
            )

        return {
            "schema_version": "1.0",
            "message_id": str(uuid4()),
            "timestamp": timestamp.isoformat(),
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

    def incoming(self, measurement):

        return IncomingMessage(
            mid=1,
            qos=1,
            topic="factory/raw/fog1/worker/W001",
            payload=json.dumps(
                measurement
            ).encode()
        )

    def test_initialization(self):

        self.assertEqual(
            self.runtime.messages.maxsize,
            2
        )

        self.assertFalse(
            self.runtime.stop_event.is_set()
        )

    def test_callback_queues_measurement(self):

        message = self.incoming(
            self.measurement()
        )

        self.runtime.on_message(
            None, None, message
        )

        self.assertEqual(
            self.runtime.messages.qsize(),
            1
        )

        self.runtime.subscriber.ack.assert_not_called()

    def test_queue_overflow(self):

        message = self.incoming(
            self.measurement()
        )

        for _ in range(3):

            self.runtime.on_message(
                None, None, message
            )

        self.assertTrue(
            self.runtime.stop_event.is_set()
        )

        self.assertIn(
            "queue full",
            self.runtime.failure_reason
        )

        self.runtime.subscriber.ack.assert_not_called()

    def test_acknowledgement_after_commit(self):

        measurement = self.measurement()

        def verify_persistence(mid, qos):

            self.assertTrue(
                self.store.is_processed(
                    measurement["message_id"]
                )
            )

            self.assertEqual(
                len(self.store.pending_events()),
                1
            )

            return mqtt.MQTT_ERR_SUCCESS

        self.runtime.subscriber.ack.side_effect = (
            verify_persistence
        )

        events = self.runtime.handle_message(
            self.incoming(measurement)
        )

        self.assertEqual(len(events), 1)

        self.runtime.subscriber.ack.assert_called_once_with(
            1, 1
        )

        self.runtime.outbox.notify.assert_called_once()

    def test_database_failure_no_ack(self):

        message = self.incoming(
            self.measurement()
        )

        with patch.object(
            self.store,
            "_enqueue_event",
            side_effect=RuntimeError(
                "Database failure"
            )
        ):

            with self.assertRaises(RuntimeError):

                self.runtime.handle_message(
                    message
                )

        self.runtime.subscriber.ack.assert_not_called()

    def test_duplicate_measurement(self):

        message = self.incoming(
            self.measurement()
        )

        self.runtime.handle_message(message)

        result = self.runtime.handle_message(
            message
        )

        self.assertEqual(result, [])

        self.assertEqual(
            self.runtime.subscriber.ack.call_count,
            2
        )

        self.assertEqual(
            len(self.store.pending_events()),
            1
        )

    def test_invalid_measurement(self):

        message = IncomingMessage(
            mid=2,
            qos=1,
            topic="factory/raw/fog1/worker/W001",
            payload=b"{invalid-json"
        )

        result = self.runtime.handle_message(
            message
        )

        self.assertEqual(result, [])

        self.runtime.subscriber.ack.assert_called_once_with(
            2, 1
        )

        self.assertFalse(
            self.engine.failed
        )

    def test_stale_measurement(self):

        measurement = self.measurement(
            timestamp=(
                datetime.now(timezone.utc)
                - timedelta(seconds=30)
            )
        )

        events = self.runtime.handle_message(
            self.incoming(measurement)
        )

        self.assertEqual(events, [])

        self.assertTrue(
            self.runtime.guard.is_quarantined(
                measurement["message_id"]
            )
        )

        self.assertEqual(
            self.store.pending_events(),
            []
        )

    def test_future_measurement(self):

        measurement = self.measurement(
            timestamp=(
                datetime.now(timezone.utc)
                + timedelta(seconds=30)
            )
        )

        events = self.runtime.handle_message(
            self.incoming(measurement)
        )

        self.assertEqual(events, [])

        self.assertTrue(
            self.runtime.guard.is_quarantined(
                measurement["message_id"]
            )
        )

    def test_out_of_order_measurement(self):

        now = datetime.now(timezone.utc)

        first = self.measurement(
            timestamp=now
        )

        second = self.measurement(
            timestamp=now - timedelta(seconds=1),
            fall=False
        )

        self.runtime.handle_message(
            self.incoming(first)
        )

        events = self.runtime.handle_message(
            self.incoming(second)
        )

        self.assertEqual(events, [])

        self.assertTrue(
            self.runtime.guard.is_quarantined(
                second["message_id"]
            )
        )

        incident = next(
            iter(
                self.engine.manager
                .active_incidents.values()
            )
        )

        self.assertEqual(
            incident.normal_count,
            0
        )

    def test_persistent_watermark(self):

        now = datetime.now(timezone.utc)

        self.runtime.handle_message(
            self.incoming(
                self.measurement(timestamp=now)
            )
        )

        restarted_store = IncidentStore(
            self.db_path
        )

        restarted_engine = ProcessingEngine(
            restarted_store
        )

        restarted_runtime = MQTTRuntime(
            restarted_engine,
            restarted_store
        )

        from schemas import WorkerMeasurement

        older = WorkerMeasurement.model_validate(
            self.measurement(
                timestamp=now - timedelta(seconds=1)
            )
        )

        self.assertEqual(
            restarted_runtime.guard.evaluate(older),
            "OUT_OF_ORDER"
        )

    def test_scheduler_ongoing_event(self):

        self.runtime.handle_message(
            self.incoming(
                self.measurement()
            )
        )

        incident = next(
            iter(
                self.engine.manager
                .active_incidents.values()
            )
        )

        interval = (
            self.engine.manager.policies["fall"]
            .update_interval
        )

        incident.last_update_monotonic = (
            time.monotonic() - interval - 1
        )

        events = self.runtime.run_scheduler()

        self.assertEqual(len(events), 1)

        self.assertEqual(
            events[0].status,
            IncidentStatus.ONGOING
        )

    def test_scheduler_without_measurements(self):

        self.assertTrue(
            self.runtime.messages.empty()
        )

        with patch.object(
            self.runtime,
            "run_scheduler",
            side_effect=self.runtime.request_stop
        ) as scheduler:

            self.runtime.processing_loop()

        scheduler.assert_called_once()

    def test_subscriber_disconnect(self):

        self.runtime.on_subscriber_disconnect(
            None,
            None,
            None,
            "Connection lost",
            None
        )

        self.assertTrue(
            self.runtime.stop_event.is_set()
        )

        self.assertFalse(
            self.runtime.subscriber_connected
        )

    def test_watermark_rollback(self):

        measurement = self.measurement()

        with patch.object(
            self.store,
            "_enqueue_event",
            side_effect=RuntimeError(
                "Database failure"
            )
        ):

            with self.assertRaises(RuntimeError):

                self.runtime.handle_message(
                    self.incoming(measurement)
                )

        with self.store.connection() as conn:

            count = conn.execute("""
                SELECT COUNT(*)
                FROM measurement_watermarks
            """).fetchone()[0]

        self.assertEqual(count, 0)

        self.assertFalse(
            self.store.is_processed(
                measurement["message_id"]
            )
        )


if __name__ == "__main__":
    unittest.main()
