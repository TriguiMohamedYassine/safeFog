import unittest

from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock
from uuid import uuid4

import paho.mqtt.client as mqtt

from incident_store import IncidentStore
from incident_manager import (
    IncidentManager,
    IncidentPolicy
)

from outbox_publisher import OutboxPublisher


class TestOutboxPublisher(unittest.TestCase):

    def setUp(self):

        self.temp_dir = TemporaryDirectory()
        self.addCleanup(self.temp_dir.cleanup)

        self.store = IncidentStore(
            str(
                Path(self.temp_dir.name)
                / "test.db"
            )
        )

        self.manager = IncidentManager(
            source="fog1",
            policies={
                "fall": IncidentPolicy(
                    15, 60, 3,
                    manual_resolution=True
                )
            }
        )

        self.client = Mock()

        self.client.is_connected.return_value = True

        self.result = Mock()

        self.result.rc = mqtt.MQTT_ERR_SUCCESS

        self.result.is_published.return_value = True

        self.client.publish.return_value = self.result

        self.publisher = OutboxPublisher(
            self.store,
            self.client
        )

        self.publisher.batch_size = 50

    def create_event(self, worker_id="W001"):

        anomalies = {
            "fall": {
                "event_type": "fall_detected",
                "severity": "critical",
                "description": "Potential worker fall",
                "evidence": {
                    "acceleration_magnitude": 28.5
                }
            }
        }

        events = self.manager.process_measurement(
            entity_id=worker_id,
            entity_type="worker",
            zone="A1",
            anomalies=anomalies,
            message_id=uuid4(),
            simulated=True
        )

        event = events[0]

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

    def test_disconnected_broker(self):

        self.create_event()

        self.client.is_connected.return_value = False

        count = self.publisher.publish_pending()

        self.assertEqual(count, 0)

        self.client.publish.assert_not_called()

        self.assertEqual(
            len(self.store.pending_events()),
            1
        )

    def test_empty_outbox(self):

        count = self.publisher.publish_pending()

        self.assertEqual(count, 0)

        self.client.publish.assert_not_called()

    def test_successful_publication(self):

        self.create_event()

        count = self.publisher.publish_pending()

        self.assertEqual(count, 1)

        self.assertEqual(
            self.store.pending_events(),
            []
        )

        self.assertEqual(
            self.store.statistics()["published_events"],
            1
        )

        self.assertEqual(
            self.client.publish.call_args.kwargs["qos"],
            1
        )

        self.result.wait_for_publish.assert_called_once()

    def test_mqtt_publish_rejection(self):

        self.create_event()

        self.result.rc = mqtt.MQTT_ERR_QUEUE_SIZE

        count = self.publisher.publish_pending()

        self.assertEqual(count, 0)

        pending = self.store.pending_events()

        self.assertEqual(len(pending), 1)

        self.assertEqual(
            pending[0]["attempts"],
            1
        )

        self.assertIsNotNone(
            pending[0]["last_error"]
        )

    def test_acknowledgement_timeout(self):

        self.create_event()

        self.result.is_published.return_value = False

        count = self.publisher.publish_pending()

        self.assertEqual(count, 0)

        pending = self.store.pending_events()

        self.assertEqual(len(pending), 1)

        self.assertIn(
            "timeout",
            pending[0]["last_error"]
        )

        self.assertIsNotNone(
            self.publisher.inflight
        )

    def test_late_acknowledgement(self):

        self.create_event()

        self.result.is_published.return_value = False

        self.publisher.publish_pending()

        self.result.is_published.return_value = True

        count = self.publisher.publish_pending()

        self.assertEqual(count, 1)

        self.client.publish.assert_called_once()

        self.assertEqual(
            self.store.pending_events(),
            []
        )

    def test_reconnect_and_publish(self):

        self.create_event()

        self.client.is_connected.return_value = False

        self.assertEqual(
            self.publisher.publish_pending(),
            0
        )

        self.client.is_connected.return_value = True

        self.assertEqual(
            self.publisher.publish_pending(),
            1
        )

        self.assertEqual(
            self.store.pending_events(),
            []
        )

    def test_publication_order(self):

        first = self.create_event("W001")
        second = self.create_event("W002")

        self.publisher.batch_size = 1

        self.publisher.publish_pending()

        pending = self.store.pending_events()

        self.assertEqual(len(pending), 1)

        self.assertEqual(
            pending[0]["event_id"],
            str(second.event_id)
        )

        self.assertIn(
            str(first.event_id),
            self.client.publish.call_args.kwargs[
                "payload"
            ]
        )

        self.publisher.publish_pending()

        self.assertEqual(
            self.store.pending_events(),
            []
        )

    def test_published_events_not_repeated(self):

        self.create_event()

        self.publisher.publish_pending()
        self.publisher.publish_pending()

        self.client.publish.assert_called_once()

    def test_stop_request(self):

        self.create_event()

        self.publisher.stop()

        self.assertTrue(
            self.publisher.stop_event.is_set()
        )

        self.assertEqual(
            self.publisher.publish_pending(),
            0
        )

        self.client.publish.assert_not_called()


if __name__ == "__main__":
    unittest.main()
