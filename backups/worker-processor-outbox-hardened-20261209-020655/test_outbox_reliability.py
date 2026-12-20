import os
import json
import sqlite3
import unittest

from unittest.mock import Mock, patch

import paho.mqtt.client as mqtt

import test_outbox_publisher as fixtures
import test_worker_integration as integration

from outbox_publisher import OutboxPublisher
from mqtt_runtime import MQTTRuntime
from processing_engine import ProcessingEngine


class TestOutboxReliability(unittest.TestCase):

    def setUp(self):

        env = patch.dict(
            os.environ,
            {
                "OUTBOX_MAX_ACK_TIMEOUTS": "3",
                "MQTT_PUBLISH_TIMEOUT": "5",
                "OUTBOX_RETRY_INTERVAL_SECONDS": "5",
                "MQTT_USERNAME": "test-user",
                "MQTT_PASSWORD": "test-password"
            }
        )

        env.start()
        self.addCleanup(env.stop)

        fixtures.TestOutboxPublisher.setUp(self)

        self.fatal_callback = Mock()

        self.publisher.on_fatal = (
            self.fatal_callback
        )

    create_event = (
        fixtures.TestOutboxPublisher.create_event
    )

    def assert_pending(self, count=1):

        self.assertEqual(
            len(self.store.pending_events()),
            count
        )

    def assert_fatal(self):

        self.assertTrue(
            self.publisher.stop_event.is_set()
        )

        self.assertIsNotNone(
            self.publisher.failure_reason
        )

        self.fatal_callback.assert_called_once()

    # REL-01
    def test_invalid_retry_configuration(self):

        for value in ("0", "-1", "invalid"):

            with self.subTest(value=value):

                with patch.dict(
                    os.environ,
                    {
                        "OUTBOX_MAX_ACK_TIMEOUTS":
                            value
                    }
                ):

                    with self.assertRaises(ValueError):

                        OutboxPublisher(
                            self.store,
                            self.client
                        )

    # REL-02
    def test_disconnected_before_publication(self):

        self.create_event()

        self.client.is_connected.return_value = False

        for _ in range(5):

            self.assertEqual(
                self.publisher.publish_pending(),
                0
            )

        self.assert_pending()

        self.client.publish.assert_not_called()
        self.fatal_callback.assert_not_called()

        self.assertEqual(
            self.publisher.ack_timeouts,
            0
        )

    # REL-03
    def test_success_resets_ack_counter(self):

        self.create_event()

        self.result.is_published.return_value = False

        self.publisher.publish_pending()

        self.assertEqual(
            self.publisher.ack_timeouts,
            1
        )

        self.result.is_published.return_value = True

        self.assertEqual(
            self.publisher.publish_pending(),
            1
        )

        self.assertEqual(
            self.publisher.ack_timeouts,
            0
        )

        self.assertIsNone(
            self.publisher.inflight
        )

        self.assert_pending(0)

    # REL-04
    def test_first_ack_timeout(self):

        self.create_event()

        self.result.is_published.return_value = False

        self.assertEqual(
            self.publisher.publish_pending(),
            0
        )

        self.assert_pending()

        self.assertEqual(
            self.publisher.ack_timeouts,
            1
        )

        self.assertIsNotNone(
            self.publisher.inflight
        )

        self.assertFalse(
            self.publisher.stop_event.is_set()
        )

        self.fatal_callback.assert_not_called()

    # REL-05
    def test_delayed_acknowledgement(self):

        self.create_event()

        self.result.is_published.return_value = False

        self.publisher.publish_pending()
        self.publisher.publish_pending()

        self.assertEqual(
            self.publisher.ack_timeouts,
            2
        )

        self.result.is_published.return_value = True

        self.assertEqual(
            self.publisher.publish_pending(),
            1
        )

        self.client.publish.assert_called_once()

        self.fatal_callback.assert_not_called()

        self.assert_pending(0)

    # REL-06
    def test_acknowledgement_limit(self):

        self.create_event()

        self.result.is_published.return_value = False

        for _ in range(3):

            self.publisher.publish_pending()

        self.assert_fatal()
        self.assert_pending()

        self.client.publish.assert_called_once()

        self.assertEqual(
            self.publisher.ack_timeouts,
            3
        )

        self.assertEqual(
            self.publisher.publish_pending(),
            0
        )

        self.fatal_callback.assert_called_once()

    # REL-07
    def test_no_connection_publish_result(self):

        self.create_event()

        self.result.rc = mqtt.MQTT_ERR_NO_CONN

        self.publisher.publish_pending()

        self.assert_fatal()
        self.assert_pending()

        self.result.wait_for_publish.assert_not_called()

        self.assertIsNone(
            self.publisher.inflight
        )

    # REL-08
    def test_permanent_publish_error(self):

        self.create_event()

        self.result.rc = mqtt.MQTT_ERR_QUEUE_SIZE

        self.publisher.publish_pending()

        self.assert_fatal()
        self.assert_pending()

        self.assertEqual(
            self.store.pending_events()[0]["attempts"],
            1
        )

    # REL-09
    def test_fatal_propagates_to_runtime(self):

        self.create_event()

        engine = ProcessingEngine(
            self.store,
            source="fog1"
        )

        runtime = MQTTRuntime(
            engine,
            self.store
        )

        runtime.outbox.client = self.client

        self.result.rc = mqtt.MQTT_ERR_NO_CONN

        runtime.outbox.publish_pending()

        self.assertTrue(
            runtime.stop_event.is_set()
        )

        self.assertIsNotNone(
            runtime.failure_reason
        )

        self.assertEqual(
            runtime.failure_reason,
            runtime.outbox.failure_reason
        )

        self.assert_pending()

    # REL-10
    def test_database_confirmation_failure(self):

        self.create_event()

        with patch.object(
            self.store,
            "mark_published",
            side_effect=sqlite3.OperationalError(
                "Injected database failure"
            )
        ):

            self.publisher.publish_pending()

        self.assert_fatal()
        self.assert_pending()

        self.client.publish.assert_called_once()

        self.assertEqual(
            self.store.statistics()["published_events"],
            0
        )

    # REL-11
    def test_restart_preserves_original_event(self):

        event = self.create_event()

        original = self.store.pending_events()[0]

        self.result.rc = mqtt.MQTT_ERR_NO_CONN

        self.publisher.publish_pending()

        self.assert_fatal()

        self.result.rc = mqtt.MQTT_ERR_SUCCESS

        self.client.reset_mock()

        restarted = OutboxPublisher(
            self.store,
            self.client
        )

        self.assertEqual(
            restarted.publish_pending(),
            1
        )

        payload = (
            self.client.publish.call_args.kwargs[
                "payload"
            ]
        )

        self.assertEqual(
            payload,
            original["payload_json"]
        )

        self.assertEqual(
            json.loads(payload)["event_id"],
            str(event.event_id)
        )

        self.assert_pending(0)

    # REL-12
    def test_no_event_overtaking(self):

        first = self.create_event("W001")
        second = self.create_event("W002")

        self.result.is_published.return_value = False

        for _ in range(3):

            self.publisher.publish_pending()

        self.assert_fatal()
        self.assert_pending(2)

        self.client.publish.assert_called_once()

        pending_ids = [
            row["event_id"]
            for row in self.store.pending_events()
        ]

        self.assertEqual(
            pending_ids,
            [
                str(first.event_id),
                str(second.event_id)
            ]
        )

    # REL-13
    def test_disconnect_during_inflight(self):

        self.create_event()

        self.result.is_published.return_value = False

        self.publisher.publish_pending()

        self.client.is_connected.return_value = False

        self.publisher.publish_pending()
        self.publisher.publish_pending()

        self.assert_fatal()
        self.assert_pending()

        self.assertEqual(
            self.publisher.ack_timeouts,
            3
        )

        self.client.publish.assert_called_once()

    # REL-14
    def test_resolution_survives_publish_failure(self):

        fixture = integration.TestWorkerIntegration(
            "test_complete_manual_recovery"
        )

        try:

            fixture.setUp()

            event = fixture.prepare_recovery()

            response = fixture.resolve(
                event.incident_id
            )

            self.assertTrue(response["ok"])

            # Simulate successful publication of
            # the initial DETECTED event.
            detected = (
                fixture.store.pending_events()[0]
            )

            self.assertTrue(
                fixture.store.mark_published(
                    detected["event_id"]
                )
            )

            # The remaining event is RESOLVED.
            pending = fixture.store.pending_events()

            self.assertEqual(len(pending), 1)

            self.assertEqual(
                json.loads(
                    pending[0]["payload_json"]
                )["status"],
                "RESOLVED"
            )

            self.result.rc = mqtt.MQTT_ERR_NO_CONN

            publisher = OutboxPublisher(
                fixture.store,
                self.client
            )

            publisher.publish_pending()

            self.assertIsNotNone(
                publisher.failure_reason
            )

            record = fixture.store.get_incident(
                event.incident_id
            )

            self.assertEqual(
                record["status"],
                "RESOLVED"
            )

            self.assertEqual(record["active"], 0)

            self.assertEqual(
                fixture.store.pending_events()[0][
                    "event_id"
                ],
                pending[0]["event_id"]
            )

            fixture.create_runtime()

            self.assertIsNone(
                fixture.active(event.incident_id)
            )

            self.assertEqual(
                fixture.store.statistics()[
                    "resolved_incidents"
                ],
                1
            )

        finally:

            fixture.doCleanups()

    # REL-15
    def test_shutdown_preserves_inflight(self):

        self.create_event()

        self.result.is_published.return_value = False

        self.publisher.publish_pending()

        self.publisher.stop()

        self.assertEqual(
            self.publisher.publish_pending(),
            0
        )

        self.assert_pending()

        self.assertIsNone(
            self.publisher.failure_reason
        )

        self.fatal_callback.assert_not_called()

        self.client.publish.assert_called_once()


if __name__ == "__main__":

    unittest.main()
