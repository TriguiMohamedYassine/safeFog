import os
import math
import logging
import threading

import paho.mqtt.client as mqtt


logger = logging.getLogger(__name__)


class OutboxPublisher(threading.Thread):

    def __init__(self, store, mqtt_client):

        super().__init__(
            name="outbox-publisher",
            daemon=True
        )

        self.store = store
        self.client = mqtt_client

        self.stop_event = threading.Event()
        self.wake_event = threading.Event()

        self.batch_size = int(
            os.getenv("OUTBOX_BATCH_SIZE", "50")
        )

        self.retry_interval = float(
            os.getenv(
                "OUTBOX_RETRY_INTERVAL_SECONDS",
                "5"
            )
        )

        self.publish_timeout = float(
            os.getenv("MQTT_PUBLISH_TIMEOUT", "5")
        )

        if (
            self.batch_size < 1
            or not math.isfinite(self.retry_interval)
            or not math.isfinite(self.publish_timeout)
            or self.retry_interval <= 0
            or self.publish_timeout <= 0
        ):
            raise ValueError(
                "Invalid outbox configuration"
            )

        self.inflight = None

    def notify(self):

        self.wake_event.set()

    def stop(self):

        self.stop_event.set()
        self.wake_event.set()

    def finish_inflight(self):

        event_id, result = self.inflight

        result.wait_for_publish(
            timeout=self.publish_timeout
        )

        if not result.is_published():

            raise TimeoutError(
                "MQTT acknowledgement timeout"
            )

        if not self.store.mark_published(event_id):

            raise RuntimeError(
                "Unable to mark event as published"
            )

        self.inflight = None

        logger.info(
            "OUTBOX PUBLISHED | event=%s",
            event_id
        )

    def publish_pending(self):

        if self.stop_event.is_set():
            return 0

        if not self.client.is_connected():
            return 0

        published_count = 0

        # Finish a previous publication before
        # sending another event.
        if self.inflight is not None:

            event_id = self.inflight[0]

            try:

                self.finish_inflight()
                published_count += 1

            except Exception as exc:

                self.store.record_failure(
                    event_id,
                    str(exc)
                )

                logger.warning(
                    "OUTBOX WAITING | event=%s | error=%s",
                    event_id,
                    exc
                )

                return published_count

        remaining = (
            self.batch_size - published_count
        )

        if remaining <= 0:
            return published_count

        pending = self.store.pending_events(
            remaining
        )

        for event in pending:

            if self.stop_event.is_set():
                break

            if not self.client.is_connected():
                break

            event_id = event["event_id"]

            if not self.store.record_attempt(event_id):
                continue

            try:

                result = self.client.publish(
                    topic=event["topic"],
                    payload=event["payload_json"],
                    qos=1,
                    retain=False
                )

                if result.rc not in (
                    mqtt.MQTT_ERR_SUCCESS,
                    mqtt.MQTT_ERR_NO_CONN
                ):

                    raise RuntimeError(
                        f"MQTT publish error: {result.rc}"
                    )

                # Paho may retain a QoS 1 message
                # during a connection interruption.
                self.inflight = (
                    event_id,
                    result
                )

                if result.rc == mqtt.MQTT_ERR_NO_CONN:

                    raise ConnectionError(
                        "MQTT connection interrupted"
                    )

                self.finish_inflight()

                published_count += 1

            except Exception as exc:

                self.store.record_failure(
                    event_id,
                    str(exc)
                )

                logger.warning(
                    "OUTBOX PENDING | event=%s | error=%s",
                    event_id,
                    exc
                )

                # Do not overtake earlier events.
                break

        return published_count

    def run(self):

        logger.info(
            "Outbox publisher started"
        )

        while not self.stop_event.is_set():

            self.wake_event.clear()

            try:

                count = self.publish_pending()

                if count >= self.batch_size:
                    continue

            except Exception:

                logger.exception(
                    "Outbox processing failure"
                )

            self.wake_event.wait(
                timeout=self.retry_interval
            )

        logger.info(
            "Outbox publisher stopped"
        )
