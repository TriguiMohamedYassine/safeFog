import os
import math
import logging
import threading

import paho.mqtt.client as mqtt


logger = logging.getLogger(__name__)


class AcknowledgementTimeout(TimeoutError):
    """MQTT publication remains unconfirmed."""


class OutboxPublisher(threading.Thread):

    def __init__(
        self,
        store,
        mqtt_client,
        on_fatal=None
    ):

        super().__init__(
            name="outbox-publisher",
            daemon=True
        )

        self.store = store
        self.client = mqtt_client
        self.on_fatal = on_fatal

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

        self.max_ack_timeouts = int(
            os.getenv(
                "OUTBOX_MAX_ACK_TIMEOUTS",
                "3"
            )
        )

        if (
            self.batch_size < 1
            or self.max_ack_timeouts < 1
            or not math.isfinite(self.retry_interval)
            or not math.isfinite(self.publish_timeout)
            or self.retry_interval <= 0
            or self.publish_timeout <= 0
        ):

            raise ValueError(
                "Invalid outbox configuration"
            )

        self.inflight = None
        self.ack_timeouts = 0
        self.failure_reason = None

    def notify(self):

        self.wake_event.set()

    def stop(self):

        self.stop_event.set()
        self.wake_event.set()

    def fail(self, reason):

        if self.failure_reason is not None:
            return

        self.failure_reason = str(reason)

        logger.error(
            "OUTBOX FATAL | %s",
            self.failure_reason
        )

        self.stop()

        if self.on_fatal is not None:

            self.on_fatal(
                self.failure_reason
            )

    def record_failure_safely(
        self,
        event_id,
        reason
    ):

        try:

            self.store.record_failure(
                event_id,
                str(reason)
            )

            return True

        except Exception as exc:

            logger.exception(
                "OUTBOX FAILURE RECORDING ERROR"
            )

            self.fail(
                f"Unable to record outbox failure "
                f"for {event_id}: {exc}"
            )

            return False

    def finish_inflight(self):

        event_id, result = self.inflight

        result.wait_for_publish(
            timeout=self.publish_timeout
        )

        if not result.is_published():

            raise AcknowledgementTimeout(
                "MQTT acknowledgement timeout"
            )

        if not self.store.mark_published(event_id):

            raise RuntimeError(
                "Unable to mark event as published"
            )

        self.inflight = None
        self.ack_timeouts = 0

        logger.info(
            "OUTBOX PUBLISHED | event=%s",
            event_id
        )

    def handle_ack_timeout(
        self,
        event_id,
        exc
    ):

        self.ack_timeouts += 1

        reason = (
            f"{exc} | "
            f"check={self.ack_timeouts}/"
            f"{self.max_ack_timeouts}"
        )

        if not self.record_failure_safely(
            event_id,
            reason
        ):
            return

        logger.warning(
            "OUTBOX WAITING | event=%s | %s",
            event_id,
            reason
        )

        if (
            self.ack_timeouts
            >= self.max_ack_timeouts
        ):

            self.fail(
                f"MQTT acknowledgement retry limit "
                f"reached for event {event_id}"
            )

    def handle_fatal_publication(
        self,
        event_id,
        exc
    ):

        self.record_failure_safely(
            event_id,
            exc
        )

        self.fail(
            f"Outbox publication failed for "
            f"{event_id}: {exc}"
        )

    def try_finish_inflight(self):

        event_id = self.inflight[0]

        try:

            self.finish_inflight()

            return True

        except AcknowledgementTimeout as exc:

            self.handle_ack_timeout(
                event_id,
                exc
            )

        except Exception as exc:

            self.handle_fatal_publication(
                event_id,
                exc
            )

        return False

    def publish_pending(self):

        if self.stop_event.is_set():
            return 0

        published_count = 0

        # Existing publications must be checked
        # even when the client is disconnected.
        if self.inflight is not None:

            if not self.try_finish_inflight():
                return 0

            published_count += 1

        if self.stop_event.is_set():
            return published_count

        # Do not initiate new publications
        # while the broker is disconnected.
        if not self.client.is_connected():
            return published_count

        remaining = (
            self.batch_size - published_count
        )

        if remaining <= 0:
            return published_count

        try:

            pending = self.store.pending_events(
                remaining
            )

        except Exception as exc:

            self.fail(
                f"Unable to read pending events: {exc}"
            )

            return published_count

        for event in pending:

            if self.stop_event.is_set():
                break

            if not self.client.is_connected():
                break

            event_id = event["event_id"]

            try:

                if not self.store.record_attempt(
                    event_id
                ):

                    raise RuntimeError(
                        "Unable to record publication attempt"
                    )

                result = self.client.publish(
                    topic=event["topic"],
                    payload=event["payload_json"],
                    qos=1,
                    retain=False
                )

                if result.rc == mqtt.MQTT_ERR_NO_CONN:

                    raise ConnectionError(
                        "MQTT connection interrupted "
                        "during publication"
                    )

                if result.rc != mqtt.MQTT_ERR_SUCCESS:

                    raise RuntimeError(
                        f"MQTT publish error: {result.rc}"
                    )

                self.inflight = (
                    event_id,
                    result
                )

                self.ack_timeouts = 0

            except Exception as exc:

                self.handle_fatal_publication(
                    event_id,
                    exc
                )

                break

            if not self.try_finish_inflight():

                # Never overtake an earlier
                # unconfirmed publication.
                break

            published_count += 1

        return published_count

    def run(self):

        logger.info(
            "Outbox publisher started"
        )

        try:

            while not self.stop_event.is_set():

                self.wake_event.clear()

                count = self.publish_pending()

                if self.stop_event.is_set():
                    break

                if count >= self.batch_size:
                    continue

                if self.inflight is not None:

                    # Sensor notifications must not
                    # accelerate the retry budget.
                    self.stop_event.wait(
                        timeout=self.retry_interval
                    )

                else:

                    self.wake_event.wait(
                        timeout=self.retry_interval
                    )

        except Exception as exc:

            logger.exception(
                "Unexpected outbox processing failure"
            )

            self.fail(
                f"Unexpected outbox failure: {exc}"
            )

        finally:

            logger.info(
                "Outbox publisher stopped"
            )
