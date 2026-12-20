import os
import math
import time
import queue
import logging
import threading

from dataclasses import dataclass

import paho.mqtt.client as mqtt

from pydantic import ValidationError

from schemas import WorkerMeasurement
from measurement_guard import MeasurementGuard
from outbox_publisher import OutboxPublisher
from operator_service import OperatorService
from operator_server import OperatorServer


logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class IncomingMessage:

    mid: int
    qos: int
    topic: str
    payload: bytes


class MQTTRuntime:

    def __init__(self, engine, store):

        self.engine = engine
        self.store = store

        self.guard = MeasurementGuard(store)

        self.host = os.getenv(
            "MQTT_HOST",
            "fog1-mosquitto"
        )

        self.port = int(
            os.getenv("MQTT_PORT", "1883")
        )

        self.username = os.environ["MQTT_USERNAME"]
        self.password = os.environ["MQTT_PASSWORD"]

        self.keepalive = int(
            os.getenv("MQTT_KEEPALIVE", "60")
        )

        self.tick_interval = float(
            os.getenv("INCIDENT_TICK_INTERVAL", "1")
        )

        queue_size = int(
            os.getenv(
                "MESSAGE_QUEUE_MAX_SIZE",
                "1000"
            )
        )

        if (
            queue_size < 1
            or self.keepalive < 1
            or not math.isfinite(self.tick_interval)
            or self.tick_interval <= 0
        ):
            raise ValueError(
                "Invalid MQTT runtime configuration"
            )

        self.raw_topic = (
            "factory/raw/fog1/worker/#"
        )

        self.messages = queue.Queue(
            maxsize=queue_size
        )

        self.stop_event = threading.Event()

        self.connection_lock = threading.RLock()

        self.failure_reason = None

        self.subscriber_connected = False

        self.subscriber = mqtt.Client(
            mqtt.CallbackAPIVersion.VERSION2,
            client_id=os.getenv(
                "MQTT_SUBSCRIBER_CLIENT_ID",
                "worker-processor-fog1-v11-sub"
            ),
            clean_session=False,
            protocol=mqtt.MQTTv311,
            reconnect_on_failure=False,
            manual_ack=True
        )

        self.publisher_client = mqtt.Client(
            mqtt.CallbackAPIVersion.VERSION2,
            client_id=os.getenv(
                "MQTT_PUBLISHER_CLIENT_ID",
                "worker-processor-fog1-v11-pub"
            ),
            clean_session=True,
            protocol=mqtt.MQTTv311
        )

        for client in (
            self.subscriber,
            self.publisher_client
        ):

            client.username_pw_set(
                self.username,
                self.password
            )

            client.reconnect_delay_set(
                min_delay=1,
                max_delay=30
            )

        self.publisher_client.max_inflight_messages_set(
            1
        )

        self.publisher_client.max_queued_messages_set(
            10
        )

        self.outbox = OutboxPublisher(
            store,
            self.publisher_client,
            on_fatal=self.fail
        )

        self.operator_service = OperatorService(
            self.engine,
            self.store,
            self.outbox
        )

        self.operator_server = OperatorServer()

        self.subscriber.on_connect = (
            self.on_subscriber_connect
        )

        self.subscriber.on_disconnect = (
            self.on_subscriber_disconnect
        )

        self.subscriber.on_subscribe = (
            self.on_subscribe
        )

        self.subscriber.on_message = (
            self.on_message
        )

        self.publisher_client.on_connect = (
            self.on_publisher_connect
        )

        self.publisher_client.on_disconnect = (
            self.on_publisher_disconnect
        )

    def fail(self, reason):

        with self.connection_lock:

            if self.failure_reason is None:

                self.failure_reason = str(reason)

                logger.error(
                    "RUNTIME FAILURE | %s",
                    reason
                )

            self.stop_event.set()

    def request_stop(self):

        self.stop_event.set()

    def on_subscriber_connect(
        self,
        client,
        userdata,
        flags,
        reason_code,
        properties
    ):

        if reason_code.is_failure:

            self.fail(
                f"Subscriber connection failed: "
                f"{reason_code}"
            )

            return

        with self.connection_lock:

            if self.stop_event.is_set():
                return

            self.subscriber_connected = True

        logger.info(
            "SUBSCRIBER CONNECTED | session_present=%s",
            flags.session_present
        )

        result, mid = client.subscribe(
            self.raw_topic,
            qos=1
        )

        if result != mqtt.MQTT_ERR_SUCCESS:

            self.fail(
                f"Subscription request failed: {result}"
            )

    def on_subscribe(
        self,
        client,
        userdata,
        mid,
        reason_code_list,
        properties
    ):

        if (
            not reason_code_list
            or any(
                code.is_failure
                or code.value != 1
                for code in reason_code_list
            )
        ):

            self.fail(
                "QoS 1 subscription rejected"
            )

            return

        logger.info(
            "SUBSCRIPTION CONFIRMED | topic=%s",
            self.raw_topic
        )

    def on_subscriber_disconnect(
        self,
        client,
        userdata,
        disconnect_flags,
        reason_code,
        properties
    ):

        with self.connection_lock:

            self.subscriber_connected = False

            if not self.stop_event.is_set():

                self.fail(
                    f"Subscriber disconnected: "
                    f"{reason_code}"
                )

    def on_publisher_connect(
        self,
        client,
        userdata,
        flags,
        reason_code,
        properties
    ):

        if reason_code.is_failure:

            logger.warning(
                "Publisher connection rejected: %s",
                reason_code
            )

            return

        logger.info(
            "PUBLISHER CONNECTED"
        )

        self.outbox.notify()

    def on_publisher_disconnect(
        self,
        client,
        userdata,
        disconnect_flags,
        reason_code,
        properties
    ):

        logger.warning(
            "PUBLISHER DISCONNECTED | reason=%s",
            reason_code
        )

    def on_message(
        self,
        client,
        userdata,
        message
    ):

        if self.stop_event.is_set():
            return

        if message.qos != 1:

            self.fail(
                "Unexpected incoming MQTT QoS"
            )

            return

        incoming = IncomingMessage(
            mid=message.mid,
            qos=message.qos,
            topic=message.topic,
            payload=bytes(message.payload)
        )

        try:

            self.messages.put_nowait(
                incoming
            )

        except queue.Full:

            self.fail(
                "Incoming measurement queue full"
            )

    def acknowledge_message(self, message):

        with self.connection_lock:

            if (
                self.stop_event.is_set()
                or not self.subscriber_connected
                or not self.subscriber.is_connected()
            ):

                return False

            result = self.subscriber.ack(
                message.mid,
                message.qos
            )

            if result != mqtt.MQTT_ERR_SUCCESS:

                self.fail(
                    f"MQTT acknowledgement failed: "
                    f"{result}"
                )

                return False

        return True

    def handle_message(self, message):

        try:

            measurement = (
                WorkerMeasurement.model_validate_json(
                    message.payload
                )
            )

        except ValidationError:

            logger.warning(
                "INVALID MEASUREMENT | topic=%s",
                message.topic
            )

            # Malformed messages are deliberately
            # discarded to avoid infinite redelivery.
            self.acknowledge_message(message)

            return []

        if (
            self.store.is_processed(
                measurement.message_id
            )
            or self.guard.is_quarantined(
                measurement.message_id
            )
        ):

            logger.info(
                "DUPLICATE | message=%s",
                measurement.message_id
            )

            self.acknowledge_message(message)

            return []

        reason = self.guard.evaluate(
            measurement
        )

        if reason is not None:

            self.guard.quarantine(
                measurement,
                reason
            )

            logger.warning(
                "QUARANTINED | message=%s | reason=%s",
                measurement.message_id,
                reason
            )

            self.acknowledge_message(message)

            return []

        events = self.engine.process_payload(
            message.payload
        )

        if events:

            self.outbox.notify()

        self.acknowledge_message(message)

        return events

    def run_scheduler(self):

        events = self.engine.tick()

        if events:

            self.outbox.notify()

        return events

    def processing_loop(self):

        next_tick = time.monotonic()

        while not self.stop_event.is_set():

            now = time.monotonic()

            if now >= next_tick:

                self.run_scheduler()

                next_tick = (
                    time.monotonic()
                    + self.tick_interval
                )

            timeout = max(
                0.0,
                min(
                    0.2,
                    next_tick - time.monotonic()
                )
            )

            try:

                message = self.messages.get(
                    timeout=timeout
                )

            except queue.Empty:

                message = None

            if message is not None:

                try:

                    if not self.stop_event.is_set():

                        self.handle_message(message)

                finally:

                    self.messages.task_done()

            if not self.stop_event.is_set():

                self.operator_server.process_one(
                    self.operator_service
                )

    def run(self):

        subscriber_started = False
        publisher_started = False
        outbox_started = False
        operator_started = False

        try:

            self.operator_server.open_socket()

            self.operator_server.start()

            operator_started = True

            self.publisher_client.connect_async(
                self.host,
                self.port,
                self.keepalive
            )

            self.publisher_client.loop_start()

            publisher_started = True

            self.outbox.start()

            outbox_started = True

            self.subscriber.connect(
                self.host,
                self.port,
                self.keepalive
            )

            self.subscriber.loop_start()

            subscriber_started = True

            logger.info(
                "WORKER PROCESSOR RUNTIME STARTED"
            )

            self.processing_loop()

        except Exception as exc:

            logger.exception(
                "Runtime processing failure"
            )

            self.fail(str(exc))

        finally:

            self.stop_event.set()

            self.operator_server.stop()

            self.outbox.stop()

            if operator_started:

                self.operator_server.join(
                    timeout=(
                        self.operator_server.command_timeout
                        + 2 * self.operator_server.io_timeout
                        + 2
                    )
                )

            elif self.operator_server.listener is not None:

                self.operator_server.listener.close()

                self.operator_server.cleanup_socket()

            if subscriber_started:

                self.subscriber.disconnect()
                self.subscriber.loop_stop()

            if outbox_started:

                self.outbox.join(
                    timeout=(
                        self.outbox.publish_timeout
                        + self.store.busy_timeout / 1000
                        + 2
                    )
                )

            if publisher_started:

                self.publisher_client.disconnect()
                self.publisher_client.loop_stop()

            logger.info(
                "WORKER PROCESSOR RUNTIME STOPPED"
            )

        if self.failure_reason is not None:

            raise RuntimeError(
                self.failure_reason
            )
