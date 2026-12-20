
import os
import json
import uuid
import logging

from datetime import datetime, timezone
from collections import OrderedDict

import paho.mqtt.client as mqtt
from pydantic import ValidationError

from schemas import WorkerMeasurement
from detector import detect_anomalies


# MQTT configuration
MQTT_HOST = os.getenv(
    "MQTT_HOST", "fog1-mosquitto"
)

MQTT_PORT = int(
    os.getenv("MQTT_PORT", "1883")
)

MQTT_USERNAME = os.getenv(
    "MQTT_USERNAME", "fog1_client"
)

MQTT_PASSWORD = os.environ["MQTT_PASSWORD"]

FOG_NODE = os.getenv("FOG_NODE", "fog1")

RECOVERY_SAMPLES = int(
    os.getenv("RECOVERY_SAMPLES", "3")
)

if RECOVERY_SAMPLES < 1:
    raise ValueError("RECOVERY_SAMPLES must be positive")

RAW_TOPIC = "factory/raw/fog1/worker/#"

EVENT_TYPES = ("fall", "thermal", "proximity")

# Incident states, separated by worker and zone
active_incidents = {}

# Recently processed MQTT messages
processed_messages = OrderedDict()

MAX_PROCESSED_MESSAGES = 10000


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)

logger = logging.getLogger("worker-processor")


def remember_message(message_id):

    processed_messages[message_id] = True

    if len(processed_messages) > MAX_PROCESSED_MESSAGES:
        processed_messages.popitem(last=False)


def build_event(data, anomaly_type, anomaly):

    # Deterministic event identifier
    event_id = uuid.uuid5(
        uuid.NAMESPACE_URL,
        f"safefog:{FOG_NODE}:"
        f"{data.message_id}:{anomaly_type}"
    )

    return {
        "schema_version": "1.0",
        "event_id": str(event_id),
        "timestamp": datetime.now(
            timezone.utc
        ).isoformat(),
        "source": FOG_NODE,
        "event_type": anomaly["event_type"],
        "severity": anomaly["severity"],
        "zone": data.zone,
        "worker_id": data.worker_id,
        "description": anomaly["description"],
        "trigger_message_ids": [
            str(data.message_id)
        ],
        "evidence": anomaly["evidence"],
        "simulated": data.simulated
    }


def publish_event(client, anomaly_type, event):

    topic = (
        f"factory/events/{FOG_NODE}/{anomaly_type}"
    )

    result = client.publish(
        topic,
        json.dumps(event),
        qos=1,
        retain=False
    )

    if result.rc == mqtt.MQTT_ERR_SUCCESS:

        logger.warning(
            "EVENT QUEUED | topic=%s | %s",
            topic,
            json.dumps(event)
        )

        return True

    logger.error(
        "Event publish failed: %s",
        result.rc
    )

    return False


def process_measurement(client, data):

    anomalies = detect_anomalies(data)

    for anomaly_type in EVENT_TYPES:

        state_key = (
            data.worker_id,
            data.zone,
            anomaly_type
        )

        state = active_incidents.setdefault(
            state_key,
            {
                "active": False,
                "normal_count": 0
            }
        )

        if anomaly_type in anomalies:

            state["normal_count"] = 0

            if not state["active"]:

                event = build_event(
                    data,
                    anomaly_type,
                    anomalies[anomaly_type]
                )

                if publish_event(
                    client,
                    anomaly_type,
                    event
                ):
                    state["active"] = True

        elif state["active"]:

            state["normal_count"] += 1

            if (
                state["normal_count"]
                >= RECOVERY_SAMPLES
            ):

                state["active"] = False
                state["normal_count"] = 0

                logger.info(
                    "RECOVERY | worker=%s | zone=%s | type=%s",
                    data.worker_id,
                    data.zone,
                    anomaly_type
                )

    logger.info(
        "PROCESSED | worker=%s | zone=%s | anomalies=%s",
        data.worker_id,
        data.zone,
        list(anomalies.keys())
    )


def on_connect(client, userdata, flags,
               reason_code, properties):

    if reason_code.is_failure:

        logger.error(
            "MQTT connection failed: %s",
            reason_code
        )

        return

    logger.info("Connected to MQTT broker")

    result, _ = client.subscribe(
        RAW_TOPIC,
        qos=1
    )

    if result == mqtt.MQTT_ERR_SUCCESS:
        logger.info(
            "Subscription requested: %s",
            RAW_TOPIC
        )


def on_subscribe(client, userdata, mid,
                 reason_code_list, properties):

    if any(
        code.is_failure
        for code in reason_code_list
    ):
        logger.error("MQTT subscription rejected")
    else:
        logger.info("MQTT subscription confirmed")


def on_publish(client, userdata, mid,
               reason_code, properties):

    logger.info(
        "MQTT publish acknowledged | mid=%s",
        mid
    )


def on_message(client, userdata, message):

    try:

        data = WorkerMeasurement.model_validate_json(
            message.payload
        )

        message_id = str(data.message_id)

        if message_id in processed_messages:

            logger.info(
                "Duplicate measurement ignored: %s",
                message_id
            )

            return

        process_measurement(client, data)

        remember_message(message_id)

    except ValidationError as error:

        logger.error(
            "Invalid sensor measurement: %s",
            error
        )

    except Exception:

        logger.exception(
            "Unexpected processing error"
        )


def main():

    client = mqtt.Client(
        mqtt.CallbackAPIVersion.VERSION2,
        client_id="worker-processor-fog1"
    )

    client.username_pw_set(
        MQTT_USERNAME,
        MQTT_PASSWORD
    )

    client.on_connect = on_connect
    client.on_subscribe = on_subscribe
    client.on_message = on_message
    client.on_publish = on_publish

    client.reconnect_delay_set(
        min_delay=1,
        max_delay=30
    )

    logger.info("Worker Processing Engine started")
    logger.info("Fog node: %s", FOG_NODE)

    client.connect_async(
        MQTT_HOST,
        MQTT_PORT,
        keepalive=60
    )

    try:
        client.loop_forever(
            retry_first_connection=True
        )

    except KeyboardInterrupt:
        logger.info("Stopping worker processor")

    finally:
        client.disconnect()


if __name__ == "__main__":
    main()
