
import os
import json
import threading

from datetime import datetime, timezone
from collections import Counter

import paho.mqtt.client as mqtt


NODE = os.environ["MONITOR_NODE"]
CAPTURE_SECONDS = 120

ready = threading.Event()
failed = threading.Event()

counts = Counter()
event_ids = set()

topics = [
    ("factory/events/fog1/#", 1),
    ("factory/events/fog2/#", 1)
]


def on_connect(client, userdata, flags,
               reason_code, properties):

    print("CONNECTION:", reason_code, flush=True)

    if reason_code.is_failure:
        failed.set()
        ready.set()
        return

    client.subscribe(topics)


def on_subscribe(client, userdata, mid,
                 reason_codes, properties):

    print("SUBSCRIPTION:", reason_codes, flush=True)

    if (
        len(reason_codes) != len(topics)
        or any(code.value != 1 for code in reason_codes)
    ):
        failed.set()

    ready.set()


def on_disconnect(client, userdata, flags,
                  reason_code, properties):

    if reason_code.is_failure:
        failed.set()
        ready.set()


def on_message(client, userdata, message):

    if message.retain:
        return

    received_at = datetime.now(
        timezone.utc
    ).isoformat()

    try:
        payload = json.loads(
            message.payload.decode("utf-8")
        )

        if not isinstance(payload, dict):
            raise ValueError("Expected JSON object")

        event_id = payload["event_id"]
        source = payload["source"]

        if source not in ("fog1", "fog2"):
            raise ValueError("Unexpected event source")

        if not isinstance(event_id, str):
            raise ValueError("Invalid event ID")

    except (ValueError, KeyError, UnicodeError) as exc:
        print("INVALID EVENT:", str(exc), flush=True)
        counts["invalid"] += 1
        return

    duplicate = event_id in event_ids

    event_ids.add(event_id)

    counts[source] += 1

    if duplicate:
        counts["duplicates"] += 1

    record = {
        "kind": "event",
        "monitor_node": NODE,
        "received_at": received_at,
        "topic": message.topic,
        "qos": message.qos,
        "duplicate": duplicate,
        "payload": payload
    }

    print(json.dumps(record), flush=True)


client = mqtt.Client(
    mqtt.CallbackAPIVersion.VERSION2
)

client.username_pw_set(
    os.environ["MQTT_USERNAME"],
    os.environ["MQTT_PASSWORD"]
)

client.on_connect = on_connect
client.on_subscribe = on_subscribe
client.on_message = on_message
client.on_disconnect = on_disconnect

client.connect(
    os.environ["MQTT_HOST"],
    int(os.getenv("MQTT_PORT", "1883")),
    60
)

client.loop_start()

try:
    if not ready.wait(15) or failed.is_set():
        raise RuntimeError(
            "MQTT connection or subscription failed"
        )

    print(
        f"CAPTURE STARTED | node={NODE} | "
        f"duration={CAPTURE_SECONDS}s",
        flush=True
    )

    if failed.wait(CAPTURE_SECONDS):
        raise RuntimeError("MQTT disconnected")

finally:
    client.disconnect()
    client.loop_stop()

    summary = {
        "kind": "summary",
        "monitor_node": NODE,
        "fog1_events": counts["fog1"],
        "fog2_events": counts["fog2"],
        "unique_events": len(event_ids),
        "duplicates": counts["duplicates"],
        "invalid_events": counts["invalid"]
    }

    print(json.dumps(summary), flush=True)

if counts["fog1"] > 0 and counts["fog2"] > 0:
    print("BIDIRECTIONAL RECEPTION OBSERVED")
else:
    print("BIDIRECTIONAL RECEPTION NOT VERIFIED")
