
import os
import json
import time
import hashlib
import threading

from datetime import datetime, timezone
from collections import Counter

import paho.mqtt.client as mqtt


NODE = os.environ["MONITOR_NODE"]

DURATION = int(
    os.getenv("CAPTURE_SECONDS", "180")
)

TOPICS = [
    ("factory/events/fog1/#", 1),
    ("factory/events/fog2/#", 1),
    ("factory/raw/fog1/#", 1),
    ("factory/raw/fog2/#", 1)
]

ready = threading.Event()
failed = threading.Event()

counts = Counter()
seen = {}


def emit(record):
    print(
        json.dumps(record, separators=(",", ":")),
        flush=True
    )


def on_connect(client, userdata, flags,
               reason_code, properties):

    emit({
        "kind": "connection",
        "node": NODE,
        "reason": str(reason_code)
    })

    if reason_code.is_failure:
        failed.set()
        ready.set()
        return

    client.subscribe(TOPICS)


def on_subscribe(client, userdata, mid,
                 reason_codes, properties):

    emit({
        "kind": "subscription",
        "node": NODE,
        "codes": [
            str(code) for code in reason_codes
        ]
    })

    if (
        len(reason_codes) != len(TOPICS)
        or any(
            code.value != 1
            for code in reason_codes
        )
    ):
        failed.set()

    ready.set()


def on_disconnect(client, userdata, flags,
                  reason_code, properties):

    if reason_code.is_failure:
        failed.set()
        ready.set()


def on_message(client, userdata, message):

    received_ns = time.time_ns()

    received_at = datetime.now(
        timezone.utc
    ).isoformat()

    if message.retain:
        counts["retained_ignored"] += 1
        return

    topic = message.topic
    parts = topic.split("/")

    if len(parts) < 4:
        counts["invalid_topic"] += 1
        return

    category = parts[1]
    source = parts[2]

    if source not in ("fog1", "fog2"):
        counts["invalid_topic"] += 1
        return

    if category == "raw":

        counts[f"raw_{source}"] += 1

        return

    if category != "events":
        return

    try:
        payload = json.loads(
            message.payload.decode("utf-8")
        )

        if not isinstance(payload, dict):
            raise ValueError("Invalid JSON object")

        event_id = payload["event_id"]
        incident_id = payload["incident_id"]

        if not isinstance(event_id, str):
            raise ValueError("Invalid event ID")

        if not isinstance(incident_id, str):
            raise ValueError("Invalid incident ID")

        if payload["source"] != source:
            raise ValueError("Source/topic mismatch")

    except (
        ValueError,
        KeyError,
        UnicodeError
    ) as exc:

        counts["invalid_events"] += 1

        emit({
            "kind": "invalid_event",
            "topic": topic,
            "error": str(exc)
        })

        return

    raw_hash = hashlib.sha256(
        message.payload
    ).hexdigest()

    canonical_payload = json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False
    ).encode("utf-8")

    canonical_hash = hashlib.sha256(
        canonical_payload
    ).hexdigest()

    duplicate = event_id in seen

    if duplicate:

        counts["duplicates"] += 1

        if seen[event_id] != (
            topic,
            raw_hash
        ):
            counts["identity_conflicts"] += 1

    else:
        seen[event_id] = (
            topic,
            raw_hash
        )

    counts[f"events_{source}"] += 1

    if message.qos != 1:
        counts["unexpected_qos"] += 1

    emit({
        "kind": "event",
        "monitor_node": NODE,
        "received_at": received_at,
        "received_ns": received_ns,
        "topic": topic,
        "qos": message.qos,
        "mqtt_dup": message.dup,
        "duplicate": duplicate,
        "event_id": event_id,
        "incident_id": incident_id,
        "source": source,
        "raw_sha256": raw_hash,
        "canonical_sha256": canonical_hash,
        "payload": payload
    })


client = mqtt.Client(
    mqtt.CallbackAPIVersion.VERSION2
)

client.username_pw_set(
    os.environ["MQTT_USERNAME"],
    os.environ["MQTT_PASSWORD"]
)

client.on_connect = on_connect
client.on_subscribe = on_subscribe
client.on_disconnect = on_disconnect
client.on_message = on_message

client.connect(
    os.environ["MQTT_HOST"],
    int(os.getenv("MQTT_PORT", "1883")),
    60
)

client.loop_start()

capture_started_ns = None
capture_finished_ns = None
completed = False

try:

    if not ready.wait(15):
        raise RuntimeError(
            "Subscription timeout"
        )

    if failed.is_set():
        raise RuntimeError(
            "MQTT subscription failed"
        )

    capture_started_ns = time.time_ns()

    emit({
        "kind": "capture_started",
        "node": NODE,
        "duration_seconds": DURATION,
        "timestamp_ns": capture_started_ns
    })

    if failed.wait(DURATION):
        raise RuntimeError(
            "MQTT connection interrupted"
        )

    completed = True

finally:

    capture_finished_ns = time.time_ns()

    client.disconnect()
    client.loop_stop()

    emit({
        "kind": "summary",
        "monitor_node": NODE,
        "completed": completed,
        "capture_started_ns": capture_started_ns,
        "capture_finished_ns": capture_finished_ns,
        "duration_seconds": DURATION,
        "fog1_events": counts["events_fog1"],
        "fog2_events": counts["events_fog2"],
        "raw_fog1": counts["raw_fog1"],
        "raw_fog2": counts["raw_fog2"],
        "unique_events": len(seen),
        "duplicates": counts["duplicates"],
        "identity_conflicts": counts["identity_conflicts"],
        "invalid_events": counts["invalid_events"],
        "unexpected_qos": counts["unexpected_qos"],
        "retained_ignored": counts["retained_ignored"]
    })
