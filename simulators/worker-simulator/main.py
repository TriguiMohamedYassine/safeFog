from fall_scenarios import generate_fall_sequence
import os
import json
import time
import uuid
import random
from datetime import datetime, timezone

import paho.mqtt.client as mqtt


# MQTT configuration
MQTT_HOST = os.getenv("MQTT_HOST", "fog1-mosquitto")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
MQTT_USERNAME = os.getenv("MQTT_USERNAME", "fog1_client")
MQTT_PASSWORD = os.environ["MQTT_PASSWORD"]

# Simulator configuration
WORKER_ID = os.getenv("WORKER_ID", "W001")
ZONE = os.getenv("ZONE", "A1")
PUBLISH_INTERVAL = float(os.getenv("PUBLISH_INTERVAL", "1"))
SCENARIO = os.getenv("SCENARIO", "normal")
SCENARIO_STARTED_AT = time.monotonic()
TOPIC = f"factory/raw/fog1/worker/{WORKER_ID}"

VALID_SCENARIOS = {
    "normal",
    "fall",
    "thermal",
    "proximity",
    "fall_immobile",
    "fall_recovery"
}

if SCENARIO not in VALID_SCENARIOS:
    raise ValueError(f"Invalid scenario: {SCENARIO}")


def generate_sensor_data():
    # Normal sensor measurements
    accelerometer = {
        "x": round(random.uniform(-0.3, 0.3), 3),
        "y": round(random.uniform(-0.3, 0.3), 3),
        "z": round(random.uniform(9.5, 10.1), 3)
    }

    gyroscope = {
        "x": round(random.uniform(-0.1, 0.1), 3),
        "y": round(random.uniform(-0.1, 0.1), 3),
        "z": round(random.uniform(-0.1, 0.1), 3)
    }

    thermal = {
        "max_temperature": round(
            random.uniform(35, 38), 2
        ),
        "avg_temperature": round(
            random.uniform(29, 34), 2
        )
    }

    proximity = {
        "distance_mm": random.randint(700, 1500)
    }

    # Inject abnormal measurements
    if SCENARIO == "fall":
        accelerometer = {
            "x": round(random.uniform(15, 20), 3),
            "y": round(random.uniform(10, 15), 3),
            "z": round(random.uniform(15, 22), 3)
        }

        gyroscope = {
            "x": round(random.uniform(3, 6), 3),
            "y": round(random.uniform(3, 6), 3),
            "z": round(random.uniform(3, 6), 3)
        }

    elif SCENARIO == "thermal":
        thermal = {
            "max_temperature": round(
                random.uniform(65, 85), 2
            ),
            "avg_temperature": round(
                random.uniform(45, 60), 2
            )
        }

    elif SCENARIO == "proximity":
        proximity = {
            "distance_mm": random.randint(50, 150)
        }
    elif SCENARIO in (
    "fall_immobile",
    "fall_recovery"
):

    elapsed_seconds = (
        time.monotonic()
        - SCENARIO_STARTED_AT
    )

    accelerometer, gyroscope = (
        generate_fall_sequence(

            elapsed_seconds,

            recover=(
                SCENARIO == "fall_recovery"
            )
        )
    )

    return {
        "schema_version": "1.0",
        "message_id": str(uuid.uuid4()),
        "timestamp": datetime.now(
            timezone.utc
        ).isoformat(),
        "source": f"worker-badge-{WORKER_ID}",
        "worker_id": WORKER_ID,
        "zone": ZONE,
        "simulated": True,
        "sensors": {
            "accelerometer": accelerometer,
            "gyroscope": gyroscope,
            "thermal": thermal,
            "proximity": proximity,
            "rfid": {
                "tag_id": f"RFID-{WORKER_ID}"
            }
        }
    }


def on_connect(client, userdata, flags,
               reason_code, properties):
    print(f"MQTT connection: {reason_code}", flush=True)


def main():
    client = mqtt.Client(
        mqtt.CallbackAPIVersion.VERSION2,
        client_id=f"worker-simulator-{WORKER_ID}"
    )

    client.username_pw_set(
        MQTT_USERNAME,
        MQTT_PASSWORD
    )

    client.on_connect = on_connect
    client.reconnect_delay_set(
        min_delay=1,
        max_delay=30
    )

    client.connect_async(
        MQTT_HOST,
        MQTT_PORT,
        keepalive=60
    )

    client.loop_start()

    print("Worker Sensor Simulator started", flush=True)
    print(f"Worker: {WORKER_ID}", flush=True)
    print(f"Scenario: {SCENARIO}", flush=True)
    print(f"Topic: {TOPIC}", flush=True)

    try:
        while True:
            if not client.is_connected():
                time.sleep(1)
                continue

            payload = generate_sensor_data()

            result = client.publish(
                TOPIC,
                json.dumps(payload),
                qos=1
            )

            if result.rc == mqtt.MQTT_ERR_SUCCESS:
                result.wait_for_publish(timeout=5)

                if result.is_published():
                    print(
                        json.dumps(payload),
                        flush=True
                    )
                else:
                    print(
                        "Publish not confirmed",
                        flush=True
                    )
            else:
                print(
                    f"Publish error: {result.rc}",
                    flush=True
                )

            time.sleep(PUBLISH_INTERVAL)

    except KeyboardInterrupt:
        print("Stopping simulator...", flush=True)

    finally:
        client.disconnect()
        client.loop_stop()


if __name__ == "__main__":
    main()
