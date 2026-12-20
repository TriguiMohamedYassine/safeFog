
import os
import math

from schemas import WorkerMeasurement


FALL_ACCEL_THRESHOLD = float(
    os.getenv("FALL_ACCEL_THRESHOLD", "20.0")
)

FALL_GYRO_THRESHOLD = float(
    os.getenv("FALL_GYRO_THRESHOLD", "4.0")
)

THERMAL_THRESHOLD = float(
    os.getenv("THERMAL_THRESHOLD", "60.0")
)

PROXIMITY_THRESHOLD = int(
    os.getenv("PROXIMITY_THRESHOLD", "200")
)


def vector_magnitude(vector):
    return math.sqrt(
        vector.x ** 2
        + vector.y ** 2
        + vector.z ** 2
    )


def detect_anomalies(data: WorkerMeasurement):

    sensors = data.sensors

    acceleration = vector_magnitude(
        sensors.accelerometer
    )

    angular_velocity = vector_magnitude(
        sensors.gyroscope
    )

    temperature = sensors.thermal.max_temperature

    distance = sensors.proximity.distance_mm

    anomalies = {}

    # Rule 1: Potential worker fall
    if (
        acceleration >= FALL_ACCEL_THRESHOLD
        and angular_velocity >= FALL_GYRO_THRESHOLD
    ):
        anomalies["fall"] = {
            "event_type": "fall_detected",
            "severity": "critical",
            "description": "Potential worker fall detected",
            "evidence": {
                "acceleration_magnitude": round(
                    acceleration, 3
                ),
                "angular_velocity_magnitude": round(
                    angular_velocity, 3
                ),
                "acceleration_threshold": (
                    FALL_ACCEL_THRESHOLD
                ),
                "angular_velocity_threshold": (
                    FALL_GYRO_THRESHOLD
                )
            }
        }

    # Rule 2: Thermal hazard
    if temperature >= THERMAL_THRESHOLD:

        anomalies["thermal"] = {
            "event_type": "thermal_hazard",
            "severity": "critical",
            "description": "Excessive surface temperature detected",
            "evidence": {
                "max_temperature": temperature,
                "avg_temperature": (
                    sensors.thermal.avg_temperature
                ),
                "temperature_threshold": (
                    THERMAL_THRESHOLD
                )
            }
        }

    # Rule 3: Dangerous proximity
    if distance <= PROXIMITY_THRESHOLD:

        anomalies["proximity"] = {
            "event_type": "proximity_hazard",
            "severity": "warning",
            "description": "Dangerous object proximity detected",
            "evidence": {
                "distance_mm": distance,
                "distance_threshold_mm": (
                    PROXIMITY_THRESHOLD
                )
            }
        }

    return anomalies
