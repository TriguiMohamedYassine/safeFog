import os
import math
import time

from dataclasses import dataclass
from enum import Enum


class PostFallState(str, Enum):

    IMPACT = "IMPACT"
    MONITORING = "MONITORING"
    IMMOBILE = "IMMOBILE"
    MOVING = "MOVING"
    RECOVERY_CANDIDATE = "RECOVERY_CANDIDATE"


@dataclass
class PostFallContext:

    started_at: float

    last_sample_at: float

    immobile_since: float | None = None

    upright_since: float | None = None

    state: PostFallState = PostFallState.IMPACT


class PostFallMonitor:

    def __init__(self):

        self.gravity = float(
            os.getenv("GRAVITY", "9.81")
        )

        self.accel_tolerance = float(
            os.getenv(
                "IMMOBILITY_ACCEL_TOLERANCE", "0.5"
            )
        )

        self.gyro_threshold = float(
            os.getenv(
                "IMMOBILITY_GYRO_THRESHOLD", "0.2"
            )
        )

        self.immobility_duration = float(
            os.getenv(
                "IMMOBILITY_DURATION_SECONDS", "5"
            )
        )

        self.upright_angle = float(
            os.getenv(
                "UPRIGHT_ANGLE_THRESHOLD", "30"
            )
        )

        self.horizontal_angle = float(
            os.getenv(
                "HORIZONTAL_ANGLE_THRESHOLD", "60"
            )
        )

        self.recovery_duration = float(
            os.getenv(
                "RECOVERY_CANDIDATE_SECONDS", "5"
            )
        )

        self.max_sample_gap = float(
            os.getenv(
                "POST_FALL_MAX_SAMPLE_GAP", "3"
            )
        )

        values = [
            self.gravity,
            self.accel_tolerance,
            self.gyro_threshold,
            self.immobility_duration,
            self.recovery_duration,
            self.max_sample_gap
        ]

        if any(
            not math.isfinite(v) or v <= 0
            for v in values
        ):
            raise ValueError(
                "Invalid post-fall configuration"
            )

        if not (
            0 <= self.upright_angle
            < self.horizontal_angle <= 90
        ):
            raise ValueError(
                "Invalid orientation thresholds"
            )

        self.contexts: dict[
            tuple[str, str],
            PostFallContext
        ] = {}

    @staticmethod
    def magnitude(vector):

        return math.hypot(
            vector.x,
            vector.y,
            vector.z
        )

    def orientation(self, accelerometer):

        magnitude = self.magnitude(
            accelerometer
        )

        if magnitude < 0.001:
            return None

        ratio = abs(
            accelerometer.z
        ) / magnitude

        ratio = min(1.0, max(0.0, ratio))

        return math.degrees(
            math.acos(ratio)
        )

    def start(self, worker_id, zone):

        key = (worker_id, zone)

        if key not in self.contexts:

            now = time.monotonic()

            self.contexts[key] = PostFallContext(
                started_at=now,
                last_sample_at=now
            )

    def clear(self, worker_id, zone):

        self.contexts.pop(
            (worker_id, zone),
            None
        )

    def is_monitoring(self, worker_id, zone):

        return (
            worker_id,
            zone
        ) in self.contexts

    def analyze(
        self,
        measurement,
        impact_detected=False
    ):

        key = (
            measurement.worker_id,
            measurement.zone
        )

        if impact_detected:
            self.start(*key)

        context = self.contexts.get(key)

        if context is None:
            return None

        now = time.monotonic()

        sample_gap = (
            now - context.last_sample_at
        )

        # Do not count missing measurements
        # as continuous immobility or recovery.

        if sample_gap >= self.max_sample_gap:

            context.immobile_since = None
            context.upright_since = None

        context.last_sample_at = now

        accel = measurement.sensors.accelerometer
        gyro = measurement.sensors.gyroscope

        accel_magnitude = self.magnitude(accel)
        gyro_magnitude = self.magnitude(gyro)

        stationary = (

            abs(
                accel_magnitude - self.gravity
            ) <= self.accel_tolerance

            and

            gyro_magnitude <= self.gyro_threshold
        )

        angle = (
            self.orientation(accel)
            if stationary
            else None
        )

        posture = "UNKNOWN"

        if angle is not None:

            if angle <= self.upright_angle:
                posture = "UPRIGHT"

            elif angle >= self.horizontal_angle:
                posture = "HORIZONTAL"

            else:
                posture = "INCLINED"

        immobility_seconds = 0.0
        upright_seconds = 0.0

        if impact_detected:

            context.state = PostFallState.IMPACT

            context.immobile_since = None
            context.upright_since = None

        elif stationary:

            if context.immobile_since is None:
                context.immobile_since = now

            immobility_seconds = (
                now - context.immobile_since
            )

            if posture == "UPRIGHT":

                if context.upright_since is None:
                    context.upright_since = now

                upright_seconds = (
                    now - context.upright_since
                )

            else:

                context.upright_since = None

            if (
                posture == "UPRIGHT"

                and upright_seconds
                >= self.recovery_duration
            ):

                context.state = (
                    PostFallState.RECOVERY_CANDIDATE
                )

            elif (
                immobility_seconds
                >= self.immobility_duration
            ):

                context.state = (
                    PostFallState.IMMOBILE
                )

            else:

                context.state = (
                    PostFallState.MONITORING
                )

        else:

            context.immobile_since = None
            context.upright_since = None

            context.state = PostFallState.MOVING

        return {

            "post_fall_state": context.state.value,

            "acceleration_magnitude": round(
                accel_magnitude, 3
            ),

            "angular_velocity_magnitude": round(
                gyro_magnitude, 3
            ),

            "orientation_degrees": (
                round(angle, 2)
                if angle is not None
                else None
            ),

            "estimated_posture": posture,

            "stationary": stationary,

            "immobility_seconds": round(
                immobility_seconds, 3
            ),

            "upright_seconds": round(
                upright_seconds, 3
            ),

            "post_fall_duration_seconds": round(
                now - context.started_at, 3
            ),

            "recovery_candidate": (
                context.state
                == PostFallState.RECOVERY_CANDIDATE
            )
        }
