import math
import os
import time

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any
from uuid import UUID, uuid4

from schemas import SafetyEvent, IncidentStatus, Severity


@dataclass(frozen=True)
class IncidentPolicy:
    update_interval: float
    escalation_seconds: float
    recovery_samples: int
    manual_resolution: bool = False

    def __post_init__(self):
        if self.update_interval <= 0:
            raise ValueError("Invalid update interval")

        if self.escalation_seconds <= 0:
            raise ValueError("Invalid escalation threshold")

        if self.recovery_samples < 1:
            raise ValueError("Invalid recovery sample count")


@dataclass
class Incident:
    incident_id: UUID

    anomaly_type: str
    event_type: str

    entity_id: str
    entity_type: str

    zone: str
    severity: Severity
    description: str

    started_at: datetime
    started_monotonic: float
    last_update_monotonic: float

    simulated: bool

    trigger_message_ids: list[UUID] = field(
        default_factory=list
    )

    evidence: dict[str, Any] = field(
        default_factory=dict
    )

    update_count: int = 0
    normal_count: int = 0

    escalated: bool = False
    acknowledged: bool = False

    condition_present: bool = True

    last_sample_monotonic: float = 0.0
    last_sample_at: datetime | None = None


class IncidentManager:

    def __init__(
        self,
        source: str,
        policies: dict[str, IncidentPolicy],
        stale_after_seconds: float = 5.0
    ):
        self.source = source
        self.policies = policies

        if stale_after_seconds <= 0:
            raise ValueError("Invalid stale-data threshold")

        self.stale_after_seconds = stale_after_seconds

        self.active_incidents: dict[
            tuple[str, str, str, str],
            Incident
        ] = {}

    def _build_event(
        self,
        incident: Incident,
        status: IncidentStatus,
        now: float
    ) -> SafetyEvent:

        timestamp = datetime.now(timezone.utc)

        duration = max(
            0.0,
            now - incident.started_monotonic
        )

        evidence = dict(incident.evidence)

        sample_age = max(
            0.0,
            now - incident.last_sample_monotonic
        )

        evidence["sensor_data_stale"] = (
            sample_age >= self.stale_after_seconds
        )

        evidence["last_sample_age_seconds"] = (
            round(sample_age, 3)
            if math.isfinite(sample_age)
            else None
        )

        evidence["condition_present_at_last_sample"] = (
            incident.condition_present
        )

        evidence["last_sample_at"] = (
            incident.last_sample_at.isoformat()
            if incident.last_sample_at
            else None
        )

        return SafetyEvent(
            event_id=uuid4(),
            incident_id=incident.incident_id,

            timestamp=timestamp,
            incident_started_at=incident.started_at,

            source=self.source,
            event_type=incident.event_type,

            status=status,
            severity=incident.severity,

            zone=incident.zone,

            worker_id=(
                incident.entity_id
                if incident.entity_type == "worker"
                else None
            ),

            station_id=(
                incident.entity_id
                if incident.entity_type == "station"
                else None
            ),

            duration_seconds=round(duration, 3),
            update_count=incident.update_count,

            escalated=incident.escalated,
            acknowledged=incident.acknowledged,

            description=incident.description,

            trigger_message_ids=list(
                incident.trigger_message_ids
            ),

            evidence=evidence,

            simulated=incident.simulated
        )

    def process_measurement(
        self,
        entity_id: str,
        entity_type: str,
        zone: str,
        anomalies: dict,
        message_id: UUID,
        simulated: bool
    ) -> list[SafetyEvent]:

        if entity_type not in ("worker", "station"):
            raise ValueError("Invalid entity type")

        now = time.monotonic()
        timestamp = datetime.now(timezone.utc)

        events = []

        for anomaly_type, policy in self.policies.items():

            key = (
                entity_type,
                entity_id,
                zone,
                anomaly_type
            )

            anomaly = anomalies.get(anomaly_type)
            incident = self.active_incidents.get(key)

            # CASE 1: New anomaly detected.

            if anomaly is not None and incident is None:

                incident = Incident(
                    incident_id=uuid4(),

                    anomaly_type=anomaly_type,
                    event_type=anomaly["event_type"],

                    entity_id=entity_id,
                    entity_type=entity_type,

                    zone=zone,

                    severity=Severity(
                        anomaly["severity"]
                    ),

                    description=anomaly["description"],

                    started_at=timestamp,
                    started_monotonic=now,
                    last_update_monotonic=now,

                    simulated=simulated,

                    trigger_message_ids=[message_id],

                    evidence=dict(
                        anomaly.get("evidence", {})
                    ),

                    last_sample_monotonic=now,
                    last_sample_at=timestamp
                )

                self.active_incidents[key] = incident

                events.append(
                    self._build_event(
                        incident,
                        IncidentStatus.DETECTED,
                        now
                    )
                )

                continue

            # No anomaly and no active incident.

            if incident is None:
                continue

            # Reset recovery count after a sample interruption.

            if (
                now - incident.last_sample_monotonic
                >= self.stale_after_seconds
            ):
                incident.normal_count = 0

                if incident.anomaly_type == "fall":
                    incident.evidence["recovery_candidate"] = False

            incident.last_sample_monotonic = now
            incident.last_sample_at = timestamp

            # CASE 2: Existing anomaly remains present.

            if anomaly is not None:

                incident.condition_present = True
                incident.normal_count = 0

                incident.evidence = dict(
                    anomaly.get("evidence", {})
                )

                if incident.anomaly_type == "fall":
                    incident.evidence["recovery_candidate"] = False

                incident.trigger_message_ids = [
                    incident.trigger_message_ids[0],
                    message_id
                ]

            # CASE 3: Anomaly is no longer detected.

            else:

                incident.condition_present = False
                incident.normal_count += 1

                # Require fresh post-fall analysis for each sample.
                if incident.anomaly_type == "fall":
                    incident.evidence["recovery_candidate"] = False

                if (
                    not policy.manual_resolution
                    and incident.normal_count
                    >= policy.recovery_samples
                ):

                    events.append(
                        self._build_event(
                            incident,
                            IncidentStatus.RESOLVED,
                            now
                        )
                    )

                    del self.active_incidents[key]

        return events

    def tick(self) -> list[SafetyEvent]:

        now = time.monotonic()
        events = []

        for incident in self.active_incidents.values():

            policy = self.policies[
                incident.anomaly_type
            ]

            duration = (
                now - incident.started_monotonic
            )

            elapsed_since_update = (
                now - incident.last_update_monotonic
            )

            # Escalation takes priority over periodic updates.

            if (
                not incident.escalated
                and duration >= policy.escalation_seconds
            ):

                incident.escalated = True
                incident.last_update_monotonic = now

                events.append(
                    self._build_event(
                        incident,
                        IncidentStatus.ESCALATED,
                        now
                    )
                )

                continue

            # Periodic update.

            if (
                elapsed_since_update
                >= policy.update_interval
            ):

                incident.update_count += 1
                incident.last_update_monotonic = now

                events.append(
                    self._build_event(
                        incident,
                        IncidentStatus.ONGOING,
                        now
                    )
                )

        return events

    def update_evidence(
        self,
        entity_id: str,
        entity_type: str,
        zone: str,
        anomaly_type: str,
        evidence: dict
    ) -> bool:

        key = (
            entity_type,
            entity_id,
            zone,
            anomaly_type
        )

        incident = self.active_incidents.get(key)

        if incident is None:
            return False

        incident.evidence.update(evidence)

        return True

    def acknowledge(
        self,
        incident_id: UUID
    ) -> bool:

        for incident in self.active_incidents.values():

            if incident.incident_id == incident_id:

                incident.acknowledged = True

                return True

        return False

    def confirm_recovery(
        self,
        incident_id: UUID
    ) -> SafetyEvent | None:

        now = time.monotonic()

        for key, incident in list(
            self.active_incidents.items()
        ):

            if incident.incident_id != incident_id:
                continue

            policy = self.policies[
                incident.anomaly_type
            ]

            if incident.condition_present:
                return None

            if (
                incident.normal_count
                < policy.recovery_samples
            ):
                return None

            if (
                now - incident.last_sample_monotonic
                >= self.stale_after_seconds
            ):
                return None

            # Fall incidents require post-fall recovery evidence.

            if incident.anomaly_type == "fall":

                if not incident.evidence.get(
                    "recovery_candidate", False
                ):
                    return None

            event = self._build_event(
                incident,
                IncidentStatus.RESOLVED,
                now
            )

            del self.active_incidents[key]

            return event

        return None


def load_worker_policies():

    recovery_samples = int(
        os.getenv("RECOVERY_SAMPLES", "3")
    )

    return {

        "fall": IncidentPolicy(

            update_interval=float(
                os.getenv("FALL_UPDATE_INTERVAL", "15")
            ),

            escalation_seconds=float(
                os.getenv("FALL_ESCALATION_SECONDS", "60")
            ),

            recovery_samples=recovery_samples,

            manual_resolution=True
        ),

        "thermal": IncidentPolicy(

            update_interval=float(
                os.getenv("THERMAL_UPDATE_INTERVAL", "15")
            ),

            escalation_seconds=float(
                os.getenv("THERMAL_ESCALATION_SECONDS", "60")
            ),

            recovery_samples=recovery_samples
        ),

        "proximity": IncidentPolicy(

            update_interval=float(
                os.getenv("PROXIMITY_UPDATE_INTERVAL", "30")
            ),

            escalation_seconds=float(
                os.getenv("PROXIMITY_ESCALATION_SECONDS", "60")
            ),

            recovery_samples=recovery_samples
        )
    }
