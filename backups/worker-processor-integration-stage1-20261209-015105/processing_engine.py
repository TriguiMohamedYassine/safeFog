import os
import math
import logging

from uuid import UUID

from detector import detect_anomalies

from schemas import (
    WorkerMeasurement,
    IncidentStatus
)

from incident_manager import (
    IncidentManager,
    load_worker_policies
)

from post_fall_monitor import PostFallMonitor


logger = logging.getLogger(__name__)


class ProcessingEngine:

    EVENT_TOPIC_MAPPING = {
        "fall_detected": "fall",
        "thermal_hazard": "thermal",
        "proximity_hazard": "proximity"
    }

    def __init__(self, store, source="fog1"):

        self.store = store
        self.source = source

        self.failed = False

        stale_after = float(
            os.getenv(
                "SENSOR_DATA_STALE_SECONDS",
                "5"
            )
        )

        if (
            not math.isfinite(stale_after)
            or stale_after <= 0
        ):
            raise ValueError(
                "Invalid sensor freshness threshold"
            )

        self.manager = IncidentManager(
            source=source,
            policies=load_worker_policies(),
            stale_after_seconds=stale_after
        )

        self.post_fall = PostFallMonitor()

        self.restore_state()

    def restore_state(self):

        restored = (
            self.store.restore_active_incidents(
                self.manager
            )
        )

        for incident in (
            self.manager.active_incidents.values()
        ):

            if incident.anomaly_type == "fall":

                self.post_fall.start(
                    incident.entity_id,
                    incident.zone
                )

        logger.info(
            "RESTORED INCIDENTS | count=%s",
            restored
        )

    def ensure_healthy(self):

        if self.failed:

            raise RuntimeError(
                "Processing engine requires restart "
                "after a failed operation"
            )

    def event_topic(self, event):

        anomaly_type = (
            self.EVENT_TOPIC_MAPPING[
                event.event_type
            ]
        )

        return (
            f"factory/events/"
            f"{self.source}/{anomaly_type}"
        )

    def commit(self, events, message_id=None, measurement=None):

        publications = [
            (
                event,
                self.event_topic(event)
            )
            for event in events
        ]

        self.store.commit_cycle(
            self.manager,
            publications,
            message_id=message_id,
            measurement=measurement
        )

        for event in events:

            logger.info(
                "EVENT STORED | "
                "incident=%s | event=%s | "
                "status=%s",
                event.incident_id,
                event.event_id,
                event.status.value
            )

    def process_payload(self, payload):

        self.ensure_healthy()

        # Invalid payloads must not corrupt
        # the engine state.
        measurement = (
            WorkerMeasurement.model_validate_json(
                payload
            )
        )

        try:

            if self.store.is_processed(
                measurement.message_id
            ):

                logger.info(
                    "DUPLICATE | message=%s",
                    measurement.message_id
                )

                return []

            anomalies = detect_anomalies(
                measurement
            )

            events = (
                self.manager.process_measurement(
                    entity_id=measurement.worker_id,
                    entity_type="worker",
                    zone=measurement.zone,
                    anomalies=anomalies,
                    message_id=measurement.message_id,
                    simulated=measurement.simulated
                )
            )

            evidence = self.post_fall.analyze(
                measurement,
                impact_detected=(
                    "fall" in anomalies
                )
            )

            if evidence is not None:

                self.manager.update_evidence(
                    entity_id=measurement.worker_id,
                    entity_type="worker",
                    zone=measurement.zone,
                    anomaly_type="fall",
                    evidence=evidence
                )

                # Include post-fall evidence
                # in the initial detection event.
                for event in events:

                    if (
                        event.event_type
                        == "fall_detected"
                        and event.status
                        == IncidentStatus.DETECTED
                    ):

                        event.evidence.update(
                            evidence
                        )

            # Incident state, events and the
            # measurement ID are stored atomically.
            self.commit(
                events,
                message_id=measurement.message_id,
                measurement=measurement
            )

            logger.info(
                "PROCESSED | worker=%s | "
                "zone=%s | anomalies=%s",
                measurement.worker_id,
                measurement.zone,
                list(anomalies.keys())
            )

            return events

        except Exception:

            self.failed = True

            logger.exception(
                "Processing failed; "
                "restart required"
            )

            raise

    def tick(self):

        self.ensure_healthy()

        try:

            events = self.manager.tick()

            if events:

                self.commit(events)

            return events

        except Exception:

            self.failed = True

            logger.exception(
                "Incident scheduling failed"
            )

            raise

    def acknowledge(self, incident_id):

        self.ensure_healthy()

        incident_id = UUID(str(incident_id))

        try:

            acknowledged = (
                self.manager.acknowledge(
                    incident_id
                )
            )

            if acknowledged:

                self.commit([])

                logger.info(
                    "INCIDENT ACKNOWLEDGED | "
                    "incident=%s",
                    incident_id
                )

            return acknowledged

        except Exception:

            self.failed = True
            raise

    def confirm_recovery(self, incident_id):

        self.ensure_healthy()

        incident_id = UUID(str(incident_id))

        try:

            event = (
                self.manager.confirm_recovery(
                    incident_id
                )
            )

            if event is None:

                logger.warning(
                    "RECOVERY REJECTED | "
                    "incident=%s",
                    incident_id
                )

                return None

            self.commit([event])

            if event.event_type == "fall_detected":

                self.post_fall.clear(
                    event.worker_id,
                    event.zone
                )

            logger.info(
                "RECOVERY CONFIRMED | incident=%s",
                incident_id
            )

            return event

        except Exception:

            self.failed = True
            raise
