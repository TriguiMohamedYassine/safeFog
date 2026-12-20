import unittest

from unittest.mock import patch
from uuid import uuid4

from incident_manager import (
    IncidentManager,
    IncidentPolicy
)

from schemas import IncidentStatus


class TestIncidentManager(unittest.TestCase):

    def setUp(self):

        self.manager = IncidentManager(

            source="fog1",

            policies={

                "fall": IncidentPolicy(
                    update_interval=15,
                    escalation_seconds=60,
                    recovery_samples=3,
                    manual_resolution=True
                ),

                "thermal": IncidentPolicy(
                    update_interval=15,
                    escalation_seconds=60,
                    recovery_samples=3
                )
            }
        )

        self.fall = {

            "fall": {

                "event_type": "fall_detected",

                "severity": "critical",

                "description": "Potential worker fall",

                "evidence": {
                    "acceleration_magnitude": 28.5
                }
            }
        }

        self.thermal = {

            "thermal": {

                "event_type": "thermal_hazard",

                "severity": "critical",

                "description": "High temperature",

                "evidence": {
                    "max_temperature": 75.0
                }
            }
        }

    def measure(self, anomalies, clock):

        with patch(
            "incident_manager.time.monotonic",
            return_value=clock
        ):

            return self.manager.process_measurement(

                entity_id="W001",
                entity_type="worker",
                zone="A1",

                anomalies=anomalies,

                message_id=uuid4(),
                simulated=True
            )

    def tick(self, clock):

        with patch(
            "incident_manager.time.monotonic",
            return_value=clock
        ):

            return self.manager.tick()

    def test_normal_measurement(self):

        events = self.measure({}, 100)

        self.assertEqual(len(events), 0)

    def test_initial_detection(self):

        events = self.measure(self.fall, 100)

        self.assertEqual(len(events), 1)

        self.assertEqual(
            events[0].status,
            IncidentStatus.DETECTED
        )

    def test_duplicate_alert_suppression(self):

        self.measure(self.fall, 100)

        events = self.measure(self.fall, 101)

        self.assertEqual(len(events), 0)

    def test_periodic_update(self):

        initial = self.measure(self.fall, 100)[0]

        self.assertEqual(len(self.tick(114)), 0)

        events = self.tick(115)

        self.assertEqual(len(events), 1)

        self.assertEqual(
            events[0].status,
            IncidentStatus.ONGOING
        )

        self.assertEqual(
            initial.incident_id,
            events[0].incident_id
        )

        self.assertNotEqual(
            initial.event_id,
            events[0].event_id
        )

    def test_escalation(self):

        self.measure(self.fall, 100)

        events = self.tick(160)

        self.assertEqual(
            events[0].status,
            IncidentStatus.ESCALATED
        )

        self.assertTrue(events[0].escalated)

        self.assertEqual(len(self.tick(161)), 0)

    def test_updates_after_escalation(self):

        self.measure(self.fall, 100)

        self.tick(160)

        events = self.tick(175)

        self.assertEqual(
            events[0].status,
            IncidentStatus.ONGOING
        )

        self.assertTrue(events[0].escalated)

    def test_thermal_recovery(self):

        self.measure(self.thermal, 100)

        self.assertEqual(
            len(self.measure({}, 101)), 0
        )

        self.assertEqual(
            len(self.measure({}, 102)), 0
        )

        events = self.measure({}, 103)

        self.assertEqual(
            events[0].status,
            IncidentStatus.RESOLVED
        )

        self.assertEqual(
            len(self.manager.active_incidents), 0
        )

    def test_fall_not_automatically_resolved(self):

        self.measure(self.fall, 100)

        self.measure({}, 101)
        self.measure({}, 102)

        events = self.measure({}, 103)

        self.assertEqual(len(events), 0)

        self.assertEqual(
            len(self.manager.active_incidents), 1
        )

    def test_manual_fall_resolution(self):

        initial = self.measure(self.fall, 100)[0]

        self.measure({}, 101)
        self.measure({}, 102)
        self.measure({}, 103)

        with patch(
            "incident_manager.time.monotonic",
            return_value=104
        ):

            event = self.manager.confirm_recovery(
                initial.incident_id
            )

            self.assertIsNone(event)

            self.manager.update_evidence(
                entity_id="W001",
                entity_type="worker",
                zone="A1",
                anomaly_type="fall",
                evidence={
                    "recovery_candidate": True,
                    "post_fall_state": "RECOVERY_CANDIDATE"
                }
            )

            event = self.manager.confirm_recovery(
                initial.incident_id
            )

        self.assertIsNotNone(event)

        self.assertEqual(
            event.status,
            IncidentStatus.RESOLVED
        )

    def test_stale_sensor_data(self):

        self.measure(self.fall, 100)

        events = self.tick(115)

        self.assertTrue(
            events[0].evidence["sensor_data_stale"]
        )

    def test_multiple_simultaneous_incidents(self):

        anomalies = {
            **self.fall,
            **self.thermal
        }

        events = self.measure(anomalies, 100)

        self.assertEqual(len(events), 2)

        self.assertEqual(
            len(self.manager.active_incidents), 2
        )

    def test_new_incident_after_recovery(self):

        initial = self.measure(
            self.thermal, 100
        )[0]

        self.measure({}, 101)
        self.measure({}, 102)
        self.measure({}, 103)

        new = self.measure(
            self.thermal, 104
        )[0]

        self.assertNotEqual(
            initial.incident_id,
            new.incident_id
        )


if __name__ == "__main__":

    unittest.main()
