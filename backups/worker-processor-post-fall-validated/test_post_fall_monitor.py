import unittest

from types import SimpleNamespace
from unittest.mock import patch

from post_fall_monitor import PostFallMonitor


class TestPostFallMonitor(unittest.TestCase):

    def setUp(self):

        self.monitor = PostFallMonitor()

    def measurement(
        self,
        accel,
        gyro,
        worker_id="W001"
    ):

        return SimpleNamespace(

            worker_id=worker_id,

            zone="A1",

            sensors=SimpleNamespace(

                accelerometer=SimpleNamespace(
                    x=accel[0],
                    y=accel[1],
                    z=accel[2]
                ),

                gyroscope=SimpleNamespace(
                    x=gyro[0],
                    y=gyro[1],
                    z=gyro[2]
                )
            )
        )

    def analyze(
        self,
        clock,
        accel,
        gyro,
        impact=False,
        worker_id="W001"
    ):

        with patch(
            "post_fall_monitor.time.monotonic",
            return_value=clock
        ):

            return self.monitor.analyze(

                self.measurement(
                    accel,
                    gyro,
                    worker_id
                ),

                impact_detected=impact
            )

    def impact(self, clock=100):

        return self.analyze(
            clock,
            (18, 12, 20),
            (4, 4, 4),
            impact=True
        )

    def test_no_active_fall(self):

        result = self.analyze(
            100,
            (0, 0, 9.81),
            (0, 0, 0)
        )

        self.assertIsNone(result)

    def test_impact_detection(self):

        result = self.impact()

        self.assertEqual(
            result["post_fall_state"],
            "IMPACT"
        )

        self.assertIsNone(
            result["orientation_degrees"]
        )

    def test_horizontal_orientation(self):

        self.impact()

        result = self.analyze(
            101,
            (9.81, 0, 0),
            (0, 0, 0)
        )

        self.assertEqual(
            result["estimated_posture"],
            "HORIZONTAL"
        )

        self.assertAlmostEqual(
            result["orientation_degrees"],
            90.0
        )

    def test_immobility(self):

        self.impact()

        for clock in range(101, 107):

            result = self.analyze(
                clock,
                (9.81, 0, 0),
                (0, 0, 0)
            )

        self.assertEqual(
            result["post_fall_state"],
            "IMMOBILE"
        )

        self.assertFalse(
            result["recovery_candidate"]
        )

    def test_worker_movement(self):

        self.impact()

        result = self.analyze(
            101,
            (3, 2, 10),
            (1, 1, 1)
        )

        self.assertEqual(
            result["post_fall_state"],
            "MOVING"
        )

    def test_upright_recovery_candidate(self):

        self.impact()

        for clock in range(101, 107):

            result = self.analyze(
                clock,
                (0, 0, 9.81),
                (0, 0, 0)
            )

        self.assertEqual(
            result["post_fall_state"],
            "RECOVERY_CANDIDATE"
        )

        self.assertTrue(
            result["recovery_candidate"]
        )

    def test_interrupted_recovery(self):

        self.impact()

        self.analyze(
            101,
            (0, 0, 9.81),
            (0, 0, 0)
        )

        result = self.analyze(
            110,
            (0, 0, 9.81),
            (0, 0, 0)
        )

        self.assertFalse(
            result["recovery_candidate"]
        )

        self.assertEqual(
            result["upright_seconds"],
            0
        )

    def test_recovery_reset_after_movement(self):

        self.impact()

        for clock in range(101, 107):

            self.analyze(
                clock,
                (0, 0, 9.81),
                (0, 0, 0)
            )

        result = self.analyze(
            107,
            (3, 2, 10),
            (1, 1, 1)
        )

        self.assertFalse(
            result["recovery_candidate"]
        )

    def test_multiple_workers(self):

        self.impact()

        result = self.analyze(
            101,
            (0, 0, 9.81),
            (0, 0, 0),
            worker_id="W002"
        )

        self.assertIsNone(result)

    def test_clear_context(self):

        self.impact()

        self.monitor.clear("W001", "A1")

        self.assertFalse(
            self.monitor.is_monitoring(
                "W001", "A1"
            )
        )


if __name__ == "__main__":

    unittest.main()
