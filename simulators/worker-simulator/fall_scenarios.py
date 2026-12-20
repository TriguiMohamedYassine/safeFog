import random


def generate_fall_sequence(
    elapsed_seconds,
    recover=False
):

    # PHASE 1: Normal standing
    # From 0 to 5 seconds.

    if elapsed_seconds < 5:

        accel = {
            "x": random.uniform(-0.1, 0.1),
            "y": random.uniform(-0.1, 0.1),
            "z": random.uniform(9.7, 9.9)
        }

        gyro = {
            axis: random.uniform(-0.05, 0.05)
            for axis in ("x", "y", "z")
        }

    # PHASE 2: Simulated impact
    # From 5 to 7 seconds.

    elif elapsed_seconds < 7:

        accel = {
            "x": random.uniform(15, 20),
            "y": random.uniform(10, 15),
            "z": random.uniform(15, 22)
        }

        gyro = {
            axis: random.uniform(3, 6)
            for axis in ("x", "y", "z")
        }

    # PHASE 3: Horizontal immobility.

    elif not recover or elapsed_seconds < 30:

        accel = {
            "x": random.uniform(9.7, 9.9),
            "y": random.uniform(-0.1, 0.1),
            "z": random.uniform(-0.1, 0.1)
        }

        gyro = {
            axis: random.uniform(-0.03, 0.03)
            for axis in ("x", "y", "z")
        }

    # PHASE 4: Worker starts moving.

    elif elapsed_seconds < 35:

        accel = {
            "x": random.uniform(2, 5),
            "y": random.uniform(-2, 2),
            "z": random.uniform(8, 11)
        }

        gyro = {
            axis: random.uniform(0.4, 1.2)
            for axis in ("x", "y", "z")
        }

    # PHASE 5: Stable upright position.

    else:

        accel = {
            "x": random.uniform(-0.1, 0.1),
            "y": random.uniform(-0.1, 0.1),
            "z": random.uniform(9.7, 9.9)
        }

        gyro = {
            axis: random.uniform(-0.03, 0.03)
            for axis in ("x", "y", "z")
        }

    return accel, gyro
