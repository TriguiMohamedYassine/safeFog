from collections import Counter, OrderedDict, deque
from datetime import timedelta
from statistics import median
from uuid import NAMESPACE_URL, uuid5

import numpy as np

from . import config as cfg
from .contracts import Context, EnvironmentFeatures, WorkerFeatures

MEDIAN = cfg.number("MEDIAN_WINDOW", 3)
ALPHA = cfg.number("EMA_ALPHA", 0.4)
PERSISTENCE = cfg.number("LOCAL_PERSISTENCE", 2)


def clamp(value):
    return max(0.0, min(1.0, value))


def slope(x, values):
    centered = x - x.mean()
    denominator = centered @ centered
    return float(centered @ (values - values.mean()) / denominator) if denominator else 0.0


def smooth(values):
    history = deque(maxlen=MEDIAN)
    current = values[0]
    filtered = []
    for value in values:
        history.append(value)
        current = ALPHA * median(history) + (1 - ALPHA) * current
        filtered.append(current)
    return np.array(filtered)


class Stream:
    def __init__(self, measurement):
        self.window = deque(maxlen=600)
        self.measurement = measurement
        self.counts = Counter()
        self.active = set()
        self.publication = None
        self.fall_at = None
        self.still_at = None

    def reset_window(self):
        self.window.clear()
        self.counts.clear()
        self.still_at = self.fall_at = None


class LocalProcessor:
    def __init__(self, source, store):
        self.source = source
        self.worker = source == "fog1"
        self.store = store
        self.streams = OrderedDict()
        self.seen = OrderedDict()
        self.metrics = Counter()

    def ingest(self, reading, topic, now):
        self.metrics["received"] += 1
        identity = reading.worker_id if self.worker else reading.station_id
        branch = "workers" if self.worker else "environment"
        if topic != f"factory/raw/{self.source}/{branch}/{identity}":
            self.metrics["identity_conflict"] += 1
            return None
        age = (now - reading.timestamp).total_seconds()
        if not -0.5 <= age <= cfg.MAX_AGE or reading.sensor_quality < cfg.MIN_QUALITY:
            self.metrics["rejected"] += 1
            return None
        if reading.measurement_id in self.seen:
            label = "duplicates" if self.seen[reading.measurement_id] == reading else "identity_conflict"
            self.metrics[label] += 1
            return None
        stream = self.streams.get(identity)
        if stream:
            last = stream.measurement
            if reading.timestamp <= last.timestamp or reading.sequence_number <= last.sequence_number:
                self.metrics["out_of_order"] += 1
                return None
            if self.worker and reading.badge_id != last.badge_id:
                self.metrics["identity_conflict"] += 1
                return None
            if last.zone_id != reading.zone_id or last.experiment_id != reading.experiment_id:
                self.resolve_previous(last, identity, now)
                stream = Stream(reading)
            elif reading.timestamp - last.timestamp > timedelta(seconds=max(cfg.MAX_GAP, 2.5 / reading.sample_hz)):
                self.metrics["sample_gaps"] += 1
                stream.reset_window()
            self.metrics["missing_samples"] += reading.sequence_number - last.sequence_number - 1
        else:
            stream = Stream(reading)
        stream.measurement = reading
        self.streams[identity] = stream
        self.streams.move_to_end(identity)
        if len(self.streams) > 128:
            self.streams.popitem(last=False)
        self.seen[reading.measurement_id] = reading
        if len(self.seen) > 4096:
            self.seen.popitem(last=False)
        self.metrics["accepted"] += 1

        stream.window.append(reading)
        while (reading.timestamp - stream.window[0].timestamp).total_seconds() > cfg.WINDOW:
            stream.window.popleft()
        times = np.array([(item.timestamp - stream.window[0].timestamp).total_seconds() for item in stream.window])
        features, outcomes = self.worker_features(stream, times) if self.worker else self.environment_features(stream, times)
        self.update_incidents(reading, identity, stream, outcomes, features, now)
        if len(stream.window) < cfg.MIN_SAMPLES or (
            stream.publication and (reading.timestamp - stream.publication).total_seconds() < cfg.INTERVAL - 0.02
        ):
            return None
        stream.publication = reading.timestamp
        completeness = min(1.0, len(stream.window) / max(1, round(times[-1] * reading.sample_hz) + 1))
        self.metrics["contexts"] += 1
        return Context(
            schema_version=1, context_id=uuid5(NAMESPACE_URL, str(reading.measurement_id) + "/context"),
            source=self.source, entity_type="worker" if self.worker else "environment", entity_id=identity,
            zone_id=reading.zone_id, experiment_id=reading.experiment_id, window_start=stream.window[0].timestamp,
            window_end=reading.timestamp, published_at=max(now, reading.timestamp), sample_count=len(stream.window),
            completeness=completeness, data_quality=float(np.mean([m.sensor_quality for m in stream.window])),
            units=cfg.WORKER_UNITS if self.worker else cfg.ENV_UNITS, configuration_version=cfg.VERSION,
            features=features, active_local_hazards=sorted(stream.active), simulated=True,
        )

    def attributes(self, reading, identity, hazard):
        return dict(source=self.source, entity_id=identity, zone_id=reading.zone_id,
                    experiment_id=reading.experiment_id, hazard_type=hazard)

    def resolve_previous(self, reading, identity, now):
        for event in self.store.current(open_only=True):
            if event.entity_id == identity and event.experiment_id == reading.experiment_id and event.zone_id == reading.zone_id:
                key = f"{identity}/{reading.zone_id}/{reading.experiment_id}/{event.hazard_type}"
                self.store.apply(key, self.attributes(reading, identity, event.hazard_type), "RESOLVED", event.severity,
                                 now, {"reason": "simulation or zone changed"})

    def update_incidents(self, reading, identity, stream, outcomes, features, now):
        for hazard, (trigger, clear, critical, immediate) in outcomes.items():
            key = f"{identity}/{reading.zone_id}/{reading.experiment_id}/{hazard}"
            if hazard not in stream.counts:
                row = self.store.db.execute("SELECT payload FROM current WHERE key=?", (key,)).fetchone()
                if row and '"RESOLVED"' not in row[0]:
                    stream.active.add(hazard)
            count = stream.counts[hazard]
            stream.counts[hazard] = (max(0, count) + 1 if trigger else
                                     min(0, count) - 1 if clear else 0)
            state = None
            if trigger and (immediate or stream.counts[hazard] >= PERSISTENCE or hazard in stream.active):
                state = "DETECTED"
                stream.active.add(hazard)
            elif stream.counts[hazard] <= -PERSISTENCE and hazard in stream.active:
                state = "RESOLVED"
                stream.active.remove(hazard)
            if state:
                event = self.store.apply(key, self.attributes(reading, identity, hazard), state,
                                         "CRITICAL" if critical else "HIGH", now, features.model_dump())
                self.metrics["event_transitions"] += int(event is not None)

    def worker_features(self, stream, times):
        rows = stream.window
        last = rows[-1]
        acceleration = np.linalg.norm([(m.acceleration_x, m.acceleration_y, m.acceleration_z) for m in rows], axis=1)
        gyro = np.linalg.norm([(m.angular_velocity_x, m.angular_velocity_y, m.angular_velocity_z) for m in rows], axis=1)
        dynamic = np.abs(acceleration - 9.81)
        activity = smooth(dynamic)
        temp = np.array([m.measured_temperature_c for m in rows])
        distance = np.array([m.distance_to_machine_m for m in rows])
        fall = bool(acceleration[-1] >= cfg.LIMITS["impact"] and gyro[-1] >= cfg.LIMITS["rotation"])
        if fall:
            stream.fall_at = last.timestamp
        if dynamic[-1] < 0.13:
            stream.still_at = stream.still_at or last.timestamp
        else:
            stream.still_at = None
        inactive = (last.timestamp - stream.still_at).total_seconds() if stream.still_at else 0.0
        after_fall = (last.timestamp - stream.fall_at).total_seconds() if stream.fall_at else float("inf")
        immobile = after_fall <= 120 and inactive >= 4
        f = WorkerFeatures(temp_mean=float(temp.mean()), temp_max=float(temp.max()), temp_slope=slope(times, temp),
                           temp_std=float(temp.std()), thermal=clamp((float(temp[-3:].mean()) - 33) / 8.5),
                           acceleration=float(acceleration[-3:].mean()), acceleration_max=float(acceleration.max()),
                           gyroscope=float(gyro[-3:].mean()), gyro_std=float(gyro.std()),
                           dynamic=float(dynamic[-3:].mean()), activity=float(activity[-3:].mean()),
                           activity_trend=slope(times, activity), activity_std=float(activity.std()),
                           inactivity_s=inactive, proximity_min=float(distance.min()),
                           proximity_trend=slope(times, distance), battery_level=last.battery_level)
        temp_limit, distance_limit = cfg.LIMITS["thermal"], cfg.LIMITS["proximity"]
        return f, {
            "fall": (fall, after_fall >= 18 and not immobile, True, True),
            "immobilization": (immobile, dynamic[-1] >= 0.25, True, True),
            "thermal": (temp[-1] >= temp_limit, temp[-1] < temp_limit - 1, temp[-1] >= temp_limit + 2, False),
            "proximity": (distance[-1] <= distance_limit, distance[-1] > distance_limit + 0.2,
                          distance[-1] < distance_limit * 0.6, False),
        }

    def environment_features(self, stream, times):
        rows = stream.window
        last = rows[-1]
        gas_raw, smoke_raw = [m.gas for m in rows], [m.smoke for m in rows]
        gas, smoke = smooth(gas_raw), smooth(smoke_raw)
        temp = np.array([m.ambient_temperature_c for m in rows])
        f = EnvironmentFeatures(gas_mean=float(gas.mean()), gas_max=float(gas.max()),
                                gas_slope=slope(times, gas), gas_std=float(gas.std()),
                                gas=clamp(float(gas[-1]) / cfg.LIMITS["gas"]), smoke_mean=float(smoke.mean()),
                                smoke_max=float(smoke.max()), smoke_slope=slope(times, smoke),
                                smoke_std=float(smoke.std()), smoke=clamp(float(smoke[-1]) / cfg.LIMITS["smoke"]),
                                ambient_c=float(smooth(temp)[-1]), ambient_slope=slope(times, temp),
                                humidity=float(np.mean([m.humidity for m in rows])), flame=last.flame)
        gas_now, smoke_now = median(gas_raw[-MEDIAN:]), median(smoke_raw[-MEDIAN:])
        limit = cfg.LIMITS
        return f, {
            "gas": (gas_now >= limit["gas"], gas_now < limit["gas"] - 0.08, gas_now >= 0.90, False),
            "smoke": (smoke_now >= limit["smoke"], smoke_now < limit["smoke"] - 0.08, smoke_now >= 0.90, False),
            "fire": (last.flame, not last.flame, True, True),
            "heat": (last.ambient_temperature_c >= limit["heat"], last.ambient_temperature_c < limit["heat"] - 2,
                     last.ambient_temperature_c >= limit["heat"] + 5, False),
        }

