"""Deterministic measurement generator shared by runtime and offline evaluation."""
import random
from uuid import NAMESPACE_URL, uuid5

from . import config as cfg
from .contracts import Environment, Worker

# Pairs of worker and station measurement profiles. Faults are implemented at transport.
SCENARIOS = {
    "normal": ("normal", "normal"),
    "worker_only": ("contextual_thermal_rise", "normal"),
    "gas_only": ("normal", "contextual_gas_rise"),
    "combustion": ("contextual_thermal_rise", "contextual_combustion_rise"),
    "escalation": ("contextual_thermal_escalation", "contextual_combustion_escalation"),
    "recovery": ("contextual_thermal_recovery", "contextual_combustion_recovery"),
    "inactivity": ("contextual_activity_decline", "normal"),
    "gas_exposure": ("contextual_activity_decline", "contextual_gas_rise"),
    "thermal_stress": ("active_warm", "warm_humid"),
    "industrial_emergency": ("fall_immobile", "fire_hazard"),
    "different_zone": ("contextual_thermal_rise", "contextual_combustion_rise"),
    "incompatible_time": ("contextual_thermal_rise", "contextual_combustion_rise"),
    "missing_samples": ("contextual_thermal_rise", "contextual_combustion_rise"),
    "duplicates": ("contextual_thermal_rise", "contextual_combustion_rise"),
    "bridge_interruption": ("fall_recovery", "fire_hazard"),
    "bridge_restoration": ("contextual_thermal_rise", "contextual_combustion_rise"),
}
for name in ("fall", "fall_immobile", "fall_recovery", "thermal_hazard", "proximity_hazard",
             "contextual_thermal_rise", "contextual_activity_decline", "contextual_thermal_recovery",
             "contextual_thermal_escalation"):
    SCENARIOS[name] = (name, "normal")
for name in ("gas_hazard", "smoke_hazard", "fire_hazard", "environmental_heat", "contextual_gas_rise",
             "contextual_combustion_rise", "contextual_combustion_recovery", "contextual_combustion_escalation"):
    SCENARIOS[name] = ("normal", name)


def measurement(role, entity, zone, timestamp, seq, experiment, t, scenario, seed, hz):
    profile = SCENARIOS[scenario][role]
    active = t >= 0
    if scenario == "different_zone" and role == 1:
        zone = "B1" if zone == "A1" else "A1"
    if scenario == "incompatible_time":
        # Disjoint physical episodes, while sampling continues in both zones.
        t = t if role == 0 else t - 26
        active = 0 <= t < 12
    if scenario == "missing_samples" and role == 1 and active and int(t) % 7 != 0:
        return None
    if not active:
        profile = "normal"
    noise = random.Random(f"{seed}:{entity}:{int(t * hz + 0.01)}")
    ramp = max(0, min(1, (t - 1) / 13))
    recovery = max(0, min(1, (27 - t) / 8))
    if profile.endswith("_recovery") and profile != "fall_recovery":
        ramp *= recovery
    boost = max(0, min(1, (t - 19) / 7))
    base = dict(
        zone_id=zone, timestamp=timestamp, sequence_number=seq, experiment_id=experiment,
        measurement_id=uuid5(NAMESPACE_URL, f"{role}/{entity}/{timestamp.isoformat()}/{seq}"),
        sensor_quality=0.98, simulated=True, sample_hz=hz,
    )
    if role == 0:
        movement = noise.uniform(0.30, 0.70)
        rotation = movement * 0.38
        temp, distance = 33.0, 2.6
        if profile.startswith("contextual_thermal"):
            temp += 6.7 * ramp
            if profile.endswith("_escalation"):
                temp += 5 * boost
        if profile == "thermal_hazard":
            temp += 12 * ramp
        if profile == "proximity_hazard":
            distance -= 2.25 * ramp
        if profile == "active_warm":
            temp += 6.5 * ramp
            movement = 2.2
        if profile == "contextual_activity_decline":
            movement = max(0.22, 2.8 - 2.7 * ramp) + (0.25 if int(t) % 3 == 0 else 0)
        if profile.startswith("fall"):
            if 7 <= t < 8.2:
                movement, rotation = 20, 5
            elif 8.2 <= t and (profile == "fall_immobile" or profile == "fall_recovery" and t < 18):
                movement, rotation = 0.02, 0.02
        return Worker(**base, worker_id=entity, badge_id=f"B-{entity}"[:32], units=cfg.WORKER_UNITS,
                      acceleration_x=movement * 0.4, acceleration_y=-movement * 0.2,
                      acceleration_z=9.81 + movement, angular_velocity_x=rotation,
                      angular_velocity_y=rotation * 0.15, angular_velocity_z=0.0,
                      measured_temperature_c=temp + noise.uniform(-0.08, 0.08),
                      distance_to_machine_m=distance + noise.uniform(-0.03, 0.03), battery_level=96.0)
    gas, smoke, temp, humidity, flame = 0.14, 0.1, 26.0, 45.0, False
    if profile.startswith("contextual_combustion"):
        gas += 0.56 * ramp
        smoke += 0.55 * ramp
        temp += 7 * ramp
        if profile.endswith("_escalation"):
            gas += 0.24 * boost
            smoke += 0.25 * boost
    if profile == "contextual_gas_rise":
        gas += 0.57 * ramp
    if profile == "gas_hazard":
        gas += 0.79 * ramp
    if profile == "smoke_hazard":
        smoke += 0.84 * ramp
    if profile == "fire_hazard" and t >= 6:
        gas, smoke, temp, humidity, flame = 0.90, 0.94, 54.0, 30.0, True
    if profile == "warm_humid":
        temp += 15 * ramp
        humidity += 35 * ramp
    if profile == "environmental_heat":
        temp += 26 * ramp
    return Environment(**base, station_id=entity, units=cfg.ENV_UNITS,
                       gas=gas + noise.uniform(-0.008, 0.008), smoke=smoke + noise.uniform(-0.008, 0.008),
                       ambient_temperature_c=temp + noise.uniform(-0.08, 0.08), humidity=humidity, flame=flame)

