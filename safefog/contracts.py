from datetime import datetime, timedelta, timezone
from typing import Annotated, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from . import config as cfg

Identity = Annotated[str, Field(pattern=r"^[A-Za-z0-9_-]{1,32}$")]
Unit = Annotated[float, Field(ge=0, le=1)]
Axis = Annotated[float, Field(ge=-100, le=100)]


def utc():
    return datetime.now(timezone.utc)


class Contract(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, allow_inf_nan=False, frozen=True)

    @field_validator("*")
    @classmethod
    def utc_only(cls, value):
        if isinstance(value, datetime) and value.utcoffset() != timedelta(0):
            raise ValueError("timestamp must be UTC")
        return value


class Measurement(Contract):
    zone_id: Identity
    measurement_id: UUID
    timestamp: datetime
    sequence_number: Annotated[int, Field(ge=0)]
    simulated: Literal[True]
    sensor_quality: Unit
    experiment_id: Identity
    sample_hz: Annotated[float, Field(gt=0, le=10)]


class Worker(Measurement):
    worker_id: Identity
    badge_id: Identity
    units: Literal["m/s²,rad/s,°C,m,%"]
    acceleration_x: Axis
    acceleration_y: Axis
    acceleration_z: Axis
    angular_velocity_x: Axis
    angular_velocity_y: Axis
    angular_velocity_z: Axis
    measured_temperature_c: Annotated[float, Field(ge=0, le=100)]
    distance_to_machine_m: Annotated[float, Field(ge=0, le=100)]
    battery_level: Annotated[float, Field(ge=0, le=100)]


class Environment(Measurement):
    station_id: Identity
    units: Literal["index[0,1],°C,%"]
    gas: Unit
    smoke: Unit
    ambient_temperature_c: Annotated[float, Field(ge=-40, le=150)]
    humidity: Annotated[float, Field(ge=0, le=100)]
    flame: bool


class WorkerFeatures(Contract):
    temp_mean: float
    temp_max: float
    temp_slope: float
    temp_std: float
    thermal: Unit
    acceleration: float
    acceleration_max: float
    gyroscope: float
    gyro_std: float
    dynamic: float
    activity: float
    activity_trend: float
    activity_std: float
    inactivity_s: float
    proximity_min: float
    proximity_trend: float
    battery_level: float


class EnvironmentFeatures(Contract):
    gas_mean: Unit
    gas_max: Unit
    gas_slope: float
    gas_std: float
    gas: Unit
    smoke_mean: Unit
    smoke_max: Unit
    smoke_slope: float
    smoke_std: float
    smoke: Unit
    ambient_c: float
    ambient_slope: float
    humidity: float
    flame: bool


class Context(Contract):
    schema_version: Literal[1]
    context_id: UUID
    source: Literal["fog1", "fog2"]
    entity_type: Literal["worker", "environment"]
    entity_id: Identity
    zone_id: Identity
    experiment_id: Identity
    window_start: datetime
    window_end: datetime
    published_at: datetime
    sample_count: Annotated[int, Field(ge=1, le=600)]
    completeness: Unit
    data_quality: Unit
    units: Literal["m/s²,rad/s,°C,m,%", "index[0,1],°C,%"]
    configuration_version: str
    features: WorkerFeatures | EnvironmentFeatures
    active_local_hazards: list[Literal["fall", "immobilization", "thermal", "proximity", "gas", "smoke", "fire", "heat"]]
    simulated: Literal[True]

    @model_validator(mode="after")
    def consistent(self):
        expected = ("fog1", "worker", cfg.WORKER_UNITS, WorkerFeatures) if self.source == "fog1" else (
            "fog2", "environment", cfg.ENV_UNITS, EnvironmentFeatures
        )
        if (self.source, self.entity_type, self.units, type(self.features)) != expected:
            raise ValueError("incompatible source, features or units")
        if not self.window_start <= self.window_end <= self.published_at:
            raise ValueError("invalid context window")
        if (self.window_end - self.window_start).total_seconds() > 60:
            raise ValueError("context window exceeds 60 seconds")
        return self


class Experiment(Contract):
    experiment_id: Identity = "baseline"
    scenario: Identity = "normal"
    start: float = 0.0
    duration: Annotated[float, Field(ge=10, le=300)] = 35.0
    seed: Annotated[int, Field(ge=0, le=2**31 - 1)] = 42
    worker: Identity | None = None
    station: Identity | None = None
    zone: Identity = "A1"
    paused_at: float | None = None


class Event(Contract):
    event_id: UUID
    source: Literal["fog1", "fog2", "collaborative"]
    entity_id: Identity
    zone_id: Identity
    experiment_id: Identity
    hazard_type: Identity
    severity: Literal["WARNING", "HIGH", "CRITICAL"]
    status: Literal["DETECTED", "ONGOING", "ESCALATED", "RESOLVED", "INSUFFICIENT_DATA"]
    detected_at: datetime
    updated_at: datetime
    supporting_evidence: dict
    simulated: Literal[True]
    incident_id: UUID | None = None
    alert_id: UUID | None = None
    risk_type: Identity | None = None
    risk_score: Unit | None = None
    explanation: str | None = None
    configuration_version: str = cfg.VERSION
    supporting_context_ids: list[str] = Field(default_factory=list)
    contributing_nodes: list[str] = Field(default_factory=list)
    contributing_entities: list[str] = Field(default_factory=list)
    local_hazards_detected: list[str] = Field(default_factory=list)

