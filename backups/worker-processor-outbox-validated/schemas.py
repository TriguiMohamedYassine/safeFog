from enum import Enum
from typing import Any, Literal
from uuid import UUID
from datetime import datetime
from datetime import datetime
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, Field, ConfigDict,AwareDatetime,model_validator


class Vector3(BaseModel):
    model_config = ConfigDict(allow_inf_nan=False)

    x: float
    y: float
    z: float


class ThermalSensor(BaseModel):
    model_config = ConfigDict(allow_inf_nan=False)

    max_temperature: float
    avg_temperature: float


class ProximitySensor(BaseModel):
    distance_mm: int = Field(ge=0)


class RFIDSensor(BaseModel):
    tag_id: str = Field(min_length=1)


class WorkerSensors(BaseModel):
    accelerometer: Vector3
    gyroscope: Vector3
    thermal: ThermalSensor
    proximity: ProximitySensor
    rfid: RFIDSensor


class WorkerMeasurement(BaseModel):
    schema_version: Literal["1.0"]
    message_id: UUID
    timestamp: datetime

    source: str = Field(min_length=1)
    worker_id: str = Field(min_length=1)
    zone: str = Field(min_length=1)

    simulated: bool
    sensors: WorkerSensors
class IncidentStatus(str, Enum):

    DETECTED = "DETECTED"
    ONGOING = "ONGOING"
    ESCALATED = "ESCALATED"
    RESOLVED = "RESOLVED"


class Severity(str, Enum):

    INFO = "info"
    WARNING = "warning"
    CRITICAL = "critical"


class SafetyEvent(BaseModel):

    schema_version: Literal["1.1"] = "1.1"

    event_id: UUID
    incident_id: UUID

    timestamp: AwareDatetime
    incident_started_at: AwareDatetime

    source: str = Field(min_length=1)
    event_type: str = Field(min_length=1)

    status: IncidentStatus
    severity: Severity

    zone: str = Field(min_length=1)

    worker_id: str | None = None
    station_id: str | None = None

    duration_seconds: float = Field(ge=0)
    update_count: int = Field(default=0, ge=0)

    escalated: bool = False
    acknowledged: bool = False

    description: str = Field(min_length=1)

    trigger_message_ids: list[UUID] = Field(
        default_factory=list
    )

    evidence: dict[str, Any] = Field(
        default_factory=dict
    )

    simulated: bool

    @model_validator(mode="after")
    def validate_event(self):

        if bool(self.worker_id) == bool(self.station_id):
            raise ValueError(
                "Exactly one worker_id or station_id is required"
            )

        if self.timestamp < self.incident_started_at:
            raise ValueError(
                "Event timestamp cannot precede incident start"
            )

        if (
            self.status == IncidentStatus.ESCALATED
            and not self.escalated
        ):
            raise ValueError(
                "ESCALATED events require escalated=True"
            )

        return self
