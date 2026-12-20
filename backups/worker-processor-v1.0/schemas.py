
from datetime import datetime
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, Field, ConfigDict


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
