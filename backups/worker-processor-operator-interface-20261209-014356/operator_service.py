import json
import math
import time
import logging

from uuid import UUID

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    model_validator
)

from typing import Literal

from operator_audit import OperatorAudit


logger = logging.getLogger(__name__)


class OperatorRequest(BaseModel):

    model_config = ConfigDict(
        extra="forbid"
    )

    request_id: UUID

    operator_id: str = Field(
        min_length=1,
        max_length=128
    )

    command: Literal[
        "list",
        "inspect",
        "acknowledge",
        "resolve",
        "stats",
        "audit"
    ]

    incident_id: UUID | None = None

    limit: int | None = Field(
        default=None,
        ge=1,
        le=1000
    )

    note: str | None = Field(
        default=None,
        max_length=1000
    )

    verified_recovery: bool = False

    @model_validator(mode="after")
    def validate_command(self):

        requires_incident = (
            self.command in (
                "inspect",
                "acknowledge",
                "resolve"
            )
        )

        if (
            requires_incident
            and self.incident_id is None
        ):

            raise ValueError(
                "Incident ID is required"
            )

        if (
            not requires_incident
            and self.incident_id is not None
        ):

            raise ValueError(
                "Unexpected incident ID"
            )

        if (
            self.limit is not None
            and self.command != "audit"
        ):

            raise ValueError(
                "Limit is only supported by audit"
            )

        if not self.operator_id.strip():

            raise ValueError(
                "Operator ID cannot be empty"
            )

        return self


class CommandRejected(Exception):

    pass


class OperatorService:

    def __init__(
        self,
        engine,
        store,
        outbox=None
    ):

        self.engine = engine
        self.store = store
        self.outbox = outbox

        self.audit = OperatorAudit(
            store
        )

    def find_active(self, incident_id):

        for incident in (
            self.engine.manager
            .active_incidents.values()
        ):

            if (
                incident.incident_id
                == incident_id
            ):

                return incident

        return None

    def summarize(self, incident):

        now = time.monotonic()

        sample_age = max(
            0.0,
            now - incident.last_sample_monotonic
        )

        return {
            "incident_id": str(
                incident.incident_id
            ),

            "entity_id": incident.entity_id,

            "entity_type": incident.entity_type,

            "zone": incident.zone,

            "event_type": incident.event_type,

            "severity": incident.severity.value,

            "started_at": (
                incident.started_at.isoformat()
            ),

            "duration_seconds": round(
                max(
                    0.0,
                    now - incident.started_monotonic
                ),
                3
            ),

            "acknowledged": incident.acknowledged,

            "escalated": incident.escalated,

            "condition_present": (
                incident.condition_present
            ),

            "normal_count": incident.normal_count,

            "sensor_data_stale": (
                sample_age
                >= self.engine.manager.stale_after_seconds
            ),

            "last_sample_age_seconds": (
                round(sample_age, 3)
                if math.isfinite(sample_age)
                else None
            ),

            "recovery_candidate": (
                incident.evidence.get(
                    "recovery_candidate",
                    False
                )
            ),

            "evidence": dict(
                incident.evidence
            )
        }

    def list_incidents(self):

        return [
            self.summarize(incident)

            for incident in (
                self.engine.manager
                .active_incidents.values()
            )
        ]

    def inspect_incident(self, incident_id):

        incident = self.find_active(
            incident_id
        )

        if incident is not None:

            return {
                "active": True,
                "incident": self.summarize(
                    incident
                )
            }

        row = self.store.get_incident(
            incident_id
        )

        if row is None:

            raise CommandRejected(
                "Incident not found"
            )

        return {
            "active": False,
            "incident": row
        }

    def acknowledge_incident(
        self,
        incident_id
    ):

        incident = self.find_active(
            incident_id
        )

        if incident is None:

            raise CommandRejected(
                "Active incident not found"
            )

        if incident.acknowledged:

            return {
                "incident_id": str(incident_id),
                "acknowledged": True,
                "already_acknowledged": True
            }

        if not self.engine.acknowledge(
            incident_id
        ):

            raise CommandRejected(
                "Acknowledgement rejected"
            )

        return {
            "incident_id": str(incident_id),
            "acknowledged": True,
            "already_acknowledged": False
        }

    def resolve_incident(self, request):

        incident = self.find_active(
            request.incident_id
        )

        if incident is None:

            raise CommandRejected(
                "Active incident not found"
            )

        if not incident.acknowledged:

            raise CommandRejected(
                "Incident must be acknowledged first"
            )

        if not request.verified_recovery:

            raise CommandRejected(
                "Independent recovery verification required"
            )

        if (
            request.note is None
            or not request.note.strip()
        ):

            raise CommandRejected(
                "Recovery verification note required"
            )

        event = self.engine.confirm_recovery(
            request.incident_id
        )

        if event is None:

            raise CommandRejected(
                "Recovery conditions not satisfied"
            )

        if self.outbox is not None:

            self.outbox.notify()

        return {
            "incident_id": str(
                event.incident_id
            ),

            "event_id": str(
                event.event_id
            ),

            "status": event.status.value,

            "resolved": True
        }

    def dispatch(self, request):

        if request.command == "list":

            return {
                "incidents": self.list_incidents()
            }

        if request.command == "inspect":

            return self.inspect_incident(
                request.incident_id
            )

        if request.command == "acknowledge":

            return self.acknowledge_incident(
                request.incident_id
            )

        if request.command == "resolve":

            return self.resolve_incident(
                request
            )

        if request.command == "stats":

            return self.store.statistics()

        if request.command == "audit":

            records = self.audit.history(
                request.limit
            )

            compact_records = []

            for record in records:

                details = json.loads(
                    record["details_json"]
                )

                response = details.get(
                    "response", {}
                )

                compact = {
                    key: value
                    for key, value in record.items()
                    if key != "details_json"
                }

                compact["request"] = details.get(
                    "request", {}
                )

                compact["ok"] = response.get("ok")

                compact["error"] = response.get(
                    "error"
                )

                compact_records.append(compact)

            return {
                "records": compact_records
            }

        raise CommandRejected(
            "Unsupported command"
        )

    def execute(self, request):

        self.engine.ensure_healthy()

        if not isinstance(
            request,
            OperatorRequest
        ):

            request = OperatorRequest.model_validate(
                request
            )

        request_data = request.model_dump(
            mode="json"
        )

        created = self.audit.begin(
            request_id=request.request_id,
            operator_id=request.operator_id,
            command=request.command,
            incident_id=request.incident_id,
            details={
                "request": request_data
            }
        )

        if not created:

            previous = self.audit.get(
                request.request_id
            )

            details = json.loads(
                previous["details_json"]
            )

            if (
                details.get("request")
                != request_data
            ):

                return {
                    "ok": False,
                    "error": (
                        "Conflicting request identifier"
                    )
                }

            if previous["outcome"] == "PENDING":

                return {
                    "ok": False,
                    "error": (
                        "Previous execution outcome unknown; "
                        "inspect incident state before retrying"
                    )
                }

            return {
                **details["response"],
                "replayed": True
            }

        try:

            result = self.dispatch(
                request
            )

            response = {
                "ok": True,
                "request_id": str(
                    request.request_id
                ),
                "result": result
            }

            outcome = "SUCCESS"

        except CommandRejected as exc:

            response = {
                "ok": False,
                "request_id": str(
                    request.request_id
                ),
                "error": str(exc)
            }

            outcome = "REJECTED"

        except Exception:

            logger.exception(
                "Operator command failed"
            )

            self.audit.finish(
                request.request_id,
                "ERROR",
                {
                    "request": request_data,
                    "response": {
                        "ok": False,
                        "error": "Command execution failed"
                    }
                }
            )

            raise

        self.audit.finish(
            request.request_id,
            outcome,
            {
                "request": request_data,
                "response": response
            }
        )

        return response
