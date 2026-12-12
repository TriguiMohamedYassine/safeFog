import json
import os
import time
from pathlib import Path
from uuid import uuid4

from .contracts import Experiment
from .simulation import SCENARIOS

PLAN = Path(os.getenv("SCENARIO_FILE", "/control/scenario.json"))


def read_plan():
    try:
        return Experiment.model_validate_json(PLAN.read_bytes())
    except FileNotFoundError:
        return Experiment()


def replace_plan(plan):
    temporary = PLAN.with_name(f".{uuid4().hex}.tmp")
    try:
        temporary.write_text(plan.model_dump_json(), encoding="utf-8")
        temporary.replace(PLAN)
    finally:
        temporary.unlink(missing_ok=True)
    return plan


def control(action, *, scenario="normal", duration=35.0, seed=42, worker=None, station=None, zone="A1"):
    old = read_plan()
    now = time.time()
    if action in {"start", "reset"}:
        if scenario not in SCENARIOS:
            raise ValueError("unknown scenario")
        return replace_plan(Experiment(
            experiment_id=uuid4().hex, scenario=scenario if action == "start" else "normal",
            start=now + 2, duration=duration, seed=seed, worker=worker, station=station, zone=zone,
        ))
    payload = old.model_dump()
    if action == "pause" and old.paused_at is None:
        payload["paused_at"] = now
    elif action == "resume" and old.paused_at is not None:
        payload.update(start=old.start + now - old.paused_at, paused_at=None)
    return replace_plan(Experiment.model_validate(payload))

