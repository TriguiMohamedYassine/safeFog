import asyncio
import json
import os
import secrets
from collections import deque
from contextlib import asynccontextmanager, suppress
from datetime import datetime
from typing import Literal

from fastapi import FastAPI, Header, HTTPException, WebSocket, WebSocketDisconnect
from pydantic import BaseModel, Field, ValidationError

from .contracts import Context, Event, Identity, utc
from .control import control, read_plan
from .messaging import Bus
from .simulation import SCENARIOS
from .storage import Projection


class Dashboard:
    def __init__(self):
        self.contexts = {}
        self.series = {}
        self.status = {}
        self.bridge = None
        self.bridge_ips = {fog: address for fog in ("fog1", "fog2")
                           if (address := os.getenv(f"{fog.upper()}_IP"))}
        self.pairs = []
        self.bus = Bus("dashboard-backend", [
            ("factory/context/+/+/+", 1), ("factory/events/+/+/+", 1),
            ("factory/alerts/collaborative/+/+", 1), ("factory/status/fog2/+", 0),
            ("$SYS/broker/connection/safefog-fog1/state", 1),
        ])
        self.store = Projection("/data/dashboard.sqlite")

    def consume(self, topic, payload):
        if topic.startswith("factory/context/"):
            ctx = Context.model_validate_json(payload)
            key = f"{ctx.source}/{ctx.entity_id}"
            value = ctx.model_dump(mode="json")
            prior = self.contexts.get(key)
            if prior and ctx.window_end <= datetime.fromisoformat(prior["window_end"]):
                return
            if key not in self.series and len(self.series) >= 128:
                oldest = next(iter(self.series))
                self.contexts.pop(oldest)
                self.series.pop(oldest)
            self.contexts[key] = value
            self.series.setdefault(key, deque(maxlen=45)).append(value)
        elif topic.startswith(("factory/events/", "factory/alerts/")):
            self.store.add(Event.model_validate_json(payload))
        elif topic.startswith("$SYS"):
            self.bridge = payload == b"1"
        elif topic.endswith("/assessment"):
            self.pairs = json.loads(payload)["pairs"]
        else:
            self.status[topic.rsplit("/", 1)[-1]] = json.loads(payload)

    def health(self):
        now = utc()
        freshest = {
            fog: min(((now - datetime.fromisoformat(v["window_end"])).total_seconds()
                      for v in self.contexts.values() if v["source"] == fog), default=None)
            for fog in ("fog1", "fog2")
        }
        return {"broker2": self.bus.connected.is_set(), "bridge": self.bridge if self.bus.connected.is_set() else None,
                "freshness": freshest, "services": self.status, "bridge_ips": self.bridge_ips}

    def snapshot(self):
        return dict(health=self.health(), contexts=list(self.contexts.values()),
                    series={k: list(v) for k, v in self.series.items()}, history=self.store.history(80),
                    active=self.store.current(), assessments=self.pairs, plan=read_plan().model_dump(mode="json"))

    async def run(self):
        while True:
            for _ in range(64):
                if self.bus.inbound.empty():
                    break
                message = self.bus.inbound.get_nowait()
                try:
                    self.consume(message.topic, message.payload)
                except (ValueError, ValidationError, KeyError):
                    pass
                self.bus.ack(message)
            await asyncio.sleep(0.08)


@asynccontextmanager
async def lifespan(app):
    dashboard = Dashboard()
    app.state.dashboard = dashboard
    task = asyncio.create_task(dashboard.run())
    try:
        yield
    finally:
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task
        await asyncio.to_thread(dashboard.bus.close)
        dashboard.store.db.close()


app = FastAPI(title="SafeFog API", docs_url="/api/docs", openapi_url="/api/openapi.json", lifespan=lifespan)


def dashboard():
    return app.state.dashboard


@app.get("/api/health")
@app.get("/api/nodes")
async def health():
    return dashboard().health()


@app.get("/api/snapshot")
async def snapshot():
    return dashboard().snapshot()


@app.get("/api/contexts")
async def contexts():
    return list(dashboard().contexts.values())


@app.get("/api/workers")
async def entities(kind: Literal["worker", "environment"] = "worker"):
    return [item for item in dashboard().contexts.values() if item["entity_type"] == kind]


@app.get("/api/measurements")
async def summaries():
    return {key: list(series) for key, series in dashboard().series.items()}


@app.get("/api/incidents")
async def incidents(limit: int = 100):
    return [item for item in dashboard().store.history(min(1000, max(1, limit))) if item["incident_id"]]


@app.get("/api/warnings")
async def warnings():
    return [item for item in dashboard().store.current() if item["alert_id"]]


@app.get("/api/warnings/history")
async def history(limit: int = 100):
    return [item for item in dashboard().store.history(min(1000, max(1, limit))) if item["alert_id"]]


@app.get("/api/assessments")
async def assessments():
    return dashboard().pairs


@app.get("/api/metrics")
async def metrics():
    return dashboard().health()


@app.get("/api/scenarios")
async def scenarios():
    return {"options": list(SCENARIOS), "current": read_plan()}


@app.get("/api/results")
async def results():
    plan = read_plan()
    history = [item for item in dashboard().store.history(1000) if item["experiment_id"] == plan.experiment_id]
    return {"plan": plan, "transitions": history}


class PlanRequest(BaseModel):
    action: Literal["start", "reset", "pause", "resume"]
    scenario: Identity = "normal"
    duration: float = Field(default=35.0, ge=10, le=300)
    seed: int = Field(default=42, ge=0, le=2**31 - 1)
    worker: Identity | None = None
    station: Identity | None = None
    zone: Identity = "A1"


@app.post("/api/scenario")
async def change_plan(request: PlanRequest, x_control_token: str = Header(default="")):
    token = os.environ["CONTROL_TOKEN"]
    if not x_control_token or not secrets.compare_digest(x_control_token.encode(), token.encode()):
        raise HTTPException(403, "Invalid simulation control token")
    try:
        return control(**request.model_dump())
    except ValueError as error:
        raise HTTPException(422, str(error)) from error


@app.websocket("/api/live")
async def live(socket: WebSocket):
    await socket.accept()
    try:
        while True:
            await asyncio.wait_for(socket.send_json(dashboard().snapshot()), timeout=5)
            await asyncio.sleep(2)
    except (WebSocketDisconnect, TimeoutError, RuntimeError):
        pass


@app.get("/api/environment")
async def environment():
    return await entities("environment")
