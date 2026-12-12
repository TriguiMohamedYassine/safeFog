import json
import os
import queue
import signal
import sys
import time
from collections import Counter, defaultdict
from pathlib import Path
from threading import Event

import psutil
from pydantic import ValidationError

from .contracts import Context, Environment, Event as SafetyEvent, Worker, utc
from .control import read_plan
from .fusion import Fusion
from .local import LocalProcessor
from .messaging import Bus, Outbox
from .simulation import measurement
from .storage import Store


def run(role):
    if role == "dashboard-backend":
        import uvicorn

        uvicorn.run("safefog.dashboard:app", host="0.0.0.0", port=8000,
                    ws_max_size=65536, ws_max_queue=8)
        return

    stop = Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    simulator = role.endswith("simulator")
    collaborative = role == "collaborative-engine"
    fog = os.environ["FOG"]
    is_worker = fog == "fog1"
    raw_topic = f"factory/raw/{fog}/{'workers' if is_worker else 'environment'}"
    context_topic = f"factory/context/{fog}/{'workers' if is_worker else 'environment'}"
    if collaborative:
        subscriptions = [("factory/context/+/+/+", 1), ("factory/events/+/+/+", 1)]
    else:
        subscriptions = [] if simulator else [(f"{raw_topic}/+", 0)]
    bus = Bus(role, subscriptions)
    store = None if simulator else Store("/data/state.sqlite")
    engine = Fusion(store) if collaborative else None
    local = LocalProcessor(fog, store) if store and not collaborative else None
    outbox = Outbox()
    process = psutil.Process()
    metrics = engine.metrics if engine else local.metrics if local else Counter()
    sequence = defaultdict(lambda: int(time.time() * 1000))
    hz = float(os.getenv("SAMPLE_HZ", "1"))
    if not 0 < hz <= 10:
        raise ValueError("SAMPLE_HZ must be greater than 0 and at most 10")
    defaults = "W001:A1" if is_worker else "Z001:A1"
    entities = [item.split(":", 1) for item in os.getenv("SIM_ENTITIES", defaults).split(",")]
    next_sample = next_status = next_assessment = 0.0
    print(json.dumps({"event": "started", "service": role, "fog": fog}), flush=True)
    try:
        while not stop.is_set():
            tick = time.monotonic()
            if simulator and tick >= next_sample:
                next_sample = tick + 1 / hz
                plan = read_plan()
                elapsed = time.time() - plan.start
                if plan.paused_at is not None:
                    elapsed = plan.paused_at - plan.start
                for entity, zone in entities:
                    selected = plan.worker if is_worker else plan.station
                    default_entity = selected or entities[0][0]
                    use_profile = entity == default_entity and elapsed < plan.duration
                    scenario = plan.scenario if use_profile else "normal"
                    sample_time = utc()
                    sequence[entity] += 1
                    sample = measurement(0 if is_worker else 1, entity, plan.zone if use_profile else zone,
                                         sample_time, sequence[entity], plan.experiment_id if elapsed < plan.duration
                                         else "baseline", elapsed, scenario, plan.seed, hz)
                    if sample and bus.publish(f"{raw_topic}/{entity}", sample.model_dump_json()):
                        metrics["published"] += 1

            for _ in range(32):
                try:
                    message = bus.inbound.get_nowait()
                except queue.Empty:
                    break
                started = time.perf_counter()
                try:
                    now = utc()
                    if engine:
                        if message.topic.startswith("factory/context/"):
                            context = Context.model_validate_json(message.payload)
                            branch = "workers" if context.source == "fog1" else "environment"
                            if message.topic != f"factory/context/{context.source}/{branch}/{context.entity_id}":
                                raise ValueError("context topic identity mismatch")
                            engine.ingest(context, len(message.payload), now)
                        else:
                            event = SafetyEvent.model_validate_json(message.payload)
                            if message.topic != f"factory/events/{event.source}/{event.entity_id}/{event.hazard_type}":
                                raise ValueError("event topic identity mismatch")
                            if event.source == "fog1":
                                metrics["bridge_event_messages"] += 1
                                metrics["bridge_event_bytes"] += len(message.payload)
                            engine.ingest_event(event)
                    elif local:
                        reading = (Worker if is_worker else Environment).model_validate_json(message.payload)
                        context = local.ingest(reading, message.topic, now)
                        if context:
                            topic = f"{context_topic}/{context.entity_id}"
                            bus.publish(topic, context.model_dump_json(), qos=1)
                            if read_plan().scenario == "duplicates":
                                bus.publish(topic, context.model_dump_json(), qos=1)
                except (ValidationError, ValueError):
                    metrics["invalid_messages"] += 1
                bus.ack(message)
                metrics["processed"] += 1
                metrics["processing_ms_total"] += (time.perf_counter() - started) * 1000

            if engine and tick >= next_assessment:
                next_assessment = tick + 0.2
                engine.tick(utc())
                assessment = engine.assessments[:100]
                bus.publish("factory/status/fog2/assessment", json.dumps({"pairs": assessment}))
            if store:
                outbox.tick(bus, store)

            if tick >= next_status:
                next_status = tick + 2
                elapsed_s = max(1.0, tick - boot)
                status = dict(metrics, processing_ms=round(metrics["processing_ms_total"] /
                              max(1, metrics["processed"]), 3), queue_drops=bus.dropped,
                              cpu_percent=process.cpu_percent(), memory_bytes=process.memory_info().rss,
                              context_rate_hz=round(metrics["contexts"] / elapsed_s, 3))
                bus.status(timestamp=utc().isoformat(), **status)
                if bus.connected.is_set():
                    Path("/tmp/safefog-alive").touch()
                print(json.dumps({"event": "heartbeat", "service": role, **status}), flush=True)
            stop.wait(0.04)
    finally:
        bus.close()
        if store:
            store.close()


boot = time.monotonic()
if __name__ == "__main__":
    run(sys.argv[1])

