from datetime import timedelta
from uuid import uuid4

import pytest
from pydantic import ValidationError

from experiments.evaluate import EPOCH, replay
from safefog.contracts import Context, Worker
from safefog.fusion import COMBUSTION, EMERGENCY, EXPOSURE, THERMAL, Fusion, compatible, combustion_score
from safefog.local import LocalProcessor, smooth
from safefog.simulation import measurement
from safefog.storage import Store


def sample(second=0):
    return measurement(0, "W001", "A1", EPOCH + timedelta(seconds=second), second,
                       "test", second, "combustion", 42, 1.0)


def test_validation_and_duplicates():
    reading = sample()
    raw = reading.model_dump_json()
    for invalid in (raw.replace('"simulated":true', '"simulated":false'),
                    raw.replace('"sensor_quality":0.98', '"sensor_quality":1.03'),
                    raw.replace('"sensor_quality":0.98', '"sensor_quality":NaN'),
                    raw.replace('"sequence_number":0', '"sequence_number":"0"'),
                    raw.replace('m/s²,rad/s,°C,m,%', 'g,deg/s,°F,m,%')):
        with pytest.raises(ValidationError):
            Worker.model_validate_json(invalid)
    local = LocalProcessor("fog1", Store(":memory:"))
    topic = "factory/raw/fog1/workers/W001"
    local.ingest(reading, topic, EPOCH)
    local.ingest(reading, topic, EPOCH)
    local.ingest(sample(1), topic.replace("W001", "W002"), EPOCH)
    local.ingest(sample(1), topic, EPOCH + timedelta(seconds=10))
    assert local.metrics["accepted"] == local.metrics["duplicates"] == local.metrics["identity_conflict"] == 1
    assert local.metrics["rejected"] == 1


def test_window_filter_and_context_contract():
    local = LocalProcessor("fog1", Store(":memory:"))
    outputs = [local.ingest(read, "factory/raw/fog1/workers/W001", read.timestamp)
               for read in (sample(i) for i in range(18))]
    ctx = [item for item in outputs if item][-1]
    assert ctx.sample_count <= 11
    assert ctx.features.temp_slope > 0
    assert ctx.features.proximity_min > 2
    assert ctx.active_local_hazards == []
    assert list(smooth([0.1, 0.1, 0.95, 0.1])) == pytest.approx([0.1] * 4)
    raw = ctx.model_dump_json()
    assert Context.model_validate_json(raw) == ctx
    with pytest.raises(ValidationError):
        Context.model_validate_json(raw.replace('"source":"fog1"', '"source":"fog2"'))


def paired_contexts():
    outputs = []
    for idx, who, branch in ((0, "W001", "workers"), (1, "Z001", "environment")):
        processor = LocalProcessor(f"fog{idx+1}", Store(":memory:"))
        last = None
        for second in range(13):
            ts = EPOCH + timedelta(seconds=second)
            value = measurement(idx, who, "A1", ts, second, "test", second, "combustion", 42, 1.0)
            last = processor.ingest(value, f"factory/raw/fog{idx+1}/{branch}/{who}", ts) or last
        outputs.append(last)
    return outputs


def test_temporal_spatial_rejection_and_identity_conflict():
    worker, env = paired_contexts()
    now = max(worker.window_end, env.window_end)
    assert compatible(worker, env, now)
    assert not compatible(worker, env.model_copy(update={"zone_id": "B1"}), now)
    assert not compatible(worker, env, now + timedelta(seconds=6))
    shift = timedelta(seconds=4)
    shifted = env.model_copy(update={name: getattr(env, name) - shift
                                     for name in ("window_start", "window_end", "published_at")})
    assert not compatible(worker, shifted, now)
    fusion = Fusion(Store(":memory:"))
    fusion.ingest(worker, 10, now)
    fusion.ingest(worker, 10, now)
    fusion.ingest(worker.model_copy(update={"zone_id": "B1"}), 10, now)
    fusion.ingest(env, 10, now + timedelta(seconds=6))
    assert fusion.metrics["duplicates"] == fusion.metrics["identity_conflict"] == fusion.metrics["rejected_contexts"] == 1


def test_worked_fusion_example():
    assert combustion_score(.70, .65, .60, .10) == pytest.approx(.7525)


@pytest.mark.parametrize("scenario,risk", [
    ("combustion", COMBUSTION), ("escalation", COMBUSTION), ("recovery", COMBUSTION),
    ("duplicates", COMBUSTION), ("gas_exposure", EXPOSURE),
    ("thermal_stress", THERMAL), ("industrial_emergency", EMERGENCY),
])
def test_expected_fusion(scenario, risk):
    result = replay(scenario)
    match = [event for event in result["collaborative_detections"] if event["risk_type"] == risk]
    assert len(match) == 1, result["collaborative_detections"]
    if scenario == "combustion":
        assert result["local_detections"] == []
        assert "No" not in match[0]["explanation"]
    elif scenario == "escalation":
        assert result["lead_seconds"] > 0
    elif scenario == "duplicates":
        assert result["detected_duplicate_contexts"] > 0
    elif scenario == "recovery":
        assert any(event["status"] == "RESOLVED" for event in result["histories"][2])
    elif scenario == "industrial_emergency":
        assert result["independent_positive"]


@pytest.mark.parametrize("scenario", [
    "normal", "worker_only", "gas_only", "inactivity", "different_zone", "incompatible_time", "missing_samples",
])
def test_negative_controls(scenario):
    assert not replay(scenario)["collaborative_positive"]


def test_atomic_outbox_restart_and_idempotency(tmp_path):
    path = tmp_path / "store.sqlite"
    store = Store(path)
    attrs = dict(source="fog1", entity_id="W001", zone_id="A1", hazard_type="fall", experiment_id="test")
    with store.db:
        store.db.execute("CREATE TRIGGER fail BEFORE INSERT ON outbox BEGIN SELECT RAISE(ABORT, 'test'); END")
    with pytest.raises(Exception, match="test"):
        store.apply("key", attrs, "DETECTED", "HIGH", EPOCH, {})
    assert not store.current()
    with store.db:
        store.db.execute("DROP TRIGGER fail")
    first = store.apply("key", attrs, "DETECTED", "HIGH", EPOCH, {})
    ongoing = store.apply("key", attrs, "DETECTED", "HIGH", EPOCH + timedelta(seconds=1), {})
    assert first.incident_id == ongoing.incident_id
    assert store.apply("key", attrs, "DETECTED", "HIGH", EPOCH + timedelta(seconds=2), {}) is None
    store.close()
    store = Store(path)
    assert len(store.pending()) == 2
    store.ack(store.pending()[0][0])
    assert len(store.pending()) == 1
    assert store.current()[0].event_id == ongoing.event_id
    store.close()


def test_missing_context_is_not_resolution():
    store = Store(":memory:")
    fusion = Fusion(store)
    w, e = paired_contexts()
    for step in range(2):
        at = max(w.window_end, e.window_end) + timedelta(seconds=step * 2)
        for context in (w, e):
            context = context.model_copy(update={
                "context_id": uuid4(), "window_end": at, "published_at": at,
                "features": context.features.model_copy(update={"thermal": .8, "temp_slope": .3}
                    if context.source == "fog1" else {"gas": .8, "smoke": .8, "gas_slope": .04, "smoke_slope": .04}),
            })
            fusion.ingest(context, 10, at)
        fusion.tick(at)
    warning = [event for event in store.current() if event.hazard_type == COMBUSTION][0]
    fusion.tick(at + timedelta(seconds=7))
    assert store.current()[0].status == "INSUFFICIENT_DATA"
    assert store.current()[0].alert_id == warning.alert_id

