from collections import Counter, OrderedDict

from . import config as cfg
from .local import clamp

COMBUSTION = "EMERGING_COMBUSTION_RISK"
EXPOSURE = "POSSIBLE_WORKER_GAS_EXPOSURE"
THERMAL = "COMBINED_THERMAL_STRESS_RISK"
EMERGENCY = "COMBINED_INDUSTRIAL_EMERGENCY"


def compatible(worker, environment, now):
    overlap = (min(worker.window_end, environment.window_end) -
               max(worker.window_start, environment.window_start)).total_seconds()
    return (worker.zone_id == environment.zone_id and worker.experiment_id == environment.experiment_id
            and abs((worker.window_end - environment.window_end).total_seconds()) <= cfg.MAX_SKEW
            and overlap >= cfg.MIN_OVERLAP and fresh(worker, now) and fresh(environment, now))


def fresh(context, now):
    return (0 <= (now - context.window_end).total_seconds() <= cfg.MAX_AGE
            and context.published_at <= now and context.configuration_version == cfg.VERSION
            and context.data_quality >= cfg.MIN_QUALITY and context.completeness >= cfg.MIN_COMPLETENESS
            and context.sample_count >= cfg.MIN_SAMPLES)


def combustion_score(thermal, gas, smoke, bonus):
    return clamp(0.35 * thermal + 0.35 * gas + 0.30 * smoke + bonus)


def rules(worker, environment, hazards):
    w, e = worker.features, environment.features
    trend = w.temp_slope > 0.09 and e.gas_slope > 0.012 and e.smoke_slope > 0.012
    emergency = bool({"fall", "immobilization"} & hazards and {"gas", "smoke", "fire"} & hazards)
    return {
        COMBUSTION: (
            min(w.thermal, e.gas, e.smoke) >= 0.45 and trend,
            combustion_score(w.thermal, e.gas, e.smoke, 0.10 if trend else 0),
            "Wearable housing warmed while gas and smoke indicators rose in the same zone.",
        ),
        EXPOSURE: (
            w.activity_trend <= -0.065 and w.activity_std >= 0.25 and e.gas >= 0.52
            and e.gas_slope > 0.014 and "fall" not in hazards,
            clamp(0.55 * e.gas + 0.45 * min(1.0, abs(w.activity_trend) / 0.15)),
            "Worker activity declined with variable motion while the zone gas indicator increased.",
        ),
        THERMAL: (
            w.thermal >= 0.52 and w.activity >= 1.4 and e.ambient_c >= 34 and e.humidity >= 60,
            clamp(0.33 * w.thermal + 0.24 * (w.activity / 2.4)
                  + 0.27 * clamp((e.ambient_c - 26) / 16) + 0.16 * e.humidity / 80),
            "Sustained movement and warm wearable readings coincided with hot, humid ambient conditions.",
        ),
        EMERGENCY: (emergency, 1.0 if emergency else 0.0,
                    "An active fall or immobilization overlaps an active gas, smoke, or fire alarm."),
    }


class Fusion:
    def __init__(self, store):
        self.store = store
        self.contexts = OrderedDict()
        self.seen = OrderedDict()
        self.events = OrderedDict()
        self.progress = {}
        self.metrics = Counter()
        self.assessments = []

    def ingest(self, context, payload_size, now):
        if context.context_id in self.seen:
            self.metrics["duplicates" if self.seen[context.context_id] == context else "identity_conflict"] += 1
            return
        if not fresh(context, now):
            self.metrics["rejected_contexts"] += 1
            return
        key = (context.source, context.entity_id)
        prior = self.contexts.get(key)
        if prior and context.window_end <= prior.window_end:
            self.metrics["out_of_order_contexts"] += 1
            return
        self.seen[context.context_id] = context
        if len(self.seen) > 2048:
            self.seen.popitem(last=False)
        self.contexts[key] = context
        self.contexts.move_to_end(key)
        if len(self.contexts) > 256:
            self.contexts.popitem(last=False)
        self.metrics["contexts_received"] += 1
        if context.source == "fog1":
            self.metrics["bridge_context_messages"] += 1
            self.metrics["bridge_context_bytes"] += payload_size

    def ingest_event(self, event):
        key = (event.source, event.entity_id, event.zone_id, event.experiment_id, event.hazard_type)
        previous = self.events.get(key)
        if previous and event.updated_at <= previous.updated_at:
            return
        self.events[key] = event
        self.events.move_to_end(key)
        if len(self.events) > 512:
            self.events.popitem(last=False)

    def tick(self, now):
        available = {key: item for key, item in self.contexts.items() if fresh(item, now)}
        self.contexts = OrderedDict(available)
        matched = set()
        self.assessments = []
        for w in (c for c in available.values() if c.source == "fog1"):
            candidates = [e for e in available.values() if e.source == "fog2" and compatible(w, e, now)]
            if not candidates:
                self.assessments.append({"worker": w.entity_id, "zone": w.zone_id, "status": "INSUFFICIENT_DATA"})
                continue
            e = min(candidates, key=lambda item: (abs((item.window_end - w.window_end).total_seconds()), item.entity_id))
            hazards = set(w.active_local_hazards + e.active_local_hazards)
            for event in self.events.values():
                window = w if event.source == "fog1" else e
                if (event.status != "RESOLVED" and event.entity_id == window.entity_id and event.zone_id == w.zone_id
                        and event.experiment_id == w.experiment_id and event.updated_at >= window.window_end):
                    hazards.add(event.hazard_type)
            for kind, (eligible, score, explanation) in rules(w, e, hazards).items():
                key = f"{w.entity_id}/{w.zone_id}/{w.experiment_id}/{kind}"
                matched.add(key)
                self.assessments.append(dict(worker=w.entity_id, station=e.entity_id, zone=w.zone_id,
                                             risk_type=kind, score=round(score, 4), eligible=eligible,
                                             spatial_match=True, temporal_match=True,
                                             data_quality=min(w.data_quality, e.data_quality), explanation=explanation,
                                             local_hazards=sorted(hazards), status="COMPATIBLE"))
                ids = (str(w.context_id), str(e.context_id))
                previous_ids, count, clear = self.progress.get(key, ((None, None), 0, 0))
                if ids[0] == previous_ids[0] or ids[1] == previous_ids[1]:
                    continue
                qualifies = eligible and score >= cfg.THRESHOLD
                count = count + 1 if qualifies else 0
                # Trend eligibility can disappear on a plateau. Keep the warning until sustained lower risk.
                low_risk = score < cfg.THRESHOLD - 0.08 or kind == EMERGENCY and not eligible
                clear = clear + 1 if low_risk else 0
                self.progress[key] = (ids, count, clear)
                severity = "CRITICAL" if score >= 0.90 else "HIGH" if score >= 0.80 else "WARNING"
                attributes = dict(source="collaborative", entity_id=w.entity_id, zone_id=w.zone_id,
                                  experiment_id=w.experiment_id, hazard_type=kind, risk_type=kind, risk_score=score,
                                  explanation=explanation, supporting_context_ids=list(ids),
                                  contributing_nodes=["fog1", "fog2"], contributing_entities=[w.entity_id, e.entity_id],
                                  local_hazards_detected=sorted(hazards))
                evidence = {"worker": w.features.model_dump(), "environment": e.features.model_dump(),
                            "spatial_match": True, "temporal_match": True,
                            "worker_window_end": w.window_end.isoformat(),
                            "environment_window_end": e.window_end.isoformat(),
                            "data_quality": min(w.data_quality, e.data_quality), "persistence": count}
                if count >= (1 if kind == EMERGENCY else 2):
                    self.store.apply(key, attributes, "DETECTED", severity, now, evidence)
                elif clear >= 2:
                    self.store.apply(key, attributes, "RESOLVED", severity, now, evidence)
        for event in self.store.current(open_only=True):
            key = f"{event.entity_id}/{event.zone_id}/{event.experiment_id}/{event.risk_type}"
            if key not in matched and not any(
                a.get("worker") == event.entity_id and a.get("zone") == event.zone_id
                and a.get("risk_type") == event.risk_type for a in self.assessments
            ):
                attrs = event.model_dump(exclude={"event_id", "alert_id", "incident_id", "updated_at", "detected_at",
                                                  "severity", "status", "simulated", "supporting_evidence"})
                attrs["explanation"] = "A fresh compatible pair is unavailable. The previous warning remains open."
                self.store.apply(key, attrs, "INSUFFICIENT_DATA", event.severity, now, {"reason": "missing context"})
            elif key not in matched and any(c.entity_id == event.entity_id and c.source == "fog1"
                                           and c.experiment_id != event.experiment_id for c in available.values()):
                attrs = event.model_dump(exclude={"event_id", "alert_id", "incident_id", "updated_at", "detected_at",
                                                  "severity", "status", "simulated", "supporting_evidence"})
                self.store.apply(key, attrs, "RESOLVED", event.severity, now, {"reason": "simulation ended"})
        self.progress = {key: value for key, value in self.progress.items() if key in matched}

