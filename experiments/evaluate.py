"""Offline paired replay through the production detectors, fusion, and SQLite stores."""
import argparse
import csv
import json
import statistics
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import psutil

from safefog.fusion import COMBUSTION, EMERGENCY, EXPOSURE, THERMAL, Fusion
from safefog.local import LocalProcessor
from safefog.simulation import measurement
from safefog.storage import Store

GROUND_TRUTH = {
    "normal": None, "worker_only": None, "gas_only": None, "combustion": COMBUSTION,
    "escalation": COMBUSTION, "recovery": COMBUSTION, "inactivity": None,
    "gas_exposure": EXPOSURE, "thermal_stress": THERMAL, "industrial_emergency": EMERGENCY,
    "different_zone": None, "incompatible_time": None, "missing_samples": None, "duplicates": COMBUSTION,
}

CORRESPONDING = {
    COMBUSTION: {"thermal", "gas", "smoke", "fire"},
    EXPOSURE: {"gas"},
    THERMAL: {"thermal", "heat"},
    EMERGENCY: {"fall", "immobilization", "gas", "smoke", "fire"},
}
EPOCH = datetime(2026, 1, 1, tzinfo=timezone.utc)


def replay(scenario, seed=42):
    stores = [Store(":memory:") for _ in range(3)]
    workers = [LocalProcessor(f"fog{i+1}", stores[i]) for i in range(2)]
    fusion = Fusion(stores[2])
    raw_messages = raw_bytes = contexts = context_bytes = event_messages = event_bytes = 0
    local_processing = []
    fusion_processing = []
    process = psutil.Process()
    process.cpu_percent()
    start = time.perf_counter()
    try:
        for second in range(-6, 45):
            ts = EPOCH + timedelta(seconds=second)
            for role, identity, branch in ((0, "W001", "workers"), (1, "Z001", "environment")):
                sample = measurement(role, identity, "A1", ts, second + 6, scenario, second, scenario, seed, 1.0)
                if sample is None:
                    continue
                raw_messages += 1
                raw_bytes += len(sample.model_dump_json().encode())
                tick = time.perf_counter()
                ctx = workers[role].ingest(sample, f"factory/raw/fog{role+1}/{branch}/{identity}", ts)
                local_processing.append((time.perf_counter() - tick) * 1000)
                if ctx:
                    payload_size = len(ctx.model_dump_json().encode())
                    copies = 2 if scenario == "duplicates" else 1
                    for _ in range(copies):
                        tick = time.perf_counter()
                        fusion.ingest(ctx, payload_size, ts)
                        fusion_processing.append((time.perf_counter() - tick) * 1000)
                        context_bytes += payload_size
                        contexts += 1
                for event_id, _, payload in stores[role].pending():
                    from safefog.contracts import Event

                    event_messages += 1
                    event_bytes += len(payload.encode())
                    fusion.ingest_event(Event.model_validate_json(payload))
                    stores[role].ack(event_id)
            tick = time.perf_counter()
            fusion.tick(ts)
            fusion_processing.append((time.perf_counter() - tick) * 1000)
            for event_id, _, payload in stores[2].pending():
                event_messages += 1
                event_bytes += len(payload.encode())
                stores[2].ack(event_id)
        initial = [[json.loads(row[0]) for row in store.db.execute(
            "SELECT payload FROM history WHERE json_extract(payload,'$.status') = 'DETECTED' ORDER BY rowid")]
            for store in stores]
        histories = [[json.loads(row[0]) for row in store.db.execute("SELECT payload FROM history ORDER BY rowid")]
                     for store in stores]
    finally:
        for store in stores:
            store.close()
    expected = GROUND_TRUTH[scenario]
    local = initial[0] + initial[1]
    correct = [event for event in initial[2] if event["risk_type"] == expected]
    warning = correct[0] if correct else initial[2][0] if initial[2] else None
    related = [event for event in local if warning and event["hazard_type"] in CORRESPONDING[warning["risk_type"]]
               and event["zone_id"] == warning["zone_id"]]
    local_at = min((event["detected_at"] for event in related), default=None)
    warning_at = warning["detected_at"] if warning else None
    lead = None
    if local_at and warning_at:
        lead = (datetime.fromisoformat(local_at) - datetime.fromisoformat(warning_at)).total_seconds()
    elapsed = time.perf_counter() - start
    return dict(
        scenario=scenario, seed=seed, expected=expected,
        independent_positive=bool(local), collaborative_positive=bool(initial[2]),
        augmented_positive=bool(local or initial[2]), correct_rule=bool(correct),
        local_detection=local_at, collaborative_detection=warning_at, lead_seconds=lead,
        local_detections=local, collaborative_detections=initial[2], histories=histories,
        replay_raw_forwarding_messages=raw_messages, replay_raw_forwarding_bytes=raw_bytes,
        replay_context_messages=contexts, replay_context_bytes=context_bytes, replay_event_messages=event_messages,
        replay_event_bytes=event_bytes, local_mean_processing_ms=statistics.mean(local_processing),
        fusion_mean_processing_ms=statistics.mean(fusion_processing), elapsed_replay_seconds=elapsed,
        replay_process_cpu_percent=process.cpu_percent(), replay_process_rss_bytes=process.memory_info().rss,
        detected_duplicate_contexts=fusion.metrics["duplicates"], rejected_contexts=fusion.metrics["rejected_contexts"],
    )


def classification(rows, field):
    counts = {key: 0 for key in ("tp", "fp", "tn", "fn")}
    for row in rows:
        truth, detected = bool(row["expected"]), row[field]
        key = ("tp" if detected else "fn") if truth else ("fp" if detected else "tn")
        counts[key] += 1
    tp, fp, fn = (counts[k] for k in ("tp", "fp", "fn"))
    precision = tp / (tp + fp) if tp + fp else 0
    recall = tp / (tp + fn) if tp + fn else 0
    return dict(counts, precision=precision, recall=recall,
                f1=2 * precision * recall / (precision + recall) if precision + recall else 0)


def generate_report(path, rows, summary):
    report = [
        "# SafeFog deterministic replay",
        "",
        "Both configurations used the same local detections from the same samples. The augmented configuration "
        "adds collaboration. Labels indicate designed combined-risk episodes. The unit of classification is a "
        "scenario/seed run. Scores describe these synthetic runs.",
        "",
        "| Configuration | TP | FP | TN | FN | Precision | Recall | F1 |",
        "|---|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for name, values in summary.items():
        report.append("| " + name + " | " + " | ".join(
            f"{values[key]:.3f}" if key in {"precision", "recall", "f1"} else str(values[key])
            for key in ("tp", "fp", "tn", "fn", "precision", "recall", "f1")) + " |")
    timed = [row["lead_seconds"] for row in rows if row["lead_seconds"] is not None and row["lead_seconds"] > 0]
    report += ["", f"Positive lead times were observed in {len(timed)} runs" +
               (f", with a median of {statistics.median(timed):g} seconds." if timed else "."),
               "", "The chart compares serialized UTF-8 payload bytes. The raw-forwarding baseline would forward "
               "every valid generated raw message in each direction once. Replay counts include no MQTT "
               "headers, TCP framing, retransmissions, or broker control traffic. The production bridge "
               "carries summary and event traffic. Offline CPU/RSS apply to the replay process.",
               "", "See the live smoke test for container and bridge behavior. Network end-to-end timing "
               "and recovery time require live measurements.", ""]
    path.joinpath("report.md").write_text("\n".join(report), encoding="utf-8")
    raw = sum(row["replay_raw_forwarding_bytes"] for row in rows)
    actual = sum(row["replay_context_bytes"] + row["replay_event_bytes"] for row in rows)
    svg = ['<svg xmlns="http://www.w3.org/2000/svg" width="660" height="180" viewBox="0 0 660 180">',
           '<rect width="660" height="180" fill="#14231c"/>',
           '<g font-family="sans-serif" font-size="15" fill="#edf6ef">',
           '<text x="18" y="29">Aggregate replay payload bytes</text>']
    for index, (label, value, color) in enumerate((("Raw forwarding", raw, "#78d6b1"),
                                                   ("Contexts + events", actual, "#f4c27f"))):
        y = 65 + index * 53
        svg += [f'<text x="18" y="{y}">{label} ({value:,})</text>',
                f'<rect x="18" y="{y+8}" width="{620*value/max(1,raw,actual):.2f}" height="11" fill="{color}"/>']
    svg.append("</g></svg>")
    path.joinpath("payload.svg").write_text("\n".join(svg), encoding="utf-8")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("path", type=Path)
    parser.add_argument("--seeds", type=int, nargs="+", default=[42, 43, 44])
    args = parser.parse_args()
    args.path.mkdir(parents=True, exist_ok=True)
    rows = [replay(scenario, seed) for seed in args.seeds for scenario in GROUND_TRUTH]
    summary = {"Independent": classification(rows, "independent_positive"),
               "Augmented": classification(rows, "augmented_positive")}
    args.path.joinpath("evaluation.json").write_text(json.dumps({"summary": summary, "runs": rows}, indent=2))
    fields = [key for key, value in rows[0].items() if not isinstance(value, list)]
    with args.path.joinpath("evaluation.csv").open("w", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)
    generate_report(args.path, rows, summary)
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()

