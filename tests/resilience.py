"""Exercise Docker service and bridge disruptions against an existing project."""
import argparse
import json
import subprocess
import time
from datetime import datetime
from pathlib import Path
from urllib.request import urlopen

from .live import COMBUSTION, Client, combustion, detected


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--project", default="safefog")
    parser.add_argument("--url", default="http://127.0.0.1:8080")
    parser.add_argument("--output", type=Path, default=Path("results/live.json"))
    args = parser.parse_args()
    token = next(line.split("=", 1)[1] for line in Path(".env").read_text().splitlines()
                 if line.startswith("CONTROL_TOKEN="))
    client = Client(args.url, token)

    def docker(*command):
        return subprocess.check_output(["docker", *command], text=True).strip()

    def compose(*command):
        return docker("compose", "-p", args.project, *command)

    def local_exists(service, experiment, hazard):
        query = ("import sqlite3,sys; db=sqlite3.connect('file:/data/state.sqlite?mode=ro',uri=True); "
                 "print(db.execute(\"SELECT count(*) FROM history WHERE json_extract(payload,'$.experiment_id')=? "
                 "AND json_extract(payload,'$.hazard_type')=? AND json_extract(payload,'$.status')='DETECTED'\","
                 "(sys.argv[1],sys.argv[2])).fetchone()[0])")
        return int(compose("exec", "-T", service, "python", "-c", query, experiment, hazard)) > 0

    compose("ps", "--format", "json")
    schedule, warning = combustion(client)
    print("PASS sub-threshold combustion through dashboard API", flush=True)
    ws_check = (
        "import json,sys; from websockets.sync.client import connect; "
        "ws=connect('ws://dashboard-frontend/api/live',open_timeout=4); "
        "snapshot=json.loads(ws.recv(timeout=4)); "
        "assert any(e['alert_id']==sys.argv[1] and e['explanation'] for e in snapshot['history']); ws.close()"
    )
    compose("exec", "-T", "dashboard-backend", "python", "-c", ws_check, warning["alert_id"])
    print("PASS the dashboard WebSocket streams the warning explanation", flush=True)
    broker = compose("ps", "-q", "fog2-mosquitto")
    network = args.project + "_inter-fog-network"
    docker("network", "disconnect", network, broker)
    try:
        stale = client.wait("warning becomes insufficient", lambda state: next((
            event for event in state["active"] if event["alert_id"] == warning["alert_id"]
            and event["status"] == "INSUFFICIENT_DATA"), None), seconds=25)
        assert stale
        print("PASS bridge loss marks warning insufficient", flush=True)
        run = client.command("industrial_emergency", 30)["experiment_id"]
        env_alarm = client.wait("local fire through the inter-Fog outage",
                                lambda state: detected(state, run, "fire"), seconds=25)
        deadline = time.monotonic() + 15
        while not local_exists("worker-processor", run, "fall"):
            assert time.monotonic() < deadline, "worker fall was not persisted locally"
            time.sleep(0.8)
        assert env_alarm["source"] == "fog2"
        print("PASS both local detectors with the bridge disconnected", flush=True)
    finally:
        restored = time.monotonic()
        docker("network", "connect", "--alias", "fog2-bridge", network, broker)
    client.wait("bridge and fresh remote context after reconnection", lambda state: state["health"]["bridge"]
                and state["health"]["freshness"]["fog1"] is not None
                and state["health"]["freshness"]["fog1"] < 4, seconds=30)
    recovery_s = round(time.monotonic() - restored, 3)
    print("PASS restored bridge and fresh remote context", flush=True)

    run = client.command("industrial_emergency", 30)["experiment_id"]
    compose("stop", "dashboard-backend")
    try:
        deadline = time.monotonic() + 25
        while not (local_exists("environment-processor", run, "fire") and
                   local_exists("worker-processor", run, "fall")):
            assert time.monotonic() < deadline, "local alarms missing during dashboard outage"
            time.sleep(0.8)
    finally:
        compose("start", "dashboard-backend")
    client.wait("queued local event replay after dashboard restart", lambda state:
                detected(state, run, "fire") and detected(state, run, "fall"), seconds=40)
    print("PASS dashboard outage and QoS 1 event recovery", flush=True)

    compose("restart", "collaborative-engine")
    client.wait("fusion service after restart", lambda state: state["health"]["services"]
                .get("collaborative-engine", {}).get("online"), seconds=30)
    query = ("import sqlite3,sys; db=sqlite3.connect('file:/data/state.sqlite?mode=ro',uri=True);"
             "print(db.execute('SELECT count(*) FROM history WHERE event_id=?',(sys.argv[1],)).fetchone()[0])")
    assert compose("exec", "-T", "collaborative-engine", "python", "-c", query, warning["event_id"]) == "1"
    assert any(item["alert_id"] == warning["alert_id"] for item in client.get("/api/warnings/history"))
    print("PASS persisted warning survives fusion restart", flush=True)

    start = client.command("different_zone", 30)
    run = start["experiment_id"]
    client.wait("separated zone observations", lambda state:
                len({ctx["zone_id"] for ctx in state["contexts"] if ctx["experiment_id"] == run}) == 2,
                seconds=20)
    remaining = max(0.0, start["start"] + 22 - time.time())
    time.sleep(remaining)
    assert not detected(client.get("/api/snapshot"), run, COMBUSTION)
    with urlopen(args.url, timeout=3) as page:
        contents = page.read().decode()
        assert "<title>SafeFog | Industrial safety monitor</title>" in contents
        asset = contents.split('src="', 1)[1].split('"', 1)[0]
    with urlopen(args.url + asset, timeout=3) as script:
        bundle = script.read()
        assert b"Collaborative intelligence" in bundle and b"/api/live" in bundle
    print("PASS different-zone rejection and bundled dashboard delivery", flush=True)

    args.output.parent.mkdir(parents=True, exist_ok=True)
    detected_at = datetime.fromisoformat(warning["detected_at"]).timestamp()
    sample_time = max(datetime.fromisoformat(warning["supporting_evidence"][field]).timestamp()
                      for field in ("worker_window_end", "environment_window_end"))
    args.output.write_text(json.dumps({
        "sub_threshold_combustion": "passed", "warning_score": warning["risk_score"],
        "local_alarms_at_warning": warning["local_hazards_detected"],
        "bridge_loss_insufficient_data": "passed", "independent_processing_during_bridge_loss": "passed",
        "bridge_recovery_seconds": recovery_s, "dashboard_outage_and_queued_local_events": "passed",
        "persistent_warning_restart": "passed", "different_zone_rejection": "passed", "dashboard_bundle": "passed",
        "dashboard_websocket_warning": "passed",
        "scenario_start_to_detection_seconds": round(detected_at - schedule["start"], 3),
        "latest_contributing_sample_to_detection_ms": round((detected_at - sample_time) * 1000, 3),
    }, indent=2), encoding="utf-8")
    client.command("normal", action="reset")


if __name__ == "__main__":
    main()

