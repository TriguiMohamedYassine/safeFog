"""Live acceptance against a running stack within the backend container or through nginx."""
import argparse
import json
import os
import time
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

COMBUSTION = "EMERGING_COMBUSTION_RISK"


class Client:
    def __init__(self, url, token):
        self.url = url.rstrip("/")
        self.token = token

    def get(self, path):
        with urlopen(self.url + path, timeout=3) as response:
            return json.load(response)

    def command(self, scenario, duration=35, action="start"):
        data = json.dumps({"action": action, "scenario": scenario, "duration": duration}).encode()
        request = Request(self.url + "/api/scenario", data=data, headers={
            "Content-Type": "application/json", "X-Control-Token": self.token,
        })
        with urlopen(request, timeout=3) as response:
            return json.load(response)

    def wait(self, description, predicate, seconds=40):
        started = time.monotonic()
        while time.monotonic() - started < seconds:
            try:
                state = self.get("/api/snapshot")
            except (URLError, TimeoutError):
                time.sleep(0.5)
                continue
            evidence = predicate(state)
            if evidence:
                return evidence
            time.sleep(0.35)
        raise AssertionError(f"timed out waiting for {description}")


def detected(state, run, kind):
    return next((event for event in state["history"] if event["experiment_id"] == run
                 and event["status"] == "DETECTED" and event["hazard_type"] == kind), None)


def combustion(client):
    client.wait("both streams and bridge", lambda state: state["health"]["bridge"] and all(
        value is not None and value < 5 for value in state["health"]["freshness"].values()))
    schedule = client.command("combustion", 44)
    run = schedule["experiment_id"]

    def with_warning(state):
        warning = detected(state, run, COMBUSTION)
        if not warning:
            return None
        assert warning["explanation"] and warning["risk_score"] >= 0.7
        assert not warning["local_hazards_detected"]
        assert len(warning["supporting_context_ids"]) == 2
        assert {"fog1", "fog2"} == {ctx["source"] for ctx in state["contexts"] if ctx["experiment_id"] == run}
        assert warning["supporting_evidence"]["spatial_match"]
        assert warning["supporting_evidence"]["temporal_match"]
        assert not any(e["incident_id"] for e in state["history"] if e["experiment_id"] == run)
        return warning

    warning = client.wait("preventive warning without local alarms", with_warning, 30)
    assert any(event["alert_id"] == warning["alert_id"] for event in client.get("/api/warnings/history"))
    return schedule, warning


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", default="http://127.0.0.1:8000")
    parser.add_argument("--env-file", type=Path)
    args = parser.parse_args()
    token = os.getenv("CONTROL_TOKEN", "")
    if args.env_file:
        token = dict(line.split("=", 1) for line in args.env_file.read_text().splitlines()
                     if line and not line.startswith("#"))["CONTROL_TOKEN"]
    client = Client(args.url, token)
    try:
        Client(args.url, "invalid-token").command("normal")
    except HTTPError as error:
        assert error.code == 403
    else:
        raise AssertionError("scenario accepted an invalid control token")
    _, warning = combustion(client)
    print(json.dumps({"result": "passed", "warning": warning["risk_type"], "score": warning["risk_score"],
                      "explanation": warning["explanation"], "local_hazards": warning["local_hazards_detected"]}))


if __name__ == "__main__":
    main()

