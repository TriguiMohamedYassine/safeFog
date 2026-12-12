import argparse
import os
import sqlite3
import sys
import tempfile
from pathlib import Path
from urllib.request import Request, urlopen

from .simulation import SCENARIOS

parser = argparse.ArgumentParser()
parser.add_argument("action", choices=("start", "reset", "pause", "resume", "snapshot", "backup"))
parser.add_argument("scenario", nargs="?", default="normal")
parser.add_argument("--duration", type=float, default=35.0)
parser.add_argument("--seed", type=int, default=42)
parser.add_argument("--worker")
parser.add_argument("--station")
parser.add_argument("--zone", default="A1")
args = parser.parse_args()
if args.action == "backup":
    if args.scenario not in {"state.sqlite", "dashboard.sqlite"}:
        parser.error("select state.sqlite or dashboard.sqlite")
    with tempfile.TemporaryDirectory() as temporary:
        target = Path(temporary) / "backup.sqlite"
        with sqlite3.connect(f"file:/data/{args.scenario}?mode=ro", uri=True) as source:
            with sqlite3.connect(target) as backup:
                source.backup(backup)
        sys.stdout.buffer.write(target.read_bytes())
else:
    import json

    if args.action == "snapshot":
        request = "http://127.0.0.1:8000/api/snapshot"
    else:
        if args.scenario not in SCENARIOS:
            parser.error(f"choose a scenario from {', '.join(SCENARIOS)}")
        request = Request(
            "http://127.0.0.1:8000/api/scenario",
            data=json.dumps(vars(args)).encode(),
            headers={"Content-Type": "application/json", "X-Control-Token": os.environ["CONTROL_TOKEN"]},
        )
    with urlopen(request, timeout=10) as response:
        sys.stdout.buffer.write(response.read() + b"\n")

