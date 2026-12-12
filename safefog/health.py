import json
import os
import time
from pathlib import Path
from urllib.request import urlopen

if os.getenv("ROLE") == "dashboard-backend":
    with urlopen("http://127.0.0.1:8000/api/health", timeout=2) as response:
        if not json.load(response)["broker2"]:
            raise SystemExit(1)
else:
    path = Path("/tmp/safefog-alive")
    if not path.exists() or time.time() - path.stat().st_mtime > 8:
        raise SystemExit(1)

