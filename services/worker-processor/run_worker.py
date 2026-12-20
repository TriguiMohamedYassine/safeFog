import os
import signal
import logging

from pathlib import Path

from incident_store import IncidentStore
from processing_engine import ProcessingEngine
from mqtt_runtime import MQTTRuntime


def main():

    logging.basicConfig(
        level=logging.INFO,
        format=(
            "%(asctime)s [%(levelname)s] "
            "%(name)s | %(message)s"
        )
    )

    logger = logging.getLogger("worker-processor")

    db_path = os.getenv(
        "INCIDENT_DB_PATH",
        "/app/data/incidents.db"
    )

    source = os.getenv("FOG_NODE", "fog1")

    if source != "fog1":
        raise ValueError("Invalid Fog Node configuration")

    Path(db_path).parent.mkdir(
        parents=True,
        exist_ok=True
    )

    logger.info(
        "SAFEFOG WORKER PROCESSOR v1.1"
    )

    logger.info(
        "FOG NODE | %s",
        source
    )

    logger.info(
        "DATABASE | %s",
        db_path
    )

    store = IncidentStore(db_path)

    engine = ProcessingEngine(
        store=store,
        source=source
    )

    runtime = MQTTRuntime(
        engine=engine,
        store=store
    )

    def shutdown(signum, frame):
        runtime.request_stop()

    signal.signal(signal.SIGTERM, shutdown)
    signal.signal(signal.SIGINT, shutdown)

    runtime.run()

    logger.info(
        "WORKER PROCESSOR SHUTDOWN COMPLETE"
    )


if __name__ == "__main__":
    main()
