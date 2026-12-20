#!/bin/bash

set -e

cd "$(dirname "$0")"

SCENARIO="${1:-normal}"

case "$SCENARIO" in
    normal|fall|thermal|proximity|fall_immobile|fall_recovery)
        ;;
    *)
        echo "Invalid scenario: $SCENARIO"
        exit 1
        ;;
esac

if [ ! -f .env.demo ]; then
    echo "Missing .env.demo"
    exit 1
fi

if docker container inspect worker-simulator >/dev/null 2>&1; then
    docker stop worker-simulator
    docker rm worker-simulator
fi

docker run -d \
    --name worker-simulator \
    --network fog1_fog1-network \
    --env-file .env.demo \
    -e SCENARIO="$SCENARIO" \
    --restart unless-stopped \
    safefog-worker-simulator:1.0

sleep 2

echo "Selected scenario: $SCENARIO"

docker logs --tail 10 worker-simulator
