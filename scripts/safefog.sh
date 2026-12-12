#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

init() {
  if [[ -e .env ]]; then
    printf '%s\n' "Using existing .env"
    return
  fi
  umask 077
  tmp=$(mktemp .env.XXXXXX)
  trap 'rm -f "$tmp"' RETURN
  cat .env.example > "$tmp"
  for name in WORKER_SIM WORKER_PROC ENV_SIM ENV_PROC FUSION DASH BRIDGE HEALTH1 HEALTH2; do
    printf '%s_PASSWORD=%s\n' "$name" "$(od -An -N24 -tx1 /dev/urandom | tr -d ' \n')" >> "$tmp"
  done
  printf 'CONTROL_TOKEN=%s\n' "$(od -An -N24 -tx1 /dev/urandom | tr -d ' \n')" >> "$tmp"
  mv -n "$tmp" .env
  printf '%s\n' "Initialized .env"
}

preflight() {
  docker info --format '{{.ServerVersion}}' >/dev/null
  docker compose version
  docker compose config --quiet
}

command=${1:-start}
if [[ $# -gt 0 ]]; then shift; fi
case "$command" in
  init) init ;;
  preflight) init; preflight ;;
  start) init; preflight; docker compose up --build -d --wait; docker compose ps ;;
  build) init; preflight; docker compose build ;;
  stop) docker compose stop ;;
  status) docker compose ps ;;
  logs) docker compose logs "$@" ;;
  token) sed -n 's/^CONTROL_TOKEN=//p' .env ;;
  scenario) docker compose exec -T dashboard-backend python -m safefog.cli "$@" ;;
  bridge-down|bridge-up)
    container=$(docker compose ps -q fog2-mosquitto)
    [[ -n "$container" ]]
    project=$(docker inspect --format '{{index .Config.Labels "com.docker.compose.project"}}' "$container")
    network="${project}_inter-fog-network"
    if [[ "$command" = bridge-down ]]; then
      docker network disconnect "$network" "$container"
    else
      docker network connect --alias fog2-bridge "$network" "$container"
    fi
    ;;
  test) docker compose run --rm --no-deps --entrypoint python collaborative-engine -m pytest "$@" ;;
  smoke) docker compose exec -T dashboard-backend python -m tests.live "$@" ;;
  experiment)
    mkdir -p results
    docker compose run --rm --no-deps -v "$PWD/results:/results" --entrypoint python collaborative-engine -m experiments.evaluate /results "$@"
    ;;
  export)
    mkdir -p results
    docker compose logs --no-color > results/compose.log
    docker compose exec -T dashboard-backend python -m safefog.cli snapshot > results/snapshot.json
    ;;
  backup)
    mkdir -p results
    for service in worker-processor environment-processor collaborative-engine dashboard-backend; do
      database=state.sqlite
      if [[ "$service" = dashboard-backend ]]; then database=dashboard.sqlite; fi
      docker compose exec -T "$service" python -m safefog.cli backup "$database" > "results/${service}.sqlite"
    done
    ;;
  *) printf 'Unknown command %s\n' "$command" >&2; exit 2 ;;
esac

