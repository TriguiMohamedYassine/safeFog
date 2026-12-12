#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

usage() {
  printf '%s\n' 'Usage: bash scripts/safefog-ip.sh fog1|fog2 start|stop|status|ip|logs|bridge-down|bridge-up' \
    'Fog 2 also accepts scenario and smoke commands.'
  exit 2
}

node="${1:-}"
action="${2:-start}"
case "$node" in fog1|fog2) ;; *) usage ;; esac
case "$action" in start|stop|status|ip|logs|scenario|smoke|bridge-down|bridge-up) ;; *) usage ;; esac
if [[ $# -gt 1 ]]; then shift 2; else shift; fi

export SAFEFOG_IP_STACK="${SAFEFOG_IP_STACK:-safefog-ip}"
export FOG1_IP="${FOG1_IP:-10.77.42.11}" FOG2_IP="${FOG2_IP:-10.77.42.12}"
export SAFEFOG_IP_DASHBOARD_PORT="${SAFEFOG_IP_DASHBOARD_PORT:-18082}"
subnet="${SAFEFOG_IP_SUBNET:-10.77.42.0/24}"
network="$SAFEFOG_IP_STACK-transit"
volume="$SAFEFOG_IP_STACK-scenario-control"
broker="$node-mosquitto"
if [[ "$node" = fog1 ]]; then node_ip="$FOG1_IP"; else node_ip="$FOG2_IP"; fi

docker_client=docker
if ! command -v "$docker_client" >/dev/null || ! "$docker_client" info --format '{{.ServerVersion}}' >/dev/null 2>&1; then
  docker_client=docker.exe
  if ! command -v "$docker_client" >/dev/null; then
    docker_client='/mnt/c/Program Files/Docker/Docker/resources/bin/docker.exe'
  fi
  if ! command -v "$docker_client" >/dev/null; then
    printf '%s\n' 'Start Docker Desktop or connect this WSL distribution to a Docker engine.' >&2
    exit 1
  fi
  windows_env='SAFEFOG_IP_STACK/w:FOG1_IP/w:FOG2_IP/w:SAFEFOG_IP_DASHBOARD_PORT/w'
  export WSLENV="${WSLENV:+$WSLENV:}$windows_env"
fi

compose() {
  "$docker_client" compose -f compose.yaml -f compose.ip.yaml \
    -p "$SAFEFOG_IP_STACK-$node" --profile "$node" "$@"
}

broker_id() {
  local id
  id=$(compose ps -q "$broker")
  if [[ -z "$id" ]]; then
    printf '%s\n' "$broker is not running." >&2
    return 1
  fi
  printf '%s\n' "$id"
}

prepare_network() {
  if ! "$docker_client" network inspect "$network" >/dev/null 2>&1; then
    "$docker_client" network create --driver bridge --internal --subnet "$subnet" "$network" >/dev/null \
      || "$docker_client" network inspect "$network" >/dev/null
  fi
  local configuration
  configuration=$("$docker_client" network inspect "$network" \
    --format '{{.Driver}} {{.Internal}} {{range .IPAM.Config}}{{.Subnet}}{{end}}' | tr -d '\r')
  if [[ "$configuration" != "bridge true $subnet" ]]; then
    printf '%s\n' "Network $network must be an internal Docker bridge with subnet $subnet." >&2
    return 1
  fi
  "$docker_client" volume create "$volume" >/dev/null
}

show_ip() {
  local id
  id=$(broker_id)
  local address
  address=$("$docker_client" inspect --format '{{range .NetworkSettings.Networks}}{{println .IPAddress}}{{end}}' "$id" |
    tr -d '\r' | grep -Fx -- "$node_ip")
  printf '%s transit IP: %s\n' "$node" "$address" 
}

case "$action" in
  start)
    bash scripts/safefog.sh init
    compose config --quiet
    prepare_network
    compose up --build -d --wait
    compose ps
    show_ip
    ;;
  stop) compose stop ;;
  status) compose ps ;;
  ip) show_ip ;;
  logs) compose logs "$@" ;;
  scenario|smoke)
    [[ "$node" = fog2 ]] || usage
    if [[ "$action" = scenario ]]; then
      compose exec -T dashboard-backend python -m safefog.cli "$@"
    else
      compose exec -T dashboard-backend python -m tests.live "$@"
    fi
    ;;
  bridge-down) "$docker_client" network disconnect "$network" "$(broker_id)" ;;
  bridge-up) "$docker_client" network connect --ip "$node_ip" --alias "$node-bridge" "$network" "$(broker_id)" ;;
esac

