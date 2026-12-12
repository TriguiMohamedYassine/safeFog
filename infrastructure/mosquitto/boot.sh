#!/bin/sh
set -eu
umask 077
cfg=/tmp/safefog-mqtt
mkdir -p "$cfg"
rm -f "$cfg/passwords" "$cfg/mosquitto.conf"
user() {
  if [ -f "$cfg/passwords" ]; then
    mosquitto_passwd -b "$cfg/passwords" "$1" "$2"
  else
    mosquitto_passwd -c -b "$cfg/passwords" "$1" "$2"
  fi
}
if [ "$FOG" = fog1 ]; then
  user worker_sim "$WORKER_SIM_PASSWORD"
  user worker_proc "$WORKER_PROC_PASSWORD"
  user health1 "$HEALTH1_PASSWORD"
else
  user env_sim "$ENV_SIM_PASSWORD"
  user env_proc "$ENV_PROC_PASSWORD"
  user fusion "$FUSION_PASSWORD"
  user dash "$DASH_PASSWORD"
  user health2 "$HEALTH2_PASSWORD"
fi
user bridge "$BRIDGE_PASSWORD"
cat > "$cfg/mosquitto.conf" <<EOF
listener 1883 0.0.0.0
allow_anonymous false
password_file $cfg/passwords
acl_file /opt/safefog/$FOG.acl
persistence true
persistence_location /mosquitto/data/
autosave_interval 5
max_queued_messages 1024
max_queued_bytes 4194304
message_size_limit 32768
log_type error
log_type warning
log_type notice
log_dest stdout
EOF
if [ "$FOG" = fog1 ]; then
  peer=${FOG_BRIDGE_ADDRESS:-fog2-bridge:1883}
  bind=${FOG_BRIDGE_BIND_ADDRESS:-}
  case "$peer" in
    *[!a-zA-Z0-9.:-]*) printf '%s\n' "Invalid FOG_BRIDGE_ADDRESS" >&2; exit 1 ;;
  esac
  case "$bind" in
    *[!0-9.]*) printf '%s\n' "Invalid FOG_BRIDGE_BIND_ADDRESS" >&2; exit 1 ;;
  esac
  cat >> "$cfg/mosquitto.conf" <<EOF
connection safe-fog1-to-fog2
address $peer
EOF
  if [ -n "$bind" ]; then
    printf 'bridge_bind_address %s\n' "$bind" >> "$cfg/mosquitto.conf"
  fi
  cat >> "$cfg/mosquitto.conf" <<EOF
local_username bridge
local_password $BRIDGE_PASSWORD
remote_username bridge
remote_password $BRIDGE_PASSWORD
remote_clientid safefog-fog1
cleansession false
start_type automatic
restart_timeout 2 5
keepalive_interval 5
notifications true
notification_topic \$SYS/broker/connection/safefog-fog1/state
bridge_attempt_unsubscribe false
topic factory/context/fog1/workers/+ out 1
topic factory/events/fog1/+/+ out 1
topic factory/context/fog2/environment/+ in 1
topic factory/events/fog2/+/+ in 1
topic factory/alerts/collaborative/+/+ in 1
EOF
fi
chown -R mosquitto:mosquitto "$cfg" /mosquitto/data
exec mosquitto -c "$cfg/mosquitto.conf"

