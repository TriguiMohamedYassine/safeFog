# Run SafeFog as two IP-addressed nodes

This mode uses separate Compose projects on the same Docker engine. Each project can start or stop independently from its named WSL terminal. The broker addresses belong to the nodes' private Docker transit interfaces.

| WSL terminal | Compose project | Broker transit address |
|---|---|---|
| Yassine Trigui | `safefog-ip-fog1` | `10.77.42.11:1883` |
| Ahmed Jallouli | `safefog-ip-fog2` | `10.77.42.12:1883` |

In PowerShell, open one terminal for each distribution with the project mounted from Windows:

```powershell
wsl -d yassine-trigui --cd /mnt/c/Users/dell/Desktop/fog/SafeFog
wsl -d ahmed-jallouli --cd /mnt/c/Users/dell/Desktop/fog/SafeFog
```

In Yassine’s terminal run:

```bash
bash scripts/safefog-ip.sh fog1 start
bash scripts/safefog-ip.sh fog1 ip
```

In Ahmed’s terminal run:

```bash
bash scripts/safefog-ip.sh fog2 start
bash scripts/safefog-ip.sh fog2 ip
bash scripts/safefog-ip.sh fog2 scenario start combustion
```

Open [the two-IP dashboard](http://localhost:18082). It shows both broker IPs and the live MQTT bridge state. During the combustion scenario, watch for the collaborative warning with both local detectors clear. To see Fog 1 initiate its connection to the numeric Fog 2 peer, run `bash scripts/safefog-ip.sh fog1 logs -f fog1-mosquitto`.

Fog 1 can start while Fog 2 is offline. The Mosquitto bridge binds its outgoing connection to `10.77.42.11` and retries against `10.77.42.12:1883`. Docker publishes the dashboard on localhost. MQTT remains on internal Docker networks. Worker telemetry and broker or SQLite state stay with each local project. The only shared volume carries the synchronized simulation plan. It keeps the dashboard scenario controls available across both nodes.

To disconnect just the transit link, use `bash scripts/safefog-ip.sh fog2 bridge-down`. Reconnect at the same IP with `bash scripts/safefog-ip.sh fog2 bridge-up`. The local services keep running. `bash scripts/safefog-ip.sh fog2 smoke` runs the collaborative acceptance check once both nodes are up. Stop either project using `bash scripts/safefog-ip.sh fog1 stop` or `bash scripts/safefog-ip.sh fog2 stop`.

For a different private subnet, set `SAFEFOG_IP_STACK`, `SAFEFOG_IP_SUBNET`, `FOG1_IP` and `FOG2_IP` consistently in both terminals before the first start. Set `SAFEFOG_IP_DASHBOARD_PORT` on Fog 2 if port 18082 is occupied. Use Docker Desktop with recent Docker Compose. If using the Windows Docker client from WSL, keep the checkout under a Windows-mounted path so it can resolve the bind mounts.

