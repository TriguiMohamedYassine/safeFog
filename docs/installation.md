# Installation and troubleshooting

## Prerequisites

Use WSL2 with a Linux distribution connected to Docker Desktop, or a Linux system with a running Docker Engine and Compose v2. Install `unzip` through the Linux distribution if needed. Clone or extract the source into the Linux filesystem, such as `~/safefog-workspace`. The project source uses LF line endings, and invoking the scripts through Bash works after extraction with any ZIP utility that preserves file contents.

Run `docker info` and `docker compose version` from the WSL terminal. If the daemon is unavailable, start Docker Desktop and check **Settings → Resources → WSL Integration** for your distribution. On a standalone Linux host, use the local Docker daemon and the permissions configured by the system administrator. Refer to the [Docker Desktop WSL guide](https://docs.docker.com/desktop/features/wsl/).

## Common problems

| Symptom | Check |
|---|---|
| Port 8080 is occupied | Set a free `DASHBOARD_PORT` in `.env`, then rerun start |
| Missing password during Compose interpolation | Run `bash scripts/safefog.sh init` from the source directory |
| A service stays unhealthy | Check `docker compose ps` and `docker compose logs --tail 50 SERVICE` |
| Worker context stays unavailable | Verify both broker states, the bridge, source clocks, and the worker processor logs |
| Warning fails with a custom profile | Restore the experimental defaults, then try seed 42 and `combustion` |
| Control endpoint returns 403 | Load the token from `bash scripts/safefog.sh token` |
| REST works but the dashboard uses polling | Check reverse proxy WebSocket upgrade handling and reload |
| Bridge restoration says the endpoint exists | The broker is already attached, or Compose recreated it while testing |
| Build cannot download images or packages | Check Docker's registry, proxy, and DNS settings |

The deployment keeps SQLite state and broker sessions in named volumes. `docker compose down` removes the containers and networks and preserves those volumes. Backups can be created while the application is running. Changing simulator inventory requires restarting the service with its new environment.

## Multiple entities

Set `WORKERS=W001:A1,W002:B1` and `STATIONS=Z001:A1,Z002:B1` in `.env`. Select matching IDs and one zone when starting a paired experiment. The unselected devices continue their normal profile. A pause freezes the scenario clock and continues sending sensor readings at the selected phase. Reset generates a new normal run and retains historical incidents.

