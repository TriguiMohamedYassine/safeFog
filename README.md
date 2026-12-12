# SafeFog

SafeFog is a one-laptop Fog Computing research prototype for industrial worker safety. It combines wearable and environmental observations to detect experimental risk patterns. All sensors and scenarios are simulated.

## Start in WSL2

Start Docker Desktop in Windows and enable its WSL integration for your Linux distribution. Open the WSL terminal. These commands assume the ZIP is saved in the Windows `fog` workspace and `unzip` is available.

```bash
mkdir -p ~/safefog-workspace
unzip /mnt/c/Users/dell/Desktop/fog/SafeFog.zip -d ~/safefog-workspace
cd ~/safefog-workspace/SafeFog
bash scripts/safefog.sh start
```

Open [the dashboard](http://localhost:8080) or [the OpenAPI documentation](http://localhost:8080/api/docs). The first build pulls pinned images and packages. Subsequent runs use the locally built images and persisted volumes.

To turn on the coordinated demonstration from the terminal:

```bash
bash scripts/safefog.sh scenario start combustion
```

Watch **Collaborative intelligence**. During this scenario the badge housing warms and the station's gas and smoke indices rise below their individual alarm thresholds. The fusion engine can issue an **emerging combustion risk** warning while both nodes show **No local alarm**. The warning history preserves the explanation and evidence. To use the dashboard controls, run `bash scripts/safefog.sh token` and enter the generated token.

## Run and manage

For a side-by-side demo with two WSL terminals, see [start Fog 1 and Fog 2 with separate IP addresses](docs/two-ip-demo.md).

| Command after `bash scripts/safefog.sh` | Effect |
|---|---|
| `init` | Generate local credentials once |
| `preflight` | Check daemon access, Compose and configuration |
| `build` | Build images |
| `start`, `status`, `stop` | Start and wait, inspect, or stop the project |
| `scenario start escalation --duration 45 --seed 42` | Schedule both simulators |
| `scenario pause`, `scenario resume`, `scenario reset` | Freeze or resume the profile clock, or return to normal |
| `smoke` | Run the live sub-threshold acceptance test |
| `test -q` | Run the automated unit and replay suite in a container |
| `bridge-down`, `bridge-up` | Disconnect or reconnect the inter-Fog bridge endpoint |
| `experiment` | Export deterministic replay results to `results/` |
| `logs --tail 50`, `export`, `backup` | Inspect logs, export a dashboard snapshot, or create consistent SQLite backups |

To set a different dashboard port, initialize first and change `DASHBOARD_PORT` in the generated `.env`. To use Compose directly, run `bash scripts/safefog.sh init` before `docker compose up --build -d --wait`.

- [Architecture and topics](docs/architecture.md)
- [Data dictionary, algorithms, and fusion](docs/algorithms.md)
- [Tests, experiments, and limitations](docs/evaluation.md)
- [Installation and troubleshooting](docs/installation.md)
- [Recorded results and project status](PROJECT_STATUS.md)

