# Evaluation and demonstrations

```bash
bash scripts/safefog.sh test -q
bash scripts/safefog.sh smoke
bash scripts/safefog.sh experiment --seeds 42 43 44
```

For the host-side resilience suite, start the project and run `python3 -m tests.resilience` from the source directory using the Linux host's Python. This suite intentionally disconnects the bridge, pauses the dashboard backend, and restarts fusion. It restores the bridge and restarts the dashboard as part of the checks. Its report records measured bridge recovery and scenario-start-to-warning duration through the live Docker setup.

## Scenario matrix

| Scenario | Expected behavior |
|---|---|
| normal | Neither local nor collaborative alerts |
| worker_only, gas_only | Single-node precursor without collaborative alert |
| combustion | Warning with both local detectors clear |
| escalation | Preventive combustion warning followed by local alarms |
| recovery | Warning resolves when features recover without local alarms |
| inactivity | Worker declines in activity without gas evidence |
| gas_exposure | Variable worker activity declines alongside gas increase |
| thermal_stress | Warm, active worker in a hot, humid zone |
| industrial_emergency | Local fall and fire plus reactive correlation |
| different_zone | Same signal patterns, separate zones |
| incompatible_time | Separated signal episodes |
| missing_samples | Thinned environmental stream leaves incomplete context |
| duplicates | Some contexts retransmit without advancing persistence |
| bridge_interruption | Fall and fire profiles for a manual bridge interruption |
| bridge_restoration | Combustion profile for a manual bridge restoration |

Use `bash scripts/safefog.sh bridge-down` and `bridge-up` to perform the transport action for the last two profiles. While the bridge is down, `docker compose logs worker-processor environment-processor` shows local processing. The live resilience suite automates those transport actions.

## Comparative replay

The runner feeds identical deterministic telemetry through the production local-processing code, records events, and assesses the same samples with added fusion. Each scenario has a predefined synthetic label. Reports include CSV and JSON metrics, classification counts, an SVG payload chart, and a Markdown report. Lead time uses matching alarms in the same zone, when a local alarm actually occurs. A disappearing precursor can resolve with no qualifying alarm to compute a lead time. Replay time and process resources are measured locally. Payload bytes estimate application traffic from serialized data without MQTT framing.

Run the live checks for container outcomes and the offline comparison for detector behavior. CPU and RSS in the dashboard refer to the service process. The synthetic labels describe controlled patterns, and the results do not establish real-world predictive performance. A single machine demonstrates logical service/network fault isolation. It has no independent hardware redundancy. The project does not calibrate clinical or industrial safety limits.

