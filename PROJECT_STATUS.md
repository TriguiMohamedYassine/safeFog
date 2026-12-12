# SafeFog project status

Built from scratch in an empty workspace for the December 12, 2026 delivery. The application runs on one WSL2 laptop using Docker Desktop.

| Area | Implementation and verification |
|---|---|
| Deployment | Nine Compose services reached healthy from the Ubuntu WSL startup script |
| Network | Separate authenticated Mosquitto brokers and an allowlisted native bridge on three Docker networks |
| Local processing | Configurable simulators, strict contracts, rolling context and independent SQLite-backed incident detection |
| Collaboration | Four rules, three-way combustion score, spatial/temporal matching, and persistent explainable warning lifecycles |
| Dashboard | FastAPI REST and WebSocket projection, React context charts, experiment controls, live architecture, event evidence, and metrics |
| Unit and replay tests | 20 passed in the pinned Python Docker image |
| Comparative benchmark | 42 scenario/seed runs. Local-only detected 6 of 21 synthetic positives. Augmented detection found 21 of 21. Both observed 0 positives across 21 negative cases |
| Live verification | Sub-threshold warning, WebSocket warning delivery, different-zone rejection, bridge loss and restoration, local detections during a bridge outage, queued event recovery during dashboard downtime, and persisted warning after restarting fusion |

The median positive warning lead time in the three replay escalation runs was nine seconds. These designed simulations test implementation behavior under controlled inputs. The dashboard displays fog-local summaries forwarded by MQTT, which preserves the separation of raw worker and environment telemetry. This deployment demonstrates logical service and network resilience on one machine.

See the [benchmark report](docs/verification/report.md), [benchmark CSV](docs/verification/evaluation.csv), [benchmark JSON](docs/verification/evaluation.json), [payload comparison chart](docs/verification/payload.svg), and [live acceptance measurements](docs/verification/live.json).
