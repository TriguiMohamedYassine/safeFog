# SafeFog deterministic replay

Both configurations used the same local detections from the same samples. The augmented configuration adds collaboration. Labels indicate designed combined-risk episodes. The unit of classification is a scenario/seed run. Scores describe these synthetic runs.

| Configuration | TP | FP | TN | FN | Precision | Recall | F1 |
|---|---:|---:|---:|---:|---:|---:|---:|
| Independent | 6 | 0 | 21 | 15 | 1.000 | 0.286 | 0.444 |
| Augmented | 21 | 0 | 21 | 0 | 1.000 | 1.000 | 1.000 |

Positive lead times were observed in 3 runs, with a median of 9 seconds.

The chart compares serialized UTF-8 payload bytes. The raw-forwarding baseline would forward every valid generated raw message in each direction once. Replay counts include no MQTT headers, TCP framing, retransmissions, or broker control traffic. The production bridge carries summary and event traffic. Offline CPU/RSS apply to the replay process.

See the live smoke test for container and bridge behavior. Network end-to-end timing and recovery time require live measurements.
