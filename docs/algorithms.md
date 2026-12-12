# Sensor and algorithm reference

| Signal | Units and meaning |
|---|---|
| Worker acceleration | Three axes in m/s², including gravity |
| Worker gyroscope | Three axes in rad/s |
| Worker temperature | Wearable housing surface temperature in °C, influenced by a simulated external heat source |
| Proximity | Distance to the simulated machine in m |
| Battery | Percent |
| Gas and smoke | Simulated dimensionless sensor indices in [0, 1] |
| Ambient temperature and humidity | °C and relative humidity in percent |
| Flame | Boolean |
| Quality and completeness | Unit ratios in [0, 1] |

Pydantic validates required fields, UUIDs, UTC times, finite numbers, ranges, identities, declared units and the synthetic marker. The processors check topic identity, badge pairing, age, quality, duplicates and monotonic source order. A gap resets window-dependent features. Sequences and windows are tracked per entity. A zone or experiment change starts a new feature window.

The Euclidean norm gives acceleration magnitude and gyroscope magnitude. Dynamic acceleration approximates gravity removal using `abs(norm(acceleration) − 9.81)`. It does not estimate orientation. Activity is the filtered dynamic acceleration. Still time accumulates while dynamic acceleration is below 0.13 m/s². The distance slope gives signed approach velocity. A negative slope means the badge is approaching the machine.

Rolling feature windows use relative timestamps. The defaults are ten seconds of coverage and at least four valid observations. The latest feature windows are published about every two seconds. Mean, minimum, maximum and population standard deviation summarize samples. Temporal slope is the ordinary least squares coefficient `sum((t−mean(t))*(x−mean(x))) / sum((t−mean(t))²)`. Completeness is observed samples divided by the expected number over the window, capped at one. Mean reported sample quality gives contextual quality.

Filtering uses a trailing median of three samples and an exponential moving average `y[t] = alpha*median[t] + (1−alpha)*y[t−1]` with alpha 0.4. Activity and environmental indices use this smoother. Environmental thresholds use the trailing median directly to reduce delay. The latest environmental ambient feature uses the smoother, while the local ambient-heat rule uses the current reading.

## Local hazard rules

All values in the table are experimental settings for the supplied simulator.

| Hazard | Default entry | Clear |
|---|---|---|
| Fall | Acceleration ≥ 24 m/s² and rotation ≥ 3 rad/s in one sample | 18 seconds after impact without detected immobilization |
| Immobilization | At least four seconds of low dynamic acceleration within 120 seconds of impact | Dynamic acceleration ≥ 0.25 m/s² |
| Wearable heat | Housing temperature ≥ 42 °C | Below 41 °C |
| Proximity | Distance ≤ 0.50 m | Above 0.70 m |
| Gas | Median index ≥ 0.82 | Below 0.74 |
| Smoke | Median index ≥ 0.80 | Below 0.72 |
| Fire | Flame detected in one sample | Flame clear |
| Ambient heat | Ambient temperature ≥ 45 °C | Below 43 °C |

Unless marked as single-sample or duration-based, local entry requires two qualifying samples. Clear readings require persistence. SQLite records stable incident IDs and lifecycle transitions. Severity increases when the configured signal reaches the escalation condition.

## Context schema

Contexts carry schema version, UUID, source, entity type and ID, zone, experiment ID, window start and end, publish time, sample count, completeness, mean quality, unit metadata, algorithm configuration version, source-specific features, active hazards, and the simulation marker. See [generated context examples](context-examples.json) for the worker and environmental payloads. To export samples while the stack runs:

```bash
curl -fsS http://localhost:8080/api/contexts > contexts-example.json
```

The source-specific schemas are implemented in `safefog/contracts.py`. Source and topic must agree. A duplicate UUID with differing content registers an identity conflict. Old or future contexts, low-quality samples, and earlier windows are excluded. When multiple stations qualify, the engine picks the smallest end-time difference, then lexical station ID.

## Fusion rules

A pair needs the same zone and experiment, feature ages up to five seconds, window-end skew up to three seconds, at least two seconds of overlap, quality ≥ 0.70 and completeness ≥ 0.60. A zone change replaces the old entity window in the engine. The score is an experimental indicator.

- **Emerging combustion risk** requires thermal, normalized gas and normalized smoke each ≥ 0.45 and positive slopes on all three. The score is `min(1, .35*T + .35*G + .30*S + .10)` once the trends qualify. Thermal normalization uses `clip((mean(last 3 housing temperatures) − 33)/8.5)`. Each environmental index is divided by its configured local limit and clipped. The worked inputs 0.70, 0.65 and 0.60 yield 0.7525.
- **Possible worker gas exposure** requires declining, variable movement, rising gas and no fall alarm. The score combines the normalized gas index and magnitude of the negative activity slope.
- **Combined thermal stress risk** requires sustained activity, warm housing, elevated ambient temperature and humidity. The score combines four normalized contributors. This rule models an experimental thermal load indicator.
- **Combined industrial emergency** correlates a local fall or immobilization with a local gas, smoke or fire hazard. It is reactive and scores one when eligible.

Two distinct qualifying pairs above 0.70 normally enter the warning state. Both contributing context IDs must advance to increment the counter. An eligible emergency enters immediately. Sustained lower risk below 0.62 clears the warning. A missing compatible pair produces insufficient data and leaves the incident open. The warning includes the originating nodes, entity identifiers, measurements summarized as features, local decisions, and explanatory text.

