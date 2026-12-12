# Architecture and MQTT contract

```mermaid
flowchart LR
  subgraph N1["fog1-network"]
    W["Worker badges"]
    B1["Fog 1 Mosquitto"]
    P1["Worker processor"]
    D1[("Worker SQLite")]
    W -->|Raw worker telemetry| B1
    B1 --> P1
    P1 -->|Features and incidents| B1
    P1 --> D1
  end
  subgraph B["inter-fog-network"]
    Bridge["Native Mosquitto bridge"]
  end
  B1 <-->|Topic allowlist| Bridge
  Bridge <-->|Topic allowlist| B2
  subgraph N2["fog2-network"]
    Z["Environment stations"]
    B2["Fog 2 Mosquitto"]
    P2["Environment processor"]
    D2[("Environment SQLite")]
    F["Collaborative engine"]
    D3[("Warning SQLite")]
    API["FastAPI dashboard"]
    D4[("Projection SQLite")]
    UI["React dashboard"]
    Z -->|Raw environment telemetry| B2
    B2 --> P2
    P2 -->|Features and incidents| B2
    P2 --> D2
    B2 <-->|Contexts, events, warnings| F
    F --> D3
    B2 --> API
    API --> D4
    UI <-->|REST and WebSocket| API
  end
  Browser["Browser on localhost"] <--> UI
```

The IoT devices emit samples. Edge measurements are the individual sensor observations from those devices. Local Fog processors sanitize and reduce these measurements into features and independently detect hazards. Contextual feature exchange sends short-window summaries across the bridge. The collaborative engine matches summaries by zone and overlapping time and combines evidence from multiple sensors. Proactive detection is the subset that can warn before a corresponding local alarm. The combined industrial emergency rule correlates active alarms reactively.

The brokers have separate data volumes, password files and ACLs. They are the only members of the inter-Fog network. Network aliases target the bridge interface, allowing a targeted disconnection while preserving each local network. The controller writes one atomic experiment plan to a separate volume. Simulators read that plan and generate telemetry locally. The dashboard reads the MQTT-backed projection, including window summaries from Fog 1, with zero access to the worker SQLite database or Docker socket. Nginx binds to localhost.

| Topics | QoS | Bridge |
|---|---:|---|
| `factory/raw/fog1/workers/{id}`, `factory/raw/fog2/environment/{id}` | 0 | Local |
| `factory/events/fog1/{id}/{hazard}` | 1 | Fog 1 → Fog 2 |
| `factory/events/fog2/{id}/{hazard}` | 1 | Fog 2 → Fog 1 |
| `factory/context/fog1/workers/{id}` | 1 | Fog 1 → Fog 2 |
| `factory/context/fog2/environment/{id}` | 1 | Fog 2 → Fog 1 |
| `factory/alerts/collaborative/{zone}/{risk}` | 1 | Fog 2 → Fog 1 |
| `factory/status/{fog}/{service}` | best effort | Local |
| `$SYS/broker/connection/safefog-fog1/state` | 1 | Bridge notification |

Application context and event publications use non-retained MQTT messages. The status notifications use retained messages where they represent service availability. Each bridge rule uses exactly one direction for its topic family. The authenticated service identities and their direct topic permissions are in `infrastructure/mosquitto/*.acl`. See the [Mosquitto bridge configuration reference](https://www.mosquitto.org/man/mosquitto-conf-5.html).

Outbox writes and journal transitions share one SQLite transaction. The publisher removes an outbox item after it receives the QoS 1 broker acknowledgement. In-flight replay can redeliver duplicates. The dashboard projection uses the event UUID as its primary key and acknowledges after projection. The broker and subscribers use bounded queues. The persistent dashboard session receives queued events after a short dashboard outage. Broker disk snapshots and per-client queue limits bound the guarantees available during hard crashes and extended outages.

The README links to OpenAPI for the REST paths. `/api/live` streams dashboard snapshots. The frontend retries the WebSocket and falls back to REST polling. Control actions require the generated token in the `X-Control-Token` header.

