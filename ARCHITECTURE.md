# Architecture

## Full System Diagram

```
╔══════════════════════════════════════════════════════════════════════════════╗
║                         Minikube Cluster (namespace: kafka)                  ║
║                                                                              ║
║  ┌────────────────┐      "system-logs" topic      ┌──────────────────────┐  ║
║  │ kafka-producer │  ──────────────────────────▶  │   kafka-consumer     │  ║
║  │  (Deployment)  │                               │   (Deployment)       │  ║
║  │                │                               │                      │  ║
║  │ • psutil CPU   │      "alerts" topic            │ • Filter severity    │  ║
║  │ • memory/disk  │  ◀──────────────────────────  │ • Aggregate stats    │  ║
║  │ • every 5s     │         (alerter→kafka)        │ • Write SQLite /data │  ║
║  └────────────────┘                               └──────────┬───────────┘  ║
║                                                              │               ║
║                     Kafka Cluster (Strimzi)                  │ shared PVC    ║
║  ┌────────────────────────────────────────┐                  │               ║
║  │  ┌──────────┐  ┌──────────┐           │                  ▼               ║
║  │  │ZooKeeper │  │ Broker   │           │    ┌─────────────────────────┐   ║
║  │  │ (1 pod)  │  │ (1 pod)  │           │    │  metrics-data-pvc       │   ║
║  │  └──────────┘  └──────────┘           │    │  (hostPath PV, 512Mi)   │   ║
║  └────────────────────────────────────────┘    │  /mnt/data/kafka-metrics│   ║
║                                                │                         │   ║
║  ┌──────────────────────────────────────────┐  │  metrics.db             │   ║
║  │  kafka-alerter  (Deployment)             │  │  ┌────────────────────┐ │   ║
║  │                                          │◀─┤  │ TABLE: metrics     │ │   ║
║  │  • Reads "system-logs" (own group)       │  │  │ TABLE: proc_stats  │ │   ║
║  │  • Checks CPU/Memory/Disk thresholds     │  │  │ TABLE: alerts      │ │   ║
║  │  • Writes alerts → SQLite + Kafka        │─▶│  └────────────────────┘ │   ║
║  └──────────────────────────────────────────┘  └──────────┬──────────────┘   ║
║                                                            │               ║
║  ┌───────────────────────────────────────────┐             │               ║
║  │  kafka-api  (Deployment + ClusterIP :5000)│◀────────────┘               ║
║  │                                           │                              ║
║  │  GET /health              (liveness)      │                              ║
║  │  GET /metrics/latest?limit=N              │◀─── curl / dashboard         ║
║  │  GET /metrics/stats?minutes=N             │                              ║
║  │  GET /metrics/summary                     │                              ║
║  │  GET /alerts                              │                              ║
║  │  GET /alerts/history                      │                              ║
║  │  POST /alerts/acknowledge/:id             │                              ║
║  └──────────────────────┬────────────────────┘                              ║
║                         │ HTTP (internal K8s DNS)                           ║
║  ┌──────────────────────▼────────────────────┐                              ║
║  │  kafka-dashboard  (Deployment + ClusterIP :3000)                         ║
║  │                                           │                              ║
║  │  nginx serves static HTML/JS              │◀─── browser (port-forward)   ║
║  │  nginx proxies /api/* → kafka-api:5000    │                              ║
║  │                                           │                              ║
║  │  • Gauges: CPU / Memory / Disk            │                              ║
║  │  • 60-min stats panel (avg/max/min)       │                              ║
║  │  • Chart.js live line chart (last 30 pts) │                              ║
║  │  • Metrics table (last 20 readings)       │                              ║
║  │  • Alert banner + acknowledge button      │                              ║
║  └───────────────────────────────────────────┘                              ║
╚══════════════════════════════════════════════════════════════════════════════╝
```

## Data Flow

```
[Host OS psutil] → producer.py → Kafka "system-logs" ──┬── consumer.py → SQLite metrics table
                                                        │
                                                        └── alerter.py → SQLite alerts table
                                                                       → Kafka "alerts" topic

SQLite ──── api.py (Flask REST) ──── nginx (dashboard) ──── Browser
```

## Component Responsibilities

| Component | Language | Port | Role |
|-----------|----------|------|------|
| **kafka-producer** | Python | — | Reads real system metrics every 5s; publishes JSON to Kafka |
| **kafka-consumer** | Python | — | Consumes messages; filters, aggregates, stores in SQLite |
| **kafka-alerter** | Python | — | Watches for threshold breaches; writes alerts to DB + Kafka |
| **kafka-api** | Python/Flask | 5000 | REST API over SQLite; serves metrics and alert endpoints |
| **kafka-dashboard** | nginx | 3000 | Serves HTML dashboard; proxies `/api/*` to kafka-api |

## Kubernetes Resources

| Resource | Kind | Purpose |
|----------|------|---------|
| `kafka-config` | ConfigMap | Shared environment variables (broker URL, topic, etc.) |
| `metrics-data-pv` | PersistentVolume | hostPath volume on Minikube node |
| `metrics-data-pvc` | PersistentVolumeClaim | Mounted by consumer, api, alerter |
| `kafka-api` | Service (ClusterIP) | Internal DNS `kafka-api.kafka.svc.cluster.local:5000` |
| `kafka-dashboard` | Service (ClusterIP) | Internal DNS `kafka-dashboard.kafka.svc.cluster.local:3000` |

## Why WAL Mode?

SQLite is configured with `PRAGMA journal_mode=WAL` (Write-Ahead Log). This allows:
- **One writer** (consumer or alerter) without blocking **multiple concurrent readers** (api).
- In-pod storage without an external database server.
- Atomic commits even with three pods accessing the same file.

## Port-Forward Strategy

Only one port-forward needed for the full dashboard:
```
kubectl port-forward svc/kafka-dashboard 3000:3000 -n kafka
```
The browser loads the page from `localhost:3000`. All `/api/*` requests go to nginx
inside the pod, which proxies them to `http://kafka-api:5000` using Kubernetes internal
DNS — no second port-forward required.
