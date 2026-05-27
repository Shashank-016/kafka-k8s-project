# Kafka + Kubernetes System Monitoring

A production-grade local demo of Apache Kafka on Kubernetes: real system metrics flow
through an event-driven pipeline, get stored in SQLite, exposed via a REST API, visualised
in a live web dashboard, and trigger threshold-based alerts.

---

## Architecture

```
┌──────────────────────────────────────────────────────────────────────────────┐
│                       Minikube Cluster (namespace: kafka)                    │
│                                                                              │
│  ┌────────────────┐    "system-logs"    ┌──────────────────┐                │
│  │ kafka-producer │ ─────────────────▶  │  kafka-consumer  │                │
│  │                │                     │                  │──┐             │
│  │  • CPU/Mem/Disk│    "system-logs"    └──────────────────┘  │ shared PVC  │
│  │  • every 5 s   │ ─────────────────▶  ┌──────────────────┐  │             │
│  └────────────────┘                     │  kafka-alerter   │  │             │
│                                         │                  │──┤             │
│  Kafka Cluster (Strimzi)                │  • Thresholds    │  │             │
│  ┌──────────────────────────────┐       │  • Alerts→DB+Kfk │  │             │
│  │ ZooKeeper │ Broker │ TopicOp │       └──────────────────┘  │             │
│  └──────────────────────────────┘                              │             │
│                                         ┌──────────────────┐  │             │
│                                         │    kafka-api     │◀─┘             │
│                                         │  Flask :5000     │                │
│                                         │  /metrics/*      │                │
│                                         │  /alerts/*       │                │
│                                         │  /health         │                │
│                                         └────────┬─────────┘                │
│                                                  │ nginx proxy               │
│                                         ┌────────▼─────────┐                │
│                                         │ kafka-dashboard  │                │
│                                         │  nginx :3000     │◀── browser     │
│                                         │  Live charts     │                │
│                                         │  Alert banners   │                │
│                                         └──────────────────┘                │
└──────────────────────────────────────────────────────────────────────────────┘
```

See [ARCHITECTURE.md](ARCHITECTURE.md) for the detailed component diagram.

---

## Tech Stack

| Layer | Technology |
|-------|-----------|
| Message broker | Apache Kafka (via Strimzi Operator) |
| Orchestration | Kubernetes (Minikube) |
| Producer | Python + psutil |
| Consumer | Python + kafka-python |
| Alerter | Python + kafka-python |
| REST API | Python + Flask + flask-cors |
| Dashboard | HTML/JS + Chart.js + nginx |
| Storage | SQLite (WAL mode, shared PVC) |

---

## Quick Start

### Prerequisites

| Tool | Minimum | Check |
|------|---------|-------|
| Docker Desktop | 24.x | `docker --version` |
| Minikube | 1.32+ | `minikube version` |
| kubectl | 1.28+ | `kubectl version --client` |

**Windows:** Ensure Docker Desktop is running before starting Minikube.

### 3 commands to get running

```bash
# 1. Start Minikube with enough resources
minikube start --cpus=4 --memory=4096 --driver=docker

# 2. One-time cluster setup (Strimzi operator + Kafka cluster, ~5 min)
./scripts/setup.sh

# 3. Build images and deploy all 5 services (~3 min)
./scripts/deploy.sh
```

### Access the dashboard

```bash
kubectl port-forward svc/kafka-dashboard 3000:3000 -n kafka
# Open http://localhost:3000
```

---

## Features

### Producer
- Reads real CPU, memory, disk, and network stats via `psutil`
- Assigns severity (DEBUG / INFO / WARNING / CRITICAL) based on thresholds
- Publishes structured JSON to Kafka `system-logs` topic every 5 seconds
- Graceful shutdown on SIGTERM (Kubernetes pod lifecycle)

### Consumer
- Subscribes to `system-logs` with consumer group `system-logs-processor`
- Filters messages below `MIN_SEVERITY` (configurable)
- Stores metrics + processing stats in SQLite with WAL mode
- Logs rolling 30-second averages every `STATS_INTERVAL_SECONDS`

### REST API
```
GET  /health                       → database connectivity check
GET  /metrics/latest?limit=N       → last N readings (newest first)
GET  /metrics/stats?minutes=N      → avg/max/min CPU, memory, disk
GET  /metrics/summary              → current values + total count + alert count
GET  /alerts?status=unacknowledged → active alerts
GET  /alerts/history?limit=N       → full alert history
POST /alerts/acknowledge/:id       → mark alert acknowledged
```

### Dashboard
- Live CPU, Memory, Disk gauges with color coding (green/yellow/red)
- 60-minute stats panel (average, max, min)
- Chart.js line chart: CPU + Memory over last 30 readings
- Sortable metrics table (last 20 readings)
- Alert banner with acknowledge button
- Auto-updates every 3 seconds via nginx proxy (single port-forward)

### Alerter
Watches `system-logs` on its own consumer group and fires alerts when:

| Severity | CPU | Memory | Disk |
|----------|-----|--------|------|
| INFO | > 50% | > 60% | > 70% |
| WARNING | > 70% | > 75% | > 85% |
| CRITICAL | > 85% | > 90% | > 95% |

Each alert is written to the shared SQLite `alerts` table and published to the
Kafka `alerts` topic for downstream consumers.

---

## API Documentation

### `GET /health`
```bash
curl http://localhost:5000/health
```
```json
{"status": "ok", "database": "connected", "timestamp": "2024-01-15T10:00:00Z"}
```

### `GET /metrics/latest?limit=5`
```bash
curl "http://localhost:5000/metrics/latest?limit=5"
```
```json
[
  {"id": 1042, "received_at": "2024-01-15T10:05:00Z", "severity": "INFO",
   "cpu_percent": 35.1, "memory_percent": 47.2, "disk_percent": 12.0},
  ...
]
```

### `GET /metrics/stats?minutes=10`
```bash
curl "http://localhost:5000/metrics/stats?minutes=10"
```
```json
{"avg_cpu": 28.4, "max_cpu": 55.2, "min_cpu": 8.1,
 "avg_memory": 46.3, "max_memory": 48.1, "min_memory": 44.9,
 "sample_count": 120, "window_minutes": 10}
```

### `GET /metrics/summary`
```bash
curl http://localhost:5000/metrics/summary
```
```json
{"current_cpu": 35.1, "current_memory": 47.2, "current_disk": 12.0,
 "total_messages": 5432, "alerts_count": 3}
```

### `GET /alerts`
```bash
curl http://localhost:5000/alerts
```
```json
[{"id": 7, "alert_severity": "CRITICAL", "metric": "cpu",
  "value": 92.3, "threshold": 85.0, "timestamp": "2024-...", "acknowledged": 0}]
```

### `POST /alerts/acknowledge/7`
```bash
curl -X POST http://localhost:5000/alerts/acknowledge/7
```
```json
{"status": "ok", "alert_id": 7}
```

---

## Configuration

All settings live in `kubernetes/configmap.yaml`. Re-apply and rollout restart to change:

```bash
kubectl apply -f kubernetes/configmap.yaml -n kafka
kubectl rollout restart deployment/kafka-producer kafka-consumer kafka-alerter -n kafka
```

| Variable | Default | Description |
|----------|---------|-------------|
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka-cluster-kafka-bootstrap...` | Broker address |
| `KAFKA_TOPIC` | `system-logs` | Metrics topic |
| `PRODUCE_INTERVAL_SECONDS` | `5` | How often producer sends |
| `STATS_INTERVAL_SECONDS` | `30` | Consumer stats logging interval |
| `LOG_LEVEL` | `INFO` | `DEBUG` / `INFO` / `WARNING` / `ERROR` |
| `MIN_SEVERITY` | `DEBUG` | Drop messages below this level |

---

## Testing & Commands

See [TESTING.md](TESTING.md) for the full step-by-step guide. Quick reference:

```bash
# All pods
kubectl get pods -n kafka

# Stream all service logs
kubectl logs -f -l app=kafka-producer  -n kafka
kubectl logs -f -l app=kafka-consumer  -n kafka
kubectl logs -f -l app=kafka-alerter   -n kafka
kubectl logs -f -l app=kafka-api       -n kafka

# API endpoints (requires port-forward on 5000)
curl http://localhost:5000/health
curl "http://localhost:5000/metrics/latest?limit=5"
curl "http://localhost:5000/metrics/stats?minutes=10"
curl http://localhost:5000/alerts

# Database inspection
API_POD=$(kubectl get pod -n kafka -l app=kafka-api -o jsonpath='{.items[0].metadata.name}')
kubectl exec -it "$API_POD" -n kafka -- sqlite3 /data/metrics.db ".tables"
kubectl exec -it "$API_POD" -n kafka -- sqlite3 /data/metrics.db \
  "SELECT received_at, severity, cpu_percent FROM metrics ORDER BY id DESC LIMIT 10;"
kubectl exec -it "$API_POD" -n kafka -- sqlite3 /data/metrics.db \
  "SELECT * FROM alerts ORDER BY id DESC LIMIT 10;"

# Scale consumer
kubectl scale deployment kafka-consumer --replicas=3 -n kafka

# Restart a service
kubectl rollout restart deployment/kafka-api -n kafka

# Force-trigger alert (insert test data)
kubectl exec -it "$API_POD" -n kafka -- sqlite3 /data/metrics.db \
  "INSERT INTO alerts (alert_severity,metric,value,threshold,timestamp)
   VALUES ('CRITICAL','cpu',92.5,85.0,datetime('now'));"

# Kafka topic info
kubectl exec -it kafka-cluster-kafka-0 -n kafka -- \
  bin/kafka-topics.sh --bootstrap-server localhost:9092 --list

# Consumer group lag
kubectl exec -it kafka-cluster-kafka-0 -n kafka -- \
  bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --describe --group system-logs-processor
```

---

## Kubernetes Concepts Explained

### Deployments
Each service (producer, consumer, api, dashboard, alerter) is a `Deployment`.
Kubernetes ensures the desired replica count is always running — if a pod crashes,
it's automatically restarted. The `spec.template` describes the pod: which container
image to run, how much CPU/memory to allocate, and what environment variables to inject.

### ConfigMap
`kafka-config` stores shared configuration (broker URL, topic name, etc.) separately
from the application code. Both producer and consumer reference it via `envFrom`.
This means you can change Kafka settings without rebuilding Docker images — just
`kubectl apply` the updated ConfigMap and rollout restart.

### Services (ClusterIP)
`kafka-api` and `kafka-dashboard` each have a `Service` of type `ClusterIP`. This gives
them a stable internal DNS name (`kafka-api.kafka.svc.cluster.local`) and load-balances
traffic to all matching pods. Pods find each other by name, not IP address.

### PersistentVolumeClaim (PVC)
`metrics-data-pvc` gives consumer, api, and alerter a shared directory backed by a
`hostPath` on the Minikube node. Unlike `emptyDir` (pod-local, lost on delete),
this volume survives pod restarts. All three pods mount it at `/data` and share
the same `metrics.db` file — safe because SQLite WAL mode allows multiple concurrent
readers and serialises writes.

### Init Containers
The producer and alerter pods have an init container (`wait-for-kafka`) that polls
Kafka's port with `nc` until it responds. The main container starts only after the
init container exits 0. This solves the chicken-and-egg startup ordering problem
without complex retry logic in application code.

---

## What I Learned

### Kafka
- **Topics** are append-only, partitioned logs. Producers write; consumers read at their
  own pace with committed offsets. The producer and consumer are fully decoupled.
- **Consumer groups** allow horizontal scaling: multiple consumers share partitions.
  Two groups (consumer + alerter) each get a full copy of every message.
- **At-least-once delivery** means messages can be redelivered. `INSERT OR IGNORE` on
  the unique `message_id` field makes the consumer idempotent.
- **WAL replication** (`acks=all`) ensures the leader doesn't ack a message until the
  in-sync replicas have written it — critical for durability.

### Kubernetes
- **Reconciliation loop**: Kubernetes controllers continuously compare actual state to
  desired state and act to close the gap. Deployments, Services, and PVCs all work this way.
- **DNS-based service discovery**: `kafka-api.kafka.svc.cluster.local` resolves to the
  ClusterIP — pods never need to know each other's IP addresses.
- **Pod lifecycle hooks** (SIGTERM + graceful shutdown) let containers flush buffers and
  close connections before being killed. Both consumer and alerter handle SIGTERM.
- **Resource limits** prevent a runaway pod from starving the Minikube node.

### Event-Driven Architecture
- Producers and consumers are independently deployable and scalable.
- Adding the alerter required zero changes to the producer or consumer.
- The Kafka topic acts as a durable buffer — if the alerter restarts, it resumes from
  its last committed offset and processes any missed messages.

### Microservices Pattern
- Each service has a single responsibility (produce / consume / alert / serve API / render UI).
- Services communicate via Kafka (async) or HTTP (sync, internal only).
- The shared SQLite PVC is a pragmatic simplification for a single-node demo; in production
  this would be a proper database like PostgreSQL with a ClusterIP service.

---

## Troubleshooting

| Symptom | Likely Cause | Fix |
|---------|-------------|-----|
| Pod in `CrashLoopBackOff` | Kafka not ready | Init container retries; wait 2–3 min |
| `NoBrokersAvailable` | Wrong bootstrap address | Check ConfigMap DNS name |
| API returns 404 on `/metrics/stats` | No data yet | Wait 1 min for producer to send |
| `ImagePullBackOff` | Image not loaded into Minikube | `minikube image load <image>:latest` |
| PVC stays in `Pending` | storage.yaml not applied | `kubectl apply -f kubernetes/storage.yaml` |
| Dashboard shows "API Disconnected" | kafka-api pod not ready | `kubectl get pods -n kafka` |
| Alert table empty | Metrics below thresholds | Insert test alert (see TESTING.md §5) |
| SQLite locked errors | Concurrent writes | Already handled by WAL + 30s timeout |

---

## Next Steps / Extensions

- **Deploy to AWS EKS** — replace hostPath PV with an EBS-backed PVC; push images to ECR
- **Add Prometheus + Grafana** — annotate pods with `/metrics` endpoint; import dashboards
- **Multi-node Kafka cluster** — increase `kafka.replicas` to 3 in `kafka-cluster.yaml`
- **Machine learning anomaly detection** — train on rolling baselines; replace static thresholds
- **Persistent alert routing** — forward Kafka `alerts` topic to PagerDuty / Slack webhook
- **Authentication** — add JWT middleware to the Flask API; protect the dashboard with nginx auth
- **Horizontal Pod Autoscaler** — scale consumer replicas based on Kafka consumer lag metric

---

## Cleanup

```bash
./scripts/cleanup.sh
# Or manually:
kubectl delete deployment kafka-producer kafka-consumer kafka-api kafka-dashboard kafka-alerter -n kafka
kubectl delete service kafka-api kafka-dashboard -n kafka
kubectl delete pvc metrics-data-pvc -n kafka
kubectl delete pv metrics-data-pv
kubectl delete kafka kafka-cluster -n kafka
kubectl delete namespace kafka
minikube stop
```
