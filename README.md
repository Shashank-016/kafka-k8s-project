# Kafka + Kubernetes Local Project

A complete local demo of Apache Kafka running on Kubernetes, with a Python producer that
ships real system metrics and a Python consumer that stores processed results in SQLite.

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────────┐
│                         Minikube Cluster                            │
│                                                                     │
│  ┌────────────────┐    Kafka Topic     ┌────────────────────────┐  │
│  │  kafka-producer │ ──"system-logs"──▶ │   kafka-consumer       │  │
│  │  (Deployment)   │                   │   (Deployment)          │  │
│  │                 │                   │                         │  │
│  │  • psutil CPU   │                   │  • Filter by severity   │  │
│  │  • memory / disk│                   │  • Aggregate stats      │  │
│  │  • every 5s     │                   │  • Write to SQLite /data│  │
│  └────────────────┘                   └────────────────────────┘  │
│                                                                     │
│  ┌──────────────────────────────────────────────────────────────┐  │
│  │  Strimzi Kafka Cluster (kafka-cluster)                       │  │
│  │                                                              │  │
│  │  ┌─────────────┐   ┌────────────┐   ┌──────────────────┐   │  │
│  │  │  ZooKeeper  │   │   Broker   │   │  Topic Operator   │   │  │
│  │  │  (1 pod)    │   │  (1 pod)   │   │  (creates topics) │   │  │
│  │  └─────────────┘   └────────────┘   └──────────────────┘   │  │
│  └──────────────────────────────────────────────────────────────┘  │
│                                                                     │
│  Namespace: kafka         ConfigMap: kafka-config                   │
└─────────────────────────────────────────────────────────────────────┘
```

### What Kafka does here
Apache Kafka is a distributed message broker. The producer sends JSON messages
(system metrics) to the `system-logs` topic. The consumer reads from that topic,
processes messages independently, and stores results. They are fully decoupled —
the producer doesn't know or care whether the consumer is running.

### What Kubernetes does here
Kubernetes orchestrates the containerised workloads. It schedules pods onto the
Minikube node, restarts them on failure, injects config via ConfigMap, and provides
internal DNS (`kafka-cluster-kafka-bootstrap.kafka.svc.cluster.local`) so services
discover each other without hardcoded IPs.

---

## Prerequisites

| Tool | Minimum Version | Check |
|------|----------------|-------|
| Docker Desktop | 24.x | `docker --version` |
| Minikube | 1.32+ | `minikube version` |
| kubectl | 1.28+ | `kubectl version --client` |
| Git | any | `git --version` |
| Python | 3.10+ (local dev only) | `python --version` |

**Windows users:** Ensure Docker Desktop is running before starting Minikube.

---

## Quick Start (5 commands)

```bash
# 1. Clone the repository
git clone https://github.com/<your-username>/kafka-k8s-project.git
cd kafka-k8s-project

# 2. Make scripts executable
chmod +x scripts/*.sh

# 3. Install Minikube + Strimzi + Kafka (one-time setup, ~5 min)
./scripts/setup.sh

# 4. Build images and deploy producer/consumer (~2 min)
./scripts/deploy.sh

# 5. Watch it work
kubectl logs -f -l app=kafka-producer -n kafka
```

---

## Step-by-Step Local Setup

### Step 1 — Install Minikube

**macOS:**
```bash
brew install minikube
```

**Linux:**
```bash
curl -Lo minikube https://storage.googleapis.com/minikube/releases/latest/minikube-linux-amd64
sudo install minikube /usr/local/bin/
```

**Windows (PowerShell as Admin):**
```powershell
winget install Kubernetes.minikube
```

### Step 2 — Start Minikube

```bash
minikube start --cpus=4 --memory=4096 --driver=docker
minikube status   # should show: Running
```

### Step 3 — Install Strimzi Operator

```bash
kubectl create namespace kafka
kubectl create -f https://strimzi.io/install/latest?namespace=kafka -n kafka
kubectl wait deployment/strimzi-cluster-operator -n kafka \
  --for=condition=Available --timeout=180s
```

### Step 4 — Deploy Kafka Cluster

```bash
kubectl apply -f kubernetes/kafka-cluster.yaml -n kafka
# Wait ~3 minutes for Kafka to be ready
kubectl wait kafka/kafka-cluster -n kafka --for=condition=Ready --timeout=300s
```

### Step 5 — Build and Deploy Applications

```bash
# Build Docker images
docker build -t kafka-producer:latest producer/
docker build -t kafka-consumer:latest consumer/

# Load into Minikube's local image store (no registry needed)
minikube image load kafka-producer:latest
minikube image load kafka-consumer:latest

# Deploy
kubectl apply -f kubernetes/configmap.yaml -n kafka
kubectl apply -f kubernetes/producer-deployment.yaml -n kafka
kubectl apply -f kubernetes/consumer-deployment.yaml -n kafka
```

---

## Monitoring & Verification

### Check all pods are running
```bash
kubectl get pods -n kafka
# Expected output:
# NAME                                          READY   STATUS    RESTARTS
# kafka-cluster-entity-operator-xxx             3/3     Running   0
# kafka-cluster-kafka-0                         1/1     Running   0
# kafka-cluster-zookeeper-0                     1/1     Running   0
# kafka-consumer-xxx                            1/1     Running   0
# kafka-producer-xxx                            1/1     Running   0
# strimzi-cluster-operator-xxx                  1/1     Running   0
```

### Stream producer logs
```bash
kubectl logs -f -l app=kafka-producer -n kafka
```

### Stream consumer logs
```bash
kubectl logs -f -l app=kafka-consumer -n kafka
```

### Manually produce a test message
```bash
# Open an interactive shell on the Kafka broker pod
kubectl exec -it kafka-cluster-kafka-0 -n kafka -- bash

# Inside the pod:
bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 \
  --topic system-logs
# Type: {"message_id":"test-001","severity":"WARNING","cpu_percent":88}
# Press Ctrl+D when done
```

### Manually consume messages
```bash
kubectl exec -it kafka-cluster-kafka-0 -n kafka -- \
  bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic system-logs \
  --from-beginning \
  --max-messages 5
```

### Verify Kafka topic partitions
```bash
kubectl exec -it kafka-cluster-kafka-0 -n kafka -- \
  bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --describe \
  --topic system-logs
```

### Query the SQLite database
```bash
CONSUMER_POD=$(kubectl get pod -n kafka -l app=kafka-consumer -o jsonpath='{.items[0].metadata.name}')

# List tables
kubectl exec -it "$CONSUMER_POD" -n kafka -- sqlite3 /data/metrics.db ".tables"

# Recent metrics
kubectl exec -it "$CONSUMER_POD" -n kafka -- \
  sqlite3 /data/metrics.db \
  "SELECT received_at, severity, cpu_percent, memory_percent FROM metrics ORDER BY id DESC LIMIT 10;"

# Stats history
kubectl exec -it "$CONSUMER_POD" -n kafka -- \
  sqlite3 /data/metrics.db \
  "SELECT recorded_at, messages_received, messages_stored, avg_cpu, avg_memory FROM processing_stats;"

# Severity breakdown
kubectl exec -it "$CONSUMER_POD" -n kafka -- \
  sqlite3 /data/metrics.db \
  "SELECT severity, COUNT(*) as count FROM metrics GROUP BY severity;"
```

---

## Expected Output

### Producer (every 5 seconds)
```
[2024-01-15T10:00:05Z] [INFO]  === Kafka Producer Starting ===
[2024-01-15T10:00:05Z] [INFO]  Bootstrap servers: ['kafka-cluster-kafka-bootstrap.kafka.svc.cluster.local:9092']
[2024-01-15T10:00:05Z] [INFO]  Connected to Kafka brokers: [...]
[2024-01-15T10:00:06Z] [INFO]  Sending: severity=INFO cpu=12.3% mem=45.6%
[2024-01-15T10:00:11Z] [INFO]  Sending: severity=DEBUG cpu=8.1% mem=44.9%
[2024-01-15T10:00:35Z] [INFO]  STATS | sent=6 failed=0 uptime=30.0s rate=0.20 msg/s
```

### Consumer (processing messages)
```
[2024-01-15T10:00:07Z] [INFO]  === Kafka Consumer Starting ===
[2024-01-15T10:00:07Z] [INFO]  Connected to Kafka | topic=system-logs group=system-logs-processor
[2024-01-15T10:00:07Z] [INFO]  Database initialised at /data/metrics.db
[2024-01-15T10:00:08Z] [INFO]  Processing msg_id=a1b2c3d4... severity=INFO cpu=12.3% mem=45.6%
[2024-01-15T10:00:37Z] [INFO]  STATS | received=6 stored=6 filtered=0 errors=0 uptime=30s |
                                severity breakdown: DEBUG=2 INFO=3 WARNING=1 CRITICAL=0 |
                                avg_cpu=10.5% avg_mem=45.2%
```

---

## Configuration

All settings are in `kubernetes/configmap.yaml`. Edit and re-apply to change behaviour:

| Variable | Default | Description |
|----------|---------|-------------|
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka-cluster-kafka-bootstrap...` | Broker address |
| `KAFKA_TOPIC` | `system-logs` | Topic name |
| `PRODUCE_INTERVAL_SECONDS` | `5` | How often producer sends |
| `STATS_INTERVAL_SECONDS` | `30` | Consumer stats logging interval |
| `LOG_LEVEL` | `INFO` | `DEBUG`, `INFO`, `WARNING`, `ERROR` |
| `MIN_SEVERITY` | `DEBUG` | Filter messages below this severity |

Re-apply after editing:
```bash
kubectl apply -f kubernetes/configmap.yaml -n kafka
kubectl rollout restart deployment/kafka-producer kafka-consumer -n kafka
```

---

## Scaling

### Add more consumer replicas (consumer group)
```bash
kubectl scale deployment kafka-consumer --replicas=3 -n kafka
# Kafka will rebalance the 3 partitions across 3 consumer instances
kubectl get pods -n kafka -l app=kafka-consumer
```

### Add a second broker to the Kafka cluster
Edit `kubernetes/kafka-cluster.yaml`: change `kafka.replicas: 1` to `2`, then:
```bash
kubectl apply -f kubernetes/kafka-cluster.yaml -n kafka
kubectl get pods -n kafka -w  # Watch the new broker pod come up
```

---

## Cleanup

```bash
./scripts/cleanup.sh
# Or step-by-step:
kubectl delete deployment kafka-producer kafka-consumer -n kafka
kubectl delete kafka kafka-cluster -n kafka
kubectl delete namespace kafka
minikube stop
```

---

## Troubleshooting

| Symptom | Likely Cause | Fix |
|---------|-------------|-----|
| Producer pod in `CrashLoopBackOff` | Kafka not ready yet | Init container retries; wait 2 min |
| `NoBrokersAvailable` in logs | Wrong bootstrap address | Check ConfigMap DNS name |
| Consumer not processing messages | Topic doesn't exist | Check `kubectl get kafkatopic -n kafka` |
| `ImagePullBackOff` | Image not in Minikube | Run `minikube image load kafka-producer:latest` |
| Strimzi operator pending | Insufficient cluster memory | Restart Minikube with `--memory=6144` |
| SQLite empty | Consumer filtered all messages | Lower `MIN_SEVERITY` to `DEBUG` |

---

## What I Learned / Key Concepts

### Kafka
- **Topics** are the fundamental unit — like a named, ordered log. Producers append, consumers read.
- **Partitions** allow parallel consumption; each partition is consumed by one consumer in a group.
- **Consumer groups** provide load-balancing and fault tolerance across consumer instances.
- **Offsets** track where each consumer group is — Kafka retains messages independently of consumption.
- **At-least-once delivery** means a message may be delivered more than once (we handle this with `INSERT OR IGNORE` on the unique `message_id`).

### Kubernetes
- **Deployments** describe desired state; the controller reconciles actual state to match.
- **Pods** are the atomic unit — one or more containers sharing a network and storage.
- **ConfigMaps** decouple configuration from application code.
- **Init containers** solve the startup ordering problem (wait for Kafka before starting the app).
- **Internal DNS** (`service.namespace.svc.cluster.local`) lets pods find each other by name.
- **emptyDir volumes** provide ephemeral storage scoped to the pod lifecycle.

### Strimzi
- A Kubernetes **Operator** that understands Kafka — you describe what you want (CRD), the operator reconciles it.
- Manages Kafka upgrades, config changes, and topic lifecycle declaratively.
