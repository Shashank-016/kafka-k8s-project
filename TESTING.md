# Testing Guide

Step-by-step instructions for verifying every component of the system.
Run these after `./scripts/deploy.sh` completes successfully.

---

## 0. Prerequisites check

```bash
# All 7+ pods should be Running (Strimzi operator, ZooKeeper, Broker, EntityOp, + our 5 services)
kubectl get pods -n kafka

# Expected STATUS = Running for:
# kafka-cluster-entity-operator-*
# kafka-cluster-kafka-0
# kafka-cluster-zookeeper-0
# kafka-producer-*
# kafka-consumer-*
# kafka-api-*
# kafka-dashboard-*
# kafka-alerter-*
# strimzi-cluster-operator-*
```

---

## 1. Verify producer is sending metrics

```bash
kubectl logs -f -l app=kafka-producer -n kafka
# Expected every 5s:
# [INFO] Sending: severity=DEBUG cpu=12.3% mem=45.6%
# [INFO] Sending: severity=INFO  cpu=55.1% mem=62.3%
```

---

## 2. Verify consumer is receiving and storing

```bash
kubectl logs -f -l app=kafka-consumer -n kafka
# Expected:
# [INFO] Processing msg_id=a1b2c3d4... severity=INFO cpu=12.3% mem=45.6%
# [INFO] STATS | received=N stored=N filtered=0 errors=0 ...
```

Query the SQLite database directly:
```bash
API_POD=$(kubectl get pod -n kafka -l app=kafka-api -o jsonpath='{.items[0].metadata.name}')

# List tables (should show: metrics, processing_stats, alerts)
kubectl exec -it "$API_POD" -n kafka -- sqlite3 /data/metrics.db ".tables"

# Last 5 metric rows
kubectl exec -it "$API_POD" -n kafka -- sqlite3 /data/metrics.db \
  "SELECT received_at, severity, cpu_percent, memory_percent FROM metrics ORDER BY id DESC LIMIT 5;"

# Row count
kubectl exec -it "$API_POD" -n kafka -- sqlite3 /data/metrics.db \
  "SELECT COUNT(*) FROM metrics;"
```

---

## 3. Test the REST API (Phase 1)

```bash
# Start port-forward in a separate terminal
kubectl port-forward svc/kafka-api 5000:5000 -n kafka

# Health check — should return {"status":"ok","database":"connected"}
curl http://localhost:5000/health

# Latest 5 metrics
curl "http://localhost:5000/metrics/latest?limit=5" | python -m json.tool

# 10-minute stats
curl "http://localhost:5000/metrics/stats?minutes=10" | python -m json.tool

# Summary (current values + total count)
curl http://localhost:5000/metrics/summary | python -m json.tool

# Alerts (empty until alerter fires, or [] if no thresholds exceeded)
curl http://localhost:5000/alerts | python -m json.tool
```

Expected `/health` response:
```json
{
  "status": "ok",
  "database": "connected",
  "timestamp": "2024-..."
}
```

Expected `/metrics/stats` response:
```json
{
  "avg_cpu": 12.4,
  "max_cpu": 25.1,
  "min_cpu": 8.2,
  "avg_memory": 45.6,
  ...
  "sample_count": 72,
  "window_minutes": 10
}
```

---

## 4. Test the Dashboard (Phase 2)

```bash
# Start port-forward (only one needed — nginx proxies API calls internally)
kubectl port-forward svc/kafka-dashboard 3000:3000 -n kafka
```

Open **http://localhost:3000** in your browser.

Verify:
- [ ] Page loads with dark theme
- [ ] CPU, Memory, Disk gauges show values (not `--`)
- [ ] Gauge colors update: green <50%, yellow 50-80%, red >80%
- [ ] Stats panel shows avg/max/min values
- [ ] Chart shows two lines (CPU + Memory)
- [ ] Recent readings table has rows
- [ ] Footer shows "Connected" with green dot
- [ ] Values update automatically every 3 seconds (watch the timestamp)

---

## 5. Test the Alerter (Phase 3)

```bash
# Watch alerter logs
kubectl logs -f -l app=kafka-alerter -n kafka

# Expected on startup:
# [INFO] === Kafka Alerter Starting ===
# [INFO] CRITICAL: cpu>85% | mem>90% | disk>95%
# [INFO] Alerter consumer connected | topic=system-logs group=alerter-processor
```

If the system is running with low load (normal CPU), no alerts will appear.
To verify alert storage works, insert a test alert directly:

```bash
API_POD=$(kubectl get pod -n kafka -l app=kafka-api -o jsonpath='{.items[0].metadata.name}')

# Manually insert a test alert
kubectl exec -it "$API_POD" -n kafka -- sqlite3 /data/metrics.db \
  "INSERT INTO alerts (alert_severity, metric, value, threshold, timestamp)
   VALUES ('CRITICAL', 'cpu', 92.5, 85.0, datetime('now'));"

# Verify via API
curl http://localhost:5000/alerts | python -m json.tool
# Should return the CRITICAL alert

# Verify dashboard shows alert banner (refresh browser)

# Acknowledge the alert
curl -X POST http://localhost:5000/alerts/acknowledge/1
# Returns: {"status": "ok", "alert_id": 1}

# Confirm it's acknowledged
curl "http://localhost:5000/alerts?status=unacknowledged" | python -m json.tool
# Should return [] (empty)

# Full history
curl "http://localhost:5000/alerts/history?limit=10" | python -m json.tool
```

---

## 6. Scale and resilience tests

### Scale the consumer to 2 replicas
```bash
kubectl scale deployment kafka-consumer --replicas=2 -n kafka
kubectl get pods -n kafka -l app=kafka-consumer
# Both pods share the PVC and the same SQLite file (WAL mode handles concurrent writes)
```

### Kill and restart the consumer pod
```bash
kubectl delete pod -l app=kafka-consumer -n kafka
# Kubernetes restarts it automatically; database persists via PVC
kubectl get pods -n kafka -w
```

### Restart all services
```bash
kubectl rollout restart deployment/kafka-producer kafka-consumer kafka-api kafka-alerter kafka-dashboard -n kafka
kubectl get pods -n kafka -w  # watch them come back up
```

### Verify database survives pod restart
```bash
# Record current count
COUNT_BEFORE=$(kubectl exec -it $(kubectl get pod -n kafka -l app=kafka-api -o jsonpath='{.items[0].metadata.name}') \
  -n kafka -- sqlite3 /data/metrics.db "SELECT COUNT(*) FROM metrics;")
echo "Before restart: $COUNT_BEFORE rows"

# Delete pod (K8s restarts it)
kubectl delete pod -l app=kafka-api -n kafka
sleep 30

# Count again after pod restarts
API_POD=$(kubectl get pod -n kafka -l app=kafka-api -o jsonpath='{.items[0].metadata.name}')
COUNT_AFTER=$(kubectl exec -it "$API_POD" -n kafka -- sqlite3 /data/metrics.db "SELECT COUNT(*) FROM metrics;")
echo "After restart: $COUNT_AFTER rows (should be >= $COUNT_BEFORE)"
```

---

## 7. Kafka topic inspection

```bash
# Check topics exist
kubectl exec -it kafka-cluster-kafka-0 -n kafka -- \
  bin/kafka-topics.sh --bootstrap-server localhost:9092 --list

# Should show: system-logs (and 'alerts' once alerter has produced to it)

# Describe the system-logs topic
kubectl exec -it kafka-cluster-kafka-0 -n kafka -- \
  bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --describe --topic system-logs

# Show consumer group lag
kubectl exec -it kafka-cluster-kafka-0 -n kafka -- \
  bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --describe --group system-logs-processor

# Alerter's consumer group
kubectl exec -it kafka-cluster-kafka-0 -n kafka -- \
  bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --describe --group alerter-processor
```

---

## 8. Verification checklist

After running all tests above:

- [ ] `kubectl get pods -n kafka` — all pods Running
- [ ] `curl localhost:5000/health` — `{"status":"ok"}`
- [ ] `curl localhost:5000/metrics/latest?limit=5` — 5 metric rows
- [ ] `curl localhost:5000/metrics/stats?minutes=10` — averages populated
- [ ] `curl localhost:5000/metrics/summary` — current readings + total count
- [ ] `curl localhost:5000/alerts` — works (empty or populated)
- [ ] Dashboard at `localhost:3000` — loads, gauges animate, updates every 3s
- [ ] Alert banner appears when test alert inserted
- [ ] Acknowledge button removes alert from unacknowledged list
- [ ] Alerter logs show it's consuming from system-logs
- [ ] Database row count survives pod restart (PVC working)
- [ ] Consumer group lag stays low (consumer keeping up with producer)
