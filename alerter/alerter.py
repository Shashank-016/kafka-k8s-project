"""
Alerter Service - Threshold-based Alert Generator

Consumes 'system-logs' Kafka topic on its own consumer group ("alerter-processor"),
evaluates CPU/memory/disk thresholds, and for every breach:
  1. Writes an alert row to the shared SQLite 'alerts' table (via PVC).
  2. Publishes an alert message to the Kafka 'alerts' topic.

Thresholds (configurable via THRESHOLDS dict):
  INFO:     cpu>50%  | memory>60%  | disk>70%
  WARNING:  cpu>70%  | memory>75%  | disk>85%
  CRITICAL: cpu>85%  | memory>90%  | disk>95%
"""

import json
import os
import signal
import sqlite3
import sys
import time
from datetime import datetime, timezone

from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import NoBrokersAvailable

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092").split(",")
CONSUME_TOPIC     = os.getenv("KAFKA_TOPIC", "system-logs")
ALERT_TOPIC       = "alerts"
CONSUMER_GROUP    = "alerter-processor"   # separate from consumer's group
DB_PATH           = os.getenv("DB_PATH", "/data/metrics.db")

THRESHOLDS = {
    "CRITICAL": {"cpu": 85,  "memory": 90, "disk": 95},
    "WARNING":  {"cpu": 70,  "memory": 75, "disk": 85},
    "INFO":     {"cpu": 50,  "memory": 60, "disk": 70},
}

running         = True
alerts_generated = 0


def log(level, message):
    ts = datetime.now(timezone.utc).isoformat()
    print(f"[{ts}] [{level}] {message}", flush=True)


def handle_shutdown(signum, frame):
    global running
    log("INFO", f"Signal {signum} received, shutting down...")
    running = False


signal.signal(signal.SIGTERM, handle_shutdown)
signal.signal(signal.SIGINT, handle_shutdown)


# ── Database ──────────────────────────────────────────────────────────────────

def init_alerts_table(db_path):
    """Ensure the alerts table exists; consumer may not have created it yet."""
    os.makedirs(os.path.dirname(db_path), exist_ok=True)
    conn = sqlite3.connect(db_path, timeout=30, check_same_thread=False)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("""
        CREATE TABLE IF NOT EXISTS alerts (
            id             INTEGER PRIMARY KEY AUTOINCREMENT,
            alert_severity TEXT    NOT NULL,
            metric         TEXT    NOT NULL,
            value          REAL    NOT NULL,
            threshold      REAL    NOT NULL,
            timestamp      DATETIME NOT NULL,
            acknowledged   BOOLEAN DEFAULT 0
        )
    """)
    conn.commit()
    log("INFO", f"Alerts table ready at {db_path}")
    return conn


def store_alert(conn, severity, metric, value, threshold):
    """Write one alert row; returns the new row id."""
    global alerts_generated
    try:
        cursor = conn.execute(
            """INSERT INTO alerts (alert_severity, metric, value, threshold, timestamp)
               VALUES (?, ?, ?, ?, ?)""",
            (severity, metric, round(value, 2), threshold, datetime.now(timezone.utc).isoformat()),
        )
        conn.commit()
        alerts_generated += 1
        log("INFO", f"Alert stored in DB: alert_id={cursor.lastrowid}")
        return cursor.lastrowid
    except sqlite3.Error as exc:
        log("ERROR", f"DB alert insert failed: {exc}")
        return None


# ── Threshold evaluation ──────────────────────────────────────────────────────

def check_thresholds(data):
    """
    For each metric, find the highest severity threshold that is exceeded.
    Returns a list of (severity, metric, value, threshold) tuples — at most
    one entry per metric.
    """
    metrics_to_check = [
        ("cpu",    data.get("cpu_percent",    0) or 0),
        ("memory", data.get("memory_percent", 0) or 0),
        ("disk",   data.get("disk_percent",   0) or 0),
    ]
    exceeded = []
    for metric, value in metrics_to_check:
        for severity in ("CRITICAL", "WARNING", "INFO"):
            threshold = THRESHOLDS[severity][metric]
            if value > threshold:
                exceeded.append((severity, metric, value, threshold))
                break  # report only highest severity per metric
    return exceeded


# ── Kafka helpers ─────────────────────────────────────────────────────────────

def create_consumer():
    while running:
        try:
            consumer = KafkaConsumer(
                CONSUME_TOPIC,
                bootstrap_servers=BOOTSTRAP_SERVERS,
                group_id=CONSUMER_GROUP,
                value_deserializer=lambda b: json.loads(b.decode("utf-8")),
                auto_offset_reset="latest",   # only alert on new messages
                enable_auto_commit=True,
                auto_commit_interval_ms=5000,
                session_timeout_ms=30000,
                heartbeat_interval_ms=10000,
            )
            log("INFO", f"Alerter consumer connected | topic={CONSUME_TOPIC} group={CONSUMER_GROUP}")
            return consumer
        except NoBrokersAvailable:
            log("WARNING", "No brokers available, retrying in 5s...")
            time.sleep(5)
        except Exception as exc:
            log("ERROR", f"Consumer creation failed: {exc}, retrying in 5s...")
            time.sleep(5)
    sys.exit(0)


def create_alert_producer():
    while running:
        try:
            producer = KafkaProducer(
                bootstrap_servers=BOOTSTRAP_SERVERS,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                acks="all",
                retries=3,
                retry_backoff_ms=500,
            )
            log("INFO", "Alert Kafka producer connected")
            return producer
        except NoBrokersAvailable:
            log("WARNING", "No brokers for alert producer, retrying in 5s...")
            time.sleep(5)
        except Exception as exc:
            log("ERROR", f"Alert producer creation failed: {exc}, retrying in 5s...")
            time.sleep(5)
    sys.exit(0)


# ── Main ──────────────────────────────────────────────────────────────────────

def main():
    log("INFO", "=== Kafka Alerter Starting ===")
    log("INFO", f"Brokers: {BOOTSTRAP_SERVERS} | Watch: {CONSUME_TOPIC} | DB: {DB_PATH}")
    log("INFO", f"CRITICAL: cpu>{THRESHOLDS['CRITICAL']['cpu']}% | "
               f"mem>{THRESHOLDS['CRITICAL']['memory']}% | "
               f"disk>{THRESHOLDS['CRITICAL']['disk']}%")
    log("INFO", f"WARNING:  cpu>{THRESHOLDS['WARNING']['cpu']}% | "
               f"mem>{THRESHOLDS['WARNING']['memory']}% | "
               f"disk>{THRESHOLDS['WARNING']['disk']}%")

    conn     = init_alerts_table(DB_PATH)
    consumer = create_consumer()
    producer = create_alert_producer()

    try:
        while running:
            records = consumer.poll(timeout_ms=1000)
            for _partition, messages in records.items():
                for msg in messages:
                    try:
                        data     = msg.value
                        exceeded = check_thresholds(data)

                        for severity, metric, value, threshold in exceeded:
                            log(
                                "INFO",
                                f"{metric.upper()} threshold exceeded: "
                                f"{value:.1f}% > {threshold}% ({severity} ALERT)",
                            )

                            alert_id = store_alert(conn, severity, metric, value, threshold)

                            alert_msg = {
                                "alert_id":    alert_id,
                                "severity":    severity,
                                "metric":      metric,
                                "value":       round(value, 2),
                                "threshold":   threshold,
                                "timestamp":   datetime.now(timezone.utc).isoformat(),
                                "source_host": data.get("source_host"),
                            }
                            try:
                                producer.send(ALERT_TOPIC, value=alert_msg)
                                producer.flush(timeout=3)
                                log("DEBUG", f"Alert published to Kafka topic '{ALERT_TOPIC}'")
                            except Exception as kafka_err:
                                log("WARNING", f"Could not publish alert to Kafka: {kafka_err}")

                    except (json.JSONDecodeError, KeyError, TypeError) as exc:
                        log("ERROR", f"Malformed message: {exc}")

    except Exception as exc:
        log("ERROR", f"Unexpected error in main loop: {exc}")
    finally:
        consumer.close()
        producer.close()
        conn.close()
        log("INFO", f"Alerter stopped. Total alerts generated: {alerts_generated}")


if __name__ == "__main__":
    main()
