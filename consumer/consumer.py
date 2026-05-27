"""
Kafka Consumer Service - Log Processor & Aggregator

Consumes messages from 'system-logs' Kafka topic, filters by severity,
aggregates statistics, and persists results to a local SQLite database.
"""

import json
import os
import signal
import sqlite3
import sys
import time
from collections import defaultdict
from datetime import datetime, timezone

from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable

# --- Configuration ---
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092").split(",")
TOPIC = os.getenv("KAFKA_TOPIC", "system-logs")
CONSUMER_GROUP = os.getenv("KAFKA_CONSUMER_GROUP", "system-logs-processor")
DB_PATH = os.getenv("DB_PATH", "/data/metrics.db")
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")
STATS_INTERVAL = int(os.getenv("STATS_INTERVAL_SECONDS", "30"))

# Severity levels in ascending order
SEVERITY_ORDER = {"DEBUG": 0, "INFO": 1, "WARNING": 2, "CRITICAL": 3}
MIN_SEVERITY = os.getenv("MIN_SEVERITY", "DEBUG")  # Filter messages below this

# --- Global counters ---
messages_received = 0
messages_filtered = 0
messages_stored = 0
errors = 0
start_time = time.time()
running = True

# Aggregate buckets: severity -> count
severity_counts = defaultdict(int)


def log(level: str, message: str) -> None:
    levels = {"DEBUG": 0, "INFO": 1, "WARNING": 2, "ERROR": 3}
    if levels.get(level, 1) >= levels.get(LOG_LEVEL, 1):
        ts = datetime.now(timezone.utc).isoformat()
        print(f"[{ts}] [{level}] {message}", flush=True)


def handle_shutdown(signum, frame):
    global running
    log("INFO", f"Received signal {signum}, initiating graceful shutdown...")
    running = False


signal.signal(signal.SIGTERM, handle_shutdown)
signal.signal(signal.SIGINT, handle_shutdown)


def init_database(db_path: str) -> sqlite3.Connection:
    """
    Create SQLite database with metrics and aggregation tables.
    SQLite is perfect for in-pod storage — no external dependency needed.
    """
    import os
    os.makedirs(os.path.dirname(db_path), exist_ok=True)

    conn = sqlite3.connect(db_path, check_same_thread=False)
    conn.execute("PRAGMA journal_mode=WAL")  # Write-Ahead Logging for performance
    conn.execute("PRAGMA synchronous=NORMAL")

    conn.executescript("""
        CREATE TABLE IF NOT EXISTS metrics (
            id          INTEGER PRIMARY KEY AUTOINCREMENT,
            message_id  TEXT UNIQUE,
            received_at TEXT NOT NULL,
            source_host TEXT,
            severity    TEXT,
            cpu_percent REAL,
            memory_percent REAL,
            memory_available_mb REAL,
            disk_percent REAL,
            disk_free_gb REAL,
            net_bytes_sent INTEGER,
            net_bytes_recv INTEGER,
            producer_uptime_s REAL
        );

        CREATE TABLE IF NOT EXISTS processing_stats (
            id              INTEGER PRIMARY KEY AUTOINCREMENT,
            recorded_at     TEXT NOT NULL,
            messages_received INTEGER,
            messages_filtered INTEGER,
            messages_stored   INTEGER,
            errors            INTEGER,
            debug_count       INTEGER DEFAULT 0,
            info_count        INTEGER DEFAULT 0,
            warning_count     INTEGER DEFAULT 0,
            critical_count    INTEGER DEFAULT 0,
            avg_cpu           REAL,
            avg_memory        REAL
        );

        CREATE TABLE IF NOT EXISTS alerts (
            id             INTEGER PRIMARY KEY AUTOINCREMENT,
            alert_severity TEXT    NOT NULL,
            metric         TEXT    NOT NULL,
            value          REAL    NOT NULL,
            threshold      REAL    NOT NULL,
            timestamp      DATETIME NOT NULL,
            acknowledged   BOOLEAN DEFAULT 0
        );

        CREATE INDEX IF NOT EXISTS idx_metrics_severity ON metrics(severity);
        CREATE INDEX IF NOT EXISTS idx_metrics_received_at ON metrics(received_at);
        CREATE INDEX IF NOT EXISTS idx_alerts_severity ON alerts(alert_severity);
        CREATE INDEX IF NOT EXISTS idx_alerts_ack ON alerts(acknowledged);
    """)
    conn.commit()
    log("INFO", f"Database initialised at {db_path}")
    return conn


def store_metric(conn: sqlite3.Connection, data: dict) -> bool:
    """Insert one metrics record; ignores duplicate message_ids."""
    try:
        conn.execute(
            """INSERT OR IGNORE INTO metrics
               (message_id, received_at, source_host, severity,
                cpu_percent, memory_percent, memory_available_mb,
                disk_percent, disk_free_gb, net_bytes_sent,
                net_bytes_recv, producer_uptime_s)
               VALUES (?,?,?,?,?,?,?,?,?,?,?,?)""",
            (
                data.get("message_id"),
                datetime.now(timezone.utc).isoformat(),
                data.get("source_host"),
                data.get("severity"),
                data.get("cpu_percent"),
                data.get("memory_percent"),
                data.get("memory_available_mb"),
                data.get("disk_percent"),
                data.get("disk_free_gb"),
                data.get("net_bytes_sent"),
                data.get("net_bytes_recv"),
                data.get("producer_uptime_s"),
            ),
        )
        conn.commit()
        return True
    except sqlite3.Error as exc:
        log("ERROR", f"DB insert failed: {exc}")
        return False


def record_stats(conn: sqlite3.Connection) -> None:
    """Snapshot current counters into the stats table and log a summary."""
    try:
        # Compute averages from the last 30 seconds of records
        row = conn.execute(
            """SELECT AVG(cpu_percent), AVG(memory_percent)
               FROM metrics
               WHERE received_at > datetime('now', '-30 seconds')"""
        ).fetchone()
        avg_cpu = round(row[0] or 0, 2)
        avg_mem = round(row[1] or 0, 2)

        conn.execute(
            """INSERT INTO processing_stats
               (recorded_at, messages_received, messages_filtered,
                messages_stored, errors,
                debug_count, info_count, warning_count, critical_count,
                avg_cpu, avg_memory)
               VALUES (?,?,?,?,?,?,?,?,?,?,?)""",
            (
                datetime.now(timezone.utc).isoformat(),
                messages_received,
                messages_filtered,
                messages_stored,
                errors,
                severity_counts["DEBUG"],
                severity_counts["INFO"],
                severity_counts["WARNING"],
                severity_counts["CRITICAL"],
                avg_cpu,
                avg_mem,
            ),
        )
        conn.commit()
    except sqlite3.Error as exc:
        log("ERROR", f"Stats insert failed: {exc}")

    uptime = round(time.time() - start_time, 0)
    log(
        "INFO",
        f"STATS | received={messages_received} stored={messages_stored} "
        f"filtered={messages_filtered} errors={errors} uptime={uptime}s | "
        f"severity breakdown: DEBUG={severity_counts['DEBUG']} "
        f"INFO={severity_counts['INFO']} "
        f"WARNING={severity_counts['WARNING']} "
        f"CRITICAL={severity_counts['CRITICAL']} | "
        f"avg_cpu={avg_cpu}% avg_mem={avg_mem}%",
    )


def passes_filter(data: dict) -> bool:
    """Return True if message severity meets the minimum threshold."""
    msg_level = SEVERITY_ORDER.get(data.get("severity", "DEBUG"), 0)
    min_level = SEVERITY_ORDER.get(MIN_SEVERITY, 0)
    return msg_level >= min_level


def create_consumer() -> KafkaConsumer:
    """
    Create KafkaConsumer with retry loop.
    auto_offset_reset='earliest' means we re-read from the start if the
    consumer group has no committed offset — useful for demos/restarts.
    """
    while running:
        try:
            consumer = KafkaConsumer(
                TOPIC,
                bootstrap_servers=BOOTSTRAP_SERVERS,
                group_id=CONSUMER_GROUP,
                value_deserializer=lambda b: json.loads(b.decode("utf-8")),
                auto_offset_reset="earliest",
                enable_auto_commit=True,
                auto_commit_interval_ms=5000,
                session_timeout_ms=30000,
                heartbeat_interval_ms=10000,
            )
            log("INFO", f"Connected to Kafka | topic={TOPIC} group={CONSUMER_GROUP}")
            return consumer
        except NoBrokersAvailable:
            log("WARNING", "No brokers available yet, retrying in 5s...")
            time.sleep(5)
        except Exception as exc:
            log("ERROR", f"Consumer creation failed: {exc}, retrying in 5s...")
            time.sleep(5)

    sys.exit(0)


def main():
    global messages_received, messages_filtered, messages_stored, errors, running

    log("INFO", "=== Kafka Consumer Starting ===")
    log("INFO", f"Brokers: {BOOTSTRAP_SERVERS} | Topic: {TOPIC} | Group: {CONSUMER_GROUP}")
    log("INFO", f"Min severity filter: {MIN_SEVERITY} | DB: {DB_PATH}")

    conn = init_database(DB_PATH)
    consumer = create_consumer()

    stats_timer = time.time()

    try:
        # poll() is non-blocking with a timeout — allows checking `running` flag
        while running:
            records = consumer.poll(timeout_ms=1000)

            for _partition, messages in records.items():
                for msg in messages:
                    messages_received += 1

                    try:
                        data = msg.value
                        severity = data.get("severity", "UNKNOWN")
                        severity_counts[severity] += 1

                        if not passes_filter(data):
                            messages_filtered += 1
                            log("DEBUG", f"Filtered out severity={severity}")
                            continue

                        log(
                            "INFO",
                            f"Processing msg_id={data.get('message_id', 'n/a')[:8]}... "
                            f"severity={severity} "
                            f"cpu={data.get('cpu_percent')}% "
                            f"mem={data.get('memory_percent')}%",
                        )

                        if store_metric(conn, data):
                            messages_stored += 1
                        else:
                            errors += 1

                    except (json.JSONDecodeError, KeyError) as exc:
                        errors += 1
                        log("ERROR", f"Malformed message: {exc}")

            # Periodic stats snapshot
            if time.time() - stats_timer >= STATS_INTERVAL:
                record_stats(conn)
                stats_timer = time.time()

    except Exception as exc:
        log("ERROR", f"Unexpected error: {exc}")
    finally:
        log("INFO", "Final stats before shutdown:")
        record_stats(conn)
        consumer.close()
        conn.close()
        log("INFO", f"Consumer stopped. stored={messages_stored} errors={errors}")


if __name__ == "__main__":
    main()
