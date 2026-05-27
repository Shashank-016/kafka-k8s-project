"""
Kafka Producer Service - System Metrics & Log Generator

Reads real system metrics (CPU, memory, disk) via psutil and sends
structured JSON messages to the 'system-logs' Kafka topic every 5 seconds.
"""

import json
import os
import signal
import sys
import time
import uuid
from datetime import datetime, timezone

import psutil
from kafka import KafkaProducer
from kafka.errors import KafkaError, NoBrokersAvailable

# --- Configuration from environment variables (set via K8s ConfigMap) ---
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092").split(",")
TOPIC = os.getenv("KAFKA_TOPIC", "system-logs")
INTERVAL_SECONDS = int(os.getenv("PRODUCE_INTERVAL_SECONDS", "5"))
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")
HOSTNAME = os.getenv("HOSTNAME", "unknown-host")

# --- Counters for basic metrics ---
messages_sent = 0
messages_failed = 0
start_time = time.time()

# --- Graceful shutdown flag ---
running = True


def log(level: str, message: str) -> None:
    """Structured console log with ISO timestamp."""
    levels = {"DEBUG": 0, "INFO": 1, "WARNING": 2, "ERROR": 3}
    if levels.get(level, 1) >= levels.get(LOG_LEVEL, 1):
        ts = datetime.now(timezone.utc).isoformat()
        print(f"[{ts}] [{level}] {message}", flush=True)


def handle_shutdown(signum, frame):
    """Handle SIGTERM/SIGINT for graceful pod shutdown."""
    global running
    log("INFO", f"Received signal {signum}, shutting down gracefully...")
    running = False


signal.signal(signal.SIGTERM, handle_shutdown)
signal.signal(signal.SIGINT, handle_shutdown)


def determine_severity(cpu: float, memory: float, disk: float) -> str:
    """Derive log severity from metric thresholds."""
    if cpu > 90 or memory > 90 or disk > 95:
        return "CRITICAL"
    if cpu > 75 or memory > 80 or disk > 85:
        return "WARNING"
    if cpu > 50 or memory > 70:
        return "INFO"
    return "DEBUG"


def collect_metrics() -> dict:
    """Collect real-time system metrics using psutil."""
    cpu = psutil.cpu_percent(interval=1)
    memory = psutil.virtual_memory()
    disk = psutil.disk_usage("/")
    net = psutil.net_io_counters()

    return {
        "message_id": str(uuid.uuid4()),
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "source_host": HOSTNAME,
        "cpu_percent": cpu,
        "memory_percent": memory.percent,
        "memory_available_mb": round(memory.available / 1024 / 1024, 2),
        "disk_percent": disk.percent,
        "disk_free_gb": round(disk.free / 1024 / 1024 / 1024, 2),
        "net_bytes_sent": net.bytes_sent,
        "net_bytes_recv": net.bytes_recv,
        "severity": determine_severity(cpu, memory.percent, disk.percent),
        "producer_uptime_s": round(time.time() - start_time, 1),
    }


def create_producer() -> KafkaProducer:
    """
    Create KafkaProducer with retry logic.
    Retries every 5 seconds — important during Kafka cluster startup.
    """
    while running:
        try:
            producer = KafkaProducer(
                bootstrap_servers=BOOTSTRAP_SERVERS,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                # Acknowledge once leader has written the message
                acks="all",
                # Retry up to 5 times on transient errors
                retries=5,
                retry_backoff_ms=500,
                # Wait up to 10s for broker metadata
                request_timeout_ms=10000,
            )
            log("INFO", f"Connected to Kafka brokers: {BOOTSTRAP_SERVERS}")
            return producer
        except NoBrokersAvailable:
            log("WARNING", "No brokers available yet, retrying in 5s...")
            time.sleep(5)
        except Exception as exc:
            log("ERROR", f"Failed to create producer: {exc}, retrying in 5s...")
            time.sleep(5)

    sys.exit(0)


def on_send_success(record_metadata):
    """Callback fired when Kafka confirms a message was written."""
    global messages_sent
    messages_sent += 1
    log(
        "DEBUG",
        f"Delivered to {record_metadata.topic} "
        f"partition={record_metadata.partition} "
        f"offset={record_metadata.offset}",
    )


def on_send_error(exc):
    """Callback fired on permanent send failure."""
    global messages_failed
    messages_failed += 1
    log("ERROR", f"Message delivery failed: {exc}")


def main():
    global running

    log("INFO", "=== Kafka Producer Starting ===")
    log("INFO", f"Bootstrap servers: {BOOTSTRAP_SERVERS}")
    log("INFO", f"Topic: {TOPIC} | Interval: {INTERVAL_SECONDS}s | Host: {HOSTNAME}")

    producer = create_producer()

    stats_timer = time.time()

    try:
        while running:
            metrics = collect_metrics()

            log("INFO", f"Sending: severity={metrics['severity']} "
                        f"cpu={metrics['cpu_percent']}% "
                        f"mem={metrics['memory_percent']}%")

            # Send is async; callbacks fire in background thread
            producer.send(TOPIC, value=metrics) \
                .add_callback(on_send_success) \
                .add_errback(on_send_error)

            # Flush ensures buffered messages are dispatched
            producer.flush(timeout=5)

            # Print stats every 30 seconds
            if time.time() - stats_timer >= 30:
                uptime = round(time.time() - start_time, 0)
                rate = messages_sent / max(uptime, 1)
                log(
                    "INFO",
                    f"STATS | sent={messages_sent} failed={messages_failed} "
                    f"uptime={uptime}s rate={rate:.2f} msg/s",
                )
                stats_timer = time.time()

            time.sleep(INTERVAL_SECONDS)

    except Exception as exc:
        log("ERROR", f"Unexpected error in main loop: {exc}")
    finally:
        log("INFO", "Flushing remaining messages before shutdown...")
        producer.flush(timeout=10)
        producer.close()
        log("INFO", f"Producer stopped. Total sent={messages_sent} failed={messages_failed}")


if __name__ == "__main__":
    main()
