"""
REST API Service - Metrics & Alerts Query Interface

Serves metrics and alerts from the shared SQLite database via Flask.
The dashboard's nginx proxy routes /api/* → this service on port 5000.
"""

import os
import sqlite3
from datetime import datetime, timezone

from flask import Flask, jsonify, request
from flask_cors import CORS

app = Flask(__name__)
CORS(app)  # Allow direct curl access from any origin

DB_PATH = os.getenv("DATABASE_PATH", "/data/metrics.db")


def get_db():
    """Open a per-request SQLite connection in WAL (concurrent-read) mode."""
    conn = sqlite3.connect(DB_PATH, timeout=30, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    return conn


def table_exists(conn, name):
    row = conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name=?", (name,)
    ).fetchone()
    return row is not None


@app.before_request
def log_request():
    qs = ("?" + request.query_string.decode()) if request.query_string else ""
    print(
        f"[{datetime.now(timezone.utc).isoformat()}] {request.method} {request.path}{qs}",
        flush=True,
    )


# ── Health ─────────────────────────────────────────────────────────────────────

@app.route("/health")
def health():
    try:
        conn = get_db()
        conn.execute("SELECT 1")
        conn.close()
        return jsonify({
            "status": "ok",
            "database": "connected",
            "timestamp": datetime.now(timezone.utc).isoformat(),
        })
    except Exception as exc:
        return jsonify({
            "status": "error",
            "database": "disconnected",
            "error": str(exc),
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }), 500


# ── Metrics ────────────────────────────────────────────────────────────────────

@app.route("/metrics/latest")
def metrics_latest():
    """Last N metric rows, newest first. ?limit=100 (max 1000)."""
    limit = min(request.args.get("limit", 100, type=int), 1000)
    try:
        conn = get_db()
        rows = conn.execute(
            """SELECT id, received_at, severity,
                      cpu_percent, memory_percent, disk_percent
               FROM metrics ORDER BY id DESC LIMIT ?""",
            (limit,),
        ).fetchall()
        conn.close()
        return jsonify([dict(r) for r in rows])
    except Exception as exc:
        return jsonify({"error": str(exc)}), 500


@app.route("/metrics/stats")
def metrics_stats():
    """Aggregate CPU/memory/disk stats over the last N minutes. ?minutes=60"""
    minutes = request.args.get("minutes", 60, type=int)
    try:
        conn = get_db()
        row = conn.execute(
            """SELECT
               AVG(cpu_percent)    AS avg_cpu,
               MAX(cpu_percent)    AS max_cpu,
               MIN(cpu_percent)    AS min_cpu,
               AVG(memory_percent) AS avg_memory,
               MAX(memory_percent) AS max_memory,
               MIN(memory_percent) AS min_memory,
               AVG(disk_percent)   AS avg_disk,
               MAX(disk_percent)   AS max_disk,
               MIN(disk_percent)   AS min_disk,
               COUNT(*)            AS sample_count
               FROM metrics
               WHERE received_at > datetime('now', ? || ' minutes')""",
            (f"-{minutes}",),
        ).fetchone()
        conn.close()
        if not row or (row["sample_count"] or 0) == 0:
            return jsonify({"error": "No data in requested time window"}), 404
        return jsonify({
            "avg_cpu":       round(row["avg_cpu"] or 0, 2),
            "max_cpu":       round(row["max_cpu"] or 0, 2),
            "min_cpu":       round(row["min_cpu"] or 0, 2),
            "avg_memory":    round(row["avg_memory"] or 0, 2),
            "max_memory":    round(row["max_memory"] or 0, 2),
            "min_memory":    round(row["min_memory"] or 0, 2),
            "avg_disk":      round(row["avg_disk"] or 0, 2),
            "max_disk":      round(row["max_disk"] or 0, 2),
            "min_disk":      round(row["min_disk"] or 0, 2),
            "sample_count":  row["sample_count"],
            "window_minutes": minutes,
        })
    except Exception as exc:
        return jsonify({"error": str(exc)}), 500


@app.route("/metrics/summary")
def metrics_summary():
    """Latest single reading + totals — used by the dashboard status bar."""
    try:
        conn = get_db()
        latest = conn.execute(
            """SELECT cpu_percent, memory_percent, disk_percent
               FROM metrics ORDER BY id DESC LIMIT 1"""
        ).fetchone()
        if not latest:
            conn.close()
            return jsonify({"error": "No data available"}), 404
        total = conn.execute("SELECT COUNT(*) AS cnt FROM metrics").fetchone()
        alerts_count = 0
        if table_exists(conn, "alerts"):
            a = conn.execute(
                "SELECT COUNT(*) AS cnt FROM alerts WHERE acknowledged = 0"
            ).fetchone()
            alerts_count = a["cnt"] or 0
        conn.close()
        return jsonify({
            "current_cpu":    latest["cpu_percent"],
            "current_memory": latest["memory_percent"],
            "current_disk":   latest["disk_percent"],
            "total_messages": total["cnt"],
            "alerts_count":   alerts_count,
        })
    except Exception as exc:
        return jsonify({"error": str(exc)}), 500


# ── Alerts ─────────────────────────────────────────────────────────────────────

@app.route("/alerts")
def get_alerts():
    """Unacknowledged alerts by default. ?status=all returns everything."""
    status = request.args.get("status", "unacknowledged")
    try:
        conn = get_db()
        if not table_exists(conn, "alerts"):
            conn.close()
            return jsonify([])
        if status == "unacknowledged":
            rows = conn.execute(
                "SELECT * FROM alerts WHERE acknowledged = 0 ORDER BY timestamp DESC"
            ).fetchall()
        else:
            rows = conn.execute(
                "SELECT * FROM alerts ORDER BY timestamp DESC"
            ).fetchall()
        conn.close()
        return jsonify([dict(r) for r in rows])
    except Exception as exc:
        return jsonify({"error": str(exc)}), 500


@app.route("/alerts/history")
def alerts_history():
    """Last N alerts (all statuses). ?limit=50"""
    limit = request.args.get("limit", 50, type=int)
    try:
        conn = get_db()
        if not table_exists(conn, "alerts"):
            conn.close()
            return jsonify([])
        rows = conn.execute(
            "SELECT * FROM alerts ORDER BY timestamp DESC LIMIT ?", (limit,)
        ).fetchall()
        conn.close()
        return jsonify([dict(r) for r in rows])
    except Exception as exc:
        return jsonify({"error": str(exc)}), 500


@app.route("/alerts/acknowledge/<int:alert_id>", methods=["POST"])
def acknowledge_alert(alert_id):
    """Mark a single alert as acknowledged."""
    try:
        conn = get_db()
        if not table_exists(conn, "alerts"):
            conn.close()
            return jsonify({"error": "Alerts table not found"}), 404
        conn.execute("UPDATE alerts SET acknowledged = 1 WHERE id = ?", (alert_id,))
        conn.commit()
        conn.close()
        return jsonify({"status": "ok", "alert_id": alert_id})
    except Exception as exc:
        return jsonify({"error": str(exc)}), 500


if __name__ == "__main__":
    print(f"[INFO] API starting | DB={DB_PATH}", flush=True)
    app.run(host="0.0.0.0", port=5000, debug=False)
