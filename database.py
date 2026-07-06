"""
database.py
SQLite persistence layer for ADMAS.
Tables: environments, dag_history, alerts
"""

import sqlite3
import os
from datetime import datetime
from contextlib import contextmanager
from typing import Optional, List, Dict, Any

DB_PATH = os.path.join(os.path.dirname(__file__), "data", "admas.db")

SCHEMA = """
CREATE TABLE IF NOT EXISTS environments (
    id TEXT PRIMARY KEY,
    country TEXT NOT NULL,
    environment TEXT NOT NULL,
    url TEXT NOT NULL,
    vpn_required INTEGER NOT NULL DEFAULT 0,
    last_scheduler_status TEXT,
    last_webserver_status TEXT,
    last_checked_at TEXT
);

CREATE TABLE IF NOT EXISTS dag_history (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    env_id TEXT NOT NULL,
    dag_id TEXT NOT NULL,
    run_id TEXT,
    status TEXT NOT NULL,
    start_time TEXT,
    end_time TEXT,
    duration_seconds REAL,
    error TEXT,
    country TEXT,
    recorded_at TEXT NOT NULL,
    FOREIGN KEY (env_id) REFERENCES environments (id)
);

CREATE TABLE IF NOT EXISTS alerts (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    alert_type TEXT NOT NULL,
    severity TEXT NOT NULL,
    country TEXT,
    env_id TEXT,
    dag_id TEXT,
    message TEXT,
    created_at TEXT NOT NULL,
    resolved INTEGER NOT NULL DEFAULT 0,
    resolved_at TEXT
);

CREATE TABLE IF NOT EXISTS dag_status (
    env_id TEXT NOT NULL,
    dag_id TEXT NOT NULL,
    country TEXT,
    is_paused INTEGER NOT NULL DEFAULT 0,
    last_status TEXT,
    last_run_id TEXT,
    last_checked_at TEXT,
    PRIMARY KEY (env_id, dag_id)
);

CREATE INDEX IF NOT EXISTS idx_dag_history_env_dag ON dag_history (env_id, dag_id);
CREATE INDEX IF NOT EXISTS idx_alerts_unresolved ON alerts (resolved, alert_type, dag_id, env_id);
CREATE INDEX IF NOT EXISTS idx_dag_status_env_dag ON dag_status (env_id, dag_id);
"""


@contextmanager
def get_conn():
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    try:
        yield conn
        conn.commit()
    finally:
        conn.close()


def init_db():
    with get_conn() as conn:
        conn.executescript(SCHEMA)


def upsert_environment(env_id: str, country: str, environment: str, url: str, vpn_required: bool):
    with get_conn() as conn:
        conn.execute(
            """
            INSERT INTO environments (id, country, environment, url, vpn_required)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(id) DO UPDATE SET
                country=excluded.country,
                environment=excluded.environment,
                url=excluded.url,
                vpn_required=excluded.vpn_required
            """,
            (env_id, country, environment, url, int(vpn_required)),
        )


def update_environment_health(env_id: str, scheduler_status: str, webserver_status: str):
    with get_conn() as conn:
        conn.execute(
            """
            UPDATE environments
            SET last_scheduler_status = ?, last_webserver_status = ?, last_checked_at = ?
            WHERE id = ?
            """,
            (scheduler_status, webserver_status, datetime.utcnow().isoformat(), env_id),
        )


def record_dag_run(env_id: str, dag_id: str, run_id: Optional[str], status: str,
                    start_time: Optional[str], end_time: Optional[str],
                    duration_seconds: Optional[float], error: Optional[str], country: str):
    with get_conn() as conn:
        conn.execute(
            """
            INSERT INTO dag_history
                (env_id, dag_id, run_id, status, start_time, end_time, duration_seconds, error, country, recorded_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (env_id, dag_id, run_id, status, start_time, end_time,
             duration_seconds, error, country, datetime.utcnow().isoformat()),
        )


def get_last_n_runs(env_id: str, dag_id: str, n: int = 5) -> List[Dict[str, Any]]:
    with get_conn() as conn:
        rows = conn.execute(
            """
            SELECT * FROM dag_history
            WHERE env_id = ? AND dag_id = ?
            ORDER BY recorded_at DESC
            LIMIT ?
            """,
            (env_id, dag_id, n),
        ).fetchall()
        return [dict(r) for r in rows]


def create_alert(alert_type: str, severity: str, country: str, env_id: str,
                  dag_id: Optional[str], message: str):
    with get_conn() as conn:
        conn.execute(
            """
            INSERT INTO alerts (alert_type, severity, country, env_id, dag_id, message, created_at, resolved)
            VALUES (?, ?, ?, ?, ?, ?, ?, 0)
            """,
            (alert_type, severity, country, env_id, dag_id, message, datetime.utcnow().isoformat()),
        )


def has_unresolved_alert(alert_type: str, env_id: str, dag_id: Optional[str]) -> bool:
    with get_conn() as conn:
        row = conn.execute(
            """
            SELECT 1 FROM alerts
            WHERE alert_type = ? AND env_id = ? AND IFNULL(dag_id, '') = IFNULL(?, '') AND resolved = 0
            LIMIT 1
            """,
            (alert_type, env_id, dag_id),
        ).fetchone()
        return row is not None


def resolve_alert(alert_type: str, env_id: str, dag_id: Optional[str]):
    with get_conn() as conn:
        conn.execute(
            """
            UPDATE alerts SET resolved = 1, resolved_at = ?
            WHERE alert_type = ? AND env_id = ? AND IFNULL(dag_id, '') = IFNULL(?, '') AND resolved = 0
            """,
            (datetime.utcnow().isoformat(), alert_type, env_id, dag_id),
        )


def get_dashboard_summary() -> List[Dict[str, Any]]:
    with get_conn() as conn:
        rows = conn.execute("SELECT * FROM environments").fetchall()
        return [dict(r) for r in rows]
    
def upsert_dag_status(env_id: str, dag_id: str, country: str, is_paused: bool,
                       last_status: Optional[str], last_run_id: Optional[str]):
    with get_conn() as conn:
        conn.execute(
            """
            INSERT INTO dag_status (env_id, dag_id, country, is_paused, last_status, last_run_id, last_checked_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(env_id, dag_id) DO UPDATE SET
                country=excluded.country,
                is_paused=excluded.is_paused,
                last_status=excluded.last_status,
                last_run_id=excluded.last_run_id,
                last_checked_at=excluded.last_checked_at
            """,
            (env_id, dag_id, country, int(is_paused), last_status, last_run_id,
             datetime.utcnow().isoformat()),
        )


def get_dag_statuses(env_id: Optional[str] = None) -> List[Dict[str, Any]]:
    with get_conn() as conn:
        if env_id:
            rows = conn.execute(
                "SELECT * FROM dag_status WHERE env_id = ? ORDER BY dag_id", (env_id,)
            ).fetchall()
        else:
            rows = conn.execute("SELECT * FROM dag_status ORDER BY env_id, dag_id").fetchall()
        return [dict(r) for r in rows]


def get_status_counts(env_id: Optional[str] = None) -> Dict[str, int]:
    """Returns counts like {'success': 10, 'failed': 2, 'running': 1, 'queued': 0, 'paused': 3}"""
    statuses = get_dag_statuses(env_id)
    counts = {"total": len(statuses), "success": 0, "failed": 0, "running": 0,
              "queued": 0, "paused": 0, "other": 0}
    for s in statuses:
        if s["is_paused"]:
            counts["paused"] += 1
        status = (s["last_status"] or "").lower()
        if status in ("success", "failed", "running", "queued"):
            counts[status] += 1
        elif status:
            counts["other"] += 1
    return counts


def get_recent_alerts(limit: int = 20) -> List[Dict[str, Any]]:
    with get_conn() as conn:
        rows = conn.execute(
            "SELECT * FROM alerts ORDER BY created_at DESC LIMIT ?", (limit,)
        ).fetchall()
        return [dict(r) for r in rows]


if __name__ == "__main__":
    init_db()
    print(f"Database initialized at {DB_PATH}")