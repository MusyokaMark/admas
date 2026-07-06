"""
error_detection.py
Implements the error detection rules from Section 6.3 of the ADMAS spec.

Each function inspects one piece of state (a DAG run, environment health, etc.)
and returns an "Alert" dict if something is wrong, or None if everything's fine.
monitor.py calls these and passes any non-None result to alerts.py (Step 9).

Alert dict shape:
{
    "alert_type": str,      # short machine-readable code, e.g. "dag_failed"
    "severity": str,        # "critical" | "warning" | "info"
    "dag_id": Optional[str],
    "message": str,         # human-readable, used in notifications
}
"""

from datetime import datetime, timezone
from typing import Optional, Dict, Any, List
from database import get_last_n_runs
from logger import get_logger

log = get_logger("error_detection")


def check_dag_failed(dag_id: str, status: str, run_id: str) -> Optional[Dict[str, Any]]:
    """Rule: Failed DAG -> alert immediately."""
    if status == "failed":
        return {
            "alert_type": "dag_failed",
            "severity": "critical",
            "dag_id": dag_id,
            "message": f"DAG '{dag_id}' failed (run {run_id})",
        }
    return None


def check_long_running(dag_id: str, status: str, start_time: Optional[str],
                        max_runtime_minutes: int) -> Optional[Dict[str, Any]]:
    """Rule: DAG running longer than its expected/default max runtime."""
    if status != "running" or not start_time:
        return None

    try:
        fmt = "%Y-%m-%dT%H:%M:%S.%f%z"
        started = datetime.strptime(start_time, fmt)
    except ValueError:
        return None

    now = datetime.now(timezone.utc)
    running_minutes = (now - started).total_seconds() / 60

    if running_minutes > max_runtime_minutes:
        return {
            "alert_type": "long_running",
            "severity": "warning",
            "dag_id": dag_id,
            "message": (
                f"DAG '{dag_id}' has been running for {running_minutes:.0f} min "
                f"(expected max {max_runtime_minutes} min)"
            ),
        }
    return None


def check_scheduler_down(scheduler_status: str) -> Optional[Dict[str, Any]]:
    """Rule: Scheduler heartbeat lost -> critical alert."""
    if scheduler_status != "healthy":
        return {
            "alert_type": "scheduler_down",
            "severity": "critical",
            "dag_id": None,
            "message": f"Scheduler is unhealthy (status={scheduler_status})",
        }
    return None


def check_webserver_down(webserver_status: str) -> Optional[Dict[str, Any]]:
    """Rule: Airflow UI/API unreachable -> critical alert."""
    if webserver_status != "healthy":
        return {
            "alert_type": "webserver_down",
            "severity": "critical",
            "dag_id": None,
            "message": f"Webserver is unreachable (status={webserver_status})",
        }
    return None


def check_dag_paused_unexpectedly(dag_id: str, is_paused: bool,
                                   expected_active_dags: Optional[List[str]] = None) -> Optional[Dict[str, Any]]:
    """
    Rule: Production DAG paused unexpectedly.
    expected_active_dags: optional allow-list of DAGs that should always be
    unpaused. If not provided, any paused DAG is flagged as a warning (you can
    tighten this later once you have a definitive "should be active" list).
    """
    if not is_paused:
        return None

    if expected_active_dags is not None and dag_id not in expected_active_dags:
        return None  # this DAG is allowed to be paused

    return {
        "alert_type": "dag_paused",
        "severity": "warning",
        "dag_id": dag_id,
        "message": f"DAG '{dag_id}' is paused",
    }


def check_dag_not_triggered(dag_id: str, expected_time: Optional[datetime],
                             grace_minutes: int) -> Optional[Dict[str, Any]]:
    """
    Rule: DAG expected to have started by a certain time but hasn't.
    expected_time: the DAG's next scheduled run time (from Airflow's
    'next_dagrun' field), timezone-aware.
    """
    if not expected_time:
        return None

    now = datetime.now(timezone.utc)
    minutes_late = (now - expected_time).total_seconds() / 60

    if minutes_late > grace_minutes:
        return {
            "alert_type": "dag_not_triggered",
            "severity": "warning",
            "dag_id": dag_id,
            "message": (
                f"DAG '{dag_id}' expected to run at {expected_time.isoformat()} "
                f"but has not started ({minutes_late:.0f} min late)"
            ),
        }
    return None


def check_consecutive_failures(env_id: str, dag_id: str, threshold: int) -> Optional[Dict[str, Any]]:
    """Rule: N consecutive failures -> critical alert."""
    recent_runs = get_last_n_runs(env_id, dag_id, n=threshold)

    if len(recent_runs) < threshold:
        return None  # not enough history yet to judge

    if all(run["status"] == "failed" for run in recent_runs):
        return {
            "alert_type": "consecutive_failures",
            "severity": "critical",
            "dag_id": dag_id,
            "message": f"DAG '{dag_id}' has failed {threshold} times in a row",
        }
    return None


def check_missing_task(dag_id: str, expected_task_ids: List[str],
                        actual_task_ids: List[str]) -> Optional[Dict[str, Any]]:
    """Rule: A task that should exist in the DAG has disappeared."""
    missing = set(expected_task_ids) - set(actual_task_ids)
    if missing:
        return {
            "alert_type": "missing_task",
            "severity": "warning",
            "dag_id": dag_id,
            "message": f"DAG '{dag_id}' is missing expected task(s): {', '.join(missing)}",
        }
    return None


def check_zombie_or_stuck_task(dag_id: str, task_id: str, state: str,
                                start_time: Optional[str], stuck_threshold_minutes: int = 120) -> Optional[Dict[str, Any]]:
    """
    Rule: Task stuck in 'running' or 'queued' far longer than reasonable ->
    possible zombie task / deadlock.
    """
    if state not in ("running", "queued") or not start_time:
        return None

    try:
        fmt = "%Y-%m-%dT%H:%M:%S.%f%z"
        started = datetime.strptime(start_time, fmt)
    except ValueError:
        return None

    now = datetime.now(timezone.utc)
    stuck_minutes = (now - started).total_seconds() / 60

    if stuck_minutes > stuck_threshold_minutes:
        return {
            "alert_type": "zombie_task",
            "severity": "critical",
            "dag_id": dag_id,
            "message": (
                f"Task '{task_id}' in DAG '{dag_id}' has been stuck in '{state}' "
                f"for {stuck_minutes:.0f} min — possible zombie/deadlock"
            ),
        }
    return None