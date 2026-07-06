"""
monitor.py
Core orchestration loop for ADMAS.

For each configured environment, this module:
  1. Checks VPN/network reachability (vpn_checker.py)
  2. Checks scheduler + webserver health (airflow_api.py)
  3. Pulls the DAG list and latest run for each DAG
  4. Stores results in the database (database.py)
  5. Runs error detection rules (error_detection.py) and dispatches alerts (alerts.py)

Run this file directly to execute ONE monitoring pass across all environments.
scheduler.py (Step 10) will call run_monitor_cycle() on a repeating timer instead.
"""

from datetime import datetime
from typing import Optional
from config import Config, EnvironmentConfig
from database import (
    init_db,
    upsert_environment,
    update_environment_health,
    record_dag_run,
    get_last_n_runs,
    has_unresolved_alert,
    resolve_alert,
)

from database import (
    init_db,
    upsert_environment,
    update_environment_health,
    record_dag_run,
    get_last_n_runs,
    has_unresolved_alert,
    resolve_alert,
    upsert_dag_status,   # <-- add this
)

from vpn_checker import check_reachable
from airflow_api import AirflowClient, AirflowAPIError
from alerts import dispatch_alert
import error_detection as ed
from logger import get_logger

log = get_logger("monitor")


def _dag_run_already_recorded(env_id: str, dag_id: str, run_id: Optional[str]) -> bool:
    if not run_id:
        return False
    recent = get_last_n_runs(env_id, dag_id, n=1)
    return bool(recent) and recent[0].get("run_id") == run_id


def _handle_alert(alert: Optional[dict], env: EnvironmentConfig):
    """Send an alert if it's new, and avoid re-notifying for an unresolved issue."""
    if not alert:
        return

    already_open = has_unresolved_alert(alert["alert_type"], env.id, alert.get("dag_id"))
    if already_open:
        log.debug(f"[{env.id}] Alert '{alert['alert_type']}' for {alert.get('dag_id')} "
                   f"already open, skipping duplicate notification")
        return

    dispatch_alert(alert, env)


def _clear_alert_if_resolved(alert_type: str, env: EnvironmentConfig, dag_id: Optional[str], is_ok: bool):
    """Call this when a check now passes, to auto-resolve a previously open alert."""
    if is_ok:
        resolve_alert(alert_type, env.id, dag_id)


def monitor_environment(env: EnvironmentConfig):
    log.info(f"--- Checking environment: {env.id} ({env.country}/{env.environment}) ---")

    upsert_environment(env.id, env.country, env.environment, env.base_url, env.vpn_required)

    # Step 1: VPN / reachability check
    if not check_reachable(env):
        log.warning(f"[{env.id}] Skipping monitoring this cycle — environment unreachable.")
        update_environment_health(env.id, scheduler_status="unknown", webserver_status="unreachable")
        _handle_alert({
            "alert_type": "vpn_unreachable",
            "severity": "warning",
            "dag_id": None,
            "message": f"{env.country} ({env.environment}) unreachable — VPN/network check failed. "
                       f"Monitoring skipped, will retry next cycle.",
        }, env)
        return
    else:
        _clear_alert_if_resolved("vpn_unreachable", env, None, is_ok=True)

    client = AirflowClient(env.base_url, env.username, env.password)

    # Step 2: Scheduler + webserver health
    scheduler_status = client.get_scheduler_status()
    webserver_status = client.get_webserver_status()
    update_environment_health(env.id, scheduler_status, webserver_status)

    scheduler_alert = ed.check_scheduler_down(scheduler_status)
    _handle_alert(scheduler_alert, env)
    _clear_alert_if_resolved("scheduler_down", env, None, is_ok=(scheduler_alert is None))

    webserver_alert = ed.check_webserver_down(webserver_status)
    _handle_alert(webserver_alert, env)
    _clear_alert_if_resolved("webserver_down", env, None, is_ok=(webserver_alert is None))

    if webserver_alert:
        return  # no point pulling DAGs if webserver is down

    # Step 3: Pull DAGs and their latest run
    try:
        dags = client.list_dags(only_active=True, limit=200)
    except AirflowAPIError as e:
        log.error(f"[{env.id}] Failed to list DAGs: {e}")
        return

    log.info(f"[{env.id}] Found {len(dags)} active DAGs")

    from config import Config as _Cfg
    thresholds = _Cfg().thresholds  # reload thresholds (cheap; environments.yaml is small)

    for dag in dags:
        dag_id = dag.get("dag_id")
        is_paused = dag.get("is_paused", False)

        paused_alert = ed.check_dag_paused_unexpectedly(dag_id, is_paused)
        _handle_alert(paused_alert, env)
        _clear_alert_if_resolved("dag_paused", env, dag_id, is_ok=(paused_alert is None))

        try:
            latest_run = client.get_latest_dag_run(dag_id)
        except AirflowAPIError as e:
            log.warning(f"[{env.id}] Could not fetch runs for '{dag_id}': {e}")
            continue

        if not latest_run:
            continue

        run_id = latest_run.get("dag_run_id")
        status = latest_run.get("state")
        start_time = latest_run.get("start_date")
        end_time = latest_run.get("end_date")

        duration_seconds = None
        if start_time and end_time:
            try:
                fmt = "%Y-%m-%dT%H:%M:%S.%f%z"
                t1 = datetime.strptime(start_time, fmt)
                t2 = datetime.strptime(end_time, fmt)
                duration_seconds = (t2 - t1).total_seconds()
            except ValueError:
                pass

        # --- Error detection on this run ---
        failed_alert = ed.check_dag_failed(dag_id, status, run_id)
        _handle_alert(failed_alert, env)
        _clear_alert_if_resolved("dag_failed", env, dag_id, is_ok=(failed_alert is None))

        long_running_alert = ed.check_long_running(
            dag_id, status, start_time, thresholds.default_max_runtime_minutes
        )
        _handle_alert(long_running_alert, env)
        _clear_alert_if_resolved("long_running", env, dag_id, is_ok=(long_running_alert is None))

        # Consecutive failures check (uses DB history, run AFTER we store the new run below)

        error_msg = f"DAG run {run_id} failed" if status == "failed" else None

        if not _dag_run_already_recorded(env.id, dag_id, run_id):
            record_dag_run(
                env_id=env.id,
                dag_id=dag_id,
                run_id=run_id,
                status=status,
                start_time=start_time,
                end_time=end_time,
                duration_seconds=duration_seconds,
                error=error_msg,
                country=env.country,
            )
            log.info(f"[{env.id}] Recorded '{dag_id}' → status={status}, run_id={run_id}")

        consecutive_alert = ed.check_consecutive_failures(
            env.id, dag_id, thresholds.consecutive_failures_critical
        )
        _handle_alert(consecutive_alert, env)
        _clear_alert_if_resolved("consecutive_failures", env, dag_id, is_ok=(consecutive_alert is None))


def run_monitor_cycle():
    init_db()
    cfg = Config()
    log.info(f"=== Starting monitor cycle across {len(cfg.environments)} environment(s) ===")

    for env in cfg.environments:
        try:
            monitor_environment(env)
        except Exception as e:
            log.exception(f"[{env.id}] Unexpected error during monitoring: {e}")

    log.info("=== Monitor cycle complete ===")


if __name__ == "__main__":
    run_monitor_cycle()