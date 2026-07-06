"""
scheduler.py
Runs ADMAS monitoring automatically on a repeating schedule, using APScheduler.

Per Section 15 of the spec:
  - DAG status check        every 2 minutes
  - Scheduler health check  every 1 minute
  - Webserver health check  every 1 minute
  - Long-running job check  every 5 minutes
  - Daily report            at a fixed time (e.g. 08:00)

For simplicity, monitor.py's run_monitor_cycle() already does DAG status +
scheduler + webserver + long-running checks all together in one pass, so we
run that on the SHORTEST interval (dag_status_seconds) to satisfy all of them.
Running it every 2 minutes means scheduler/webserver checks technically run
every 2 min instead of 1 min — tighten dag_status_seconds in environments.yaml
if you need them exactly 1 min apart.

Run this file to start the always-on monitor:
    python scheduler.py
Stop with Ctrl+C.
"""

import time
from datetime import datetime
from apscheduler.schedulers.blocking import BlockingScheduler
from apscheduler.triggers.cron import CronTrigger

from config import Config
from monitor import run_monitor_cycle
from database import init_db
from logger import get_logger

log = get_logger("scheduler")


def scheduled_monitor_job():
    log.info("Scheduled monitor cycle triggered")
    try:
        run_monitor_cycle()
    except Exception as e:
        log.exception(f"Monitor cycle crashed unexpectedly: {e}")


def daily_report_job():
    """
    Placeholder for the daily report (Section 6.1/16 — 'Daily and weekly reports').
    Full report generation (email summary of failures/runtimes/success rates)
    is a Phase 2 item — this stub confirms the job fires at the right time,
    and logs a simple summary from the DB in the meantime.
    """
    from database import get_dashboard_summary
    log.info("=== Daily Report ===")
    summary = get_dashboard_summary()
    for env in summary:
        log.info(
            f"{env['country']} ({env['environment']}): "
            f"scheduler={env['last_scheduler_status']}, "
            f"webserver={env['last_webserver_status']}, "
            f"last_checked={env['last_checked_at']}"
        )
    # TODO (Phase 2): build a proper HTML/email summary of failures, avg
    # runtimes, and success rates over the last 24h, and email it out.


def main():
    init_db()
    cfg = Config()

    scheduler = BlockingScheduler(timezone="UTC")

    # Main monitoring cycle — covers DAG status, scheduler health,
    # webserver health, and long-running checks all in one pass.
    scheduler.add_job(
        scheduled_monitor_job,
        "interval",
        seconds=cfg.polling.dag_status_seconds,
        id="main_monitor_cycle",
        max_instances=1,       # don't let overlapping runs stack up if one is slow
        coalesce=True,         # if runs were missed, just run once, not N times
        next_run_time=datetime.utcnow(),  # run immediately on startup, then repeat
    )

    # Daily report at the configured time (e.g. "08:00")
    hour, minute = cfg.polling.daily_report_time.split(":")
    scheduler.add_job(
        daily_report_job,
        CronTrigger(hour=int(hour), minute=int(minute)),
        id="daily_report",
    )

    log.info(
        f"ADMAS scheduler starting — monitoring every {cfg.polling.dag_status_seconds}s, "
        f"daily report at {cfg.polling.daily_report_time} UTC. Press Ctrl+C to stop."
    )

    try:
        scheduler.start()
    except (KeyboardInterrupt, SystemExit):
        log.info("ADMAS scheduler stopped by user.")


if __name__ == "__main__":
    main()