"""
alerts.py
Dispatches alerts to the channels configured for each environment
(Section 7 of the spec: Email, Teams, Slack).
"""

import os
import smtplib
import requests
from email.mime.text import MIMEText
from datetime import datetime
from database import create_alert
from logger import get_logger

log = get_logger("alerts")

# --- SMTP settings ---
SMTP_HOST = os.environ.get("SMTP_HOST", "")
SMTP_PORT = int(os.environ.get("SMTP_PORT", "587"))
SMTP_USER = os.environ.get("SMTP_USER", "")
SMTP_PASS = os.environ.get("SMTP_PASS", "")
ALERT_EMAIL_FROM = os.environ.get("ALERT_EMAIL_FROM", SMTP_USER)
ALERT_EMAIL_TO = os.environ.get("ALERT_EMAIL_TO", "")

# --- Webhook settings ---
TEAMS_WEBHOOK_URL = os.environ.get("TEAMS_WEBHOOK_URL", "")
SLACK_WEBHOOK_URL = os.environ.get("SLACK_WEBHOOK_URL", "")

SEVERITY_COLORS = {
    "critical": "FF0000",  # red
    "warning": "FFA500",   # orange
    "info": "0078D7",      # blue
}


def _format_email_body(alert: dict, env) -> str:
    return (
        f"Environment:\n{env.environment}\n\n"
        f"Country:\n{env.country}\n\n"
        f"Alert Type:\n{alert['alert_type']}\n\n"
        f"Severity:\n{alert['severity'].upper()}\n\n"
        f"Time:\n{datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S UTC')}\n\n"
        f"DAG:\n{alert.get('dag_id') or 'N/A'}\n\n"
        f"Details:\n{alert['message']}"
    )


def send_email_alert(alert: dict, env) -> bool:
    if not (SMTP_HOST and SMTP_USER and SMTP_PASS and ALERT_EMAIL_TO):
        log.warning("Email not configured — skipping (check .env: SMTP_HOST/USER/PASS/ALERT_EMAIL_TO)")
        return False

    subject = f"ALERT: {env.country} {env.environment} - {alert['alert_type']}"
    body = _format_email_body(alert, env)

    msg = MIMEText(body)
    msg["Subject"] = subject
    msg["From"] = ALERT_EMAIL_FROM
    msg["To"] = ALERT_EMAIL_TO

    try:
        with smtplib.SMTP(SMTP_HOST, SMTP_PORT, timeout=15) as server:
            server.starttls()
            server.login(SMTP_USER, SMTP_PASS)
            server.sendmail(ALERT_EMAIL_FROM, ALERT_EMAIL_TO.split(","), msg.as_string())
        log.info(f"Email alert sent: {subject}")
        return True
    except Exception as e:
        log.error(f"Failed to send email alert: {e}")
        return False


def send_teams_alert(alert: dict, env) -> bool:
    """
    Sends a MessageCard to a Microsoft Teams Incoming Webhook.
    Setup: In Teams, go to the target channel -> ... -> Connectors ->
    Incoming Webhook -> create one -> copy the URL into .env as TEAMS_WEBHOOK_URL.
    """
    if not TEAMS_WEBHOOK_URL:
        log.warning("Teams webhook not configured — skipping (set TEAMS_WEBHOOK_URL in .env)")
        return False

    color = SEVERITY_COLORS.get(alert["severity"], "0078D7")
    payload = {
        "@type": "MessageCard",
        "@context": "http://schema.org/extensions",
        "themeColor": color,
        "summary": f"ADMAS Alert: {alert['alert_type']}",
        "title": f"🚨 {env.country} {env.environment} - {alert['alert_type']}",
        "sections": [
            {
                "facts": [
                    {"name": "Severity", "value": alert["severity"].upper()},
                    {"name": "Country", "value": env.country},
                    {"name": "Environment", "value": env.environment},
                    {"name": "DAG", "value": alert.get("dag_id") or "N/A"},
                    {"name": "Time", "value": datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S UTC")},
                ],
                "text": alert["message"],
            }
        ],
    }

    try:
        resp = requests.post(TEAMS_WEBHOOK_URL, json=payload, timeout=10)
        resp.raise_for_status()
        log.info(f"Teams alert sent: {alert['alert_type']}")
        return True
    except requests.exceptions.RequestException as e:
        log.error(f"Failed to send Teams alert: {e}")
        return False


def send_slack_alert(alert: dict, env) -> bool:
    """
    Sends a message to a Slack Incoming Webhook.
    Setup: https://api.slack.com/messaging/webhooks -> create an app for your
    workspace -> enable Incoming Webhooks -> copy the URL into .env as SLACK_WEBHOOK_URL.
    """
    if not SLACK_WEBHOOK_URL:
        log.warning("Slack webhook not configured — skipping (set SLACK_WEBHOOK_URL in .env)")
        return False

    emoji = "🔴" if alert["severity"] == "critical" else "🟠" if alert["severity"] == "warning" else "🔵"
    text = (
        f"{emoji} *ALERT: {alert['alert_type']}*\n"
        f"*Environment:* {env.country} {env.environment}\n"
        f"*Severity:* {alert['severity'].upper()}\n"
        f"*DAG:* {alert.get('dag_id') or 'N/A'}\n"
        f"*Time:* {datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S UTC')}\n"
        f"*Details:* {alert['message']}"
    )

    try:
        resp = requests.post(SLACK_WEBHOOK_URL, json={"text": text}, timeout=10)
        resp.raise_for_status()
        log.info(f"Slack alert sent: {alert['alert_type']}")
        return True
    except requests.exceptions.RequestException as e:
        log.error(f"Failed to send Slack alert: {e}")
        return False


CHANNEL_SENDERS = {
    "email": send_email_alert,
    "teams": send_teams_alert,
    "slack": send_slack_alert,
}


def dispatch_alert(alert: dict, env):
    log.warning(f"[{env.id}] ALERT [{alert['severity'].upper()}] {alert['alert_type']}: {alert['message']}")

    create_alert(
        alert_type=alert["alert_type"],
        severity=alert["severity"],
        country=env.country,
        env_id=env.id,
        dag_id=alert.get("dag_id"),
        message=alert["message"],
    )

    for channel in env.notification_channels:
        sender = CHANNEL_SENDERS.get(channel)
        if sender:
            sender(alert, env)
        else:
            log.warning(f"Unknown notification channel '{channel}' for {env.id}")