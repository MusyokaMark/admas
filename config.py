"""
config.py
Loads environments.yaml and pulls credentials from environment variables
(or a .env file, if python-dotenv is installed and a .env exists).
Never hardcode passwords in environments.yaml — only reference env var names.
"""

import os
import yaml
from dataclasses import dataclass, field
from typing import List, Optional

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass


@dataclass
class EnvironmentConfig:
    id: str
    country: str
    environment: str
    base_url: str
    vpn_required: bool
    vpn_check_host: Optional[str]
    username: str
    password: str
    notification_channels: List[str] = field(default_factory=list)


@dataclass
class PollingConfig:
    dag_status_seconds: int
    scheduler_check_seconds: int
    webserver_check_seconds: int
    long_running_check_seconds: int
    daily_report_time: str


@dataclass
class ThresholdConfig:
    consecutive_failures_critical: int
    default_max_runtime_minutes: int
    schedule_grace_minutes: int


class Config:
    def __init__(self, path: str = "environments.yaml"):
        with open(path, "r") as f:
            raw = yaml.safe_load(f)

        self.environments: List[EnvironmentConfig] = []
        for env in raw.get("environments", []):
            username = os.environ.get(env["username_env"], "")
            password = os.environ.get(env["password_env"], "")
            if not username or not password:
                print(
                    f"[config] WARNING: missing credentials for '{env['id']}' "
                    f"(expected env vars {env['username_env']} / {env['password_env']})"
                )
            self.environments.append(
                EnvironmentConfig(
                    id=env["id"],
                    country=env["country"],
                    environment=env["environment"],
                    base_url=env["base_url"],
                    vpn_required=env.get("vpn_required", False),
                    vpn_check_host=env.get("vpn_check_host"),
                    username=username,
                    password=password,
                    notification_channels=env.get("notification_channels", []),
                )
            )

        p = raw.get("polling", {})
        self.polling = PollingConfig(
            dag_status_seconds=p.get("dag_status_seconds", 120),
            scheduler_check_seconds=p.get("scheduler_check_seconds", 60),
            webserver_check_seconds=p.get("webserver_check_seconds", 60),
            long_running_check_seconds=p.get("long_running_check_seconds", 300),
            daily_report_time=p.get("daily_report_time", "08:00"),
        )

        t = raw.get("thresholds", {})
        self.thresholds = ThresholdConfig(
            consecutive_failures_critical=t.get("consecutive_failures_critical", 5),
            default_max_runtime_minutes=t.get("default_max_runtime_minutes", 60),
            schedule_grace_minutes=t.get("schedule_grace_minutes", 15),
        )

    def get_environment(self, env_id: str) -> Optional[EnvironmentConfig]:
        return next((e for e in self.environments if e.id == env_id), None)


if __name__ == "__main__":
    cfg = Config()
    for e in cfg.environments:
        print(f"{e.id}: {e.country}/{e.environment} vpn_required={e.vpn_required}")