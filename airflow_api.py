"""
airflow_api.py
Thin wrapper around the Airflow 2.x stable REST API (/api/v1/...).
Stable since Airflow 2.0 — should work against any 2.x instance unchanged.
"""

import requests
from typing import Optional, List, Dict, Any
from logger import get_logger

log = get_logger("airflow_api")

DEFAULT_TIMEOUT = 15


class AirflowAPIError(Exception):
    pass


class AirflowClient:
    def __init__(self, base_url: str, username: str, password: str):
        self.base_url = base_url.rstrip("/")
        self.auth = (username, password)
        self.session = requests.Session()
        self.session.auth = self.auth
        self.session.headers.update({"Content-Type": "application/json"})

    def _get(self, path: str, params: Optional[dict] = None) -> Dict[str, Any]:
        url = f"{self.base_url}/api/v1{path}"
        try:
            resp = self.session.get(url, params=params, timeout=DEFAULT_TIMEOUT)
            resp.raise_for_status()
            return resp.json()
        except requests.exceptions.RequestException as e:
            raise AirflowAPIError(f"GET {url} failed: {e}") from e

    def _post(self, path: str, json_body: Optional[dict] = None) -> Dict[str, Any]:
        url = f"{self.base_url}/api/v1{path}"
        try:
            resp = self.session.post(url, json=json_body or {}, timeout=DEFAULT_TIMEOUT)
            resp.raise_for_status()
            return resp.json() if resp.content else {}
        except requests.exceptions.RequestException as e:
            raise AirflowAPIError(f"POST {url} failed: {e}") from e

    def test_connection(self) -> Dict[str, Any]:
        url = f"{self.base_url}/health"
        try:
            resp = self.session.get(url, timeout=DEFAULT_TIMEOUT)
            resp.raise_for_status()
            return resp.json()
        except requests.exceptions.RequestException as e:
            raise AirflowAPIError(f"Health check failed: {e}") from e

    def get_version(self) -> Optional[str]:
        try:
            data = self._get("/version")
            return data.get("version")
        except AirflowAPIError:
            return None

    def get_scheduler_status(self) -> str:
        try:
            health = self.test_connection()
            return health.get("scheduler", {}).get("status", "unknown")
        except AirflowAPIError:
            return "unhealthy"

    def get_webserver_status(self) -> str:
        try:
            self.test_connection()
            return "healthy"
        except AirflowAPIError:
            return "unhealthy"

    def list_dags(self, only_active: bool = True, limit: int = 100) -> List[Dict[str, Any]]:
        params = {"limit": limit, "only_active": only_active}
        data = self._get("/dags", params=params)
        return data.get("dags", [])

    def get_dag(self, dag_id: str) -> Dict[str, Any]:
        return self._get(f"/dags/{dag_id}")

    def get_dag_runs(self, dag_id: str, limit: int = 5, order_by: str = "-execution_date") -> List[Dict[str, Any]]:
        params = {"limit": limit, "order_by": order_by}
        data = self._get(f"/dags/{dag_id}/dagRuns", params=params)
        return data.get("dag_runs", [])

    def get_latest_dag_run(self, dag_id: str) -> Optional[Dict[str, Any]]:
        runs = self.get_dag_runs(dag_id, limit=1)
        return runs[0] if runs else None

    def get_task_instances(self, dag_id: str, dag_run_id: str) -> List[Dict[str, Any]]:
        data = self._get(f"/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances")
        return data.get("task_instances", [])

    def get_failed_task_log_snippet(self, dag_id: str, dag_run_id: str, task_id: str,
                                     try_number: int = 1, max_chars: int = 500) -> str:
        url = f"{self.base_url}/api/v1/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/logs/{try_number}"
        try:
            resp = self.session.get(url, timeout=DEFAULT_TIMEOUT,
                                     headers={"Accept": "text/plain"})
            resp.raise_for_status()
            text = resp.text
            return text[-max_chars:] if len(text) > max_chars else text
        except requests.exceptions.RequestException as e:
            log.warning(f"Could not fetch log for {dag_id}/{task_id}: {e}")
            return ""

    def trigger_dag(self, dag_id: str) -> Dict[str, Any]:
        return self._post(f"/dags/{dag_id}/dagRuns", json_body={})

    def set_dag_paused(self, dag_id: str, is_paused: bool) -> Dict[str, Any]:
        url = f"{self.base_url}/api/v1/dags/{dag_id}"
        resp = self.session.patch(url, json={"is_paused": is_paused}, timeout=DEFAULT_TIMEOUT)
        resp.raise_for_status()
        return resp.json()


if __name__ == "__main__":
    from config import Config
    cfg = Config()
    env = cfg.environments[0]
    client = AirflowClient(env.base_url, env.username, env.password)
    try:
        version = client.get_version()
        print(f"Connected to {env.id} — Airflow version: {version}")
        print("Scheduler status:", client.get_scheduler_status())
        dags = client.list_dags(limit=5)
        print(f"Sample DAGs ({len(dags)}):", [d.get("dag_id") for d in dags])
    except AirflowAPIError as e:
        print(f"Connection test FAILED: {e}")