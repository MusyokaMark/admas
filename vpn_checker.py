"""
vpn_checker.py
Checks whether an environment is reachable before any Airflow API call is made.
"""

import socket
import requests
from urllib.parse import urlparse
from logger import get_logger

log = get_logger("vpn_checker")

DEFAULT_TIMEOUT = 5


def _tcp_check(host: str, port: int = 443, timeout: int = DEFAULT_TIMEOUT) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        for alt_port in (80, 8080):
            if alt_port == port:
                continue
            try:
                with socket.create_connection((host, alt_port), timeout=timeout):
                    return True
            except OSError:
                continue
        return False


def check_reachable(env) -> bool:
    if not env.vpn_required:
        return True

    host = env.vpn_check_host or urlparse(env.base_url).hostname
    if not host:
        log.warning(f"[{env.id}] No vpn_check_host or parseable base_url — assuming unreachable")
        return False

    reachable = _tcp_check(host)
    if reachable:
        log.info(f"[{env.id}] VPN/network check passed ({host})")
    else:
        log.warning(f"[{env.id}] VPN/network check FAILED — {host} unreachable. "
                    f"Monitoring will be skipped this cycle.")
    return reachable


if __name__ == "__main__":
    from config import Config
    cfg = Config()
    for e in cfg.environments:
        status = check_reachable(e)
        print(f"{e.id}: {'REACHABLE' if status else 'UNREACHABLE'}")