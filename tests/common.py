"""
Helper dùng chung cho bộ kiểm thử tích hợp (chỉ dùng Python stdlib, không cần cài thêm package).
"""
import base64
import json
import subprocess
import time
import urllib.error
import urllib.request
from typing import Any, Optional, Tuple

ACADEMIC_URL = "http://localhost:8000"
FINANCE_URL = "http://localhost:8001"
RABBITMQ_API = "http://localhost:15672/api"
RABBITMQ_USER = "admin"
RABBITMQ_PASS = "admin123"


def http_json(
    method: str,
    url: str,
    payload: Optional[dict[str, Any]] = None,
    auth: Optional[Tuple[str, str]] = None,
    timeout: float = 10.0,
) -> Tuple[int, Any]:
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {"Content-Type": "application/json"}
    if auth:
        token = base64.b64encode(f"{auth[0]}:{auth[1]}".encode("utf-8")).decode("ascii")
        headers["Authorization"] = f"Basic {token}"

    req = urllib.request.Request(url=url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
            return resp.status, json.loads(raw) if raw else {}
    except urllib.error.HTTPError as err:
        raw = err.read().decode("utf-8", errors="replace")
        try:
            body = json.loads(raw)
        except Exception:
            body = {"raw": raw}
        return err.code, body


def get_queue_info(queue_name: str) -> dict[str, Any]:
    code, body = http_json(
        "GET",
        f"{RABBITMQ_API}/queues/%2F/{queue_name}",
        auth=(RABBITMQ_USER, RABBITMQ_PASS),
    )
    if code != 200:
        raise RuntimeError(f"Cannot query RabbitMQ queue {queue_name}: HTTP {code} {body}")
    return body


def wait_for_queue_state(queue_name: str, condition, timeout: float = 10.0) -> dict[str, Any]:
    """Chờ RabbitMQ Management API cập nhật thống kê (chu kỳ mặc định ~5s)."""
    deadline = time.time() + timeout
    info = get_queue_info(queue_name)
    while time.time() < deadline:
        if condition(info):
            return info
        time.sleep(0.5)
        info = get_queue_info(queue_name)
    return info


def wait_for_bill(event_id: str, timeout: float = 10.0) -> Optional[dict[str, Any]]:
    deadline = time.time() + timeout
    while time.time() < deadline:
        code, body = http_json("GET", f"{FINANCE_URL}/api/finance/tuition-bills?event_id={event_id}")
        if code == 200 and body.get("items"):
            return body["items"][0]
        time.sleep(0.3)
    return None


def wait_for_health(url: str, timeout: float = 20.0) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            code, _ = http_json("GET", url, timeout=2.0)
            if code == 200:
                return True
        except Exception:
            pass
        time.sleep(0.5)
    return False


def docker_compose(*args: str, cwd: Optional[str] = None) -> None:
    cmd = ["docker", "compose", *args]
    res = subprocess.run(cmd, cwd=cwd, capture_output=True, text=True)
    if res.returncode != 0:
        raise RuntimeError(f"Command {' '.join(cmd)} failed:\n{res.stderr}")
