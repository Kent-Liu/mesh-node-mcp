"""Container health reporting.

MCP is the only network interface, so the Docker HEALTHCHECK does not probe an
HTTP endpoint. The running service periodically writes a heartbeat file and
the healthcheck command only checks that it is fresh. Gateway connectivity is
deliberately not part of container health: a node going offline must not
cause the orchestrator to restart the service in a loop.
"""

from __future__ import annotations

import json
import os
import time
from pathlib import Path

import anyio

HEALTH_FILE_ENV = "MESH_NODE_MCP_HEALTH_FILE"
DEFAULT_HEALTH_FILE = Path("/tmp/mesh-node-mcp/health.json")
HEARTBEAT_INTERVAL_SECONDS = 10.0
STALE_AFTER_SECONDS = 30.0


def health_file_path() -> Path:
    value = os.environ.get(HEALTH_FILE_ENV)
    return Path(value) if value else DEFAULT_HEALTH_FILE


def write_heartbeat(path: Path, *, now: float | None = None) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = {"pid": os.getpid(), "timestamp": time.time() if now is None else now}
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(payload), encoding="utf-8")
    tmp.replace(path)


async def heartbeat_loop(path: Path, interval: float = HEARTBEAT_INTERVAL_SECONDS) -> None:
    while True:
        await anyio.to_thread.run_sync(write_heartbeat, path)
        await anyio.sleep(interval)


def check_health(path: Path, *, now: float | None = None) -> tuple[bool, str]:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
        timestamp = float(payload["timestamp"])
    except FileNotFoundError:
        return False, f"heartbeat file not found: {path}"
    except (OSError, ValueError, KeyError, TypeError) as exc:
        return False, f"heartbeat file unreadable: {exc}"

    age = (time.time() if now is None else now) - timestamp
    if age > STALE_AFTER_SECONDS:
        return False, f"heartbeat is stale ({age:.0f}s old)"
    return True, "ok"
