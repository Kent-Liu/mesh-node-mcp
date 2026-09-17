from pathlib import Path

from mesh_node_mcp.health import STALE_AFTER_SECONDS, check_health, write_heartbeat


def test_fresh_heartbeat_is_healthy(tmp_path: Path) -> None:
    path = tmp_path / "nested" / "health.json"
    write_heartbeat(path, now=1000.0)
    assert check_health(path, now=1005.0) == (True, "ok")


def test_stale_heartbeat(tmp_path: Path) -> None:
    path = tmp_path / "health.json"
    write_heartbeat(path, now=1000.0)
    healthy, detail = check_health(path, now=1000.0 + STALE_AFTER_SECONDS + 1)
    assert not healthy
    assert "stale" in detail


def test_missing_heartbeat(tmp_path: Path) -> None:
    healthy, detail = check_health(tmp_path / "health.json")
    assert not healthy
    assert "not found" in detail


def test_corrupt_heartbeat(tmp_path: Path) -> None:
    path = tmp_path / "health.json"
    path.write_text("{not json", encoding="utf-8")
    healthy, detail = check_health(path)
    assert not healthy
    assert "unreadable" in detail
