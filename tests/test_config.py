from pathlib import Path

import pytest

from mesh_node_mcp.config import (
    ConfigError,
    SerialGatewayConfig,
    TcpGatewayConfig,
    load_config,
    resolve_config_path,
    resolve_tokens,
)

EXAMPLE_CONFIG = Path(__file__).resolve().parents[1] / "config" / "config.example.yaml"

MINIMAL = """
auth:
  tokens:
    - name: agent
      value_env: TEST_TOKEN
"""


def write(tmp_path: Path, content: str) -> Path:
    path = tmp_path / "config.yaml"
    path.write_text(content, encoding="utf-8")
    return path


def test_minimal_config_uses_defaults(tmp_path: Path) -> None:
    config = load_config(write(tmp_path, MINIMAL))
    assert config.server.port == 8080
    assert config.server.path == "/mcp"
    assert config.gateways == []
    assert config.discovery.max_scan_prefix == 22
    assert config.remote_admin.reply_timeout_seconds == 90
    assert config.remote_admin.command_wait_seconds == 30


def test_remote_reply_timeout_has_a_floor(tmp_path: Path) -> None:
    content = MINIMAL + "remote_admin:\n  reply_timeout_seconds: 5\n"
    with pytest.raises(ConfigError, match=r"remote_admin\.reply_timeout_seconds"):
        load_config(write(tmp_path, content))


def test_example_config_is_valid() -> None:
    config = load_config(EXAMPLE_CONFIG)
    assert isinstance(config.gateways[0], TcpGatewayConfig)
    assert isinstance(config.gateways[1], SerialGatewayConfig)


def test_missing_file(tmp_path: Path) -> None:
    with pytest.raises(ConfigError, match="not found"):
        load_config(tmp_path / "absent.yaml")


def test_invalid_yaml(tmp_path: Path) -> None:
    with pytest.raises(ConfigError, match="invalid YAML"):
        load_config(write(tmp_path, "auth: [unclosed"))


def test_non_mapping_root(tmp_path: Path) -> None:
    with pytest.raises(ConfigError, match="mapping"):
        load_config(write(tmp_path, "- a\n- b\n"))


def test_unknown_key_is_reported_with_location(tmp_path: Path) -> None:
    content = MINIMAL + "server:\n  prot: 9000\n"
    with pytest.raises(ConfigError, match=r"server\.prot"):
        load_config(write(tmp_path, content))


def test_auth_requires_a_token(tmp_path: Path) -> None:
    with pytest.raises(ConfigError, match="auth"):
        load_config(write(tmp_path, "auth:\n  tokens: []\n"))


def test_unknown_transport_rejected(tmp_path: Path) -> None:
    content = MINIMAL + "gateways:\n  - id: gw\n    transport: ble\n"
    with pytest.raises(ConfigError, match="gateways"):
        load_config(write(tmp_path, content))


def test_invalid_gateway_id(tmp_path: Path) -> None:
    content = MINIMAL + "gateways:\n  - id: Bad Id\n    transport: tcp\n    host: 10.0.0.1\n"
    with pytest.raises(ConfigError, match="id"):
        load_config(write(tmp_path, content))


def test_duplicate_gateway_id(tmp_path: Path) -> None:
    content = MINIMAL + (
        "gateways:\n"
        "  - {id: gw, transport: tcp, host: 10.0.0.1}\n"
        "  - {id: gw, transport: tcp, host: 10.0.0.2}\n"
    )
    with pytest.raises(ConfigError, match="duplicate gateway id: gw"):
        load_config(write(tmp_path, content))


def test_shared_serial_device(tmp_path: Path) -> None:
    content = MINIMAL + (
        "gateways:\n"
        "  - {id: a, transport: serial, device: /dev/ttyUSB0}\n"
        "  - {id: b, transport: serial, device: /dev/ttyUSB0}\n"
    )
    with pytest.raises(ConfigError, match="more than one gateway"):
        load_config(write(tmp_path, content))


def test_resolve_tokens(tmp_path: Path) -> None:
    config = load_config(write(tmp_path, MINIMAL))
    tokens = resolve_tokens(config.auth, {"TEST_TOKEN": "s3cret"})
    assert tokens["agent"].get_secret_value() == "s3cret"


def test_resolve_tokens_missing_env(tmp_path: Path) -> None:
    config = load_config(write(tmp_path, MINIMAL))
    with pytest.raises(ConfigError, match="TEST_TOKEN"):
        resolve_tokens(config.auth, {})


def test_resolve_config_path_precedence(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MESH_NODE_MCP_CONFIG", "/env/config.yaml")
    assert resolve_config_path("/cli/config.yaml") == Path("/cli/config.yaml")
    assert resolve_config_path(None) == Path("/env/config.yaml")
    monkeypatch.delenv("MESH_NODE_MCP_CONFIG")
    assert resolve_config_path(None) == Path("/config/config.yaml")


def test_shared_tcp_address(tmp_path: Path) -> None:
    content = MINIMAL + (
        "gateways:\n"
        "  - {id: a, transport: tcp, host: Node.local}\n"
        "  - {id: b, transport: tcp, host: node.local, port: 4403}\n"
    )
    with pytest.raises(ConfigError, match=r"node\.local:4403"):
        load_config(write(tmp_path, content))


RESTART_POLICIES = """
auth:
  tokens:
    - name: agent
      value_env: TEST_TOKEN
gateways:
  - id: default-gw
    transport: tcp
    host: 192.0.2.10
  - id: once-gw
    transport: serial
    device: /dev/ttyUSB0
    restart: no
"""


def test_restart_policy_defaults_and_values(tmp_path: Path) -> None:
    config = load_config(write(tmp_path, RESTART_POLICIES))
    assert config.gateways[0].restart == "unless-stopped"
    # YAML reads the bare `no` of `restart: no` as the boolean False.
    assert config.gateways[1].restart == "no"


def test_unknown_restart_policy_is_reported(tmp_path: Path) -> None:
    content = RESTART_POLICIES.replace("restart: no", "restart: always")
    with pytest.raises(ConfigError, match="restart"):
        load_config(write(tmp_path, content))
