import base64
from datetime import UTC, datetime

import anyio
import pytest
import yaml

from mesh_node_mcp.errors import ToolFailure
from mesh_node_mcp.safety.redaction import REDACTED
from mesh_node_mcp.services.node_config import (
    CONFIG_SECTIONS,
    MODULE_SECTIONS,
    NodeConfigService,
    split_sections,
)
from tests.fakes import MQTT_PASSWORD, PRIVATE_KEY, TEAM_PSK, WIFI_PSK, DirectCaller, FakeInterface

SECRETS = [
    WIFI_PSK,
    MQTT_PASSWORD,
    base64.b64encode(PRIVATE_KEY).decode(),
    base64.b64encode(TEAM_PSK).decode(),
]


def service(iface: FakeInterface | None = None) -> NodeConfigService:
    return NodeConfigService(DirectCaller({"gw": iface or FakeInterface()}))


def test_sections_come_from_protobuf_definitions() -> None:
    assert "lora" in CONFIG_SECTIONS and "security" in CONFIG_SECTIONS
    assert "mqtt" in MODULE_SECTIONS and "telemetry" in MODULE_SECTIONS
    assert "version" not in CONFIG_SECTIONS + MODULE_SECTIONS


def test_split_sections() -> None:
    assert split_sections(None) == (CONFIG_SECTIONS, MODULE_SECTIONS)
    assert split_sections(["mqtt", "lora"]) == (("lora",), ("mqtt",))
    with pytest.raises(ToolFailure) as info:
        split_sections(["lora", "radio"])
    assert info.value.code == "invalid_argument"
    assert "radio" in info.value.message


def test_get_all_sections_redacts_secrets() -> None:
    result = anyio.run(service().get_config, "gw", None)
    assert set(result.config) == set(CONFIG_SECTIONS)
    assert set(result.module_config) == set(MODULE_SECTIONS)
    assert result.config["lora"]["region"] == "TW"
    # Default values are included so agents can see settings that are off.
    assert result.config["bluetooth"]["enabled"] is False
    assert result.config["security"]["private_key"] == REDACTED
    assert result.config["network"]["wifi_psk"] == REDACTED
    assert result.module_config["mqtt"]["password"] == REDACTED
    assert result.module_config["mqtt"]["username"] == "meshdev"
    assert sorted(result.redacted_fields) == [
        "config.network.wifi_psk",
        "config.security.private_key",
        "module_config.mqtt.password",
    ]
    dumped = result.model_dump_json()
    for secret in SECRETS:
        assert secret not in dumped


def test_empty_secret_is_not_marked_redacted() -> None:
    iface = FakeInterface()
    iface.localNode.moduleConfig.mqtt.password = ""
    result = anyio.run(service(iface).get_config, "gw", ["mqtt"])
    assert result.module_config["mqtt"]["password"] == ""
    assert result.redacted_fields == []
    assert result.config == {}


def test_export_yaml() -> None:
    async def scenario():
        return await service().export_config("gw", now=datetime(2026, 9, 17, 8, 0, tzinfo=UTC))

    result = anyio.run(scenario)
    assert result.yaml.startswith(
        "# mesh-node-mcp configuration export\n# node: !a1b2c3d4 (Test Node)"
    )
    assert "# exported: 2026-09-17T08:00:00+00:00" in result.yaml
    document = yaml.safe_load(result.yaml)
    assert document["owner"] == "Test Node"
    assert document["owner_short"] == "TN"
    assert document["location"] == {"lat": 25.03, "lon": 121.56, "alt": 12}
    assert [c["display_name"] for c in document["channels"]] == ["MediumFast", "Team"]
    assert document["config"]["lora"]["modem_preset"] == "MEDIUM_FAST"
    assert document["config"]["security"]["private_key"] == REDACTED
    assert len(result.redacted_fields) == 3
    for secret in SECRETS:
        assert secret not in result.yaml


def test_export_omits_location_without_fixed_position() -> None:
    iface = FakeInterface()
    iface.localNode.localConfig.position.fixed_position = False
    result = anyio.run(service(iface).export_config, "gw")
    assert "location" not in yaml.safe_load(result.yaml)
