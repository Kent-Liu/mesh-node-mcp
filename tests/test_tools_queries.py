"""Query tools exercised through an in-memory MCP client."""

from typing import Any

import anyio
from mcp import Client

from mesh_node_mcp.mcp.server import create_mcp_server
from mesh_node_mcp.mcp.tools import ALL_SPECS
from mesh_node_mcp.safety.risk import RISK_LABEL, Risk
from tests.fakes import MQTT_PASSWORD, DirectCaller, FakeInterface, make_services

QUERY_TOOLS = [
    "node_get_info",
    "node_list",
    "telemetry_get",
    "channel_list",
    "config_get",
    "config_export",
]


def call(tool: str, arguments: dict[str, Any]) -> Any:
    server = create_mcp_server(make_services(DirectCaller({"gw": FakeInterface()})))

    async def scenario() -> Any:
        async with Client(server) as client:
            return await client.call_tool(tool, arguments)

    return anyio.run(scenario)


def test_tools_are_listed_in_stable_order_with_declared_risk() -> None:
    server = create_mcp_server(make_services())

    async def scenario() -> list[Any]:
        async with Client(server) as client:
            return (await client.list_tools()).tools

    tools = anyio.run(scenario)
    assert [t.name for t in tools] == [
        "gateway_list",
        "gateway_add",
        "gateway_remove",
        "gateway_stop",
        "gateway_start",
        "node_get_info",
        "node_list",
        "telemetry_get",
        "channel_list",
        "channel_add",
        "channel_set",
        "channel_delete",
        "channel_url_import",
        "config_get",
        "config_export",
        "message_send",
        "message_list",
        "telemetry_request",
        "traceroute",
        "nodeinfo_request",
        "position_request",
        "neighborinfo_request",
        "probe_start",
        "probe_status",
        "probe_cancel",
        "watch_add",
        "watch_remove",
        "watch_list",
        "watch_history",
        "webhook_set",
        "webhook_remove",
        "webhook_subscribe",
        "webhook_unsubscribe",
        "webhook_status",
        "webhook_failures",
        "chat_start",
        "chat_send",
        "chat_wait",
        "chat_stop",
        "chat_list",
        "node_set_owner",
        "config_set",
        "position_set_fixed",
        "position_clear_fixed",
        "node_set_favorite",
        "node_set_ignored",
        "node_remove",
        "node_add",
        "security_regenerate_keys",
        "security_set_keys",
        "config_backup",
        "config_backup_list",
        "config_backup_delete",
        "config_restore",
        "device_reboot",
        "device_shutdown",
        "device_factory_reset",
        "device_nodedb_reset",
        "node_set_time",
        "node_connection_status",
        "remote_admin_key_info",
        "remote_node_probe",
        "remote_node_list",
        "remote_config_get",
        "remote_node_set_favorite",
        "remote_node_remove",
        "remote_node_add",
        "remote_node_set_time",
        "remote_node_connection_status",
        "remote_favorite_list",
        "remote_config_set",
        "remote_node_get_owner",
        "remote_node_set_owner",
        "remote_position_set_fixed",
        "remote_position_clear_fixed",
        "remote_node_set_ignored",
        "remote_channel_list",
        "remote_channel_add",
        "remote_channel_set",
        "remote_channel_delete",
        "remote_security_regenerate_keys",
        "remote_device_reboot",
        "discovery_serial_ports",
        "discovery_serial_probe",
        "discovery_network_scan",
    ]
    risks = {spec.name: spec.risk for spec in ALL_SPECS}
    for tool in tools:
        assert tool.annotations is not None
        assert tool.output_schema is not None
        risk = risks[tool.name]
        assert tool.annotations.read_only_hint is (risk is Risk.READ)
        assert RISK_LABEL[risk] in (tool.description or "")


def test_node_get_info_tool() -> None:
    result = call("node_get_info", {"gateway": "gw"})
    assert result.is_error is False
    assert result.structured_content["node"]["id"] == "!a1b2c3d4"
    assert result.structured_content["lora"]["region"] == "TW"


def test_node_list_tool_validates_arguments() -> None:
    result = call("node_list", {"gateway": "gw", "limit": 1000})
    assert result.is_error is True

    result = call("node_list", {"gateway": "gw", "favorites_only": True})
    assert result.is_error is False
    assert [n["id"] for n in result.structured_content["nodes"]] == ["!0000a001"]


def test_node_list_tool_defaults_to_compact_rows_without_the_gateway() -> None:
    nodes = call("node_list", {"gateway": "gw"}).structured_content["nodes"]
    assert [n["id"] for n in nodes] == ["!0000a001", "!0000a002", "!0000a003"]
    assert "position" not in nodes[0] and "hw_model" not in nodes[0]

    result = call("node_list", {"gateway": "gw", "include_self": True, "detail": "full"})
    gateway = result.structured_content["nodes"][0]
    assert gateway["is_gateway"] is True and gateway["position"]["latitude"] == 25.03

    result = call("node_list", {"gateway": "gw", "last_packet_via_mqtt": True})
    assert result.structured_content["nodes"] == []


def test_telemetry_get_tool() -> None:
    result = call("telemetry_get", {"gateway": "gw", "node": "!0000a001"})
    assert result.structured_content["environment_metrics"]["temperature"] == 21.5


def test_channel_list_tool() -> None:
    result = call("channel_list", {"gateway": "gw"})
    assert [c["display_name"] for c in result.structured_content["channels"]] == [
        "MediumFast",
        "Team",
    ]


def test_config_tools_never_leak_secrets() -> None:
    for tool, args in (("config_get", {"gateway": "gw"}), ("config_export", {"gateway": "gw"})):
        result = call(tool, args)
        assert result.is_error is False
        assert MQTT_PASSWORD not in str(result.model_dump())


def test_expected_failures_are_reported_as_tool_errors() -> None:
    result = call("node_get_info", {"gateway": "nope"})
    assert result.is_error is True
    text = result.content[0].text
    assert "gateway_not_found" in text and "gateway_list" in text

    result = call("telemetry_get", {"gateway": "gw", "node": "Valley Base"})
    assert result.is_error is True
    assert "node_ambiguous" in result.content[0].text

    result = call("config_get", {"gateway": "gw", "sections": ["radio"]})
    assert result.is_error is True
    assert "invalid_argument" in result.content[0].text


def test_message_tools() -> None:
    server = create_mcp_server(make_services(DirectCaller({"gw": FakeInterface()})))

    async def scenario() -> tuple[Any, Any, Any]:
        async with Client(server) as client:
            sent = await client.call_tool(
                "message_send", {"gateway": "gw", "text": "hi", "wait_for_ack": False}
            )
            listed = await client.call_tool("message_list", {"gateway": "gw"})
            too_long = await client.call_tool("message_send", {"gateway": "gw", "text": "x" * 151})
            return sent, listed, too_long

    sent, listed, too_long = anyio.run(scenario)
    assert sent.is_error is False
    assert sent.structured_content["delivery"] == "sent"
    assert [m["text"] for m in listed.structured_content["messages"]] == ["hi"]
    assert too_long.is_error is True and "150 bytes" in too_long.content[0].text
