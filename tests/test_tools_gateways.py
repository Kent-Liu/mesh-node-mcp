from datetime import UTC, datetime

import anyio
from mcp import Client

from mesh_node_mcp.gateway.models import (
    ConnectionState,
    GatewayStatus,
    NodeIdentity,
    ReadOnlyReason,
)
from mesh_node_mcp.mcp.server import create_mcp_server
from mesh_node_mcp.services.gateways import GatewayService


class StaticSource:
    def __init__(self, statuses: list[GatewayStatus]) -> None:
        self.statuses = statuses

    def list_status(self) -> list[GatewayStatus]:
        return self.statuses


STATUSES = [
    GatewayStatus(
        id="zeta",
        transport="serial",
        address="/dev/ttyUSB0",
        source="config",
        state=ConnectionState.DISCONNECTED,
        read_only=False,
        read_only_reasons=[],
        last_error="cannot open /dev/ttyUSB0",
    ),
    GatewayStatus(
        id="alpha",
        transport="tcp",
        address="192.0.2.10:4403",
        source="config",
        state=ConnectionState.CONNECTED,
        read_only=True,
        read_only_reasons=[ReadOnlyReason.FIRMWARE_UNSUPPORTED],
        node=NodeIdentity(num=1, id="!00000001", firmware_version="2.6.0"),
        connected_since=datetime(2026, 9, 17, tzinfo=UTC),
    ),
]


def test_gateway_list_tool() -> None:
    server = create_mcp_server(GatewayService(StaticSource(STATUSES)))

    async def scenario() -> None:
        async with Client(server) as client:
            tools = (await client.list_tools()).tools
            tool = next(t for t in tools if t.name == "gateway_list")
            assert tool.annotations is not None
            assert tool.annotations.read_only_hint is True
            assert tool.output_schema is not None

            result = await client.call_tool("gateway_list", {})
            assert result.is_error is False
            data = result.structured_content
            assert data is not None
            assert data["minimum_supported_firmware"] == "2.7.15"
            assert [g["id"] for g in data["gateways"]] == ["alpha", "zeta"]
            alpha = data["gateways"][0]
            assert alpha["state"] == "connected"
            assert alpha["read_only_reasons"] == ["firmware_unsupported"]
            assert alpha["node"]["firmware_version"] == "2.6.0"

    anyio.run(scenario)
