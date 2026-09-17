from __future__ import annotations

from pydantic import BaseModel

from mesh_node_mcp.gateway.firmware import MIN_SUPPORTED_FIRMWARE, format_version
from mesh_node_mcp.gateway.models import GatewayStatus
from mesh_node_mcp.mcp.tools.common import ToolRegistrar, ToolSpec
from mesh_node_mcp.safety.risk import Risk
from mesh_node_mcp.services.gateways import GatewayService


class GatewayListResult(BaseModel):
    gateways: list[GatewayStatus]
    minimum_supported_firmware: str


GATEWAY_LIST_DESCRIPTION = f"""\
List the Meshtastic nodes directly connected to this service ("gateways").

Returns each gateway's id, transport, connection state and, once connected,
the node's identity and firmware version. Use a gateway id as the `gateway`
argument of other tools.

A gateway is read-only when `read_only` is true; `read_only_reasons` explains
why: `global` (service-wide setting), `gateway_config` (set for this gateway),
`firmware_unsupported` (firmware older than {format_version(MIN_SUPPORTED_FIRMWARE)})
or `firmware_unknown`. Read-only gateways accept query tools only.

Risk: read-only. Does not transmit on the mesh.
"""


GATEWAY_LIST = ToolSpec(
    name="gateway_list",
    title="List gateways",
    description=GATEWAY_LIST_DESCRIPTION,
    risk=Risk.READ,
)

SPECS = (GATEWAY_LIST,)


def register(tools: ToolRegistrar, service: GatewayService) -> None:
    @tools.tool(GATEWAY_LIST)
    async def gateway_list() -> GatewayListResult:
        return GatewayListResult(
            gateways=service.list_gateways(),
            minimum_supported_firmware=format_version(MIN_SUPPORTED_FIRMWARE),
        )
