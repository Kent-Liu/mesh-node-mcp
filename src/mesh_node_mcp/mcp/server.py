from __future__ import annotations

from mcp.server import MCPServer

from mesh_node_mcp import SERVER_NAME, __version__
from mesh_node_mcp.mcp.tools import gateways
from mesh_node_mcp.services.gateways import GatewayService

INSTRUCTIONS = """\
Manages Meshtastic nodes connected to this service over TCP or USB/Serial.
Each directly connected node is a "gateway" identified by a short id; pass it
as the `gateway` argument. Tools that change node state require explicit
confirmation for dangerous operations and may be disabled by the operator.
"""


def create_mcp_server(gateway_service: GatewayService) -> MCPServer:
    server = MCPServer(
        name=SERVER_NAME,
        title="Meshtastic node manager",
        version=__version__,
        instructions=INSTRUCTIONS,
    )
    # Registration order is the order of tools/list, which the protocol asks to be stable.
    gateways.register(server, gateway_service)
    return server
