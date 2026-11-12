from __future__ import annotations

from mcp.server import MCPServer

from mesh_node_mcp import SERVER_NAME, __version__
from mesh_node_mcp.config import SafetyConfig
from mesh_node_mcp.mcp.tools import (
    backups,
    channels,
    chat,
    config,
    device,
    diagnostics,
    discovery,
    gateways,
    messages,
    nodes,
    probes,
    remote,
    remote_config,
    security,
    settings,
    validate_disabled_tools,
    watch,
    webhooks,
)
from mesh_node_mcp.mcp.tools.common import ToolRegistrar
from mesh_node_mcp.services.registry import Services

INSTRUCTIONS = """\
Manages Meshtastic nodes connected to this service over TCP or USB/Serial.
Each directly connected node is a "gateway" identified by a short id; pass it
as the `gateway` argument.

Every tool description ends with its risk. Write tools change node state or
transmit on the mesh and are refused on read-only gateways. Dangerous tools
first return a preview and a confirmation code without changing anything:
show the preview to the user and call again with the code only after the user
approves. Tools the operator disabled are not listed.
"""


def create_mcp_server(services: Services, safety: SafetyConfig | None = None) -> MCPServer:
    safety = safety or SafetyConfig()
    validate_disabled_tools(safety)
    server = MCPServer(
        name=SERVER_NAME,
        title="Meshtastic node manager",
        version=__version__,
        instructions=INSTRUCTIONS,
    )
    tools = ToolRegistrar(server, safety)
    gateways.register(tools, services.gateways, services.gateway_admin)
    nodes.register(tools, services.nodes)
    channels.register(tools, services.channels, services.channel_admin)
    config.register(tools, services.node_config)
    messages.register(tools, services.messages)
    diagnostics.register(tools, services.diagnostics)
    probes.register(tools, services.probes)
    watch.register(tools, services.watch)
    webhooks.register(tools, services.webhooks)
    chat.register(tools, services.chat)
    settings.register(tools, services.settings)
    security.register(tools, services.keys)
    backups.register(tools, services.backups)
    device.register(tools, services.device)
    remote.register(tools, services.remote)
    remote_config.register(tools, services.remote_config)
    discovery.register(tools, services.discovery)
    return server
