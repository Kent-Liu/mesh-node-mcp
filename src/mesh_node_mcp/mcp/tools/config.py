from __future__ import annotations

from typing import Annotated

from mcp.server import MCPServer
from pydantic import Field

from mesh_node_mcp.mcp.tools.common import READ_ONLY_LOCAL, GatewayArg, reported_failures
from mesh_node_mcp.safety.redaction import REDACTED
from mesh_node_mcp.services.node_config import (
    CONFIG_SECTIONS,
    MODULE_SECTIONS,
    ConfigExportResult,
    ConfigResult,
    NodeConfigService,
)

CONFIG_GET_DESCRIPTION = f"""\
Read a gateway node's configuration, using Meshtastic protobuf field names and
including default values.

Radio config sections: {", ".join(CONFIG_SECTIONS)}.
Module config sections: {", ".join(MODULE_SECTIONS)}.

Secrets (private key, Wi-Fi password, MQTT password) are replaced with
'{REDACTED}' and listed in `redacted_fields`.

Risk: read-only. Uses state already held by the service; nothing is sent on the mesh.
"""

CONFIG_EXPORT_DESCRIPTION = f"""\
Export a gateway node's owner, channels (without keys), radio config and module
config as a YAML document, for review or record keeping.

Secrets and channel keys are not included ('{REDACTED}'), so the export cannot
restore a node on its own.

Risk: read-only. Uses state already held by the service; nothing is sent on the mesh.
"""


def register(server: MCPServer, service: NodeConfigService) -> None:
    @server.tool(
        name="config_get",
        title="Get node configuration",
        description=CONFIG_GET_DESCRIPTION,
        annotations=READ_ONLY_LOCAL,
    )
    async def config_get(
        gateway: GatewayArg,
        sections: Annotated[
            list[str] | None,
            Field(description="Section names to return; omit for all sections"),
        ] = None,
    ) -> ConfigResult:
        with reported_failures():
            return await service.get_config(gateway, sections)

    @server.tool(
        name="config_export",
        title="Export node configuration",
        description=CONFIG_EXPORT_DESCRIPTION,
        annotations=READ_ONLY_LOCAL,
    )
    async def config_export(gateway: GatewayArg) -> ConfigExportResult:
        with reported_failures():
            return await service.export_config(gateway)
