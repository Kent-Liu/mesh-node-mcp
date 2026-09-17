from __future__ import annotations

from typing import Annotated

from pydantic import Field

from mesh_node_mcp.mcp.tools.common import GatewayArg, ToolRegistrar, ToolSpec, reported_failures
from mesh_node_mcp.safety.risk import Risk
from mesh_node_mcp.services.channels import ChannelListResult, ChannelService

CHANNEL_LIST_DESCRIPTION = """\
List a gateway's channels with their role, name, uplink/downlink flags, position
precision and the kind of encryption in use.

Channel keys and channel URLs are never returned. `encryption` of
`default_key` or `default_key_variant` means the key is publicly known.

Risk: read-only. Uses state already held by the service; nothing is sent on the mesh.
"""


CHANNEL_LIST = ToolSpec(
    name="channel_list",
    title="List channels",
    description=CHANNEL_LIST_DESCRIPTION,
    risk=Risk.READ,
)

SPECS = (CHANNEL_LIST,)


def register(tools: ToolRegistrar, service: ChannelService) -> None:
    @tools.tool(CHANNEL_LIST)
    async def channel_list(
        gateway: GatewayArg,
        include_disabled: Annotated[
            bool, Field(description="Also list unused channel slots")
        ] = False,
    ) -> ChannelListResult:
        with reported_failures():
            return await service.list_channels(gateway, include_disabled=include_disabled)
