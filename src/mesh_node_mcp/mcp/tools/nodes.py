from __future__ import annotations

from typing import Annotated

from pydantic import Field

from mesh_node_mcp.mcp.tools.common import GatewayArg, ToolRegistrar, ToolSpec, reported_failures
from mesh_node_mcp.safety.risk import Risk
from mesh_node_mcp.services.nodes import (
    GatewayNodeInfo,
    NodeListResult,
    NodeService,
    TelemetrySnapshot,
)

NODE_GET_INFO_DESCRIPTION = """\
Show details of a gateway's own node: identity, firmware, role, battery and
airtime metrics, position, LoRa radio summary and hardware capabilities.

Risk: read-only. Uses state already held by the service; nothing is sent on the mesh.
"""

NODE_LIST_DESCRIPTION = """\
List nodes in a gateway's NodeDB (every node it has heard), most recently heard
first. Includes signal (snr, hops_away), whether the node was last heard through
an MQTT bridge (via_mqtt), battery, favorite flag and position.

Use filters to keep results small: the NodeDB can hold hundreds of nodes.
`total_matching` tells how many nodes matched before `limit` was applied.

Risk: read-only. Uses state already held by the service; nothing is sent on the mesh.
"""

TELEMETRY_GET_DESCRIPTION = """\
Show the latest telemetry a gateway has received from a node: device,
environment, air quality and power metrics and local stats, when present.

Values may be old; check the node's `last_heard`. This tool does not ask the
node for fresh data. Only the newest values per node are kept, in memory: there
is no history to query, and the values are gone after a restart.

Risk: read-only. Uses state already held by the service; nothing is sent on the mesh.
"""

NodeRefArg = Annotated[
    str,
    Field(
        description=(
            "Node id such as !a1b2c3d4, 8-digit hex, decimal node number, "
            "or the exact long or short name"
        )
    ),
]


NODE_GET_INFO = ToolSpec(
    name="node_get_info",
    title="Get gateway node info",
    description=NODE_GET_INFO_DESCRIPTION,
    risk=Risk.READ,
)

NODE_LIST = ToolSpec(
    name="node_list",
    title="List nodes",
    description=NODE_LIST_DESCRIPTION,
    risk=Risk.READ,
)

TELEMETRY_GET = ToolSpec(
    name="telemetry_get",
    title="Get latest telemetry",
    description=TELEMETRY_GET_DESCRIPTION,
    risk=Risk.READ,
)

SPECS = (
    NODE_GET_INFO,
    NODE_LIST,
    TELEMETRY_GET,
)


def register(tools: ToolRegistrar, service: NodeService) -> None:
    @tools.tool(NODE_GET_INFO)
    async def node_get_info(gateway: GatewayArg) -> GatewayNodeInfo:
        with reported_failures():
            return await service.gateway_info(gateway)

    @tools.tool(NODE_LIST)
    async def node_list(
        gateway: GatewayArg,
        favorites_only: Annotated[bool, Field(description="Only favorite nodes")] = False,
        heard_within_minutes: Annotated[
            int | None,
            Field(ge=1, le=43200, description="Only nodes heard within this many minutes"),
        ] = None,
        name_contains: Annotated[
            str | None,
            Field(min_length=1, max_length=64, description="Case-insensitive match on names or id"),
        ] = None,
        limit: Annotated[int, Field(ge=1, le=500, description="Maximum nodes to return")] = 50,
    ) -> NodeListResult:
        with reported_failures():
            return await service.list_nodes(
                gateway,
                favorites_only=favorites_only,
                heard_within_minutes=heard_within_minutes,
                name_contains=name_contains,
                limit=limit,
            )

    @tools.tool(TELEMETRY_GET)
    async def telemetry_get(gateway: GatewayArg, node: NodeRefArg) -> TelemetrySnapshot:
        with reported_failures():
            return await service.telemetry(gateway, node)
