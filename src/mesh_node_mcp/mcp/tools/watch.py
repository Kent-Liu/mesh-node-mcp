from __future__ import annotations

from typing import Annotated

from mcp.server.mcpserver import Context
from pydantic import Field

from mesh_node_mcp.mcp.tools.common import (
    GatewayArg,
    ToolRegistrar,
    ToolSpec,
    principal_of,
    reported_failures,
)
from mesh_node_mcp.safety.risk import Risk
from mesh_node_mcp.services.operations import OperationResult
from mesh_node_mcp.services.watch import WatchListResult, WatchService

NodeArg = Annotated[
    str,
    Field(description="Node id (!a1b2c3d4), node number, or exact long or short name"),
]

WATCH_ADD_DESCRIPTION = """\
Put a node on a gateway's watch list: from then on, everything the gateway
receives from it is stored for later trend queries with watch_history
(position, telemetry, node info, routing, traceroute and neighbour reports,
each with the signal strength and hop count of the packet).

Nothing is stored retroactively, and watching does not make the node report
more often; it only keeps what arrives. A node that has never been heard can
be watched by passing its node id. Keep the list short: every packet of a
watched node is written to the database.

Risk: write. Changes what the service stores; recorded in the audit log.
"""

WATCH_REMOVE_DESCRIPTION = """\
Take a node off a gateway's watch list. Samples already stored stay available
to watch_history until they pass the retention period.

Risk: write. Changes what the service stores; recorded in the audit log.
"""

WATCH_LIST_DESCRIPTION = """\
List the watched nodes, with how many samples are stored for each and the time
span they cover. Without `gateway`, the lists of all gateways are returned.

Risk: read-only. Does not transmit on the mesh.
"""

WATCH_ADD = ToolSpec(
    name="watch_add",
    title="Watch node",
    description=WATCH_ADD_DESCRIPTION,
    risk=Risk.WRITE,
)

WATCH_REMOVE = ToolSpec(
    name="watch_remove",
    title="Stop watching node",
    description=WATCH_REMOVE_DESCRIPTION,
    risk=Risk.WRITE,
)

WATCH_LIST = ToolSpec(
    name="watch_list",
    title="List watched nodes",
    description=WATCH_LIST_DESCRIPTION,
    risk=Risk.READ,
)

SPECS = (WATCH_ADD, WATCH_REMOVE, WATCH_LIST)


def register(tools: ToolRegistrar, service: WatchService) -> None:
    @tools.tool(WATCH_ADD)
    async def watch_add(
        gateway: GatewayArg,
        node: NodeArg,
        ctx: Context,
        label: Annotated[
            str | None, Field(max_length=120, description="Note on why the node is watched")
        ] = None,
    ) -> OperationResult:
        with reported_failures():
            return await service.add(gateway, node, label=label, principal=principal_of(ctx))

    @tools.tool(WATCH_REMOVE)
    async def watch_remove(gateway: GatewayArg, node: NodeArg, ctx: Context) -> OperationResult:
        with reported_failures():
            return await service.remove(gateway, node, principal=principal_of(ctx))

    @tools.tool(WATCH_LIST)
    async def watch_list(
        gateway: Annotated[str | None, Field(description="Only this gateway's list")] = None,
    ) -> WatchListResult:
        with reported_failures():
            return await service.list_entries(gateway)
