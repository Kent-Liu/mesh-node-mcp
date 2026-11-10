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
from mesh_node_mcp.services.watch import (
    SampleKind,
    WatchHistoryResult,
    WatchListResult,
    WatchService,
)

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
List the watched nodes with a health summary of each, in one call. Without
`gateway`, the lists of all gateways are returned.

Per node: how many samples are stored and the time span they cover; whether the
gateway's NodeDB still holds the node (nodedb_present, null when the gateway is
offline); name (the last one seen once the node left the NodeDB); last_heard,
the newest of the gateway's last packet and the newest stored sample; via_mqtt
for the last packet; and the newest stored device telemetry as battery_percent,
voltage and battery_updated_at. battery_percent is null on external power
(external_power is true). Over the last `since_hours` hours it reports
window_samples split into window_lora and window_mqtt by the path each packet
took, battery_change, the battery percent at the end minus the start
(external power excluded), and traceroute_attempts and traceroute_received, the
traceroutes sent to the node by the traceroute tool or probe jobs and how many
were answered; requests that never left the gateway are not counted.
last_traceroute_at and last_traceroute_outcome describe the newest one of any
age. All times are UTC. A node never heard has zero samples and null readings.

Risk: read-only. Does not transmit on the mesh.
"""

WATCH_HISTORY_DESCRIPTION = """\
Read what was stored for a watched node, as a trend or as raw samples.

With `fields`, each named field is returned as a time series grouped into
intervals (the average within each interval) plus a summary with its lowest,
highest, average, first and last value and the change between them: this is the
way to answer "how did its battery change". Field names are the ones in a
sample's `values`, such as battery_level, voltage, channel_utilization,
temperature or air_util_tx. A field no telemetry in the period carried is
listed in `missing_fields`.

Without `fields`, the newest samples are returned with their full contents, for
finding out what a node actually reports. Narrow with `kind` and `since_hours`;
`total_samples` says how much the period holds, `truncated` whether more was
stored than returned.

Only what arrived while the node was watched is stored, and only for as long as
the retention period in watch_list.

Risk: read-only. Reads this service's database; does not transmit on the mesh.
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

WATCH_HISTORY = ToolSpec(
    name="watch_history",
    title="Node history",
    description=WATCH_HISTORY_DESCRIPTION,
    risk=Risk.READ,
)

SPECS = (WATCH_ADD, WATCH_REMOVE, WATCH_LIST, WATCH_HISTORY)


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
        since_hours: Annotated[
            int, Field(ge=1, le=2160, description="Period for the window and battery figures")
        ] = 24,
    ) -> WatchListResult:
        with reported_failures():
            return await service.list_entries(gateway, since_hours=since_hours)

    @tools.tool(WATCH_HISTORY)
    async def watch_history(
        gateway: GatewayArg,
        node: NodeArg,
        fields: Annotated[
            list[str] | None,
            Field(
                max_length=8,
                description="Field names to return as a series, for example ['battery_level']",
            ),
        ] = None,
        kind: Annotated[SampleKind | None, Field(description="Only this packet type")] = None,
        since_hours: Annotated[
            int, Field(ge=1, le=2160, description="How far back to look; 2160 hours is 90 days")
        ] = 24,
        interval_minutes: Annotated[
            int | None,
            Field(ge=1, le=10080, description="Series interval; by default the period / 60"),
        ] = None,
        limit: Annotated[
            int, Field(ge=1, le=1000, description="Raw samples to return when no fields are given")
        ] = 200,
    ) -> WatchHistoryResult:
        with reported_failures():
            return await service.history(
                gateway,
                node,
                fields=fields,
                kind=kind,
                since_hours=since_hours,
                interval_minutes=interval_minutes,
                limit=limit,
            )
