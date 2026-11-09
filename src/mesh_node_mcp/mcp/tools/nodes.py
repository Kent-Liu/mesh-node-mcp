from __future__ import annotations

from typing import Annotated, Literal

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

device_metrics.battery_percent is null when the battery level is unknown or the
node runs on external power; external_power says which. Times are UTC.

Risk: read-only. Uses state already held by the service; nothing is sent on the mesh.
"""

NODE_LIST_DESCRIPTION = """\
List nodes in a gateway's NodeDB (every node it has heard), most recently heard
first. The gateway's own node is left out unless include_self is set; describe
it with node_get_info.

Rows are compact by default; detail=full adds num, hw_model, is_gateway,
is_ignored and position. Use filters to keep results small: the NodeDB can hold
hundreds of nodes. `total_matching` is the number of matches before `limit`,
and `counts` summarises all matches, so limit=1 is enough to count nodes.

Fields: times are UTC. last_heard is the last packet of any kind the gateway
received from the node. snr and hops_away come from that packet: snr is the
signal of the last hop only, hops_away 0 means heard directly and null means
unknown. via_mqtt says the last packet came through an MQTT bridge, in which
case snr and hops_away do not describe a radio path; it changes with every
packet, so it does not tell how a node is usually heard. battery_percent is null
when unknown or when external_power is true (the node reported 101).

Path over time: window_lora and window_mqtt count the packets received from the
node over radio and through MQTT within the window, which is heard_within_minutes
(default: the 7 days the service keeps), rounded out to 10 minutes. counts
classifies the matching nodes as window_lora_only, window_mqtt_only,
window_mixed (both paths) or window_unknown (no packet counted). When
path_window.complete is false the service has not been counting for the whole
window, so the figures are lower bounds. counts.last_packet_radio and
last_packet_mqtt describe only each node's last packet.

Risk: read-only. Uses state already held by the service; nothing is sent on the mesh.
"""

TELEMETRY_GET_DESCRIPTION = """\
Show the latest telemetry a gateway has received from a node: device,
environment, air quality and power metrics and local stats, when present.

Metric keys are the firmware's field names; in device_metrics, battery_level 101
means external power. `updated_at` gives, per metric group, when this service
received the newest report (UTC); a group without an entry holds a value from
before the service connected, of unknown age. node.last_heard is the last packet
of any kind and says nothing about how old a metric is. This tool does not ask
the node for fresh data. Only the newest values per node are kept, in memory:
there is no history to query, and the values are gone after a restart.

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
        include_self: Annotated[
            bool, Field(description="Include the gateway's own node in the list")
        ] = False,
        detail: Annotated[
            Literal["compact", "full"],
            Field(description="full adds num, hw_model, is_gateway, is_ignored and position"),
        ] = "compact",
        last_packet_via_mqtt: Annotated[
            bool | None,
            Field(
                description="Only nodes whose last packet did (true) or did not (false) use MQTT"
            ),
        ] = None,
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
                include_self=include_self,
                detail=detail,
                last_packet_via_mqtt=last_packet_via_mqtt,
                heard_within_minutes=heard_within_minutes,
                name_contains=name_contains,
                limit=limit,
            )

    @tools.tool(TELEMETRY_GET)
    async def telemetry_get(gateway: GatewayArg, node: NodeRefArg) -> TelemetrySnapshot:
        with reported_failures():
            return await service.telemetry(gateway, node)
