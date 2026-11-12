from __future__ import annotations

from typing import Annotated, Literal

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
from mesh_node_mcp.services.diagnostics import (
    DEFAULT_REPLY_TIMEOUT_SECONDS,
    DiagnosticsService,
    NeighborInfoRequestResult,
    NodeInfoRequestResult,
    PositionRequestResult,
    TelemetryRequestResult,
    TracerouteResult,
)

_WAIT_NOTE = """\
On SHORT_* and MEDIUM_* modem presets an answer normally arrives within 30
seconds, and one that has not arrived by then rarely comes at all, so the
default wait is 35 seconds. Raise timeout_seconds for LONG_* presets, where each
hop takes much longer on air."""

_SILENCE_NOTE = """\
`failed` with NO_RESPONSE means no module on the node handles the request.
`no_response` does not mean the node is offline: the firmware skips a request
without any reply when it answered the same kind recently or the channel is
busy, as described above."""

_TRANSMIT_RISK = """\
Risk: write. Transmits on the mesh and uses shared airtime; rate limited per
gateway, refused on read-only gateways, and recorded in the audit log."""

TELEMETRY_REQUEST_DESCRIPTION = f"""\
Ask a remote node for fresh telemetry through a gateway and wait for its answer.

Use telemetry_get first: it returns the latest values already received without
transmitting. Nodes only answer for data they collect: environment, air quality
and power need sensors, health needs a heart rate or body temperature sensor,
and pax (counts of nearby Wi-Fi and Bluetooth devices) only comes from ESP32
nodes with the paxcounter module enabled. Otherwise the result is `failed` with
NO_RESPONSE or `no_response`.

{_WAIT_NOTE} The firmware drops a telemetry request sent within 10 seconds of
the previous one, so the service waits for that spacing first (waited_seconds);
pax requests are not spaced. elapsed_seconds counts from the send, without that
wait.

{_TRANSMIT_RISK}
"""

TRACEROUTE_DESCRIPTION = """\
Trace the route from a gateway to a remote node and back, with the SNR of each
link.

On SHORT_* and MEDIUM_* modem presets an answer normally arrives within 30
seconds, and one that has not arrived by then rarely comes at all, so the
default wait is 35 seconds. Raise timeout_seconds for LONG_* presets or long
multi-hop routes, where each hop takes much longer on air.

Relays that cannot decrypt the request are shown as `unknown`. The firmware
drops a traceroute sent within 30 seconds of the previous one, so the service
waits until that much time has passed before sending (waited_seconds says how
long); elapsed_seconds counts from the send, without that wait. For several
nodes use probe_start instead.

Risk: write. Transmits on the mesh and uses shared airtime; rate limited per
gateway, refused on read-only gateways, and recorded in the audit log.
"""

NODEINFO_REQUEST_DESCRIPTION = f"""\
Exchange user info with a remote node through a gateway: the gateway sends its
own names, hardware model, role and public key, and the node answers with its
own. The node stores the gateway's info as well, so this also helps a node that
cannot decrypt the gateway's direct messages because it lacks its key.

public_key_status compares the answer with the key the gateway already stores.
The gateway's firmware keeps the first key it learned for a node and ignores a
different one, so `differs` means encrypted direct messages to that node fail
until the stored key is replaced (node_add, which needs confirmation).

`node` may also be a !id the gateway has not stored, for example after
node_remove; the request then goes out on the primary channel, and the answer
puts the node back into the gateway's NodeDB with its current key.

The node skips the request without replying when it sent its own user info in
the last 5 minutes or its channel utilization is above 40%.

{_SILENCE_NOTE}

{_WAIT_NOTE}

{_TRANSMIT_RISK}
"""

POSITION_REQUEST_DESCRIPTION = f"""\
Ask a remote node for its current position through a gateway. The request
carries only the time, never the gateway's coordinates, and changes neither
node's stored position. The answer is truncated to the precision the node shares
on that channel (precision_bits).

The node skips the request without replying when it answered a position request
in the last 3 minutes (nodes in the LOST_AND_FOUND role always answer). A node
with no position to share can answer NO_RESPONSE. The firmware drops a position request
sent within 10 seconds of the previous one, so the service waits for that
spacing first (waited_seconds).

{_SILENCE_NOTE}

{_WAIT_NOTE}

{_TRANSMIT_RISK}
"""

NEIGHBORINFO_REQUEST_DESCRIPTION = f"""\
Ask a remote node through a gateway which nodes it hears directly, with the SNR
of each, and how often it broadcasts this list. Names come from the gateway's
NodeDB.

Only nodes with the neighbor info module enabled can answer; others give
`failed` with NO_RESPONSE, and so does firmware that has the module but cannot
answer requests yet (2.7.15 is one). Firmware that answers (2.7.26, for
example) skips the request without replying when it answered in the last 3
minutes.

{_SILENCE_NOTE}

{_WAIT_NOTE}

{_TRANSMIT_RISK}
"""

TELEMETRY_REQUEST = ToolSpec(
    name="telemetry_request",
    title="Request telemetry from a node",
    description=TELEMETRY_REQUEST_DESCRIPTION,
    risk=Risk.WRITE,
)

TRACEROUTE = ToolSpec(
    name="traceroute",
    title="Trace route to a node",
    description=TRACEROUTE_DESCRIPTION,
    risk=Risk.WRITE,
)

NODEINFO_REQUEST = ToolSpec(
    name="nodeinfo_request",
    title="Exchange user info with a node",
    description=NODEINFO_REQUEST_DESCRIPTION,
    risk=Risk.WRITE,
)

POSITION_REQUEST = ToolSpec(
    name="position_request",
    title="Request a node's position",
    description=POSITION_REQUEST_DESCRIPTION,
    risk=Risk.WRITE,
)

NEIGHBORINFO_REQUEST = ToolSpec(
    name="neighborinfo_request",
    title="Request a node's neighbors",
    description=NEIGHBORINFO_REQUEST_DESCRIPTION,
    risk=Risk.WRITE,
)

SPECS = (TELEMETRY_REQUEST, TRACEROUTE, NODEINFO_REQUEST, POSITION_REQUEST, NEIGHBORINFO_REQUEST)

NodeRefArg = Annotated[
    str,
    Field(description="Target node: id such as !a1b2c3d4, hex, number or exact name"),
]

ReplyTimeoutArg = Annotated[
    int, Field(ge=10, le=180, description="How long to wait for the answer")
]


def register(tools: ToolRegistrar, service: DiagnosticsService) -> None:
    @tools.tool(TELEMETRY_REQUEST)
    async def telemetry_request(
        gateway: GatewayArg,
        node: NodeRefArg,
        ctx: Context,
        telemetry_type: Annotated[
            Literal[
                "device", "environment", "air_quality", "power", "local_stats", "health", "pax"
            ],
            Field(description="Kind of telemetry to request"),
        ] = "device",
        timeout_seconds: ReplyTimeoutArg = DEFAULT_REPLY_TIMEOUT_SECONDS,
    ) -> TelemetryRequestResult:
        with reported_failures():
            return await service.request_telemetry(
                gateway,
                node,
                telemetry_type=telemetry_type,
                timeout_seconds=timeout_seconds,
                principal=principal_of(ctx),
            )

    @tools.tool(TRACEROUTE)
    async def traceroute(
        gateway: GatewayArg,
        node: NodeRefArg,
        ctx: Context,
        timeout_seconds: Annotated[
            int, Field(ge=15, le=300, description="How long to wait for the answer")
        ] = DEFAULT_REPLY_TIMEOUT_SECONDS,
    ) -> TracerouteResult:
        with reported_failures():
            return await service.traceroute(
                gateway, node, timeout_seconds=timeout_seconds, principal=principal_of(ctx)
            )

    @tools.tool(NODEINFO_REQUEST)
    async def nodeinfo_request(
        gateway: GatewayArg,
        node: NodeRefArg,
        ctx: Context,
        timeout_seconds: ReplyTimeoutArg = DEFAULT_REPLY_TIMEOUT_SECONDS,
    ) -> NodeInfoRequestResult:
        with reported_failures():
            return await service.request_nodeinfo(
                gateway, node, timeout_seconds=timeout_seconds, principal=principal_of(ctx)
            )

    @tools.tool(POSITION_REQUEST)
    async def position_request(
        gateway: GatewayArg,
        node: NodeRefArg,
        ctx: Context,
        timeout_seconds: ReplyTimeoutArg = DEFAULT_REPLY_TIMEOUT_SECONDS,
    ) -> PositionRequestResult:
        with reported_failures():
            return await service.request_position(
                gateway, node, timeout_seconds=timeout_seconds, principal=principal_of(ctx)
            )

    @tools.tool(NEIGHBORINFO_REQUEST)
    async def neighborinfo_request(
        gateway: GatewayArg,
        node: NodeRefArg,
        ctx: Context,
        timeout_seconds: ReplyTimeoutArg = DEFAULT_REPLY_TIMEOUT_SECONDS,
    ) -> NeighborInfoRequestResult:
        with reported_failures():
            return await service.request_neighborinfo(
                gateway, node, timeout_seconds=timeout_seconds, principal=principal_of(ctx)
            )
