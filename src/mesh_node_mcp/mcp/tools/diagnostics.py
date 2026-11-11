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
    TelemetryRequestResult,
    TracerouteResult,
)

TELEMETRY_REQUEST_DESCRIPTION = """\
Ask a remote node for fresh telemetry through a gateway and wait for its answer.

Use telemetry_get first: it returns the latest values already received without
transmitting. Nodes only answer for data they collect (for example environment
metrics need a sensor); otherwise the result is `failed` with NO_RESPONSE or
`no_response`.

On SHORT_* and MEDIUM_* modem presets an answer normally arrives within 30
seconds, and one that has not arrived by then rarely comes at all, so the
default wait is 35 seconds. Raise timeout_seconds for LONG_* presets, where each
hop takes much longer on air. The firmware drops a telemetry request sent within
10 seconds of the previous one, so the service waits for that spacing first
(waited_seconds). elapsed_seconds counts from the send, without that wait.

Risk: write. Transmits on the mesh and uses shared airtime; rate limited per
gateway, refused on read-only gateways, and recorded in the audit log.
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

SPECS = (TELEMETRY_REQUEST, TRACEROUTE)

NodeRefArg = Annotated[
    str,
    Field(description="Target node: id such as !a1b2c3d4, hex, number or exact name"),
]


def register(tools: ToolRegistrar, service: DiagnosticsService) -> None:
    @tools.tool(TELEMETRY_REQUEST)
    async def telemetry_request(
        gateway: GatewayArg,
        node: NodeRefArg,
        ctx: Context,
        telemetry_type: Annotated[
            Literal["device", "environment", "air_quality", "power", "local_stats"],
            Field(description="Kind of telemetry to request"),
        ] = "device",
        timeout_seconds: Annotated[
            int, Field(ge=10, le=180, description="How long to wait for the answer")
        ] = DEFAULT_REPLY_TIMEOUT_SECONDS,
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
