from __future__ import annotations

from typing import Annotated, Literal

from mcp.server.mcpserver import Context
from pydantic import BaseModel, Field

from mesh_node_mcp.config import DEFAULT_RESTART_POLICY, GATEWAY_ID_PATTERN, RestartPolicy
from mesh_node_mcp.gateway.firmware import MIN_SUPPORTED_FIRMWARE, format_version
from mesh_node_mcp.gateway.models import GatewayStatus
from mesh_node_mcp.mcp.tools.common import (
    GatewayArg,
    ToolRegistrar,
    ToolSpec,
    principal_of,
    reported_failures,
)
from mesh_node_mcp.safety.risk import Risk
from mesh_node_mcp.services.gateway_admin import GatewayAdminService
from mesh_node_mcp.services.gateways import GatewayService
from mesh_node_mcp.services.operations import OperationResult


class GatewayListResult(BaseModel):
    gateways: list[GatewayStatus]
    minimum_supported_firmware: str


GATEWAY_LIST_DESCRIPTION = f"""\
List the Meshtastic nodes directly connected to this service ("gateways").

Returns each gateway's id, transport, connection state and, once connected,
the node's identity and firmware version. Use a gateway id as the `gateway`
argument of other tools.

A gateway is read-only when `read_only` is true; `read_only_reasons` explains
why: `global` (service-wide setting), `gateway_config` (set for this gateway),
`firmware_unsupported` (firmware older than {format_version(MIN_SUPPORTED_FIRMWARE)})
or `firmware_unknown`. Read-only gateways accept query tools only.

State `stopped` means the service is not connecting: `stopped_reason` is
`manual` after gateway_stop or `policy` when the connection dropped and
`restart` is `no`. Nothing was received from the node since `stopped_since`.

Risk: read-only. Does not transmit on the mesh.
"""


GATEWAY_ADD_DESCRIPTION = """\
Add a gateway: a Meshtastic node the service connects to over TCP (Wi-Fi or
Ethernet, port 4403) or USB/serial. The gateway is saved and reconnected after
restarts. The call waits for the first connection attempt, up to
`wait_seconds`, and returns the gateway's status in `detail`; a node that is
not reachable yet stays added and keeps being retried.

Serial devices must be passed into the container. Prefer /dev/serial/by-id/...
paths, which do not change when devices are plugged in a different order.

Risk: write. Changes the service's gateway list; recorded in the audit log.
"""

GATEWAY_REMOVE_DESCRIPTION = """\
Disconnect and remove a gateway that was added with gateway_add. Gateways from
the configuration file cannot be removed this way. Nothing on the node changes,
and stored messages from this gateway are kept.

Risk: write. Changes the service's gateway list; recorded in the audit log.
"""

GATEWAY_STOP_DESCRIPTION = """\
Close a gateway's connection and keep it closed, freeing the node for a phone
app or another tool: a node serves one TCP client at a time. Nothing on the
node changes and the gateway stays in the list, so this also works for
gateways defined in the configuration file. The stop lasts until gateway_start,
including across service restarts.

Risk: write. The service stops receiving from this node; recorded in the audit log.
"""

GATEWAY_START_DESCRIPTION = """\
Connect to a gateway that was stopped, whether by gateway_stop or by its
`restart: no` policy. The call waits for the connection attempt, up to
`wait_seconds`, and returns the gateway's status in `detail`.

Risk: write. Takes the node's TCP client slot; recorded in the audit log.
"""

GATEWAY_LIST = ToolSpec(
    name="gateway_list",
    title="List gateways",
    description=GATEWAY_LIST_DESCRIPTION,
    risk=Risk.READ,
)

GATEWAY_ADD = ToolSpec(
    name="gateway_add",
    title="Add gateway",
    description=GATEWAY_ADD_DESCRIPTION,
    risk=Risk.WRITE,
)

GATEWAY_REMOVE = ToolSpec(
    name="gateway_remove",
    title="Remove gateway",
    description=GATEWAY_REMOVE_DESCRIPTION,
    risk=Risk.WRITE,
)

GATEWAY_STOP = ToolSpec(
    name="gateway_stop",
    title="Stop gateway",
    description=GATEWAY_STOP_DESCRIPTION,
    risk=Risk.WRITE,
)

GATEWAY_START = ToolSpec(
    name="gateway_start",
    title="Start gateway",
    description=GATEWAY_START_DESCRIPTION,
    risk=Risk.WRITE,
)

SPECS = (GATEWAY_LIST, GATEWAY_ADD, GATEWAY_REMOVE, GATEWAY_STOP, GATEWAY_START)


def register(
    tools: ToolRegistrar, service: GatewayService, admin_service: GatewayAdminService
) -> None:
    @tools.tool(GATEWAY_LIST)
    async def gateway_list() -> GatewayListResult:
        return GatewayListResult(
            gateways=service.list_gateways(),
            minimum_supported_firmware=format_version(MIN_SUPPORTED_FIRMWARE),
        )

    @tools.tool(GATEWAY_ADD)
    async def gateway_add(
        id: Annotated[
            str, Field(pattern=GATEWAY_ID_PATTERN, description="Short id for the new gateway")
        ],
        transport: Annotated[Literal["tcp", "serial"], Field(description="Connection type")],
        ctx: Context,
        host: Annotated[str | None, Field(description="TCP: IP address or host name")] = None,
        port: Annotated[int | None, Field(ge=1, le=65535, description="TCP: port")] = None,
        device: Annotated[str | None, Field(description="Serial: device path")] = None,
        read_only: Annotated[bool, Field(description="Allow query tools only")] = False,
        restart: Annotated[
            RestartPolicy,
            Field(
                description=(
                    "unless-stopped: reconnect after an unplanned drop; "
                    "no: connect once per service start and stay down after a drop"
                )
            ),
        ] = DEFAULT_RESTART_POLICY,
        wait_seconds: Annotated[
            int, Field(ge=0, le=90, description="How long to wait for the first connection")
        ] = 60,
    ) -> OperationResult:
        entry = {
            "id": id,
            "transport": transport,
            "host": host,
            "port": port,
            "device": device,
            "read_only": read_only,
            "restart": restart,
        }
        with reported_failures():
            return await admin_service.add(
                entry, wait_seconds=wait_seconds, principal=principal_of(ctx)
            )

    @tools.tool(GATEWAY_REMOVE)
    async def gateway_remove(gateway: GatewayArg, ctx: Context) -> OperationResult:
        with reported_failures():
            return await admin_service.remove(gateway, principal=principal_of(ctx))

    @tools.tool(GATEWAY_STOP)
    async def gateway_stop(gateway: GatewayArg, ctx: Context) -> OperationResult:
        with reported_failures():
            return await admin_service.stop(gateway, principal=principal_of(ctx))

    @tools.tool(GATEWAY_START)
    async def gateway_start(
        gateway: GatewayArg,
        ctx: Context,
        wait_seconds: Annotated[
            int, Field(ge=0, le=90, description="How long to wait for the connection")
        ] = 60,
    ) -> OperationResult:
        with reported_failures():
            return await admin_service.start(
                gateway, wait_seconds=wait_seconds, principal=principal_of(ctx)
            )
