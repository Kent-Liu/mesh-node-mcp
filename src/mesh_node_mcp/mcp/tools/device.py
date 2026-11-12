from __future__ import annotations

from typing import Annotated, Literal

from mcp.server.mcpserver import Context
from pydantic import Field

from mesh_node_mcp.mcp.tools.common import (
    ConfirmationCodeArg,
    GatewayArg,
    ToolRegistrar,
    ToolSpec,
    principal_of,
    reported_failures,
)
from mesh_node_mcp.safety.risk import Risk
from mesh_node_mcp.services.device_actions import ConnectionStatusResult, DeviceActionService
from mesh_node_mcp.services.operations import OperationResult

_CONFIRMATION = """\
The first call only returns a preview of the consequences and a confirmation
code. Show the preview to the user and call again with the same arguments and
the code only after they approve."""

DEVICE_REBOOT_DESCRIPTION = f"""\
Restart a gateway node. The node is off the mesh for about a minute and the
gateway reconnects on its own.

{_CONFIRMATION}

Risk: dangerous. Needs a confirmation code; refused on read-only gateways and
recorded in the audit log.
"""

DEVICE_SHUTDOWN_DESCRIPTION = f"""\
Power off a gateway node. It stays off, and out of reach of this service, until
someone turns it on again by hand. Refused on hardware that cannot power itself
off.

{_CONFIRMATION}

Risk: dangerous. Needs a confirmation code; refused on read-only gateways and
recorded in the audit log.
"""

DEVICE_FACTORY_RESET_DESCRIPTION = f"""\
Reset a gateway node to factory defaults. scope "config" resets settings and
channels; "full" also erases the key pair, NodeDB and Bluetooth pairings. The
region becomes unset, so the node stops transmitting until it is configured
again. A node reached over Wi-Fi loses its network settings and cannot be
reached by this service afterwards.

{_CONFIRMATION}

Risk: dangerous. Needs a confirmation code; refused on read-only gateways and
recorded in the audit log.
"""

DEVICE_NODEDB_RESET_DESCRIPTION = f"""\
Clear a gateway node's NodeDB, the list of every node it has heard with their
names, positions, metrics and public keys. Nodes reappear as they are heard
again; encrypted direct messages to a node work again once its key is relearned.

{_CONFIRMATION}

Risk: dangerous. Needs a confirmation code; refused on read-only gateways and
recorded in the audit log.
"""

NODE_SET_TIME_DESCRIPTION = """\
Set a gateway node's clock to this service's time. Nodes without GPS or network
time start without a correct clock, which skews the timestamps on their
messages, telemetry and positions.

The node takes the time unless its clock already has NTP or GPS quality and was
set within the last 30 minutes, and never takes a time before its firmware
build date. It accepts the command either way, so the result does not confirm
that the clock changed. Sent over the gateway's USB/TCP link, not over LoRa.

Risk: write. Changes node state; refused on read-only gateways and recorded in
the audit log.
"""

NODE_CONNECTION_STATUS_DESCRIPTION = """\
Ask a gateway node for the status of its own links: Wi-Fi (SSID, IP address,
RSSI), Ethernet, Bluetooth and serial, and whether it is connected to an MQTT
or syslog server. Only interfaces the hardware has are listed. The Bluetooth
pairing PIN is redacted.

Risk: read-only. Asks the node over the gateway's USB/TCP link and sends
nothing over LoRa.
"""

DEVICE_REBOOT = ToolSpec(
    name="device_reboot",
    title="Reboot node",
    description=DEVICE_REBOOT_DESCRIPTION,
    risk=Risk.DANGEROUS,
)
DEVICE_SHUTDOWN = ToolSpec(
    name="device_shutdown",
    title="Power off node",
    description=DEVICE_SHUTDOWN_DESCRIPTION,
    risk=Risk.DANGEROUS,
)
DEVICE_FACTORY_RESET = ToolSpec(
    name="device_factory_reset",
    title="Factory reset node",
    description=DEVICE_FACTORY_RESET_DESCRIPTION,
    risk=Risk.DANGEROUS,
)
DEVICE_NODEDB_RESET = ToolSpec(
    name="device_nodedb_reset",
    title="Clear node database",
    description=DEVICE_NODEDB_RESET_DESCRIPTION,
    risk=Risk.DANGEROUS,
)

NODE_SET_TIME = ToolSpec(
    name="node_set_time",
    title="Set node clock",
    description=NODE_SET_TIME_DESCRIPTION,
    risk=Risk.WRITE,
)
NODE_CONNECTION_STATUS = ToolSpec(
    name="node_connection_status",
    title="Show node connection status",
    description=NODE_CONNECTION_STATUS_DESCRIPTION,
    risk=Risk.READ,
)

SPECS = (
    DEVICE_REBOOT,
    DEVICE_SHUTDOWN,
    DEVICE_FACTORY_RESET,
    DEVICE_NODEDB_RESET,
    NODE_SET_TIME,
    NODE_CONNECTION_STATUS,
)

DelayArg = Annotated[
    int, Field(ge=0, le=300, description="Seconds before the node acts on the command")
]


def register(tools: ToolRegistrar, service: DeviceActionService) -> None:
    @tools.tool(DEVICE_REBOOT)
    async def device_reboot(
        gateway: GatewayArg,
        ctx: Context,
        delay_seconds: DelayArg = 5,
        confirmation_code: ConfirmationCodeArg = None,
    ) -> OperationResult:
        with reported_failures():
            return await service.reboot(
                gateway,
                delay_seconds=delay_seconds,
                principal=principal_of(ctx),
                confirmation_code=confirmation_code,
            )

    @tools.tool(DEVICE_SHUTDOWN)
    async def device_shutdown(
        gateway: GatewayArg,
        ctx: Context,
        delay_seconds: DelayArg = 5,
        confirmation_code: ConfirmationCodeArg = None,
    ) -> OperationResult:
        with reported_failures():
            return await service.shutdown(
                gateway,
                delay_seconds=delay_seconds,
                principal=principal_of(ctx),
                confirmation_code=confirmation_code,
            )

    @tools.tool(DEVICE_FACTORY_RESET)
    async def device_factory_reset(
        gateway: GatewayArg,
        scope: Annotated[
            Literal["config", "full"],
            Field(description="config: settings and channels; full: also keys and NodeDB"),
        ],
        ctx: Context,
        confirmation_code: ConfirmationCodeArg = None,
    ) -> OperationResult:
        with reported_failures():
            return await service.factory_reset(
                gateway,
                scope=scope,
                principal=principal_of(ctx),
                confirmation_code=confirmation_code,
            )

    @tools.tool(DEVICE_NODEDB_RESET)
    async def device_nodedb_reset(
        gateway: GatewayArg,
        ctx: Context,
        confirmation_code: ConfirmationCodeArg = None,
    ) -> OperationResult:
        with reported_failures():
            return await service.reset_nodedb(
                gateway, principal=principal_of(ctx), confirmation_code=confirmation_code
            )

    @tools.tool(NODE_SET_TIME)
    async def node_set_time(gateway: GatewayArg, ctx: Context) -> OperationResult:
        with reported_failures():
            return await service.set_time(gateway, principal=principal_of(ctx))

    @tools.tool(NODE_CONNECTION_STATUS)
    async def node_connection_status(gateway: GatewayArg) -> ConnectionStatusResult:
        with reported_failures():
            return await service.connection_status(gateway)
